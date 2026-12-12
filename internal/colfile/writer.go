package colfile

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// WriterOptions configures a Writer.
type WriterOptions struct {
	// RowGroupSize is the rows per RowGroup (default 65,536).
	RowGroupSize int
	// SortKey lists the SORTKEY columns. Rows are sorted by them before being
	// cut into RowGroups, so zone maps on these columns become selective.
	SortKey []string
	// SortBufferRows is how many rows are buffered and sorted together
	// (default 16 RowGroups). Sorting is local to each buffer, like a
	// bulk-load batch; a larger buffer gives tighter zone maps.
	SortBufferRows int
}

// colBuf buffers one column's values before they are flushed.
type colBuf struct {
	typ   types.Type
	i64   []int64
	f64   []float64
	str   []string
	nulls []bool
}

func (c *colBuf) append(v types.Value) {
	c.nulls = append(c.nulls, v.Null)
	switch c.typ.Phys() {
	case types.Int64, types.Bool:
		c.i64 = append(c.i64, v.I)
	case types.Float64:
		c.f64 = append(c.f64, v.AsFloat())
	case types.String:
		c.str = append(c.str, v.S)
	}
}

func (c *colBuf) reset() {
	c.i64, c.f64, c.str, c.nulls = c.i64[:0], c.f64[:0], c.str[:0], c.nulls[:0]
}

// compare orders rows i and j within the buffer; NULLs first.
func (c *colBuf) compare(i, j int) int {
	ni, nj := c.nulls[i], c.nulls[j]
	switch {
	case ni && nj:
		return 0
	case ni:
		return -1
	case nj:
		return 1
	}
	switch c.typ.Phys() {
	case types.Int64, types.Bool:
		return cmpOrdered(c.i64[i], c.i64[j])
	case types.Float64:
		return cmpOrdered(c.f64[i], c.f64[j])
	default:
		return strings.Compare(c.str[i], c.str[j])
	}
}

func cmpOrdered[T int64 | float64](a, b T) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// Writer builds a `.col` file.
type Writer struct {
	f        *os.File
	w        *bufio.Writer
	off      uint64
	opts     WriterOptions
	footer   Footer
	bufs     []colBuf
	buffered int
	scratch  []byte
}

// Create starts a new `.col` file at path.
func Create(path string, schema *types.Schema, opts WriterOptions) (*Writer, error) {
	if opts.RowGroupSize <= 0 {
		opts.RowGroupSize = DefaultRowGroupSize
	}
	if opts.SortBufferRows <= 0 {
		opts.SortBufferRows = 16 * opts.RowGroupSize
	}
	if opts.SortBufferRows < opts.RowGroupSize {
		opts.SortBufferRows = opts.RowGroupSize
	}
	w := &Writer{opts: opts}
	w.footer.Schema = types.Schema{Cols: append([]types.Column(nil), schema.Cols...)}
	for _, name := range opts.SortKey {
		i := schema.Index(name)
		if i < 0 {
			return nil, fmt.Errorf("sort key column %q not in schema", name)
		}
		w.footer.SortKey = append(w.footer.SortKey, i)
	}
	w.bufs = make([]colBuf, len(schema.Cols))
	for i, c := range schema.Cols {
		w.bufs[i].typ = c.Type
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w.f, w.w = f, bufio.NewWriterSize(f, 1<<20)
	if _, err := w.w.WriteString(headerMagic); err != nil {
		f.Close()
		return nil, err
	}
	w.off = uint64(len(headerMagic))
	return w, nil
}

// Append adds one row. Values must match the schema's types (NULLs allowed).
func (w *Writer) Append(row []types.Value) error {
	if len(row) != len(w.bufs) {
		return fmt.Errorf("row has %d values, schema has %d", len(row), len(w.bufs))
	}
	for i, v := range row {
		if !v.Null && v.Type != w.bufs[i].typ && !(v.Type == types.Int64 && w.bufs[i].typ == types.Float64) {
			return fmt.Errorf("column %s: got %v, want %v", w.footer.Schema.Cols[i].Name, v.Type, w.bufs[i].typ)
		}
	}
	for i, v := range row {
		w.bufs[i].append(v)
	}
	w.buffered++
	if w.buffered >= w.opts.SortBufferRows {
		return w.flush()
	}
	return nil
}

// AppendBatch adds the live rows of b, whose columns must match the schema.
func (w *Writer) AppendBatch(b *vector.Batch) error {
	if len(b.Vecs) != len(w.bufs) {
		return fmt.Errorf("batch has %d columns, schema has %d", len(b.Vecs), len(w.bufs))
	}
	n := b.Count()
	for c, v := range b.Vecs {
		buf := &w.bufs[c]
		if v.Type != buf.typ {
			return fmt.Errorf("column %s: got %v, want %v", w.footer.Schema.Cols[c].Name, v.Type, buf.typ)
		}
		for k := 0; k < n; k++ {
			r := b.Row(k)
			null := v.IsNull(r)
			buf.nulls = append(buf.nulls, null)
			switch buf.typ.Phys() {
			case types.Int64, types.Bool:
				buf.i64 = append(buf.i64, v.I64[r])
			case types.Float64:
				buf.f64 = append(buf.f64, v.F64[r])
			case types.String:
				if null {
					buf.str = append(buf.str, "")
				} else {
					buf.str = append(buf.str, string(v.StrBytes(r)))
				}
			}
		}
	}
	w.buffered += n
	if w.buffered >= w.opts.SortBufferRows {
		return w.flush()
	}
	return nil
}

// Rows returns the number of rows appended so far.
func (w *Writer) Rows() int {
	n := w.buffered
	for _, rg := range w.footer.RowGroups {
		n += rg.NumRows
	}
	return n
}

// flush sorts the buffered rows by SORTKEY and writes them as RowGroups.
func (w *Writer) flush() error {
	n := w.buffered
	if n == 0 {
		return nil
	}
	perm := make([]int, n)
	for i := range perm {
		perm[i] = i
	}
	if len(w.footer.SortKey) > 0 {
		sort.SliceStable(perm, func(a, b int) bool {
			for _, k := range w.footer.SortKey {
				if c := w.bufs[k].compare(perm[a], perm[b]); c != 0 {
					return c < 0
				}
			}
			return false
		})
	}
	for start := 0; start < n; start += w.opts.RowGroupSize {
		end := min(start+w.opts.RowGroupSize, n)
		if err := w.writeRowGroup(perm[start:end]); err != nil {
			return err
		}
	}
	for i := range w.bufs {
		w.bufs[i].reset()
	}
	w.buffered = 0
	return nil
}

func (w *Writer) writeRowGroup(rows []int) error {
	rg := RowGroupMeta{NumRows: len(rows), Chunks: make([]ChunkMeta, len(w.bufs))}
	for ci := range w.bufs {
		b, meta := encodeChunk(w.scratch[:0], &w.bufs[ci], rows)
		w.scratch = b
		meta.Offset, meta.Length = w.off, uint64(len(b))
		if _, err := w.w.Write(b); err != nil {
			return err
		}
		w.off += uint64(len(b))
		rg.Chunks[ci] = meta
	}
	w.footer.RowGroups = append(w.footer.RowGroups, rg)
	return nil
}

// encodeChunk serializes rows (in order) of one column and computes its zone map.
func encodeChunk(b []byte, c *colBuf, rows []int) ([]byte, ChunkMeta) {
	var meta ChunkMeta
	n := len(rows)
	for _, r := range rows {
		if c.nulls[r] {
			meta.NullCount++
		}
	}
	if meta.NullCount > 0 {
		bm := make([]byte, (n+7)/8)
		for i, r := range rows {
			if c.nulls[r] {
				bm[i>>3] |= 1 << (i & 7)
			}
		}
		b = append(b, bm...)
	}
	switch c.typ.Phys() {
	case types.Int64, types.Bool:
		var lo, hi int64 = math.MaxInt64, math.MinInt64
		for _, r := range rows {
			v := c.i64[r]
			if c.nulls[r] {
				v = 0
			} else {
				lo, hi = min(lo, v), max(hi, v)
			}
			b = binary.LittleEndian.AppendUint64(b, uint64(v))
		}
		if int(meta.NullCount) < n {
			meta.HasStats, meta.Min, meta.Max = true, types.Value{Type: c.typ, I: lo}, types.Value{Type: c.typ, I: hi}
		}
	case types.Float64:
		lo, hi := math.Inf(1), math.Inf(-1)
		for _, r := range rows {
			v := c.f64[r]
			if c.nulls[r] {
				v = 0
			} else {
				lo, hi = min(lo, v), max(hi, v)
			}
			b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
		}
		if int(meta.NullCount) < n {
			meta.HasStats, meta.Min, meta.Max = true, types.FloatValue(lo), types.FloatValue(hi)
		}
	case types.String:
		var off uint32
		b = binary.LittleEndian.AppendUint32(b, 0)
		var lo, hi string
		seen := false
		for _, r := range rows {
			if !c.nulls[r] {
				off += uint32(len(c.str[r]))
				s := c.str[r]
				if !seen {
					lo, hi, seen = s, s, true
				} else {
					lo, hi = min(lo, s), max(hi, s)
				}
			}
			b = binary.LittleEndian.AppendUint32(b, off)
		}
		for _, r := range rows {
			if !c.nulls[r] {
				b = append(b, c.str[r]...)
			}
		}
		if seen {
			meta.HasStats, meta.Min, meta.Max = true, types.Value{Type: c.typ, S: lo}, types.Value{Type: c.typ, S: hi}
		}
	}
	return b, meta
}

// Close flushes remaining rows, writes footer and trailer.
func (w *Writer) Close() error {
	err := w.flush()
	if err == nil {
		fb := encodeFooter(&w.footer)
		var t [trailerSize]byte
		binary.LittleEndian.PutUint32(t[0:], uint32(len(fb)))
		binary.LittleEndian.PutUint32(t[4:], trailerMagic)
		if _, err = w.w.Write(fb); err == nil {
			if _, err = w.w.Write(t[:]); err == nil {
				err = w.w.Flush()
			}
		}
	}
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	return err
}
