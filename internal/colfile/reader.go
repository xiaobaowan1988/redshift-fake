package colfile

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"sync/atomic"
	"unsafe"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// ColumnData is one decoded column chunk: a contiguous typed array for a
// whole RowGroup. Vector batches are windows into it, so batching never
// copies column data.
type ColumnData struct {
	Type    types.Type
	N       int
	Nulls   []byte // NULL bitmap (bit set = NULL); nil when the chunk has no NULLs
	I64     []int64
	F64     []float64
	Offsets []uint32 // strings: N+1 offsets into Bytes
	Bytes   []byte
}

// IsNull reports whether row i is NULL.
func (c *ColumnData) IsNull(i int) bool {
	return c.Nulls != nil && c.Nulls[i>>3]&(1<<(i&7)) != 0
}

// StrBytes returns row i's string bytes without copying.
func (c *ColumnData) StrBytes(i int) []byte { return c.Bytes[c.Offsets[i]:c.Offsets[i+1]] }

// Str returns row i's string, sharing memory with the chunk.
func (c *ColumnData) Str(i int) string {
	b := c.StrBytes(i)
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

// Value materializes row i as a Value (copying strings so the result can
// outlive the chunk).
func (c *ColumnData) Value(i int) types.Value {
	if c.IsNull(i) {
		return types.NullValue(c.Type)
	}
	switch c.Type {
	case types.Int64:
		return types.IntValue(c.I64[i])
	case types.Float64:
		return types.FloatValue(c.F64[i])
	default:
		return types.StringValue(string(c.StrBytes(i)))
	}
}

// Reader reads a `.col` file. It is safe for concurrent use.
type Reader struct {
	f         *os.File
	Footer    *Footer
	size      int64
	bytesRead atomic.Int64
}

// Open reads the trailer and footer of path.
func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	r := &Reader{f: f}
	if err := r.init(); err != nil {
		f.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return r, nil
}

func (r *Reader) init() error {
	st, err := r.f.Stat()
	if err != nil {
		return err
	}
	r.size = st.Size()
	if r.size < int64(len(headerMagic)+trailerSize) {
		return fmt.Errorf("colfile: file too small")
	}
	var t [trailerSize]byte
	if err := r.readAt(t[:], r.size-trailerSize); err != nil {
		return err
	}
	if binary.LittleEndian.Uint32(t[4:]) != trailerMagic {
		return fmt.Errorf("colfile: bad trailer magic")
	}
	flen := int64(binary.LittleEndian.Uint32(t[0:]))
	if flen > r.size-trailerSize-int64(len(headerMagic)) {
		return fmt.Errorf("colfile: bad footer length %d", flen)
	}
	fb := make([]byte, flen)
	if err := r.readAt(fb, r.size-trailerSize-flen); err != nil {
		return err
	}
	r.Footer, err = decodeFooter(fb)
	return err
}

func (r *Reader) readAt(b []byte, off int64) error {
	n, err := r.f.ReadAt(b, off)
	r.bytesRead.Add(int64(n))
	if err != nil {
		return err
	}
	return nil
}

// Close closes the file.
func (r *Reader) Close() error { return r.f.Close() }

// Schema returns the table schema.
func (r *Reader) Schema() *types.Schema { return &r.Footer.Schema }

// Size returns the file size in bytes.
func (r *Reader) Size() int64 { return r.size }

// BytesRead returns the total bytes fetched from disk so far, including
// the trailer and footer.
func (r *Reader) BytesRead() int64 { return r.bytesRead.Load() }

// ReadColumn fetches and decodes exactly one column chunk's byte range.
func (r *Reader) ReadColumn(rg, col int) (*ColumnData, error) {
	meta := r.Footer.RowGroups[rg]
	ch := meta.Chunks[col]
	buf := make([]byte, ch.Length)
	if err := r.readAt(buf, int64(ch.Offset)); err != nil {
		return nil, fmt.Errorf("read rowgroup %d column %d: %w", rg, col, err)
	}
	return decodeChunk(buf, r.Footer.Schema.Cols[col].Type, meta.NumRows, ch.NullCount)
}

func decodeChunk(buf []byte, t types.Type, n int, nullCount uint32) (*ColumnData, error) {
	c := &ColumnData{Type: t, N: n}
	if nullCount > 0 {
		bm := (n + 7) / 8
		if len(buf) < bm {
			return nil, fmt.Errorf("colfile: chunk truncated")
		}
		c.Nulls, buf = buf[:bm], buf[bm:]
	}
	switch t {
	case types.Int64, types.Float64:
		if len(buf) != 8*n {
			return nil, fmt.Errorf("colfile: chunk size %d, want %d", len(buf), 8*n)
		}
		if t == types.Int64 {
			c.I64 = make([]int64, n)
			for i := range c.I64 {
				c.I64[i] = int64(binary.LittleEndian.Uint64(buf[8*i:]))
			}
		} else {
			c.F64 = make([]float64, n)
			for i := range c.F64 {
				c.F64[i] = math.Float64frombits(binary.LittleEndian.Uint64(buf[8*i:]))
			}
		}
	case types.String:
		if len(buf) < 4*(n+1) {
			return nil, fmt.Errorf("colfile: chunk truncated")
		}
		c.Offsets = make([]uint32, n+1)
		for i := range c.Offsets {
			c.Offsets[i] = binary.LittleEndian.Uint32(buf[4*i:])
		}
		c.Bytes = buf[4*(n+1):]
		if int(c.Offsets[n]) != len(c.Bytes) {
			return nil, fmt.Errorf("colfile: string pool size mismatch")
		}
	}
	return c, nil
}

// CompareStr compares a string column value against s without allocating.
func CompareStr(c *ColumnData, i int, s []byte) int { return bytes.Compare(c.StrBytes(i), s) }
