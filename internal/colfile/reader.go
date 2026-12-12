package colfile

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"sync/atomic"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// Source is anything the reader can fetch byte ranges from: a local file,
// an object-store object, or a cached object.
type Source interface {
	io.ReaderAt
	Size() int64
	Close() error
}

type fileSource struct {
	*os.File
	size int64
}

func (f fileSource) Size() int64 { return f.size }

// Reader reads a `.col` file. It is safe for concurrent use.
type Reader struct {
	src       Source
	Footer    *Footer
	bytesRead atomic.Int64
}

// Open opens a local `.col` file.
func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	r, err := NewReader(fileSource{f, st.Size()})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return r, nil
}

// NewReader reads the trailer and footer from src. On error src is closed.
func NewReader(src Source) (*Reader, error) {
	r := &Reader{src: src}
	if err := r.init(); err != nil {
		src.Close()
		return nil, err
	}
	return r, nil
}

func (r *Reader) init() error {
	size := r.src.Size()
	if size < int64(len(headerMagic)+trailerSize) {
		return fmt.Errorf("colfile: file too small")
	}
	var t [trailerSize]byte
	if err := r.readAt(t[:], size-trailerSize); err != nil {
		return err
	}
	if binary.LittleEndian.Uint32(t[4:]) != trailerMagic {
		return fmt.Errorf("colfile: bad trailer magic")
	}
	flen := int64(binary.LittleEndian.Uint32(t[0:]))
	if flen > size-trailerSize-int64(len(headerMagic)) {
		return fmt.Errorf("colfile: bad footer length %d", flen)
	}
	fb := make([]byte, flen)
	if err := r.readAt(fb, size-trailerSize-flen); err != nil {
		return err
	}
	var err error
	r.Footer, err = decodeFooter(fb)
	return err
}

func (r *Reader) readAt(b []byte, off int64) error {
	n, err := r.src.ReadAt(b, off)
	r.bytesRead.Add(int64(n))
	if err != nil && !(err == io.EOF && n == len(b)) {
		return err
	}
	return nil
}

// Close closes the underlying source.
func (r *Reader) Close() error { return r.src.Close() }

// Schema returns the file schema.
func (r *Reader) Schema() *types.Schema { return &r.Footer.Schema }

// Size returns the file size.
func (r *Reader) Size() int64 { return r.src.Size() }

// BytesRead returns bytes fetched so far (trailer and footer included).
func (r *Reader) BytesRead() int64 { return r.bytesRead.Load() }

// NumRowGroups returns the number of RowGroups.
func (r *Reader) NumRowGroups() int { return len(r.Footer.RowGroups) }

// RowGroupRows returns the row count of a RowGroup.
func (r *Reader) RowGroupRows(rg int) int { return r.Footer.RowGroups[rg].NumRows }

// ColumnStats returns a chunk's zone map.
func (r *Reader) ColumnStats(rg, col int) (lo, hi types.Value, nulls int64, ok bool) {
	ch := r.Footer.RowGroups[rg].Chunks[col]
	return ch.Min, ch.Max, int64(ch.NullCount), ch.HasStats
}

// ReadColumn fetches and decodes exactly one column chunk's byte range.
func (r *Reader) ReadColumn(rg, col int) (*vector.Vector, error) {
	meta := r.Footer.RowGroups[rg]
	ch := meta.Chunks[col]
	buf := make([]byte, ch.Length)
	if err := r.readAt(buf, int64(ch.Offset)); err != nil {
		return nil, fmt.Errorf("read rowgroup %d column %d: %w", rg, col, err)
	}
	return decodeChunk(buf, r.Footer.Schema.Cols[col].Type, meta.NumRows, ch.NullCount)
}

func decodeChunk(buf []byte, t types.Type, n int, nullCount uint32) (*vector.Vector, error) {
	c := &vector.Vector{Type: t, Len: n}
	if nullCount > 0 {
		bm := (n + 7) / 8
		if len(buf) < bm {
			return nil, fmt.Errorf("colfile: chunk truncated")
		}
		c.Nulls, buf = buf[:bm], buf[bm:]
	}
	switch t.Phys() {
	case types.Int64, types.Bool, types.Float64:
		if len(buf) != 8*n {
			return nil, fmt.Errorf("colfile: chunk size %d, want %d", len(buf), 8*n)
		}
		if t == types.Float64 {
			c.F64 = make([]float64, n)
			for i := range c.F64 {
				c.F64[i] = math.Float64frombits(binary.LittleEndian.Uint64(buf[8*i:]))
			}
		} else {
			c.I64 = make([]int64, n)
			for i := range c.I64 {
				c.I64[i] = int64(binary.LittleEndian.Uint64(buf[8*i:]))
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
