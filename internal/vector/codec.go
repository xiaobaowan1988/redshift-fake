package vector

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Frame encoding of a batch (little-endian), used verbatim for network
// Shuffle and spill files:
//
//	u32 rows | u16 cols | per column: u8 type | u8 hasNulls | [bitmap] | data
//
// data is rows×8 bytes for numeric/bool, or (rows+1)×u32 offsets + u32
// byte length + bytes for strings. The live rows are written densely.

// EncodeBatch appends the frame for b's live rows to dst.
func EncodeBatch(dst []byte, b *Batch) []byte {
	b = b.Compact()
	dst = binary.LittleEndian.AppendUint32(dst, uint32(b.N))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(b.Vecs)))
	for _, v := range b.Vecs {
		dst = binary.LittleEndian.AppendUint16(dst, uint16(v.Type))
		if v.Nulls != nil {
			dst = append(dst, 1)
			dst = append(dst, v.Nulls[:(v.Len+7)/8]...)
		} else {
			dst = append(dst, 0)
		}
		switch v.Type.Phys() {
		case types.Int64, types.Bool:
			for _, x := range v.I64[:v.Len] {
				dst = binary.LittleEndian.AppendUint64(dst, uint64(x))
			}
		case types.Float64:
			for _, x := range v.F64[:v.Len] {
				dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(x))
			}
		case types.String:
			base := v.Offsets[0]
			for _, o := range v.Offsets[:v.Len+1] {
				dst = binary.LittleEndian.AppendUint32(dst, o-base)
			}
			body := v.Bytes[base:v.Offsets[v.Len]]
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(body)))
			dst = append(dst, body...)
		}
	}
	return dst
}

var errFrame = errors.New("vector: corrupt frame")

// DecodeBatch decodes one frame produced by EncodeBatch.
func DecodeBatch(buf []byte) (*Batch, error) {
	d := decoder{b: buf}
	n := int(d.u32())
	nc := int(d.u16())
	if d.err != nil {
		return nil, d.err
	}
	b := &Batch{N: n, Vecs: make([]*Vector, nc)}
	for c := 0; c < nc; c++ {
		v := &Vector{Type: types.Type(d.u16()), Len: n}
		if d.u8() == 1 {
			v.Nulls = d.take((n + 7) / 8)
		}
		switch v.Type.Phys() {
		case types.Int64, types.Bool:
			raw := d.take(8 * n)
			if d.err == nil {
				v.I64 = make([]int64, n)
				for i := range v.I64 {
					v.I64[i] = int64(binary.LittleEndian.Uint64(raw[8*i:]))
				}
			}
		case types.Float64:
			raw := d.take(8 * n)
			if d.err == nil {
				v.F64 = make([]float64, n)
				for i := range v.F64 {
					v.F64[i] = math.Float64frombits(binary.LittleEndian.Uint64(raw[8*i:]))
				}
			}
		case types.String:
			raw := d.take(4 * (n + 1))
			if d.err == nil {
				v.Offsets = make([]uint32, n+1)
				for i := range v.Offsets {
					v.Offsets[i] = binary.LittleEndian.Uint32(raw[4*i:])
				}
			}
			v.Bytes = d.take(int(d.u32()))
			if d.err == nil && int(v.Offsets[n]) != len(v.Bytes) {
				return nil, errFrame
			}
		default:
			return nil, fmt.Errorf("vector: bad type %d in frame", v.Type)
		}
		b.Vecs[c] = v
	}
	if d.err != nil {
		return nil, d.err
	}
	return b, nil
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) take(n int) []byte {
	if d.err != nil || n < 0 || len(d.b) < n {
		d.err = errFrame
		return nil
	}
	out := d.b[:n:n]
	d.b = d.b[n:]
	return out
}
func (d *decoder) u8() byte {
	if b := d.take(1); b != nil {
		return b[0]
	}
	return 0
}
func (d *decoder) u16() uint16 {
	if b := d.take(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}
func (d *decoder) u32() uint32 {
	if b := d.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

// WriteFrame writes a length-prefixed frame (u32 length + payload).
func WriteFrame(w io.Writer, payload []byte) error {
	var h [4]byte
	binary.LittleEndian.PutUint32(h[:], uint32(len(payload)))
	if _, err := w.Write(h[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// ReadFrame reads a length-prefixed frame.
func ReadFrame(r io.Reader) ([]byte, error) {
	var h [4]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return nil, err
	}
	buf := make([]byte, binary.LittleEndian.Uint32(h[:]))
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// BatchWriter streams batches into a file or connection.
type BatchWriter struct {
	w   *bufio.Writer
	buf []byte
	N   int64 // bytes written
}

func NewBatchWriter(w io.Writer) *BatchWriter {
	return &BatchWriter{w: bufio.NewWriterSize(w, 256<<10)}
}

func (bw *BatchWriter) Write(b *Batch) error {
	bw.buf = EncodeBatch(bw.buf[:0], b)
	bw.N += int64(len(bw.buf) + 4)
	return WriteFrame(bw.w, bw.buf)
}

func (bw *BatchWriter) Flush() error { return bw.w.Flush() }

// BatchReader reads batches written by BatchWriter until io.EOF.
type BatchReader struct{ r *bufio.Reader }

func NewBatchReader(r io.Reader) *BatchReader {
	return &BatchReader{r: bufio.NewReaderSize(r, 256<<10)}
}

func (br *BatchReader) Read() (*Batch, error) {
	f, err := ReadFrame(br.r)
	if err != nil {
		return nil, err
	}
	return DecodeBatch(f)
}
