// Package colfile is step 1: the `.col` columnar file format with per
// RowGroup zone maps and a physical SORTKEY.
//
// File layout (all integers little-endian):
//
//	"RSFC"                                    4-byte header magic
//	RowGroup 0: chunk(col 0) chunk(col 1) ... each column stored contiguously
//	RowGroup 1: ...
//	Footer                                    schema, sort key, chunk offsets, zone maps
//	Trailer: FooterLength u32 | Magic u32     fixed 8 bytes
//
// Column chunk encoding for a RowGroup of n rows:
//
//	[NullBitmap: ceil(n/8) bytes]   only when NullCount > 0; bit set = NULL
//	int64 / float64: n × 8 bytes    NULL slots hold 0
//	string:          (n+1) × u32 Offsets, then the Bytes pool
//
// A reader opens the file by reading the trailer and footer (a few KB), then
// fetches only the byte ranges of the chunks a query needs.
package colfile

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

const (
	headerMagic   = "RSFC"
	trailerMagic  = 0x43465352 // "RSFC" read as little-endian u32
	trailerSize   = 8
	formatVersion = 1

	// DefaultRowGroupSize is the number of rows per RowGroup.
	DefaultRowGroupSize = 65536
)

// ChunkMeta locates one column chunk and carries its zone map.
type ChunkMeta struct {
	Offset    uint64
	Length    uint64
	NullCount uint32
	HasStats  bool // false when every value is NULL
	Min, Max  types.Value
}

// RowGroupMeta describes one RowGroup.
type RowGroupMeta struct {
	NumRows int
	Chunks  []ChunkMeta // one per schema column
}

// Footer is the file's metadata block.
type Footer struct {
	Schema    types.Schema
	SortKey   []int
	RowGroups []RowGroupMeta
}

// NumRows is the total row count.
func (f *Footer) NumRows() int {
	n := 0
	for _, rg := range f.RowGroups {
		n += rg.NumRows
	}
	return n
}

// MayMatch reports whether any row in the chunk could satisfy `col op v`.
// It is the zone-map check: false means the whole RowGroup can be skipped
// without reading it. NULLs never satisfy a comparison.
func (c *ChunkMeta) MayMatch(op types.CmpOp, v types.Value) bool {
	if !c.HasStats {
		return false // all NULL
	}
	lo, hi := types.Compare(c.Min, v), types.Compare(c.Max, v)
	switch op {
	case types.EQ:
		return lo <= 0 && hi >= 0
	case types.NE:
		return !(lo == 0 && hi == 0)
	case types.LT:
		return lo < 0
	case types.LE:
		return lo <= 0
	case types.GT:
		return hi > 0
	case types.GE:
		return hi >= 0
	}
	return true
}

// ---- footer encoding ----

type enc struct{ b []byte }

func (e *enc) u8(v uint8)   { e.b = append(e.b, v) }
func (e *enc) u16(v uint16) { e.b = binary.LittleEndian.AppendUint16(e.b, v) }
func (e *enc) u32(v uint32) { e.b = binary.LittleEndian.AppendUint32(e.b, v) }
func (e *enc) u64(v uint64) { e.b = binary.LittleEndian.AppendUint64(e.b, v) }
func (e *enc) str(s string) { e.u32(uint32(len(s))); e.b = append(e.b, s...) }
func (e *enc) value(t types.Type, v types.Value) {
	switch t {
	case types.Int64:
		e.u64(uint64(v.I))
	case types.Float64:
		e.u64(math.Float64bits(v.F))
	case types.String:
		e.str(v.S)
	}
}

func encodeFooter(f *Footer) []byte {
	e := &enc{}
	e.u16(formatVersion)
	e.u16(uint16(len(f.Schema.Cols)))
	for _, c := range f.Schema.Cols {
		e.str(c.Name)
		e.u8(uint8(c.Type))
	}
	e.u16(uint16(len(f.SortKey)))
	for _, k := range f.SortKey {
		e.u16(uint16(k))
	}
	e.u32(uint32(len(f.RowGroups)))
	for _, rg := range f.RowGroups {
		e.u32(uint32(rg.NumRows))
		for ci, ch := range rg.Chunks {
			e.u64(ch.Offset)
			e.u64(ch.Length)
			e.u32(ch.NullCount)
			if ch.HasStats {
				e.u8(1)
				t := f.Schema.Cols[ci].Type
				e.value(t, ch.Min)
				e.value(t, ch.Max)
			} else {
				e.u8(0)
			}
		}
	}
	return e.b
}

var errShort = errors.New("colfile: footer truncated")

type dec struct {
	b   []byte
	err error
}

func (d *dec) take(n int) []byte {
	if d.err != nil || len(d.b) < n {
		d.err = errShort
		return make([]byte, n)
	}
	out := d.b[:n]
	d.b = d.b[n:]
	return out
}
func (d *dec) u8() uint8   { return d.take(1)[0] }
func (d *dec) u16() uint16 { return binary.LittleEndian.Uint16(d.take(2)) }
func (d *dec) u32() uint32 { return binary.LittleEndian.Uint32(d.take(4)) }
func (d *dec) u64() uint64 { return binary.LittleEndian.Uint64(d.take(8)) }
func (d *dec) str() string { return string(d.take(int(d.u32()))) }
func (d *dec) value(t types.Type) types.Value {
	switch t {
	case types.Int64:
		return types.IntValue(int64(d.u64()))
	case types.Float64:
		return types.FloatValue(math.Float64frombits(d.u64()))
	default:
		return types.StringValue(d.str())
	}
}

func decodeFooter(b []byte) (*Footer, error) {
	d := &dec{b: b}
	if v := d.u16(); v != formatVersion && d.err == nil {
		return nil, fmt.Errorf("colfile: unsupported version %d", v)
	}
	f := &Footer{}
	ncols := int(d.u16())
	for i := 0; i < ncols && d.err == nil; i++ {
		name := d.str()
		t := types.Type(d.u8())
		if t < types.Int64 || t > types.String {
			return nil, fmt.Errorf("colfile: bad column type %d", t)
		}
		f.Schema.Cols = append(f.Schema.Cols, types.Column{Name: name, Type: t})
	}
	nsk := int(d.u16())
	for i := 0; i < nsk; i++ {
		f.SortKey = append(f.SortKey, int(d.u16()))
	}
	nrg := int(d.u32())
	for i := 0; i < nrg && d.err == nil; i++ {
		rg := RowGroupMeta{NumRows: int(d.u32()), Chunks: make([]ChunkMeta, ncols)}
		for ci := range rg.Chunks {
			ch := &rg.Chunks[ci]
			ch.Offset, ch.Length, ch.NullCount = d.u64(), d.u64(), d.u32()
			if d.u8() == 1 {
				t := f.Schema.Cols[ci].Type
				ch.HasStats = true
				ch.Min, ch.Max = d.value(t), d.value(t)
			}
		}
		f.RowGroups = append(f.RowGroups, rg)
	}
	if d.err != nil {
		return nil, d.err
	}
	return f, nil
}
