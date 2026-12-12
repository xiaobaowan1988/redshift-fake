// Package vector defines the in-memory columnar representation (Vector),
// the VectorBatch with its SelectionVector, builders, hashing kernels and
// the binary frame codec used for network Shuffle and disk spilling.
package vector

import (
	"bytes"
	"math"
	"unsafe"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// BatchSize is the nominal number of rows per batch. 1,024 rows of an
// 8-byte column (8 KB) stay resident in L1/L2.
const BatchSize = 1024

// Vector is one column of Len values. Int64 and Bool use I64; Float64 uses
// F64; String uses Offsets (Len+1 absolute offsets into Bytes).
type Vector struct {
	Type    types.Type
	Len     int
	Nulls   []byte // bitmap, bit set = NULL; nil when no value is NULL
	I64     []int64
	F64     []float64
	Offsets []uint32
	Bytes   []byte
}

// IsNull reports whether row i is NULL.
func (v *Vector) IsNull(i int) bool {
	return v.Nulls != nil && v.Nulls[i>>3]&(1<<(i&7)) != 0
}

// HasNulls reports whether any row may be NULL.
func (v *Vector) HasNulls() bool { return v.Nulls != nil }

// StrBytes returns row i's string bytes without copying.
func (v *Vector) StrBytes(i int) []byte { return v.Bytes[v.Offsets[i]:v.Offsets[i+1]] }

// Str returns row i's string sharing memory with the vector.
func (v *Vector) Str(i int) string {
	b := v.StrBytes(i)
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

// Value materializes row i (strings are copied).
func (v *Vector) Value(i int) types.Value {
	if v.IsNull(i) {
		return types.NullValue(v.Type)
	}
	switch v.Type.Phys() {
	case types.Int64, types.Bool:
		return types.Value{Type: v.Type, I: v.I64[i]}
	case types.Float64:
		return types.FloatValue(v.F64[i])
	default:
		return types.Value{Type: v.Type, S: string(v.StrBytes(i))}
	}
}

// Window returns rows [start, start+n) without copying. start must be a
// multiple of 8 when the vector has NULLs.
func (v *Vector) Window(start, n int) *Vector {
	w := &Vector{Type: v.Type, Len: n}
	if v.Nulls != nil {
		if start%8 != 0 {
			return v.gatherRange(start, n)
		}
		w.Nulls = v.Nulls[start/8 : (start+n+7)/8]
	}
	switch v.Type.Phys() {
	case types.Int64, types.Bool:
		w.I64 = v.I64[start : start+n]
	case types.Float64:
		w.F64 = v.F64[start : start+n]
	case types.String:
		w.Offsets = v.Offsets[start : start+n+1]
		w.Bytes = v.Bytes
	}
	return w
}

func (v *Vector) gatherRange(start, n int) *Vector {
	idx := make([]int32, n)
	for i := range idx {
		idx[i] = int32(start + i)
	}
	return v.Gather(idx)
}

// Gather copies the rows at idx into a new dense vector.
func (v *Vector) Gather(idx []int32) *Vector {
	n := len(idx)
	out := &Vector{Type: v.Type, Len: n}
	if v.Nulls != nil {
		var nb []byte
		for k, i := range idx {
			if v.IsNull(int(i)) {
				if nb == nil {
					nb = make([]byte, (n+7)/8)
				}
				nb[k>>3] |= 1 << (k & 7)
			}
		}
		out.Nulls = nb
	}
	switch v.Type.Phys() {
	case types.Int64, types.Bool:
		out.I64 = make([]int64, n)
		src := v.I64
		for k, i := range idx {
			out.I64[k] = src[i]
		}
	case types.Float64:
		out.F64 = make([]float64, n)
		src := v.F64
		for k, i := range idx {
			out.F64[k] = src[i]
		}
	case types.String:
		out.Offsets = make([]uint32, n+1)
		total := 0
		for _, i := range idx {
			total += int(v.Offsets[i+1] - v.Offsets[i])
		}
		out.Bytes = make([]byte, 0, total)
		for k, i := range idx {
			out.Bytes = append(out.Bytes, v.StrBytes(int(i))...)
			out.Offsets[k+1] = uint32(len(out.Bytes))
		}
	}
	return out
}

// Const builds a vector of n copies of val.
func Const(val types.Value, n int) *Vector {
	b := NewBuilder(val.Type, n)
	for i := 0; i < n; i++ {
		b.Append(val)
	}
	return b.Build()
}

// FromValues builds a vector from values of type t.
func FromValues(t types.Type, vals []types.Value) *Vector {
	b := NewBuilder(t, len(vals))
	for _, v := range vals {
		b.Append(v)
	}
	return b.Build()
}

// SizeBytes estimates the vector's memory footprint.
func (v *Vector) SizeBytes() int64 {
	return int64(len(v.Nulls) + 8*len(v.I64) + 8*len(v.F64) + 4*len(v.Offsets) + len(v.Bytes) + 64)
}

// Hash folds this column's per-row hashes into h (len(h) == v.Len).
func (v *Vector) Hash(h []uint64, first bool) {
	for i := 0; i < v.Len; i++ {
		var k uint64
		switch {
		case v.IsNull(i):
			k = types.HashNull
		case v.Type == types.Float64:
			k = types.HashFloat(v.F64[i])
		case v.Type.Phys() == types.String:
			k = types.HashBytes(v.StrBytes(i))
		default:
			k = types.HashInt(v.I64[i])
		}
		if first {
			h[i] = k
		} else {
			h[i] = types.CombineHash(h[i], k)
		}
	}
}

// HashRows computes the multi-column hash of every row of cols.
func HashRows(cols []*Vector, n int) []uint64 {
	h := make([]uint64, n)
	if len(cols) == 0 {
		return h
	}
	for c, v := range cols {
		v.Hash(h, c == 0)
	}
	return h
}

// AppendKey appends row i's key encoding (matches types.AppendKey).
func (v *Vector) AppendKey(b []byte, i int) []byte {
	if v.IsNull(i) {
		return append(b, 0)
	}
	b = append(b, 1)
	switch v.Type.Phys() {
	case types.Float64:
		f := v.F64[i]
		if f == 0 {
			f = 0
		}
		u := math.Float64bits(f)
		return append(b, byte(u), byte(u>>8), byte(u>>16), byte(u>>24), byte(u>>32), byte(u>>40), byte(u>>48), byte(u>>56))
	case types.String:
		s := v.StrBytes(i)
		l := uint32(len(s))
		b = append(b, byte(l), byte(l>>8), byte(l>>16), byte(l>>24))
		return append(b, s...)
	default:
		u := uint64(v.I64[i])
		return append(b, byte(u), byte(u>>8), byte(u>>16), byte(u>>24), byte(u>>32), byte(u>>40), byte(u>>48), byte(u>>56))
	}
}

// EqualAt reports whether v[i] equals w[j] (NULLs are never equal).
func EqualAt(v *Vector, i int, w *Vector, j int) bool {
	if v.IsNull(i) || w.IsNull(j) {
		return false
	}
	switch v.Type.Phys() {
	case types.Float64:
		return v.F64[i] == w.F64[j]
	case types.String:
		return bytes.Equal(v.StrBytes(i), w.StrBytes(j))
	default:
		return v.I64[i] == w.I64[j]
	}
}

// CompareAt orders v[i] against w[j]; NULLs first.
func CompareAt(v *Vector, i int, w *Vector, j int) int {
	ni, nj := v.IsNull(i), w.IsNull(j)
	switch {
	case ni && nj:
		return 0
	case ni:
		return -1
	case nj:
		return 1
	}
	switch v.Type.Phys() {
	case types.Float64:
		return types.CmpFloat(v.F64[i], w.F64[j])
	case types.String:
		return bytes.Compare(v.StrBytes(i), w.StrBytes(j))
	default:
		return types.CmpInt(v.I64[i], w.I64[j])
	}
}

// ---- Builder ----

// Builder accumulates values into a vector.
type Builder struct {
	v     Vector
	nulls []bool
	any   bool
}

// NewBuilder returns a builder for type t with capacity hint n.
func NewBuilder(t types.Type, n int) *Builder {
	b := &Builder{v: Vector{Type: t}}
	switch t.Phys() {
	case types.Int64, types.Bool:
		b.v.I64 = make([]int64, 0, n)
	case types.Float64:
		b.v.F64 = make([]float64, 0, n)
	case types.String:
		b.v.Offsets = make([]uint32, 1, n+1)
	}
	b.nulls = make([]bool, 0, n)
	return b
}

// Len returns the number of appended values.
func (b *Builder) Len() int { return b.v.Len }

// Append adds a value (must be of the builder's type or NULL).
func (b *Builder) Append(val types.Value) {
	b.nulls = append(b.nulls, val.Null)
	b.any = b.any || val.Null
	if !val.Null && val.Type != b.v.Type && (val.Type.IsDecimal() || b.v.Type.IsDecimal()) {
		// a decimal of another precision or scale, or a number into a
		// decimal column (or the reverse): convert the value
		cv, err := types.Cast(val, b.v.Type)
		if err != nil {
			panic(types.RuntimeError(err.Error()))
		}
		val = cv
	}
	switch b.v.Type.Phys() {
	case types.Int64, types.Bool:
		b.v.I64 = append(b.v.I64, val.I)
	case types.Float64:
		f := val.F
		if val.Type == types.Int64 {
			f = float64(val.I)
		}
		b.v.F64 = append(b.v.F64, f)
	case types.String:
		if !val.Null {
			b.v.Bytes = append(b.v.Bytes, val.S...)
		}
		b.v.Offsets = append(b.v.Offsets, uint32(len(b.v.Bytes)))
	}
	b.v.Len++
}

// AppendFrom copies v[i].
func (b *Builder) AppendFrom(v *Vector, i int) {
	null := v.IsNull(i)
	b.nulls = append(b.nulls, null)
	b.any = b.any || null
	switch b.v.Type.Phys() {
	case types.Int64, types.Bool:
		b.v.I64 = append(b.v.I64, v.I64[i])
	case types.Float64:
		b.v.F64 = append(b.v.F64, v.F64[i])
	case types.String:
		b.v.Bytes = append(b.v.Bytes, v.StrBytes(i)...)
		b.v.Offsets = append(b.v.Offsets, uint32(len(b.v.Bytes)))
	}
	b.v.Len++
}

// AppendInt adds a non-NULL integer.
func (b *Builder) AppendInt(i int64) {
	b.nulls = append(b.nulls, false)
	b.v.I64 = append(b.v.I64, i)
	b.v.Len++
}

// AppendFloat adds a non-NULL float.
func (b *Builder) AppendFloat(f float64) {
	b.nulls = append(b.nulls, false)
	b.v.F64 = append(b.v.F64, f)
	b.v.Len++
}

// AppendNull adds a NULL.
func (b *Builder) AppendNull() { b.Append(types.NullValue(b.v.Type)) }

// Build returns the vector; the builder must not be used afterwards.
func (b *Builder) Build() *Vector {
	v := b.v
	if b.any {
		v.Nulls = make([]byte, (v.Len+7)/8)
		for i, n := range b.nulls {
			if n {
				v.Nulls[i>>3] |= 1 << (i & 7)
			}
		}
	}
	return &v
}

// Concat concatenates vectors of the same type.
func Concat(t types.Type, vs []*Vector) *Vector {
	n := 0
	for _, v := range vs {
		n += v.Len
	}
	b := NewBuilder(t, n)
	for _, v := range vs {
		for i := 0; i < v.Len; i++ {
			b.AppendFrom(v, i)
		}
	}
	return b.Build()
}

// ---- Batch ----

// Batch is a VectorBatch: columns of N rows plus a SelectionVector. Sel
// lists the live row positions; nil means every row is live.
type Batch struct {
	Vecs []*Vector
	N    int
	Sel  []int32
}

// Count returns the number of live rows.
func (b *Batch) Count() int {
	if b.Sel == nil {
		return b.N
	}
	return len(b.Sel)
}

// Row returns the physical position of live row k.
func (b *Batch) Row(k int) int {
	if b.Sel == nil {
		return k
	}
	return int(b.Sel[k])
}

// Compact returns a batch with Sel applied (dense, Sel == nil).
func (b *Batch) Compact() *Batch {
	if b.Sel == nil {
		return b
	}
	out := &Batch{N: len(b.Sel), Vecs: make([]*Vector, len(b.Vecs))}
	for i, v := range b.Vecs {
		if v != nil {
			out.Vecs[i] = v.Gather(b.Sel)
		}
	}
	return out
}

// Rows materializes the live rows.
func (b *Batch) Rows() [][]types.Value {
	n := b.Count()
	rows := make([][]types.Value, n)
	for k := 0; k < n; k++ {
		r := b.Row(k)
		row := make([]types.Value, len(b.Vecs))
		for c, v := range b.Vecs {
			row[c] = v.Value(r)
		}
		rows[k] = row
	}
	return rows
}

// SizeBytes estimates the batch's memory footprint.
func (b *Batch) SizeBytes() int64 {
	var s int64
	for _, v := range b.Vecs {
		if v != nil {
			s += v.SizeBytes()
		}
	}
	return s + int64(4*len(b.Sel))
}

// FromRows builds a dense batch from rows.
func FromRows(schema []types.Type, rows [][]types.Value) *Batch {
	b := &Batch{N: len(rows), Vecs: make([]*Vector, len(schema))}
	for c, t := range schema {
		bl := NewBuilder(t, len(rows))
		for _, r := range rows {
			bl.Append(r[c])
		}
		b.Vecs[c] = bl.Build()
	}
	return b
}

// Empty returns an empty batch with the given column types.
func Empty(schema []types.Type) *Batch { return FromRows(schema, nil) }

// Split cuts a dense batch into batches of at most size rows.
func Split(b *Batch, size int) []*Batch {
	b = b.Compact()
	if b.N <= size {
		return []*Batch{b}
	}
	var out []*Batch
	for start := 0; start < b.N; start += size {
		n := min(size, b.N-start)
		idx := make([]int32, n)
		for i := range idx {
			idx[i] = int32(start + i)
		}
		out = append(out, (&Batch{Vecs: b.Vecs, N: b.N, Sel: idx}).Compact())
	}
	return out
}

// GatherOrNull is Gather where a negative index produces NULL (used to pad
// the unmatched side of outer joins).
func (v *Vector) GatherOrNull(idx []int32) *Vector {
	safe := make([]int32, len(idx))
	any := false
	for k, i := range idx {
		if i < 0 {
			any = true
			continue
		}
		safe[k] = i
	}
	if v.Len == 0 {
		return NullVector(v.Type, len(idx))
	}
	out := v.Gather(safe)
	if any {
		if out.Nulls == nil {
			out.Nulls = make([]byte, (len(idx)+7)/8)
		}
		for k, i := range idx {
			if i < 0 {
				out.Nulls[k>>3] |= 1 << (k & 7)
			}
		}
	}
	return out
}

// NullVector returns n NULLs of type t.
func NullVector(t types.Type, n int) *Vector {
	return Const(types.NullValue(t), n)
}
