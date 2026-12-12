// Package exec is step 2: vectorized, push-based execution over `.col`
// files with selection vectors and late materialization.
package exec

import (
	"bytes"

	"github.com/xiaobaowan1988/redshift-fake/internal/colfile"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// BatchSize is the number of rows an operator processes per call. 1,024 rows
// of an 8-byte column is 8 KB, which stays resident in L1/L2.
const BatchSize = 1024

// Batch (the VectorBatch) is a window of up to BatchSize rows over the
// RowGroup's decoded column chunks. It never copies column data.
//
// Sel is the SelectionVector: the positions (relative to Start) of rows that
// passed every filter. A nil Sel means all N rows are selected.
type Batch struct {
	Cols  []*colfile.ColumnData // indexed by schema column; nil if not loaded
	Start int
	N     int
	Sel   []uint16
}

// selection returns Sel, or the identity selection when every row is live.
func (b *Batch) selection() []uint16 {
	if b.Sel == nil {
		return identity[:b.N]
	}
	return b.Sel
}

var identity = func() (a [BatchSize]uint16) {
	for i := range a {
		a[i] = uint16(i)
	}
	return
}()

// b2i compiles to SETcc, keeping the filter loops free of data-dependent
// branches.
func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// filter narrows sel (nil = all n rows) to rows of col in [start, start+n)
// satisfying p, writing the result into out (which may alias sel). NULLs
// never match.
func filter(col *colfile.ColumnData, start, n int, p types.BoundPred, sel, out []uint16) []uint16 {
	if sel == nil {
		sel = identity[:n]
	}
	out = out[:len(sel)]
	switch col.Type {
	case types.Int64:
		out = cmpKernel(col.I64[start:start+n], sel, p.Op, p.Val.I, out)
	case types.Float64:
		out = cmpKernel(col.F64[start:start+n], sel, p.Op, p.Val.F, out)
	default:
		out = strKernel(col, start, sel, p.Op, []byte(p.Val.S), out)
	}
	if col.Nulls != nil {
		k := 0
		for _, i := range out {
			out[k] = i
			k += b2i(!col.IsNull(start + int(i)))
		}
		out = out[:k]
	}
	return out
}

// cmpKernel is the hot filter loop: the operator switch is hoisted out, and
// each loop writes the candidate index unconditionally and advances the
// output cursor by the comparison result.
func cmpKernel[T int64 | float64](v []T, sel []uint16, op types.CmpOp, x T, out []uint16) []uint16 {
	k := 0
	switch op {
	case types.EQ:
		for _, i := range sel {
			out[k] = i
			k += b2i(v[i] == x)
		}
	case types.NE:
		for _, i := range sel {
			out[k] = i
			k += b2i(v[i] != x)
		}
	case types.LT:
		for _, i := range sel {
			out[k] = i
			k += b2i(v[i] < x)
		}
	case types.LE:
		for _, i := range sel {
			out[k] = i
			k += b2i(v[i] <= x)
		}
	case types.GT:
		for _, i := range sel {
			out[k] = i
			k += b2i(v[i] > x)
		}
	case types.GE:
		for _, i := range sel {
			out[k] = i
			k += b2i(v[i] >= x)
		}
	}
	return out[:k]
}

func strKernel(col *colfile.ColumnData, start int, sel []uint16, op types.CmpOp, x []byte, out []uint16) []uint16 {
	k := 0
	if op == types.EQ || op == types.NE {
		want := op == types.EQ
		for _, i := range sel {
			out[k] = i
			k += b2i(bytes.Equal(col.StrBytes(start+int(i)), x) == want)
		}
		return out[:k]
	}
	for _, i := range sel {
		out[k] = i
		k += b2i(op.Holds(bytes.Compare(col.StrBytes(start+int(i)), x)))
	}
	return out[:k]
}
