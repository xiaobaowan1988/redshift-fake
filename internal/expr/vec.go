package expr

import (
	"bytes"
	"math"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// EvalVec evaluates e over the live rows of b, returning a dense vector of
// b.Count() values (row k corresponds to b.Row(k)).
func EvalVec(e *Expr, b *vector.Batch) *vector.Vector {
	n := b.Count()
	switch e.Kind {
	case KCol:
		v := b.Vecs[e.Col]
		if b.Sel == nil {
			return v
		}
		return v.Gather(b.Sel)
	case KConst:
		return vector.Const(e.Val, n)
	case KBin:
		if e.Op == And || e.Op == Or {
			return logicVec(e.Op, EvalVec(e.Args[0], b), EvalVec(e.Args[1], b))
		}
		l, r := e.Args[0], e.Args[1]
		if r.Kind == KConst {
			return binVecConst(e.Op, e.T, EvalVec(l, b), r.Val, false)
		}
		if l.Kind == KConst && e.Op.IsCompare() {
			return binVecConst(e.Op.Flip(), e.T, EvalVec(r, b), l.Val, false)
		}
		if l.Kind == KConst {
			return binVecConst(e.Op, e.T, EvalVec(r, b), l.Val, true)
		}
		return binVec(e.Op, e.T, EvalVec(l, b), EvalVec(r, b))
	case KUnary:
		return unaryVec(e.Op, EvalVec(e.Args[0], b))
	case KCast:
		return castVec(EvalVec(e.Args[0], b), e.T)
	case KCase:
		return caseVec(e, b)
	}
	// KFunc, KIn, KLike: vectorized children, scalar kernel per row.
	args := make([]*vector.Vector, len(e.Args))
	for i, a := range e.Args {
		if a.Kind != KConst {
			args[i] = EvalVec(a, b)
		}
	}
	out := vector.NewBuilder(e.T, n)
	vals := make([]types.Value, len(e.Args))
	shell := *e
	for k := 0; k < n; k++ {
		for i, a := range e.Args {
			if args[i] == nil {
				vals[i] = a.Val
			} else {
				vals[i] = args[i].Value(k)
			}
		}
		switch e.Kind {
		case KFunc:
			out.Append(shell.callFunc(vals))
		default:
			out.Append(evalOnValues(&shell, vals))
		}
	}
	return out.Build()
}

// evalOnValues evaluates IN/LIKE with pre-evaluated argument values.
func evalOnValues(e *Expr, vals []types.Value) types.Value {
	row := vals
	args := make([]*Expr, len(e.Args))
	for i := range e.Args {
		args[i] = Col(i, e.Args[i].T, "")
	}
	c := *e
	c.Args = args
	return c.Eval(row)
}

func orNulls(n int, vs ...*vector.Vector) []byte {
	var out []byte
	for _, v := range vs {
		if v.Nulls == nil {
			continue
		}
		if out == nil {
			out = make([]byte, (n+7)/8)
		}
		for i := range out {
			out[i] |= v.Nulls[i]
		}
	}
	return out
}

func setNull(nb []byte, n, i int) []byte {
	if nb == nil {
		nb = make([]byte, (n+7)/8)
	}
	nb[i>>3] |= 1 << (i & 7)
	return nb
}

func b2i(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// decimalVec evaluates decimal arithmetic row by row.
func decimalVec(op Op, t types.Type, n int, l, r func(int) types.Value) *vector.Vector {
	out := vector.NewBuilder(t, n)
	for i := 0; i < n; i++ {
		out.Append(binScalar(op, t, l(i), r(i)))
	}
	return out.Build()
}

// errDivZero is Redshift's error for a division (or modulo) by zero.
var errDivZero = RuntimeError("division by zero")

func binVec(op Op, t types.Type, l, r *vector.Vector) *vector.Vector {
	n := l.Len
	if t.IsDecimal() && !op.IsCompare() {
		return decimalVec(op, t, n, l.Value, r.Value)
	}
	out := &vector.Vector{Type: t, Len: n, Nulls: orNulls(n, l, r)}
	if op.IsCompare() {
		out.Type = types.Bool
		out.I64 = make([]int64, n)
		for i := 0; i < n; i++ {
			out.I64[i] = b2i(op.Holds(vector.CompareAt(l, i, r, i)))
		}
		return out
	}
	if t == types.Float64 {
		out.F64 = make([]float64, n)
		a, b := l.F64, r.F64
		switch op {
		case Add:
			for i := range out.F64 {
				out.F64[i] = a[i] + b[i]
			}
		case Sub:
			for i := range out.F64 {
				out.F64[i] = a[i] - b[i]
			}
		case Mul:
			for i := range out.F64 {
				out.F64[i] = a[i] * b[i]
			}
		case Div, Mod:
			for i := range out.F64 {
				if b[i] == 0 {
					if !l.IsNull(i) && !r.IsNull(i) {
						panic(errDivZero)
					}
					out.Nulls = setNull(out.Nulls, n, i)
					continue
				}
				if op == Div {
					out.F64[i] = a[i] / b[i]
				} else {
					out.F64[i] = math.Mod(a[i], b[i])
				}
			}
		}
		return out
	}
	out.I64 = make([]int64, n)
	a, b := l.I64, r.I64
	switch op {
	case Add:
		for i := range out.I64 {
			out.I64[i] = a[i] + b[i]
		}
	case Sub:
		for i := range out.I64 {
			out.I64[i] = a[i] - b[i]
		}
	case Mul:
		for i := range out.I64 {
			out.I64[i] = a[i] * b[i]
		}
	case Div, Mod:
		for i := range out.I64 {
			if b[i] == 0 {
				if !l.IsNull(i) && !r.IsNull(i) {
					panic(errDivZero)
				}
				out.Nulls = setNull(out.Nulls, n, i)
				continue
			}
			if op == Div {
				out.I64[i] = a[i] / b[i]
			} else {
				out.I64[i] = a[i] % b[i]
			}
		}
	}
	return out
}

// binVecConst computes l op c (or c op l when constLeft, for arithmetic).
func binVecConst(op Op, t types.Type, l *vector.Vector, c types.Value, constLeft bool) *vector.Vector {
	n := l.Len
	if c.Null {
		return vector.Const(types.NullValue(t), n)
	}
	if t.IsDecimal() && !op.IsCompare() {
		cv := func(int) types.Value { return c }
		if constLeft {
			return decimalVec(op, t, n, cv, l.Value)
		}
		return decimalVec(op, t, n, l.Value, cv)
	}
	out := &vector.Vector{Type: t, Len: n}
	if l.Nulls != nil {
		out.Nulls = append([]byte(nil), l.Nulls[:(n+7)/8]...)
	}
	if op.IsCompare() {
		out.Type = types.Bool
		out.I64 = make([]int64, n)
		switch l.Type.Phys() {
		case types.Float64:
			x := c.AsFloat()
			for i, v := range l.F64[:n] {
				out.I64[i] = b2i(op.Holds(types.CmpFloat(v, x)))
			}
		case types.String:
			x := []byte(c.S)
			for i := 0; i < n; i++ {
				out.I64[i] = b2i(op.Holds(bytes.Compare(l.StrBytes(i), x)))
			}
		default:
			x := c.I
			for i, v := range l.I64[:n] {
				out.I64[i] = b2i(op.Holds(types.CmpInt(v, x)))
			}
		}
		return out
	}
	if t == types.Float64 {
		x := c.AsFloat()
		out.F64 = make([]float64, n)
		for i, v := range l.F64[:n] {
			a, b := v, x
			if constLeft {
				a, b = x, v
			}
			switch op {
			case Add:
				out.F64[i] = a + b
			case Sub:
				out.F64[i] = a - b
			case Mul:
				out.F64[i] = a * b
			case Div:
				if b == 0 {
					if !l.IsNull(i) {
						panic(errDivZero)
					}
					out.Nulls = setNull(out.Nulls, n, i)
				} else {
					out.F64[i] = a / b
				}
			case Mod:
				if b == 0 {
					if !l.IsNull(i) {
						panic(errDivZero)
					}
					out.Nulls = setNull(out.Nulls, n, i)
				} else {
					out.F64[i] = math.Mod(a, b)
				}
			}
		}
		return out
	}
	x := c.I
	out.I64 = make([]int64, n)
	for i, v := range l.I64[:n] {
		a, b := v, x
		if constLeft {
			a, b = x, v
		}
		switch op {
		case Add:
			out.I64[i] = a + b
		case Sub:
			out.I64[i] = a - b
		case Mul:
			out.I64[i] = a * b
		case Div:
			if b == 0 {
				if !l.IsNull(i) {
					panic(errDivZero)
				}
				out.Nulls = setNull(out.Nulls, n, i)
			} else {
				out.I64[i] = a / b
			}
		case Mod:
			if b == 0 {
				if !l.IsNull(i) {
					panic(errDivZero)
				}
				out.Nulls = setNull(out.Nulls, n, i)
			} else {
				out.I64[i] = a % b
			}
		}
	}
	return out
}

func logicVec(op Op, l, r *vector.Vector) *vector.Vector {
	n := l.Len
	out := &vector.Vector{Type: types.Bool, Len: n, I64: make([]int64, n)}
	for i := 0; i < n; i++ {
		ln, rn := l.IsNull(i), r.IsNull(i)
		lv, rv := !ln && l.I64[i] != 0, !rn && r.I64[i] != 0
		if op == And {
			lf, rf := !ln && !lv, !rn && !rv
			switch {
			case lf || rf:
			case ln || rn:
				out.Nulls = setNull(out.Nulls, n, i)
			default:
				out.I64[i] = 1
			}
		} else {
			switch {
			case lv || rv:
				out.I64[i] = 1
			case ln || rn:
				out.Nulls = setNull(out.Nulls, n, i)
			}
		}
	}
	return out
}

func unaryVec(op Op, v *vector.Vector) *vector.Vector {
	n := v.Len
	switch op {
	case IsNull, IsNotNull:
		out := &vector.Vector{Type: types.Bool, Len: n, I64: make([]int64, n)}
		for i := 0; i < n; i++ {
			out.I64[i] = b2i(v.IsNull(i) == (op == IsNull))
		}
		return out
	case Not:
		out := &vector.Vector{Type: types.Bool, Len: n, I64: make([]int64, n), Nulls: v.Nulls}
		for i := 0; i < n; i++ {
			out.I64[i] = b2i(v.I64[i] == 0)
		}
		return out
	default: // Neg
		if v.Type.IsDecimal() {
			b := vector.NewBuilder(v.Type, n)
			for i := 0; i < n; i++ {
				x := v.Value(i)
				if !x.Null {
					x = types.DecimalNeg(x)
				}
				b.Append(x)
			}
			return b.Build()
		}
		out := &vector.Vector{Type: v.Type, Len: n, Nulls: v.Nulls}
		if v.Type == types.Float64 {
			out.F64 = make([]float64, n)
			for i := range out.F64 {
				out.F64[i] = -v.F64[i]
			}
		} else {
			out.I64 = make([]int64, n)
			for i := range out.I64 {
				out.I64[i] = -v.I64[i]
			}
		}
		return out
	}
}

func castVec(v *vector.Vector, t types.Type) *vector.Vector {
	n := v.Len
	switch {
	case v.Type == t:
		return v
	case t == types.Float64 && (v.Type == types.Int64 || v.Type == types.Bool):
		out := &vector.Vector{Type: t, Len: n, Nulls: v.Nulls, F64: make([]float64, n)}
		for i := range out.F64 {
			out.F64[i] = float64(v.I64[i])
		}
		return out
	case t == types.Int64 && v.Type == types.Float64:
		out := &vector.Vector{Type: t, Len: n, Nulls: v.Nulls, I64: make([]int64, n)}
		for i := range out.I64 {
			out.I64[i] = int64(v.F64[i])
		}
		return out
	case (t == types.Int64 && v.Type == types.Bool) || (t == types.Bool && v.Type == types.Int64):
		out := &vector.Vector{Type: t, Len: n, Nulls: v.Nulls, I64: v.I64}
		if t == types.Bool {
			out.I64 = make([]int64, n)
			for i := range out.I64 {
				out.I64[i] = b2i(v.I64[i] != 0)
			}
		}
		return out
	}
	b := vector.NewBuilder(t, n)
	for i := 0; i < n; i++ {
		c, err := types.Cast(v.Value(i), t)
		if err != nil {
			panic(RuntimeError(err.Error()))
		}
		b.Append(c)
	}
	return b.Build()
}

func caseVec(e *Expr, b *vector.Batch) *vector.Vector {
	n := b.Count()
	nb := (len(e.Args) - 1) / 2
	chosen := make([]int, n) // branch index per row; nb = else
	for i := range chosen {
		chosen[i] = -1
	}
	// rows restricts b to some of its live rows (by position), so that a
	// branch or a later condition is evaluated only where it applies (a
	// division guarded by WHEN x <> 0 must not see x = 0)
	rows := func(pos []int) *vector.Batch {
		if len(pos) == n {
			return b
		}
		sel := make([]int32, len(pos))
		for j, p := range pos {
			sel[j] = int32(b.Row(p))
		}
		return &vector.Batch{Vecs: b.Vecs, N: b.N, Sel: sel}
	}
	open := make([]int, n)
	for i := range open {
		open[i] = i
	}
	for w := 0; w < nb && len(open) > 0; w++ {
		c := EvalVec(e.Args[2*w], rows(open))
		rest := open[:0:0]
		for j, i := range open {
			if !c.IsNull(j) && c.I64[j] != 0 {
				chosen[i] = w
			} else {
				rest = append(rest, i)
			}
		}
		open = rest
	}
	vals := make([]*vector.Vector, nb+1)
	at := make([]int, n) // row -> position in its branch's vector
	for w := 0; w <= nb; w++ {
		arg := e.Args[len(e.Args)-1]
		if w < nb {
			arg = e.Args[2*w+1]
		}
		var pos []int
		for i, c := range chosen {
			if c == w || (w == nb && c < 0) {
				at[i] = len(pos)
				pos = append(pos, i)
			}
		}
		if len(pos) > 0 {
			vals[w] = castVec(EvalVec(arg, rows(pos)), e.T)
		}
	}
	out := vector.NewBuilder(e.T, n)
	for i, c := range chosen {
		if c < 0 {
			c = nb
		}
		if vals[c].Type != e.T { // NULL literal branch
			out.AppendNull()
			continue
		}
		out.AppendFrom(vals[c], at[i])
	}
	return out.Build()
}

// ---- filtering ----

// Filter narrows b's selection to rows where pred is true, in place.
// Conjuncts of the form col <op> const on a column use tight kernels that
// never materialize intermediate vectors; anything else is evaluated as a
// boolean vector.
func Filter(pred *Expr, b *vector.Batch) {
	for _, c := range Conjuncts(pred) {
		if b.Count() == 0 {
			return
		}
		if col, op, val, ok := SimpleCompare(c); ok && val.Type == b.Vecs[col].Type {
			b.Sel = cmpSel(b.Vecs[col], op, val, b.Sel, b.N)
			continue
		}
		v := EvalVec(c, b)
		sel := make([]int32, 0, v.Len)
		for k := 0; k < v.Len; k++ {
			if !v.IsNull(k) && v.I64[k] != 0 {
				sel = append(sel, int32(b.Row(k)))
			}
		}
		b.Sel = sel
	}
}

// SimpleCompare matches `col op const` (or `const op col`) with a non-NULL
// constant, normalized so the column is on the left.
func SimpleCompare(e *Expr) (col int, op Op, val types.Value, ok bool) {
	if e.Kind != KBin || !e.Op.IsCompare() {
		return
	}
	l, r := e.Args[0], e.Args[1]
	switch {
	case l.Kind == KCol && r.Kind == KConst && !r.Val.Null:
		return l.Col, e.Op, r.Val, true
	case r.Kind == KCol && l.Kind == KConst && !l.Val.Null:
		return r.Col, e.Op.Flip(), l.Val, true
	}
	return
}

func bi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// cmpSel is the SelectionVector kernel: it writes every candidate index and
// advances the cursor by the comparison result, so there is no
// data-dependent branch in the loop.
func cmpSel(v *vector.Vector, op Op, x types.Value, sel []int32, n int) []int32 {
	var out []int32
	if sel == nil {
		out = make([]int32, n)
		sel = identity(n)
	} else {
		out = sel[:len(sel)] // in place: writes never overtake reads
	}
	k := 0
	switch v.Type.Phys() {
	case types.Int64, types.Bool:
		k = cmpKernel(v.I64, sel, op, x.I, out)
	case types.Float64:
		k = cmpKernel(v.F64, sel, op, x.F, out)
	case types.String:
		xb := []byte(x.S)
		if op == Eq || op == Ne {
			want := op == Eq
			for _, i := range sel {
				out[k] = i
				k += bi(bytes.Equal(v.StrBytes(int(i)), xb) == want)
			}
		} else {
			for _, i := range sel {
				out[k] = i
				k += bi(op.Holds(bytes.Compare(v.StrBytes(int(i)), xb)))
			}
		}
	}
	out = out[:k]
	if v.Nulls != nil {
		k = 0
		for _, i := range out {
			out[k] = i
			k += bi(!v.IsNull(int(i)))
		}
		out = out[:k]
	}
	return out
}

var identityBuf = func() []int32 {
	s := make([]int32, vector.BatchSize)
	for i := range s {
		s[i] = int32(i)
	}
	return s
}()

func identity(n int) []int32 {
	if n <= len(identityBuf) {
		return identityBuf[:n]
	}
	s := make([]int32, n)
	for i := range s {
		s[i] = int32(i)
	}
	return s
}

func cmpKernel[T int64 | float64](v []T, sel []int32, op Op, x T, out []int32) int {
	k := 0
	switch op {
	case Eq:
		for _, i := range sel {
			out[k] = i
			k += bi(v[i] == x)
		}
	case Ne:
		for _, i := range sel {
			out[k] = i
			k += bi(v[i] != x)
		}
	case Lt:
		for _, i := range sel {
			out[k] = i
			k += bi(v[i] < x)
		}
	case Le:
		for _, i := range sel {
			out[k] = i
			k += bi(v[i] <= x)
		}
	case Gt:
		for _, i := range sel {
			out[k] = i
			k += bi(v[i] > x)
		}
	case Ge:
		for _, i := range sel {
			out[k] = i
			k += bi(v[i] >= x)
		}
	}
	return k
}
