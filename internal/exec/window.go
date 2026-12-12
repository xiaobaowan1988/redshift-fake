package exec

import (
	"math/big"
	"sort"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// windowBreaker evaluates window functions: it materializes its input (one
// worker holds whole partitions), sorts by PARTITION BY then ORDER BY keys,
// and computes every function partition by partition.
type windowBreaker struct {
	env *Env
	n   *plan.Node
	materialized

	mu    sync.Mutex
	parts []*vector.Batch
	size  int64
}

func newWindowBreaker(env *Env, n *plan.Node) *windowBreaker { return &windowBreaker{env: env, n: n} }

type windowLocal struct {
	w    *windowBreaker
	rows []*vector.Batch
	size int64
}

func (w *windowBreaker) local() Op { return &windowLocal{w: w} }

func (l *windowLocal) Push(b *vector.Batch) error {
	c := b.Compact()
	l.rows = append(l.rows, c)
	l.size += c.SizeBytes()
	return nil
}

func (l *windowLocal) Close() error {
	l.w.mu.Lock()
	l.w.parts = append(l.w.parts, l.rows...)
	l.w.size += l.size
	l.w.mu.Unlock()
	return nil
}

func (w *windowBreaker) finish(env *Env) error {
	notePeak(env, w.size)
	in := concatBatches(w.n.Inputs[0].Types(), w.parts)
	w.parts = nil
	n := in.N
	if n == 0 {
		return nil
	}
	pk := make([]*vector.Vector, len(w.n.WinPartition))
	for i, e := range w.n.WinPartition {
		pk[i] = expr.EvalVec(e, in)
	}
	ok := make([]*vector.Vector, len(w.n.Keys))
	for i, k := range w.n.Keys {
		ok[i] = expr.EvalVec(k.Expr, in)
	}
	perm := make([]int32, n)
	for i := range perm {
		perm[i] = int32(i)
	}
	samePart := func(a, b int) bool {
		for _, v := range pk {
			if vector.CompareAt(v, a, v, b) != 0 {
				return false
			}
		}
		return true
	}
	sort.SliceStable(perm, func(x, y int) bool {
		a, b := int(perm[x]), int(perm[y])
		for _, v := range pk {
			if r := vector.CompareAt(v, a, v, b); r != 0 {
				return r < 0
			}
		}
		return compareRows(ok, w.n.Keys, a, ok, b) < 0
	})
	args := make([][]*vector.Vector, len(w.n.WinFuncs))
	outs := make([]*vector.Builder, len(w.n.WinFuncs))
	for fi, f := range w.n.WinFuncs {
		for _, a := range f.Args {
			args[fi] = append(args[fi], expr.EvalVec(a, in))
		}
		outs[fi] = vector.NewBuilder(f.T, n)
	}
	for start := 0; start < n; {
		end := start + 1
		for end < n && samePart(int(perm[start]), int(perm[end])) {
			end++
		}
		rows := perm[start:end]
		// peer groups: rows equal on the ORDER BY keys
		peerEnd := make([]int, len(rows))
		for i := len(rows) - 1; i >= 0; i-- {
			if i+1 < len(rows) && compareRows(ok, w.n.Keys, int(rows[i]), ok, int(rows[i+1])) == 0 {
				peerEnd[i] = peerEnd[i+1]
			} else {
				peerEnd[i] = i
			}
		}
		peerStart := make([]int, len(rows))
		for i := range rows {
			if i > 0 && peerEnd[i-1] == peerEnd[i] {
				peerStart[i] = peerStart[i-1]
			} else {
				peerStart[i] = i
			}
		}
		for fi, f := range w.n.WinFuncs {
			var rk *vector.Vector
			desc := false
			if len(ok) == 1 {
				rk, desc = ok[0], w.n.Keys[0].Desc
			}
			computeWindow(f, rows, peerStart, peerEnd, rk, desc, args[fi], outs[fi])
		}
		start = end
	}
	out := &vector.Batch{N: n}
	for _, v := range in.Vecs {
		out.Vecs = append(out.Vecs, v.Gather(perm))
	}
	for _, o := range outs {
		out.Vecs = append(out.Vecs, o.Build())
	}
	for _, part := range vector.Split(out, vector.BatchSize) {
		w.add(part)
	}
	return nil
}

// computeWindow appends f's value for every row of one sorted partition.
//
// rk is the single ORDER BY key (nil when there is not exactly one); RANGE
// frames with offsets search it: with k' = key (ASC) or -key (DESC), which
// ascends over the partition's non-NULL rows, "N PRECEDING" starts at the
// first row with k' >= k'(i)-N and ends at the last with k' <= k'(i)-N
// (FOLLOWING likewise with +N). Rows whose key is NULL frame their peers.
func computeWindow(f plan.WinCall, rows []int32, peerStart, peerEnd []int, rk *vector.Vector, desc bool, args []*vector.Vector, out *vector.Builder) {
	n := len(rows)
	val := func(a *vector.Vector, i int) types.Value { return a.Value(int(rows[i])) }
	switch f.Func {
	case "row_number":
		for i := 0; i < n; i++ {
			out.AppendInt(int64(i + 1))
		}
		return
	case "rank", "dense_rank", "percent_rank":
		rank, dense := 1, 1
		for i := 0; i < n; i++ {
			if i > 0 && peerEnd[i-1] != peerEnd[i] {
				rank, dense = i+1, dense+1
			}
			switch f.Func {
			case "rank":
				out.AppendInt(int64(rank))
			case "dense_rank":
				out.AppendInt(int64(dense))
			default:
				if n == 1 {
					out.AppendFloat(0)
				} else {
					out.AppendFloat(float64(rank-1) / float64(n-1))
				}
			}
		}
		return
	case "cume_dist":
		for i := 0; i < n; i++ {
			out.AppendFloat(float64(peerEnd[i]+1) / float64(n))
		}
		return
	case "ntile":
		k := int(f.Args[0].Val.I)
		size, rem := n/k, n%k
		for j := 0; j < n; j++ {
			var b int
			switch {
			case size == 0:
				b = j + 1
			case j < rem*(size+1):
				b = j/(size+1) + 1
			default:
				b = rem + (j-rem*(size+1))/size + 1
			}
			out.AppendInt(int64(b))
		}
		return
	case "lag", "lead":
		off := 1
		if len(args) > 1 {
			off = int(f.Args[1].Val.I)
		}
		if f.Func == "lag" {
			off = -off
		}
		if f.IgnoreNulls {
			step := 1
			if off < 0 {
				step = -1
			}
			for i := 0; i < n; i++ {
				j, left := i, off*step
				if left == 0 {
					out.Append(castTo(val(args[0], i), f.T))
					continue
				}
				for left > 0 {
					j += step
					if j < 0 || j >= n {
						break
					}
					if !args[0].IsNull(int(rows[j])) {
						left--
					}
				}
				switch {
				case left == 0:
					out.Append(castTo(val(args[0], j), f.T))
				case len(args) > 2:
					out.Append(castTo(val(args[2], i), f.T))
				default:
					out.AppendNull()
				}
			}
			return
		}
		for i := 0; i < n; i++ {
			j := i + off
			switch {
			case j >= 0 && j < n:
				out.Append(castTo(val(args[0], j), f.T))
			case len(args) > 2:
				out.Append(castTo(val(args[2], i), f.T))
			default:
				out.AppendNull()
			}
		}
		return
	}
	// Frame-based functions.
	isOff := func(k string) bool { return k == sql.Preceding || k == sql.Following }
	rangeOff := !f.Rows && (isOff(f.Start) || isOff(f.End)) && rk != nil
	var kf []float64
	var lo, hi int // non-NULL key rows are [lo, hi)
	if rangeOff {
		kf = make([]float64, n)
		lo, hi = n, 0
		for j := 0; j < n; j++ {
			r := int(rows[j])
			if rk.IsNull(r) {
				continue
			}
			lo, hi = min(lo, j), j+1
			if rk.Type == types.Float64 {
				kf[j] = rk.F64[r]
			} else if rk.Type.IsDecimal() {
				kf[j] = rk.Value(r).AsFloat()
			} else {
				kf[j] = float64(rk.I64[r])
			}
			if desc {
				kf[j] = -kf[j]
			}
		}
	}
	// firstGE is the first row in [lo, hi) with k' >= t (hi if none);
	// firstGT likewise with k' > t.
	firstGE := func(t float64) int { return lo + sort.Search(hi-lo, func(x int) bool { return kf[lo+x] >= t }) }
	firstGT := func(t float64) int { return lo + sort.Search(hi-lo, func(x int) bool { return kf[lo+x] > t }) }
	rangeBound := func(i int, kind string, off int64, start bool) int {
		if rows := int(rows[i]); rk.IsNull(rows) {
			if start {
				return peerStart[i]
			}
			return peerEnd[i]
		}
		t := kf[i] + float64(off)
		if kind == sql.Preceding {
			t = kf[i] - float64(off)
		}
		if start {
			return firstGE(t)
		}
		return firstGT(t) - 1
	}
	frame := func(i int) (int, int) {
		var s, e int
		switch {
		case f.Start == sql.UnboundedPreceding:
			s = 0
		case rangeOff && isOff(f.Start):
			s = rangeBound(i, f.Start, f.StartN, true)
		case f.Start == sql.Preceding:
			s = i - int(f.StartN)
		case f.Start == sql.Following:
			s = i + int(f.StartN)
		default: // current row
			s = i
			if !f.Rows {
				s = peerStart[i]
			}
		}
		switch {
		case f.End == sql.UnboundedFollowing:
			e = n - 1
		case rangeOff && isOff(f.End):
			e = rangeBound(i, f.End, f.EndN, false)
		case f.End == sql.Preceding:
			e = i - int(f.EndN)
		case f.End == sql.Following:
			e = i + int(f.EndN)
		default:
			e = i
			if !f.Rows {
				e = peerEnd[i]
			}
		}
		return max(s, 0), min(e, n-1)
	}
	if f.Collect != nil {
		ps, pe := -1, -1
		var last types.Value
		for i := 0; i < n; i++ {
			s, e := frame(i)
			if s != ps || e != pe {
				ps, pe = s, e
				items := make([][]types.Value, 0, max(e-s+1, 0))
				for j := s; j <= e; j++ {
					it := make([]types.Value, len(args))
					for c, a := range args {
						it[c] = val(a, j)
					}
					if !it[0].Null {
						items = append(items, it)
					}
				}
				last = f.Collect.CollectValue(items)
			}
			out.Append(castTo(last, f.T))
		}
		return
	}
	switch f.Func {
	case "first_value", "last_value", "nth_value":
		// nth: the k-th row of the frame (k = 1 for FIRST_VALUE), counted
		// from the end for LAST_VALUE and NTH_VALUE ... FROM LAST,
		// skipping NULLs with IGNORE NULLS.
		k := 1
		if f.Func == "nth_value" {
			k = int(f.Args[1].Val.I)
		}
		fromEnd := f.Func == "last_value" || f.FromLast
		for i := 0; i < n; i++ {
			s, e := frame(i)
			got := -1
			left := k
			for x := 0; x <= e-s; x++ {
				j := s + x
				if fromEnd {
					j = e - x
				}
				if f.IgnoreNulls && args[0].IsNull(int(rows[j])) {
					continue
				}
				if left--; left == 0 {
					got = j
					break
				}
			}
			if got < 0 {
				out.AppendNull()
			} else {
				out.Append(val(args[0], got))
			}
		}
		return
	}
	// aggregates: prefix sums for count/sum/avg; min/max by scanning
	cnt := make([]int64, n+1)
	sumI := make([]int64, n+1)
	sumF := make([]float64, n+1)
	var a *vector.Vector
	if !f.Star {
		a = args[0]
	}
	var sumD []*big.Int // exact prefix sums of a decimal argument
	if a != nil && a.Type.IsDecimal() {
		sumD = make([]*big.Int, n+1)
		sumD[0] = new(big.Int)
	}
	for i := 0; i < n; i++ {
		cnt[i+1], sumI[i+1], sumF[i+1] = cnt[i], sumI[i], sumF[i]
		if sumD != nil {
			sumD[i+1] = sumD[i]
		}
		if f.Star {
			cnt[i+1]++
			continue
		}
		r := int(rows[i])
		if a.IsNull(r) {
			continue
		}
		cnt[i+1]++
		if sumD != nil {
			sumD[i+1] = new(big.Int).Add(sumD[i], types.DecodeDecimal(a.Str(r)))
			continue
		}
		switch a.Type.Phys() {
		case types.Float64:
			sumF[i+1] += a.F64[r]
		case types.Int64:
			sumI[i+1] += a.I64[r]
			sumF[i+1] += float64(a.I64[r])
		}
	}
	var runBest types.Value
	runEnd := -1
	for i := 0; i < n; i++ {
		s, e := frame(i)
		if s > e {
			if f.Func == "count" {
				out.AppendInt(0)
			} else {
				out.AppendNull()
			}
			continue
		}
		c := cnt[e+1] - cnt[s]
		switch f.Func {
		case "count":
			out.AppendInt(c)
		case "sum":
			switch {
			case c == 0:
				out.AppendNull()
			case sumD != nil:
				out.Append(types.MustDecimal(f.T, new(big.Int).Sub(sumD[e+1], sumD[s])))
			case f.T == types.Float64:
				out.AppendFloat(sumF[e+1] - sumF[s])
			default:
				out.AppendInt(sumI[e+1] - sumI[s])
			}
		case "avg":
			switch {
			case c == 0:
				out.AppendNull()
			case sumD != nil:
				d := new(big.Int).Sub(sumD[e+1], sumD[s])
				out.Append(types.MustDecimal(f.T, d.Quo(d, big.NewInt(c))))
			case f.T == types.Int64:
				out.AppendInt((sumI[e+1] - sumI[s]) / c)
			default:
				out.AppendFloat((sumF[e+1] - sumF[s]) / float64(c))
			}
		case "min", "max":
			less := f.Func == "min"
			better := func(x, cur types.Value) bool {
				if cur.Null {
					return !x.Null
				}
				if x.Null {
					return false
				}
				c := types.Compare(x, cur)
				return (less && c < 0) || (!less && c > 0)
			}
			if s == 0 && f.Start == sql.UnboundedPreceding {
				// running extreme: frame end only moves forward
				if runEnd < 0 {
					runBest = types.NullValue(f.T)
				}
				for runEnd < e {
					runEnd++
					if x := val(a, runEnd); better(x, runBest) {
						runBest = x
					}
				}
				out.Append(runBest)
				continue
			}
			best := types.NullValue(f.T)
			for j := s; j <= e; j++ {
				if x := val(a, j); better(x, best) {
					best = x
				}
			}
			out.Append(best)
		}
	}
}

func castTo(v types.Value, t types.Type) types.Value {
	if v.Type == t || v.Null {
		if v.Null {
			return types.NullValue(t)
		}
		return v
	}
	c, err := types.Cast(v, t)
	if err != nil {
		return types.NullValue(t)
	}
	return c
}
