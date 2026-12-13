package exec

import (
	"math/big"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// aggState holds one aggregate's state for every group, column-wise.
type aggState struct {
	call plan.AggCall
	i    []int64                  // int sum, int/bool min/max
	f    []float64                // float sum / avg sum / float min/max
	s    []string                 // string min/max
	d    []*big.Int               // decimal sum: what overflowed the int64 in i
	cnt  []int64                  // inputs seen (non-NULL); also "has value" for min/max
	dset []map[string]types.Value // DISTINCT aggregates: distinct values per group
	coll [][][]types.Value        // collecting aggregates: [value, order keys...] per group
}

func (a *aggState) grow() {
	a.i, a.f, a.s, a.cnt = append(a.i, 0), append(a.f, 0), append(a.s, ""), append(a.cnt, 0)
	if a.call.InT.IsDecimal() {
		a.d = append(a.d, nil)
	}
	if a.call.Distinct {
		a.dset = append(a.dset, nil)
	}
	if a.call.IsCollect() {
		a.coll = append(a.coll, nil)
	}
}

// addCollect appends the live rows' values and order keys.
func (t *aggTable) addCollect(a *aggState, b *vector.Batch, gids []int32) {
	v := expr.EvalVec(a.call.Arg, b)
	keys := make([]*vector.Vector, len(a.call.Order))
	for i, k := range a.call.Order {
		keys[i] = expr.EvalVec(k.Expr, b)
	}
	for k := 0; k < v.Len; k++ {
		if v.IsNull(k) {
			continue
		}
		item := make([]types.Value, 1+len(keys))
		item[0] = v.Value(k)
		for i, kv := range keys {
			item[i+1] = kv.Value(k)
		}
		a.coll[gids[k]] = append(a.coll[gids[k]], item)
		t.size += 48 + int64(len(item))*40
	}
}

// aggTable is a hash table from group key to aggregate states.
type aggTable struct {
	n         *plan.Node
	groupT    []types.Type
	index     map[string]int32
	keys      []string
	groupVals [][]types.Value
	states    []aggState
	size      int64
	kb        []byte
	gids      []int32
}

func newAggTable(n *plan.Node) *aggTable {
	t := &aggTable{n: n, index: map[string]int32{}}
	for _, g := range n.Groups {
		t.groupT = append(t.groupT, g.T)
	}
	for _, a := range n.Aggs {
		t.states = append(t.states, aggState{call: a})
	}
	if len(n.Groups) == 0 {
		t.group("", nil)
	}
	return t
}

func (t *aggTable) group(key string, vals []types.Value) int32 {
	g, ok := t.index[key]
	if ok {
		return g
	}
	g = int32(len(t.keys))
	t.index[key] = g
	t.keys = append(t.keys, key)
	t.groupVals = append(t.groupVals, vals)
	for i := range t.states {
		t.states[i].grow()
	}
	t.size += groupBytes(len(key), len(t.states))
	return g
}

// groupBytes is the memory a new group takes: the index map entry, the
// key string, its group values and one state slot per aggregate, with the
// slack of growing slices and maps. Measured on Go 1.24 (about 200 bytes
// for an integer key and one aggregate, 290 with three); an estimate that
// is too low lets aggregations overrun their memory budget.
func groupBytes(keyLen, aggs int) int64 {
	return 150 + 2*int64(keyLen) + 48*int64(aggs)
}

// groupIDs maps each live row's group key vectors to group ids.
func (t *aggTable) groupIDs(keys []*vector.Vector, n int) []int32 {
	if cap(t.gids) < n {
		t.gids = make([]int32, n)
	}
	gids := t.gids[:n]
	if len(keys) == 0 {
		for i := range gids {
			gids[i] = 0
		}
		return gids
	}
	for k := 0; k < n; k++ {
		t.kb = t.kb[:0]
		for _, v := range keys {
			t.kb = v.AppendKey(t.kb, k)
		}
		g, ok := t.index[string(t.kb)]
		if !ok {
			vals := make([]types.Value, len(keys))
			for j, v := range keys {
				vals[j] = v.Value(k)
			}
			g = t.group(string(t.kb), vals)
		}
		gids[k] = g
	}
	return gids
}

// addRaw aggregates raw input rows (complete / partial modes).
func (t *aggTable) addRaw(b *vector.Batch) {
	n := b.Count()
	if n == 0 {
		return
	}
	keys := make([]*vector.Vector, len(t.n.Groups))
	for i, g := range t.n.Groups {
		keys[i] = expr.EvalVec(g, b)
	}
	gids := t.groupIDs(keys, n)
	noGroup := len(keys) == 0
	for ai := range t.states {
		a := &t.states[ai]
		if a.call.Arg == nil { // COUNT(*)
			if noGroup {
				a.cnt[0] += int64(n)
			} else {
				for _, g := range gids {
					a.cnt[g]++
				}
			}
			continue
		}
		if a.call.IsCollect() {
			t.addCollect(a, b, gids)
			continue
		}
		v := expr.EvalVec(a.call.Arg, b)
		if a.call.Distinct {
			t.addDistinct(a, v, gids)
			continue
		}
		updateRaw(a, v, gids, noGroup)
	}
}

func (t *aggTable) addDistinct(a *aggState, v *vector.Vector, gids []int32) {
	for k := 0; k < v.Len; k++ {
		if v.IsNull(k) {
			continue
		}
		g := gids[k]
		if a.dset[g] == nil {
			a.dset[g] = map[string]types.Value{}
		}
		t.kb = v.AppendKey(t.kb[:0], k)
		if _, ok := a.dset[g][string(t.kb)]; !ok {
			a.dset[g][string(t.kb)] = v.Value(k)
			t.size += int64(len(t.kb)) + 48
		}
	}
}

// distinctValue computes a DISTINCT aggregate from its value set.
func (a *aggState) distinctValue(g int32) types.Value {
	set := a.dset[g]
	if a.call.Func == "count" {
		return types.IntValue(int64(len(set)))
	}
	if len(set) == 0 {
		return types.NullValue(a.call.T)
	}
	if a.call.T.IsDecimal() {
		sum := new(big.Int)
		for _, v := range set {
			sum.Add(sum, v.Unscaled())
		}
		if a.call.Func == "avg" {
			sum.Quo(sum, big.NewInt(int64(len(set))))
		}
		return types.MustDecimal(a.call.T, sum)
	}
	var si int64
	var sf float64
	for _, v := range set {
		if v.Type == types.Float64 {
			sf += v.F
		} else {
			si += v.I
			sf += float64(v.I)
		}
	}
	switch {
	case a.call.Func == "avg" && a.call.T == types.Int64:
		return types.IntValue(si / int64(len(set)))
	case a.call.Func == "avg":
		return types.FloatValue(sf / float64(len(set)))
	case a.call.T == types.Float64:
		return types.FloatValue(sf)
	}
	return types.IntValue(si)
}

func (t *aggTable) hasDistinct() bool {
	for i := range t.states {
		if t.states[i].call.Distinct {
			return true
		}
	}
	return false
}

// mergeGroups folds o into t group by group (used when states cannot be
// represented as rows, i.e. with DISTINCT aggregates).
func (t *aggTable) mergeGroups(o *aggTable) {
	for og := range o.keys {
		g := t.group(o.keys[og], o.groupVals[og])
		for ai := range t.states {
			a, oa := &t.states[ai], &o.states[ai]
			if a.call.IsCollect() {
				a.coll[g] = append(a.coll[g], oa.coll[og]...)
				continue
			}
			if a.call.Distinct {
				for k, v := range oa.dset[og] {
					if a.dset[g] == nil {
						a.dset[g] = map[string]types.Value{}
					}
					a.dset[g][k] = v
				}
				continue
			}
			switch a.call.Func {
			case "count":
				a.cnt[g] += oa.cnt[og]
			case "sum", "avg":
				if a.d != nil {
					a.addBig(g, oa.decSum(int32(og)))
				} else {
					a.i[g] += oa.i[og]
				}
				a.f[g] += oa.f[og]
				a.cnt[g] += oa.cnt[og]
			default:
				if oa.cnt[og] == 0 {
					continue
				}
				first := a.cnt[g] == 0
				a.cnt[g] += oa.cnt[og]
				less := a.call.Func == "min"
				if first || better(oa.i[og], a.i[g], less) {
					a.i[g] = oa.i[og]
				}
				if first || better(oa.f[og], a.f[g], less) {
					a.f[g] = oa.f[og]
				}
				if first || better(oa.s[og], a.s[g], less) {
					a.s[g] = oa.s[og]
				}
			}
		}
	}
}

func updateRaw(a *aggState, v *vector.Vector, gids []int32, noGroup bool) {
	n := v.Len
	fn := a.call.Func
	// Fast path: no GROUP BY, no NULLs: a tight branch-free reduction.
	if noGroup && v.Nulls == nil {
		switch {
		case fn == "count":
			a.cnt[0] += int64(n)
			return
		case (fn == "sum" || fn == "avg") && v.Type == types.Int64:
			var s int64
			for _, x := range v.I64[:n] {
				s += x
			}
			if fn == "sum" || a.call.T == types.Int64 {
				a.i[0] += s
			} else {
				a.f[0] += float64(s)
			}
			a.cnt[0] += int64(n)
			return
		case (fn == "sum" || fn == "avg") && v.Type == types.Float64:
			var s float64
			for _, x := range v.F64[:n] {
				s += x
			}
			a.f[0] += s
			a.cnt[0] += int64(n)
			return
		}
	}
	for k := 0; k < n; k++ {
		if v.IsNull(k) {
			continue
		}
		g := gids[k]
		first := a.cnt[g] == 0
		a.cnt[g]++
		switch fn {
		case "sum", "avg":
			if v.Type.IsDecimal() {
				a.addDecText(g, v.Str(k))
				continue
			}
		}
		switch fn {
		case "sum":
			if v.Type == types.Float64 {
				a.f[g] += v.F64[k]
			} else {
				a.i[g] += v.I64[k]
			}
		case "avg":
			switch {
			case v.Type == types.Float64:
				a.f[g] += v.F64[k]
			case a.call.T == types.Int64:
				a.i[g] += v.I64[k]
			default:
				a.f[g] += float64(v.I64[k])
			}
		case "min", "max":
			less := fn == "min"
			switch v.Type.Phys() {
			case types.Float64:
				if x := v.F64[k]; first || better(x, a.f[g], less) {
					a.f[g] = x
				}
			case types.String:
				if x := v.Str(k); first || better(x, a.s[g], less) {
					a.s[g] = string(v.StrBytes(k))
				}
			default:
				if x := v.I64[k]; first || better(x, a.i[g], less) {
					a.i[g] = x
				}
			}
		}
	}
}

// addDec adds an unscaled decimal to group g's exact sum: in the int64
// while it fits, the overflow carried in a big integer.
func (a *aggState) addDec(g int32, x int64) {
	s := a.i[g] + x
	if (x > 0 && s < a.i[g]) || (x < 0 && s > a.i[g]) {
		a.addBig(g, big.NewInt(a.i[g]))
		s = x
	}
	a.i[g] = s
}

func (a *aggState) addBig(g int32, x *big.Int) {
	if a.d[g] == nil {
		a.d[g] = new(big.Int)
	}
	a.d[g].Add(a.d[g], x)
}

// addDecText adds an encoded decimal value.
func (a *aggState) addDecText(g int32, s string) {
	if x, ok := types.DecodeDecimal64(s); ok {
		a.addDec(g, x)
	} else {
		a.addBig(g, types.DecodeDecimal(s))
	}
}

// decSum is group g's exact decimal sum (unscaled).
func (a *aggState) decSum(g int32) *big.Int {
	r := big.NewInt(a.i[g])
	if a.d[g] != nil {
		r.Add(r, a.d[g])
	}
	return r
}

// decResult is a decimal SUM or AVG (truncated to the argument's scale).
func (a *aggState) decResult(g int32) types.Value {
	s := a.decSum(g)
	if a.call.Func == "avg" {
		s.Quo(s, big.NewInt(a.cnt[g]))
	}
	return types.MustDecimal(a.call.T, s)
}

func better[T int64 | float64 | string](v, cur T, less bool) bool {
	if less {
		return v < cur
	}
	return v > cur
}

// addStates merges partial-state rows (final / merge modes): columns are
// the group keys followed by each aggregate's state columns.
func (t *aggTable) addStates(b *vector.Batch) {
	b = b.Compact()
	n := b.N
	if n == 0 {
		return
	}
	g := len(t.n.Groups)
	keys := make([]*vector.Vector, g)
	for i, e := range t.n.Groups {
		keys[i] = expr.EvalVec(e, b)
	}
	gids := t.groupIDs(keys, n)
	col := g
	for ai := range t.states {
		a := &t.states[ai]
		st := a.call.StateTypes()
		s0 := b.Vecs[col]
		var s1 *vector.Vector
		if len(st) > 1 {
			s1 = b.Vecs[col+1]
		}
		col += len(st)
		if a.call.IsCollect() {
			for k := 0; k < n; k++ {
				if !s0.IsNull(k) {
					items := plan.DecodeItems(s0.Str(k))
					a.coll[gids[k]] = append(a.coll[gids[k]], items...)
					t.size += int64(s0.Offsets[k+1]-s0.Offsets[k]) * 2
				}
			}
			continue
		}
		if a.call.Distinct {
			t.addDistinct(a, s0, gids)
			continue
		}
		for k := 0; k < n; k++ {
			gi := gids[k]
			switch a.call.Func {
			case "count":
				a.cnt[gi] += s0.I64[k]
			case "sum", "avg":
				if s1.I64[k] == 0 {
					continue
				}
				if s0.Type.IsDecimal() {
					a.addDecText(gi, s0.Str(k))
				} else if s0.Type == types.Float64 {
					a.f[gi] += s0.F64[k]
				} else {
					a.i[gi] += s0.I64[k]
				}
				a.cnt[gi] += s1.I64[k]
			default:
				if s0.IsNull(k) {
					continue
				}
				first := a.cnt[gi] == 0
				a.cnt[gi]++
				less := a.call.Func == "min"
				switch s0.Type.Phys() {
				case types.Float64:
					if x := s0.F64[k]; first || better(x, a.f[gi], less) {
						a.f[gi] = x
					}
				case types.String:
					if x := s0.Str(k); first || better(x, a.s[gi], less) {
						a.s[gi] = string(s0.StrBytes(k))
					}
				default:
					if x := s0.I64[k]; first || better(x, a.i[gi], less) {
						a.i[gi] = x
					}
				}
			}
		}
	}
}

// mergeTable folds another table (same plan node) into t.
func (t *aggTable) mergeTable(o *aggTable) {
	if len(o.keys) == 0 {
		return
	}
	if t.hasDistinct() {
		t.mergeGroups(o)
		return
	}
	t.addStates(o.stateBatch())
}

// stateBatch renders the table as partial-state rows: one per group and,
// for DISTINCT aggregates, one more per distinct value (that value in the
// aggregate's state column, neutral states in the others).
func (t *aggTable) stateBatch() *vector.Batch {
	ng := len(t.keys)
	type extra struct {
		g  int32
		ai int
		v  types.Value
	}
	var extras []extra
	for ai := range t.states {
		a := &t.states[ai]
		if !a.call.Distinct {
			continue
		}
		for g := range ng {
			for _, v := range a.dset[g] {
				extras = append(extras, extra{int32(g), ai, v})
			}
		}
	}
	total := ng + len(extras)
	group := func(r int) int32 {
		if r < ng {
			return int32(r)
		}
		return extras[r-ng].g
	}
	out := &vector.Batch{N: total}
	for c, gt := range t.groupT {
		bl := vector.NewBuilder(gt, total)
		for r := range total {
			bl.Append(t.groupVals[group(r)][c])
		}
		out.Vecs = append(out.Vecs, bl.Build())
	}
	for ai := range t.states {
		a := &t.states[ai]
		st := a.call.StateTypes()
		b0 := vector.NewBuilder(st[0], total)
		var b1 *vector.Builder
		if len(st) > 1 {
			b1 = vector.NewBuilder(st[1], total)
		}
		for r := range total {
			if r >= ng {
				e := extras[r-ng]
				switch {
				case e.ai == ai:
					b0.Append(e.v)
				case a.call.Distinct || (a.call.Func != "count" && a.call.Func != "sum" && a.call.Func != "avg"):
					b0.AppendNull()
				case a.call.Func == "count":
					b0.AppendInt(0)
				default:
					b0.Append(types.Value{Type: st[0]})
					b1.AppendInt(0)
				}
				continue
			}
			g := r
			switch {
			case a.call.IsCollect():
				if len(a.coll[g]) == 0 {
					b0.AppendNull()
				} else {
					b0.Append(types.StringValue(plan.EncodeItems(a.coll[g])))
				}
			case a.call.Distinct:
				b0.AppendNull()
			case a.call.Func == "count":
				b0.AppendInt(a.cnt[g])
			case a.call.Func == "sum" || a.call.Func == "avg":
				if st[0].IsDecimal() {
					b0.Append(types.MustDecimal(st[0], a.decSum(int32(g))))
				} else if st[0] == types.Float64 {
					b0.AppendFloat(a.f[g])
				} else {
					b0.AppendInt(a.i[g])
				}
				b1.AppendInt(a.cnt[g])
			case a.cnt[g] == 0:
				b0.AppendNull()
			default:
				b0.Append(a.value(int32(g), st[0]))
			}
		}
		out.Vecs = append(out.Vecs, b0.Build())
		if b1 != nil {
			out.Vecs = append(out.Vecs, b1.Build())
		}
	}
	return out
}

func (a *aggState) value(g int32, t types.Type) types.Value {
	switch t.Phys() {
	case types.Float64:
		return types.FloatValue(a.f[g])
	case types.String:
		return types.Value{Type: t, S: a.s[g]}
	default:
		return types.Value{Type: t, I: a.i[g]}
	}
}

// finalBatch renders final aggregate values.
func (t *aggTable) finalBatch() *vector.Batch {
	ng := len(t.keys)
	out := &vector.Batch{N: ng}
	for c, gt := range t.groupT {
		bl := vector.NewBuilder(gt, ng)
		for g := 0; g < ng; g++ {
			bl.Append(t.groupVals[g][c])
		}
		out.Vecs = append(out.Vecs, bl.Build())
	}
	for ai := range t.states {
		a := &t.states[ai]
		bl := vector.NewBuilder(a.call.T, ng)
		for g := int32(0); g < int32(ng); g++ {
			switch {
			case a.call.IsCollect():
				bl.Append(a.call.CollectValue(a.coll[g]))
			case a.call.Distinct:
				bl.Append(a.distinctValue(g))
			case a.call.Func == "count":
				bl.AppendInt(a.cnt[g])
			case a.cnt[g] == 0:
				bl.AppendNull()
			case a.d != nil && (a.call.Func == "sum" || a.call.Func == "avg"):
				bl.Append(a.decResult(g))
			case a.call.Func == "avg" && a.call.T == types.Int64:
				bl.AppendInt(a.i[g] / a.cnt[g])
			case a.call.Func == "avg":
				bl.AppendFloat(a.f[g] / float64(a.cnt[g]))
			default:
				bl.Append(a.value(g, a.call.T))
			}
		}
		out.Vecs = append(out.Vecs, bl.Build())
	}
	return out
}

func (t *aggTable) output() *vector.Batch {
	switch t.n.AggMode {
	case plan.AggPartial, plan.AggMerge:
		return t.stateBatch()
	}
	return t.finalBatch()
}

// ---- breaker ----

type aggBreaker struct {
	env *Env
	n   *plan.Node
	materialized

	mu     sync.Mutex
	tables []*aggTable
	spill  *spillSet // partitions of spilled partial states
}

func newAggBreaker(env *Env, n *plan.Node) *aggBreaker { return &aggBreaker{env: env, n: n} }

type aggLocal struct {
	ab    *aggBreaker
	t     *aggTable
	limit int64
}

func (ab *aggBreaker) local() Op {
	l := &aggLocal{ab: ab, t: newAggTable(ab.n)}
	if ab.env.MemBudget > 0 {
		l.limit = max(ab.env.MemBudget/int64(ab.env.threads()), 1<<16)
	}
	return l
}

func (ab *aggBreaker) statesInput() bool {
	return ab.n.AggMode == plan.AggFinal || ab.n.AggMode == plan.AggMerge
}

func (l *aggLocal) Push(b *vector.Batch) error {
	if l.ab.statesInput() {
		l.t.addStates(b)
	} else {
		l.t.addRaw(b)
	}
	if l.limit > 0 && l.t.size > l.limit && len(l.ab.n.Groups) > 0 {
		// Over budget: write the partial states to disk partitions and
		// start a fresh table.
		if err := l.ab.spillTable(l.t); err != nil {
			return err
		}
		l.t = newAggTable(l.ab.n)
	}
	return nil
}

func (l *aggLocal) Close() error {
	l.ab.mu.Lock()
	l.ab.tables = append(l.ab.tables, l.t)
	l.ab.mu.Unlock()
	return nil
}

func (ab *aggBreaker) spillTable(t *aggTable) error {
	ab.mu.Lock()
	if ab.spill == nil {
		s, err := newSpillSet(ab.env, "agg", spillPartitions)
		if err != nil {
			ab.mu.Unlock()
			return err
		}
		ab.spill = s
	}
	s := ab.spill
	ab.mu.Unlock()
	notePeak(ab.env, t.size)
	ab.env.Stats.SpillEvents.Add(1)
	return s.writePartitioned(t.stateBatch(), len(t.groupT))
}

func (ab *aggBreaker) finish(env *Env) error {
	if ab.spill == nil {
		var total int64
		final := ab.tables[0]
		for _, t := range ab.tables {
			total += t.size
		}
		notePeak(env, total)
		merged := ab.mergeNode()
		if len(ab.tables) > 1 {
			final = newAggTable(merged)
			for _, t := range ab.tables {
				final.mergeTable(t)
			}
			final.n = ab.n
		}
		ab.emit(final.output())
		return nil
	}
	// Spilled: push the in-memory remainder to the partitions too, then
	// aggregate each partition independently (a group lives in exactly one).
	for _, t := range ab.tables {
		if len(t.keys) > 0 {
			if err := ab.spill.writePartitioned(t.stateBatch(), len(t.groupT)); err != nil {
				return err
			}
		}
	}
	ab.tables = nil
	defer ab.spill.remove()
	merged := ab.mergeNode()
	for p := 0; p < ab.spill.parts; p++ {
		t := newAggTable(merged)
		err := ab.spill.read(p, func(b *vector.Batch) error {
			t.addStates(b)
			return nil
		})
		if err != nil {
			return err
		}
		notePeak(env, t.size)
		t.n = ab.n
		if len(t.keys) > 0 {
			ab.emit(t.output())
		}
	}
	return nil
}

// mergeNode is the plan node for re-aggregating state rows of ab.n.
func (ab *aggBreaker) mergeNode() *plan.Node {
	m := *ab.n
	m.AggMode = plan.AggMerge
	m.Groups = make([]*expr.Expr, len(ab.n.Groups))
	for i, g := range ab.n.Groups {
		m.Groups[i] = expr.Col(i, g.T, "")
	}
	return &m
}

func (ab *aggBreaker) emit(b *vector.Batch) {
	for _, part := range vector.Split(b, vector.BatchSize) {
		ab.add(part)
	}
}
