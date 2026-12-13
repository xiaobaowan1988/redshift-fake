package plan

import (
	"math"
	"math/bits"
	"sort"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// baseRows returns a relation's row count before predicates.
func baseRows(m *catalog.Manifest) float64 {
	if m.Virtual {
		return math.Max(1, float64(len(m.Rows)))
	}
	if m.Stats != nil && m.Stats.Rows > 0 && (m.External != nil || len(m.Files) == 0) {
		return float64(m.Stats.Rows)
	}
	if m.External != nil {
		return 1e6
	}
	return math.Max(1, float64(m.LiveRows()))
}

func (b *builder) colStats(id int) *catalog.ColStats {
	c := b.sp.cols[id]
	if c.rel < 0 {
		return nil
	}
	m := c.owner.rels[c.rel].m
	if m == nil || m.Stats == nil || c.col >= len(m.Schema.Cols) {
		return nil
	}
	return m.Stats.Cols[m.Schema.Cols[c.col].Name]
}

// relRows is a relation's row count before predicates.
func relRows(r *rel) float64 {
	if r.sub != nil {
		return math.Max(1, r.sub.EstRows)
	}
	return baseRows(r.m)
}

// selectivity estimates the fraction of rows satisfying e.
func (b *builder) selectivity(e *expr.Expr) float64 {
	switch {
	case e.Kind == expr.KBin && e.Op == expr.And:
		return b.selectivity(e.Args[0]) * b.selectivity(e.Args[1])
	case e.Kind == expr.KBin && e.Op == expr.Or:
		x, y := b.selectivity(e.Args[0]), b.selectivity(e.Args[1])
		return x + y - x*y
	case e.Kind == expr.KUnary && e.Op == expr.Not:
		return 1 - b.selectivity(e.Args[0])
	case e.Kind == expr.KUnary && (e.Op == expr.IsNull || e.Op == expr.IsNotNull):
		f := 0.05
		if a := e.Args[0]; a.Kind == expr.KCol {
			if st := b.colStats(a.Col); st != nil {
				f = st.NullFrac
			}
		}
		if e.Op == expr.IsNotNull {
			return 1 - f
		}
		return f
	case e.Kind == expr.KIn:
		if a := e.Args[0]; a.Kind == expr.KCol {
			if st := b.colStats(a.Col); st != nil && st.NDV > 0 {
				var s float64
				for _, x := range e.Args[1:] {
					if x.Kind == expr.KConst && !x.Val.Null {
						s += eqSelectivity(st, x.Val)
					} else {
						s += (1 - st.NullFrac) / st.NDV
					}
				}
				if e.Neg {
					s = 1 - st.NullFrac - s
				}
				return clamp(s)
			}
		}
		if e.Neg {
			return 0.9
		}
		return clamp(0.05 * float64(len(e.Args)-1))
	case e.Kind == expr.KLike:
		if e.Neg {
			return 0.9
		}
		return 0.1
	}
	if col, op, val, ok := expr.SimpleCompare(e); ok {
		return b.cmpSelectivity(col, op, val)
	}
	return 1.0 / 3
}

func clamp(s float64) float64 { return math.Max(1e-6, math.Min(1, s)) }

func (b *builder) cmpSelectivity(col int, op expr.Op, v types.Value) float64 {
	st := b.colStats(col)
	if st == nil {
		switch op {
		case expr.Eq:
			return 0.1
		case expr.Ne:
			return 0.9
		}
		return 1.0 / 3
	}
	nonNull := 1 - st.NullFrac
	switch op {
	case expr.Eq:
		return clamp(eqSelectivity(st, v))
	case expr.Ne:
		if st.NDV <= 0 {
			return nonNull
		}
		return clamp(nonNull - eqSelectivity(st, v))
	}
	frac := fractionBelow(st, v) // P(x < v)
	switch op {
	case expr.Lt, expr.Le:
		return clamp(nonNull * frac)
	default:
		return clamp(nonNull * (1 - frac))
	}
}

// eqSelectivity is the fraction of rows equal to v: a most common value's
// own frequency, or else an even share of the rows and distinct values
// the most common values leave.
func eqSelectivity(st *catalog.ColStats, v types.Value) float64 {
	if st.NDV <= 0 || outside(st, v) {
		return 1e-6
	}
	nonNull := 1 - st.NullFrac
	if len(st.MCV) == 0 {
		return nonNull / st.NDV
	}
	rest, least := nonNull, 1.0
	for i, m := range st.MCV {
		if types.Compare(m, v) == 0 {
			return st.MCVFreq[i]
		}
		rest -= st.MCVFreq[i]
		least = math.Min(least, st.MCVFreq[i])
	}
	others := st.NDV - float64(len(st.MCV))
	if others < 1 {
		// Every value was a most common one: v is (nearly) absent.
		return 1e-6
	}
	return math.Min(math.Max(rest, 0)/others, least)
}

func outside(st *catalog.ColStats, v types.Value) bool {
	if st.Min.Null || st.Max.Null {
		return false
	}
	return types.Compare(v, st.Min) < 0 || types.Compare(v, st.Max) > 0
}

// fractionBelow estimates P(x < v) from the equi-depth histogram, or by
// linear interpolation between min and max.
func fractionBelow(st *catalog.ColStats, v types.Value) float64 {
	if h := st.Hist; len(h) >= 2 {
		nb := float64(len(h) - 1)
		if types.Compare(v, h[0]) <= 0 {
			return 0
		}
		if types.Compare(v, h[len(h)-1]) > 0 {
			return 1
		}
		i := sort.Search(len(h), func(i int) bool { return types.Compare(h[i], v) >= 0 })
		lo, hi := h[i-1], h[i]
		within := 0.5
		if lo.Type != types.String && !lo.Null && !hi.Null && hi.AsFloat() > lo.AsFloat() {
			within = (v.AsFloat() - lo.AsFloat()) / (hi.AsFloat() - lo.AsFloat())
		}
		return clamp((float64(i-1) + within) / nb)
	}
	if st.Min.Null || st.Max.Null || st.Min.Type == types.String {
		return 1.0 / 3
	}
	lo, hi := st.Min.AsFloat(), st.Max.AsFloat()
	if hi <= lo {
		return 0.5
	}
	return clamp((v.AsFloat() - lo) / (hi - lo))
}

func estimateGroups(b *builder, inRows float64) float64 {
	if len(b.groups) == 0 {
		return 1
	}
	g := 1.0
	for _, e := range b.groups {
		ndv := math.Sqrt(math.Max(inRows, 1))
		if e.Kind == expr.KCol {
			if st := b.colStats(e.Col); st != nil && st.NDV > 0 {
				ndv = st.NDV
			}
		}
		g *= ndv
	}
	return math.Max(1, math.Min(g, inRows))
}

// ---- join ordering ----

type edge struct {
	l, r   *expr.Expr // l references only rels in lm, r only rels in rm
	lm, rm uint64
}

type dpEntry struct {
	cost, rows float64
	node       *Node
	mask       uint64 // relations covered
}

func subset(a, b uint64) bool { return a&^b == 0 }

// joinTree builds the FROM clause. Consecutive inner/cross joined items
// form groups whose join order is optimized by dynamic programming over
// relation subsets (minimizing the sum of intermediate result sizes, bushy
// trees allowed) or kept in FROM order when reordering is off; an outer
// join closes the group and joins its result with the next item.
// Single-relation predicates are pushed into scans unless the relation is
// on the NULL-supplying side of an outer join.
func (b *builder) joinTree(where []*expr.Expr, on [][]*expr.Expr) (*Node, error) {
	n := len(b.rels)
	var nullable uint64
	for i, r := range b.rels {
		switch r.join {
		case "left":
			nullable |= 1 << uint(i)
		case "right":
			nullable |= 1<<uint(i) - 1
		case "full":
			nullable |= 1<<uint(i+1) - 1
		}
	}
	var top, pending []*expr.Expr
	for _, c := range where {
		m := b.relsOf(c)
		if m == 0 || m&nullable != 0 {
			top = append(top, c)
		} else {
			pending = append(pending, c)
		}
	}
	var cur *dpEntry
	var group []int
	var groupConj []*expr.Expr
	done := uint64(0)
	flush := func() error {
		var conj []*expr.Expr
		conj = append(conj, groupConj...)
		rest := pending[:0:0]
		for _, c := range pending {
			if subset(b.relsOf(c), done) {
				conj = append(conj, c)
			} else {
				rest = append(rest, c)
			}
		}
		pending = rest
		e, extra, err := b.joinGroup(cur, group, conj)
		if err != nil {
			return err
		}
		top = append(top, extra...)
		cur, group, groupConj = e, nil, nil
		return nil
	}
	for i, r := range b.rels {
		switch r.join {
		case "left", "right", "full":
			if err := flush(); err != nil {
				return nil, err
			}
			cur = b.outerJoin(cur, i, r.join, on[i])
		default:
			group = append(group, i)
			groupConj = append(groupConj, on[i]...)
		}
		done |= 1 << uint(i)
	}
	if err := flush(); err != nil {
		return nil, err
	}
	_ = n
	top = append(top, pending...)
	root := cur.node
	if len(top) > 0 {
		pred := expr.AndAll(top)
		root = &Node{Kind: KFilter, Inputs: []*Node{root}, Pred: pred, Out: root.Out, OutIDs: root.OutIDs, EstRows: root.EstRows * b.selectivity(pred), Limit: -1}
	}
	return root, nil
}

func filterNode(n *Node, preds []*expr.Expr, sel float64) *Node {
	if len(preds) == 0 {
		return n
	}
	return &Node{Kind: KFilter, Inputs: []*Node{n}, Pred: expr.AndAll(preds), Out: n.Out, OutIDs: n.OutIDs, EstRows: math.Max(1, n.EstRows*sel), Limit: -1}
}

func (b *builder) setEstimate(ri int) {
	r := b.rels[ri]
	sel := 1.0
	for _, p := range r.preds {
		sel *= b.selectivity(p)
	}
	r.est = math.Max(1, relRows(r)*sel)
}

// joinGroup inner-joins an optional composite (the result so far) with the
// relations of a group. It returns conjuncts it could not place (constants).
func (b *builder) joinGroup(cur *dpEntry, group []int, conj []*expr.Expr) (*dpEntry, []*expr.Expr, error) {
	type leaf struct {
		mask  uint64
		rel   int // -1: the composite
		preds []*expr.Expr
	}
	var leaves []*leaf
	if cur != nil {
		leaves = append(leaves, &leaf{mask: cur.mask, rel: -1})
	}
	for _, ri := range group {
		leaves = append(leaves, &leaf{mask: 1 << uint(ri), rel: ri})
	}
	var edges []edge
	var residual, constant []*expr.Expr
	leafOf := func(m uint64) *leaf {
		for _, l := range leaves {
			if subset(m, l.mask) {
				return l
			}
		}
		return nil
	}
	for _, c := range conj {
		m := b.relsOf(c)
		if m == 0 {
			constant = append(constant, c)
			continue
		}
		if l := leafOf(m); l != nil {
			if l.rel >= 0 {
				b.rels[l.rel].preds = append(b.rels[l.rel].preds, c)
			} else {
				l.preds = append(l.preds, c)
			}
			continue
		}
		if c.Kind == expr.KBin && c.Op == expr.Eq {
			lm, rm := b.relsOf(c.Args[0]), b.relsOf(c.Args[1])
			if lm != 0 && rm != 0 {
				ll, rl := leafOf(lm), leafOf(rm)
				if ll != nil && rl != nil && ll != rl {
					edges = append(edges, edge{l: c.Args[0], r: c.Args[1], lm: lm, rm: rm})
					continue
				}
			}
		}
		residual = append(residual, c)
	}
	entries := make([]*dpEntry, len(leaves))
	for i, l := range leaves {
		if l.rel < 0 {
			sel := 1.0
			for _, p := range l.preds {
				sel *= b.selectivity(p)
			}
			node := filterNode(cur.node, l.preds, sel)
			entries[i] = &dpEntry{rows: node.EstRows, node: node, mask: l.mask, cost: cur.cost}
			continue
		}
		b.setEstimate(l.rel)
		node := b.leafNode(l.rel)
		entries[i] = &dpEntry{rows: node.EstRows, node: node, mask: l.mask}
	}

	join := func(x, y *dpEntry, reorder bool) *dpEntry {
		probe, build := x, y
		if reorder && build.rows > probe.rows {
			probe, build = build, probe
		}
		mask := x.mask | y.mask
		j := &Node{Kind: KJoin, Inputs: []*Node{probe.node, build.node}, Limit: -1}
		j.Out = append(append(j.Out, probe.node.Out...), build.node.Out...)
		j.OutIDs = append(append(j.OutIDs, probe.node.OutIDs...), build.node.OutIDs...)
		rows := b.addKeys(j, edges, probe, build)
		var res []*expr.Expr
		for _, c := range residual {
			// attach at the lowest join covering all its relations
			if m := b.relsOf(c); subset(m, mask) && !subset(m, x.mask) && !subset(m, y.mask) {
				res = append(res, c)
			}
		}
		j.Residual = expr.AndAll(res)
		for _, c := range res {
			rows *= b.selectivity(c)
		}
		rows = math.Max(1, rows)
		j.EstRows = rows
		return &dpEntry{cost: x.cost + y.cost + rows + build.rows, rows: rows, node: j, mask: mask}
	}

	n := len(entries)
	var best *dpEntry
	if !b.opts.JoinReorder || n == 1 || n > 12 {
		best = entries[0]
		for i := 1; i < n; i++ {
			best = join(best, entries[i], false)
		}
	} else {
		connected := func(a, c uint64) bool {
			for _, e := range edges {
				if (subset(e.lm, a) && subset(e.rm, c)) || (subset(e.rm, a) && subset(e.lm, c)) {
					return true
				}
			}
			return false
		}
		dp := map[uint64]*dpEntry{} // keyed by leaf-index set
		for i, l := range entries {
			dp[1<<uint(i)] = l
		}
		full := uint64(1)<<uint(n) - 1
		for size := 2; size <= n; size++ {
			for set := uint64(1); set <= full; set++ {
				if bits.OnesCount64(set) != size {
					continue
				}
				var bestHere *dpEntry
				for sub := (set - 1) & set; sub > 0; sub = (sub - 1) & set {
					other := set ^ sub
					if sub < other {
						continue // each split once
					}
					x, y := dp[sub], dp[other]
					if x == nil || y == nil || !connected(x.mask, y.mask) {
						continue
					}
					c := join(x, y, true)
					if bestHere == nil || c.cost < bestHere.cost {
						bestHere = c
					}
				}
				if bestHere != nil {
					dp[set] = bestHere
				}
			}
		}
		best = dp[full]
		if best == nil { // disconnected join graph: cross products last
			comps := components(n, dp)
			best = comps[0]
			for _, c := range comps[1:] {
				best = join(best, c, true)
			}
		}
	}
	// Residuals not placed in any join go in a filter above the group.
	placed := map[string]bool{}
	best.node.Walk(func(x *Node) {
		if x.Kind == KJoin && x.Residual != nil {
			for _, c := range expr.Conjuncts(x.Residual) {
				placed[exprKey(c)] = true
			}
		}
	})
	var left []*expr.Expr
	for _, c := range residual {
		if !placed[exprKey(c)] {
			left = append(left, c)
		}
	}
	if len(left) > 0 {
		best = &dpEntry{cost: best.cost, rows: best.rows, mask: best.mask, node: filterNode(best.node, left, b.selectivity(expr.AndAll(left)))}
		best.rows = best.node.EstRows
	}
	return best, constant, nil
}

// addKeys adds the equality edges between probe and build as hash keys and
// returns the estimated inner join cardinality.
func (b *builder) addKeys(j *Node, edges []edge, probe, build *dpEntry) float64 {
	denom := 1.0
	guess := math.Inf(1)
	known := true
	hasEdge := false
	for _, e := range edges {
		var pk, bk *expr.Expr
		switch {
		case subset(e.lm, probe.mask) && subset(e.rm, build.mask):
			pk, bk = e.l, e.r
		case subset(e.rm, probe.mask) && subset(e.lm, build.mask):
			pk, bk = e.r, e.l
		default:
			continue
		}
		if t, err := expr.CommonType(pk.T, bk.T); err == nil {
			pk, bk = expr.Cast(pk, t), expr.Cast(bk, t)
		}
		hasEdge = true
		j.ProbeKeys = append(j.ProbeKeys, pk)
		j.BuildKeys = append(j.BuildKeys, bk)
		pn, pok := b.keyNDV(pk, probe.rows)
		bn, bok := b.keyNDV(bk, build.rows)
		if pok && bok {
			denom = math.Max(denom, math.Max(pn, bn))
		} else {
			known = false
			guess = math.Min(guess, math.Min(pn, bn))
		}
	}
	rows := probe.rows * build.rows
	if hasEdge {
		if !known {
			// containment: the foreign key's values are a subset of the
			// (smaller) primary key side's
			denom = math.Max(denom, math.Max(1, guess))
		}
		rows /= denom
	}
	return rows
}

// outerJoin joins the composite so far with FROM item i.
func (b *builder) outerJoin(cur *dpEntry, i int, kind string, on []*expr.Expr) *dpEntry {
	rm := uint64(1) << uint(i)
	xm := cur.mask
	var edges []edge
	var residual, pushX []*expr.Expr
	r := b.rels[i]
	for _, c := range on {
		m := b.relsOf(c)
		switch {
		case m != 0 && subset(m, rm) && kind == "left":
			r.preds = append(r.preds, c) // filter the NULL-supplying side
			continue
		case m != 0 && subset(m, xm) && kind == "right":
			pushX = append(pushX, c)
			continue
		}
		if c.Kind == expr.KBin && c.Op == expr.Eq {
			lm, rmm := b.relsOf(c.Args[0]), b.relsOf(c.Args[1])
			if lm != 0 && rmm != 0 && ((subset(lm, xm) && subset(rmm, rm)) || (subset(lm, rm) && subset(rmm, xm))) {
				edges = append(edges, edge{l: c.Args[0], r: c.Args[1], lm: lm, rm: rmm})
				continue
			}
		}
		residual = append(residual, c)
	}
	b.setEstimate(i)
	rn := b.leafNode(i)
	re := &dpEntry{rows: rn.EstRows, node: rn, mask: rm}
	x := cur
	if len(pushX) > 0 {
		node := filterNode(cur.node, pushX, b.selectivity(expr.AndAll(pushX)))
		x = &dpEntry{cost: cur.cost, rows: node.EstRows, node: node, mask: cur.mask}
	}
	probe, build, jt := x, re, JoinLeft
	switch kind {
	case "right":
		probe, build = re, x
	case "full":
		jt = JoinFull
	}
	j := &Node{Kind: KJoin, JoinType: jt, Inputs: []*Node{probe.node, build.node}, Limit: -1}
	j.Out = append(append(j.Out, probe.node.Out...), build.node.Out...)
	j.OutIDs = append(append(j.OutIDs, probe.node.OutIDs...), build.node.OutIDs...)
	rows := b.addKeys(j, edges, probe, build)
	j.Residual = expr.AndAll(residual)
	for _, c := range residual {
		rows *= b.selectivity(c)
	}
	rows = math.Max(rows, probe.rows)
	if jt == JoinFull {
		rows = math.Max(rows, probe.rows+build.rows)
	}
	j.EstRows = rows
	return &dpEntry{cost: x.cost + rows + build.rows, rows: rows, node: j, mask: xm | rm}
}

// components joins each connected component optimally (already in dp) and
// returns them largest-mask first.
func components(n int, dp map[uint64]*dpEntry) []*dpEntry {
	var out []*dpEntry
	covered := uint64(0)
	var masks []uint64
	for m := range dp {
		masks = append(masks, m)
	}
	sort.Slice(masks, func(i, j int) bool { return bits.OnesCount64(masks[i]) > bits.OnesCount64(masks[j]) })
	for _, m := range masks {
		if m&covered == 0 {
			out = append(out, dp[m])
			covered |= m
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].rows > out[j].rows })
	return out
}

// keyNDV estimates the number of distinct values of a join key on a side
// producing rows rows.
// The bool reports whether ANALYZE statistics backed the estimate.
func (b *builder) keyNDV(k *expr.Expr, rows float64) (float64, bool) {
	if k.Kind == expr.KCast && len(k.Args) == 1 {
		k = k.Args[0]
	}
	if k.Kind == expr.KCol {
		if st := b.colStats(k.Col); st != nil && st.NDV > 0 {
			return math.Min(st.NDV, rows), true
		}
		if c := b.sp.cols[k.Col]; c.rel >= 0 {
			return math.Min(rows, relRows(c.owner.rels[c.rel])), false
		}
	}
	return rows, false
}
