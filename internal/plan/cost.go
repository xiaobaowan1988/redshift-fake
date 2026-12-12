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
	if m.Stats != nil && m.Stats.Rows > 0 && (m.External != nil || len(m.Files) == 0) {
		return float64(m.Stats.Rows)
	}
	if m.External != nil {
		return 1e6
	}
	return math.Max(1, float64(m.LiveRows()))
}

func (b *builder) colStats(id int) *catalog.ColStats {
	c := b.cols[id]
	if c.rel < 0 {
		return nil
	}
	m := b.rels[c.rel].m
	if m.Stats == nil {
		return nil
	}
	return m.Stats.Cols[m.Schema.Cols[c.col].Name]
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
				s := float64(len(e.Args)-1) / st.NDV
				if e.Neg {
					s = 1 - s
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
		if st.NDV <= 0 || outside(st, v) {
			return 1e-6
		}
		return clamp(nonNull / st.NDV)
	case expr.Ne:
		if st.NDV <= 0 {
			return nonNull
		}
		return clamp(nonNull * (1 - 1/st.NDV))
	}
	frac := fractionBelow(st, v) // P(x < v)
	switch op {
	case expr.Lt, expr.Le:
		return clamp(nonNull * frac)
	default:
		return clamp(nonNull * (1 - frac))
	}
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
	l, r   *expr.Expr // l references only lrel, r only rrel
	lm, rm uint64
}

type dpEntry struct {
	cost, rows float64
	node       *Node
	mask       uint64
}

// joinTree pushes single-relation predicates into scans, then orders the
// joins: dynamic programming over relation subsets minimizing the sum of
// intermediate result sizes (bushy trees allowed), or FROM order when
// reordering is off.
func (b *builder) joinTree(conj []*expr.Expr) (*Node, error) {
	var edges []edge
	var residual, constant []*expr.Expr
	for _, c := range conj {
		m := b.relsOf(c)
		switch bits.OnesCount64(m) {
		case 0:
			constant = append(constant, c)
		case 1:
			r := bits.TrailingZeros64(m)
			b.rels[r].preds = append(b.rels[r].preds, c)
		default:
			if c.Kind == expr.KBin && c.Op == expr.Eq {
				lm, rm := b.relsOf(c.Args[0]), b.relsOf(c.Args[1])
				if bits.OnesCount64(lm) == 1 && bits.OnesCount64(rm) == 1 && lm != rm {
					edges = append(edges, edge{l: c.Args[0], r: c.Args[1], lm: lm, rm: rm})
					continue
				}
			}
			residual = append(residual, c)
		}
	}
	for ri, r := range b.rels {
		sel := 1.0
		for _, p := range r.preds {
			sel *= b.selectivity(p)
		}
		r.est = math.Max(1, baseRows(r.m)*sel)
		_ = ri
	}

	n := len(b.rels)
	leaves := make([]*dpEntry, n)
	for i := range b.rels {
		s := b.scanNode(i)
		leaves[i] = &dpEntry{rows: s.EstRows, node: s, mask: 1 << uint(i)}
	}

	join := func(x, y *dpEntry, reorder bool) *dpEntry {
		_ = reorder
		probe, build := x, y
		if reorder && build.rows > probe.rows {
			probe, build = build, probe
		}
		mask := x.mask | y.mask
		j := &Node{Kind: KJoin, Inputs: []*Node{probe.node, build.node}, Limit: -1}
		j.Out = append(append(j.Out, probe.node.Out...), build.node.Out...)
		j.OutIDs = append(append(j.OutIDs, probe.node.OutIDs...), build.node.OutIDs...)
		denom := 1.0
		guess := math.Inf(1)
		known := true
		hasEdge := false
		for _, e := range edges {
			var pk, bk *expr.Expr
			switch {
			case e.lm&probe.mask != 0 && e.rm&build.mask != 0:
				pk, bk = e.l, e.r
			case e.rm&probe.mask != 0 && e.lm&build.mask != 0:
				pk, bk = e.r, e.l
			default:
				continue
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
		var res []*expr.Expr
		for _, c := range residual {
			// attach at the lowest join covering all its relations
			if m := b.relsOf(c); m&mask == m && m&x.mask != m && m&y.mask != m {
				res = append(res, c)
			}
		}
		j.Residual = expr.AndAll(res)
		rows := probe.rows * build.rows
		if hasEdge {
			if !known {
				// containment: the foreign key's values are a subset of
				// the (smaller) primary key side's
				denom = math.Max(denom, math.Max(1, guess))
			}
			rows /= denom
		}
		for _, c := range res {
			rows *= b.selectivity(c)
		}
		rows = math.Max(1, rows)
		j.EstRows = rows
		return &dpEntry{cost: x.cost + y.cost + rows + build.rows, rows: rows, node: j, mask: mask}
	}

	var best *dpEntry
	if !b.opts.JoinReorder || n == 1 || n > 12 {
		best = leaves[0]
		for i := 1; i < n; i++ {
			best = join(best, leaves[i], false)
		}
	} else {
		connected := func(a, c uint64) bool {
			for _, e := range edges {
				if (e.lm&a != 0 && e.rm&c != 0) || (e.rm&a != 0 && e.lm&c != 0) {
					return true
				}
			}
			return false
		}
		dp := map[uint64]*dpEntry{}
		for i, l := range leaves {
			dp[1<<uint(i)] = l
		}
		full := uint64(1)<<uint(n) - 1
		for size := 2; size <= n; size++ {
			for mask := uint64(1); mask <= full; mask++ {
				if bits.OnesCount64(mask) != size {
					continue
				}
				var bestHere *dpEntry
				for sub := (mask - 1) & mask; sub > 0; sub = (sub - 1) & mask {
					other := mask ^ sub
					if sub < other {
						continue // each split once
					}
					x, y := dp[sub], dp[other]
					if x == nil || y == nil || !connected(sub, other) {
						continue
					}
					c := join(x, y, true)
					if bestHere == nil || c.cost < bestHere.cost {
						bestHere = c
					}
				}
				if bestHere != nil {
					dp[mask] = bestHere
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
	root := best.node
	// Residuals not placed in any join (or reorder off and never matched),
	// plus constant predicates, go in a filter above the joins.
	var top []*expr.Expr
	placed := map[string]bool{}
	root.Walk(func(x *Node) {
		if x.Kind == KJoin && x.Residual != nil {
			for _, c := range expr.Conjuncts(x.Residual) {
				placed[exprKey(c)] = true
			}
		}
	})
	for _, c := range residual {
		if !placed[exprKey(c)] {
			top = append(top, c)
		}
	}
	top = append(top, constant...)
	if len(top) > 0 {
		pred := expr.AndAll(top)
		root = &Node{Kind: KFilter, Inputs: []*Node{root}, Pred: pred, Out: root.Out, OutIDs: root.OutIDs, EstRows: root.EstRows * b.selectivity(pred), Limit: -1}
	}
	return root, nil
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
		if c := b.cols[k.Col]; c.rel >= 0 {
			return math.Min(rows, baseRows(b.rels[c.rel].m)), false
		}
	}
	return rows, false
}
