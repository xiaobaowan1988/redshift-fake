package plan

import (
	"fmt"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

func (b *builder) exchange(child *Node, kind ExchangeKind, keys []*expr.Expr) *Node {
	x := &Node{Kind: KExchange, Inputs: []*Node{child}, ExKind: kind, ExKeys: keys,
		Out: child.Out, OutIDs: child.OutIDs, EstRows: child.EstRows, Limit: -1}
	switch kind {
	case ExGather:
		x.Dist = Dist{Kind: DistSingle}
	case ExBroadcast:
		x.Dist = Dist{Kind: DistReplicated}
	default:
		x.Dist = Dist{Kind: DistAny}
		if ids := plainIDs(keys); ids != nil {
			x.Dist = Dist{Kind: DistHash, Keys: ids}
		}
	}
	return x
}

// plainIDs returns the column ids of keys if they are all plain columns.
func plainIDs(keys []*expr.Expr) []int {
	ids := make([]int, len(keys))
	for i, k := range keys {
		if k.Kind != expr.KCol {
			return nil
		}
		ids[i] = k.Col
	}
	return ids
}

func indexOf(ids []int, id int) int {
	for i, x := range ids {
		if x == id {
			return i
		}
	}
	return -1
}

// alignedOn reports, for a side hash-partitioned on dist keys, the join key
// positions those dist keys correspond to (nil if not partitioned on keys).
func alignedOn(d Dist, keys []*expr.Expr) []int {
	if d.Kind != DistHash || len(d.Keys) == 0 {
		return nil
	}
	ids := make([]int, len(keys))
	for i, k := range keys {
		ids[i] = -1
		if k.Kind == expr.KCol {
			ids[i] = k.Col
		}
	}
	pos := make([]int, len(d.Keys))
	for i, dk := range d.Keys {
		if pos[i] = indexOf(ids, dk); pos[i] < 0 {
			return nil
		}
	}
	return pos
}

func pick(keys []*expr.Expr, pos []int) []*expr.Expr {
	out := make([]*expr.Expr, len(pos))
	for i, p := range pos {
		out[i] = keys[p]
	}
	return out
}

func samePos(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// distribute assigns distribution properties bottom-up and inserts
// Exchange operators where the required data placement differs from the
// actual one. Join strategies are chosen by estimated network cost:
// co-located (same DISTKEY), shuffle one side, broadcast the build side, or
// shuffle both.
func (b *builder) distribute(n *Node) *Node {
	for i, in := range n.Inputs {
		n.Inputs[i] = b.distribute(in)
	}
	N := float64(b.opts.Workers)
	single := b.opts.Workers <= 1
	switch n.Kind {
	case KScan:
		// set by scanNode
	case KValues:
		n.Dist = Dist{Kind: DistSingle}
	case KFilter:
		n.Dist = n.Inputs[0].Dist
	case KProject:
		in := n.Inputs[0].Dist
		n.Dist = Dist{Kind: in.Kind}
		if in.Kind == DistHash {
			for _, k := range in.Keys {
				found := -1
				for i, e := range n.Exprs {
					if e.Kind == expr.KCol && e.Col == k {
						found = n.OutIDs[i]
					}
				}
				if found < 0 {
					n.Dist = Dist{Kind: DistAny}
					break
				}
				n.Dist.Keys = append(n.Dist.Keys, found)
			}
		}
	case KUnion:
		n.Dist = Dist{Kind: DistAny}
		anySingle := false
		for _, in := range n.Inputs {
			anySingle = anySingle || in.Dist.Kind == DistSingle
		}
		if anySingle {
			for i, in := range n.Inputs {
				if in.Dist.Kind != DistSingle {
					n.Inputs[i] = b.exchange(in, ExGather, nil)
				}
			}
			n.Dist = Dist{Kind: DistSingle}
		}
	case KJoin:
		b.distributeJoin(n, N, single)
	case KAgg:
		return b.distributeAgg(n, single)
	case KWindow:
		b.distributeWindow(n, single)
	case KSort:
		in := n.Inputs[0]
		if in.Dist.Kind == DistSingle {
			n.Dist = in.Dist
			return n
		}
		local := &Node{Kind: KSort, Inputs: []*Node{in}, Keys: n.Keys, Limit: n.Limit, Out: n.Out, OutIDs: n.OutIDs, EstRows: n.EstRows, Dist: in.Dist}
		n.Inputs = []*Node{b.exchange(local, ExGather, nil)}
		n.Dist = Dist{Kind: DistSingle}
	case KLimit:
		in := n.Inputs[0]
		if in.Dist.Kind == DistSingle {
			n.Dist = in.Dist
			return n
		}
		local := in
		if n.Limit >= 0 {
			local = &Node{Kind: KLimit, Inputs: []*Node{in}, Limit: n.Limit + n.Offset, Out: n.Out, OutIDs: n.OutIDs, EstRows: n.EstRows, Dist: in.Dist}
		}
		n.Inputs = []*Node{b.exchange(local, ExGather, nil)}
		n.Dist = Dist{Kind: DistSingle}
	}
	return n
}

func (b *builder) distributeJoin(n *Node, N float64, single bool) {
	p, bd := n.Inputs[0], n.Inputs[1]
	full := n.JoinType == JoinFull
	ps, bs := p.Dist.Kind == DistSingle, bd.Dist.Kind == DistSingle
	switch {
	case ps && bs:
		n.JoinDist, n.Dist = "local", p.Dist
		return
	case bs && !full:
		// build side computed on the coordinator: send it to every worker
		n.Inputs[1] = b.exchange(bd, ExBroadcast, nil)
		n.JoinDist, n.Dist = "broadcast build from coordinator", p.Dist
		return
	case ps || bs:
		if !ps {
			n.Inputs[0] = b.exchange(p, ExGather, nil)
		}
		if !bs {
			n.Inputs[1] = b.exchange(bd, ExGather, nil)
		}
		n.JoinDist, n.Dist = "gather to coordinator", Dist{Kind: DistSingle}
		return
	}
	if single {
		n.JoinDist, n.Dist = "local (1 worker)", p.Dist
		if full || n.JoinType == JoinLeft {
			n.Dist = Dist{Kind: DistAny}
		}
		return
	}
	// DISTSTYLE ALL build side: every worker scans a full copy.
	if !full && bd.Kind == KScan && bd.External == nil && b.manifestOf(bd).DistStyle == catalog.DistAll {
		bd.Replicated = true
		bd.Dist = Dist{Kind: DistReplicated}
		n.JoinDist, n.Dist = "replicated build (DISTSTYLE ALL)", p.Dist
		return
	}
	if !full && bd.Dist.Kind == DistReplicated {
		n.JoinDist, n.Dist = "broadcast", p.Dist
		return
	}
	if len(n.ProbeKeys) == 0 || n.NullAware {
		if full {
			n.Inputs[0] = b.exchange(p, ExGather, nil)
			n.Inputs[1] = b.exchange(bd, ExGather, nil)
			n.JoinDist, n.Dist = "gather to coordinator (full join without keys)", Dist{Kind: DistSingle}
			return
		}
		n.Inputs[1] = b.exchange(bd, ExBroadcast, nil)
		n.JoinDist, n.Dist = "broadcast build", p.Dist
		if len(n.ProbeKeys) == 0 {
			n.JoinDist = "broadcast (cross join)"
		}
		return
	}
	// A FULL join's output is no longer partitioned on the probe keys
	// (unmatched build rows have NULL probe columns).
	outDist := func(d Dist) Dist {
		if full {
			return Dist{Kind: DistAny}
		}
		return d
	}
	pPos := alignedOn(p.Dist, n.ProbeKeys)
	bPos := alignedOn(bd.Dist, n.BuildKeys)
	if pPos != nil && bPos != nil && samePos(pPos, bPos) {
		n.JoinDist, n.Dist = "co-located (DISTKEY)", outDist(p.Dist)
		return
	}
	P, B := p.EstRows, bd.EstRows
	type option struct {
		cost  float64
		apply func()
	}
	var opts []option
	if !full {
		opts = append(opts, option{B * (N - 1), func() {
			n.Inputs[1] = b.exchange(bd, ExBroadcast, nil)
			n.JoinDist, n.Dist = "broadcast build", p.Dist
		}})
	}
	opts = append(opts, option{(P + B) * (N - 1) / N, func() {
		n.Inputs[0] = b.exchange(p, ExHash, n.ProbeKeys)
		n.Inputs[1] = b.exchange(bd, ExHash, n.BuildKeys)
		n.JoinDist, n.Dist = "shuffle both", outDist(n.Inputs[0].Dist)
	}})
	if pPos != nil {
		opts = append(opts, option{B * (N - 1) / N, func() {
			n.Inputs[1] = b.exchange(bd, ExHash, pick(n.BuildKeys, pPos))
			n.JoinDist, n.Dist = "shuffle build to probe's DISTKEY", outDist(p.Dist)
		}})
	}
	if bPos != nil {
		opts = append(opts, option{P * (N - 1) / N, func() {
			n.Inputs[0] = b.exchange(p, ExHash, pick(n.ProbeKeys, bPos))
			n.JoinDist, n.Dist = "shuffle probe to build's DISTKEY", outDist(n.Inputs[0].Dist)
		}})
	}
	best := opts[0]
	for _, o := range opts[1:] {
		if o.cost < best.cost {
			best = o
		}
	}
	best.apply()
}

// distributeWindow puts every row of a window partition on one worker.
func (b *builder) distributeWindow(n *Node, single bool) {
	in := n.Inputs[0]
	if in.Dist.Kind == DistSingle || single {
		n.Dist = in.Dist
		return
	}
	if len(n.WinPartition) == 0 {
		n.Inputs[0] = b.exchange(in, ExGather, nil)
		n.Dist = Dist{Kind: DistSingle}
		return
	}
	if in.Dist.Kind == DistHash {
		ids := map[int]bool{}
		for _, e := range n.WinPartition {
			if e.Kind == expr.KCol {
				ids[e.Col] = true
			}
		}
		ok := true
		for _, k := range in.Dist.Keys {
			ok = ok && ids[k]
		}
		if ok {
			n.Dist = in.Dist
			return
		}
	}
	n.Inputs[0] = b.exchange(in, ExHash, n.WinPartition)
	n.Dist = n.Inputs[0].Dist
}

func (b *builder) manifestOf(scan *Node) *catalog.Manifest {
	for _, r := range b.sp.rels {
		if r.m != nil && r.key == scan.ManifestKey && r.table == scan.Table {
			return r.m
		}
	}
	return &catalog.Manifest{}
}

func (b *builder) distributeAgg(n *Node, single bool) *Node {
	in := n.Inputs[0]
	g := len(n.Groups)
	if in.Dist.Kind == DistSingle || single {
		n.Dist = Dist{Kind: in.Dist.Kind}
		if single && in.Dist.Kind != DistSingle {
			n.Dist = Dist{Kind: DistAny}
		}
		return n
	}
	if in.Dist.Kind == DistHash && g > 0 {
		groupIDs := make([]int, g)
		for i, e := range n.Groups {
			groupIDs[i] = -1
			if e.Kind == expr.KCol {
				groupIDs[i] = e.Col
			}
		}
		ok := true
		var outKeys []int
		for _, k := range in.Dist.Keys {
			i := indexOf(groupIDs, k)
			if i < 0 {
				ok = false
				break
			}
			outKeys = append(outKeys, n.OutIDs[i])
		}
		if ok {
			// Input already partitioned on a subset of the grouping
			// columns: aggregate locally, no shuffle needed.
			n.Dist = Dist{Kind: DistHash, Keys: outKeys}
			return n
		}
	}
	// Two-phase aggregation: partial on each worker, redistribute the
	// (much smaller) partial states, merge. DISTINCT aggregates send each
	// worker's distinct values per group as state rows.
	partial := &Node{Kind: KAgg, AggMode: AggPartial, Inputs: []*Node{in}, Groups: n.Groups, Aggs: n.Aggs,
		Limit: -1, EstRows: n.EstRows * float64(b.opts.Workers), Dist: in.Dist}
	for i, e := range n.Groups {
		partial.Out = append(partial.Out, n.Out[i])
		partial.OutIDs = append(partial.OutIDs, b.newID(n.Out[i].Name, e.T, -1, -1))
	}
	for _, a := range n.Aggs {
		for si, t := range a.StateTypes() {
			name := fmt.Sprintf("%s#state%d", a, si)
			partial.Out = append(partial.Out, types.Column{Name: name, Type: t})
			partial.OutIDs = append(partial.OutIDs, b.newID(name, t, -1, -1))
		}
	}
	final := &Node{Kind: KAgg, AggMode: AggFinal, Aggs: n.Aggs, Out: n.Out, OutIDs: n.OutIDs, EstRows: n.EstRows, Limit: -1}
	var keys []*expr.Expr
	for i := 0; i < g; i++ {
		c := expr.Col(partial.OutIDs[i], partial.Out[i].Type, partial.Out[i].Name)
		keys = append(keys, c)
		final.Groups = append(final.Groups, c)
	}
	if g > 0 {
		final.Inputs = []*Node{b.exchange(partial, ExHash, keys)}
		final.Dist = Dist{Kind: DistHash, Keys: append([]int(nil), n.OutIDs[:g]...)}
	} else {
		final.Inputs = []*Node{b.exchange(partial, ExGather, nil)}
		final.Dist = Dist{Kind: DistSingle}
	}
	return final
}

// finalize rewrites column ids into input positions, bottom-up, and puts a
// Gather on top if the result is not already on the coordinator.
func finalize(root *Node) error {
	return finalizeNode(root)
}

func posMap(ids []int) map[int]int {
	m := make(map[int]int, len(ids))
	for i, id := range ids {
		m[id] = i
	}
	return m
}

func remap(e *expr.Expr, m map[int]int, err *error) *expr.Expr {
	if e == nil {
		return nil
	}
	return e.Remap(func(id int) int {
		p, ok := m[id]
		if !ok && *err == nil {
			*err = fmt.Errorf("internal planner error: column %d not available", id)
		}
		return p
	})
}

func remapAll(es []*expr.Expr, m map[int]int, err *error) []*expr.Expr {
	out := make([]*expr.Expr, len(es))
	for i, e := range es {
		out[i] = remap(e, m, err)
	}
	return out
}

func finalizeNode(n *Node) error {
	for _, in := range n.Inputs {
		if err := finalizeNode(in); err != nil {
			return err
		}
	}
	var err error
	switch n.Kind {
	case KScan:
		n.Filter = remap(n.Filter, posMap(n.OutIDs), &err)
	case KFilter:
		n.Pred = remap(n.Pred, posMap(n.Inputs[0].OutIDs), &err)
	case KProject:
		n.Exprs = remapAll(n.Exprs, posMap(n.Inputs[0].OutIDs), &err)
	case KJoin:
		n.ProbeKeys = remapAll(n.ProbeKeys, posMap(n.Inputs[0].OutIDs), &err)
		n.BuildKeys = remapAll(n.BuildKeys, posMap(n.Inputs[1].OutIDs), &err)
		both := posMap(append(append([]int{}, n.Inputs[0].OutIDs...), n.Inputs[1].OutIDs...))
		n.Residual = remap(n.Residual, both, &err)
		n.MarkCond = remap(n.MarkCond, both, &err)
	case KWindow:
		m := posMap(n.Inputs[0].OutIDs)
		n.WinPartition = remapAll(n.WinPartition, m, &err)
		keys := make([]SortKey, len(n.Keys))
		for i, k := range n.Keys {
			keys[i] = SortKey{Expr: remap(k.Expr, m, &err), Desc: k.Desc, NullsFirst: k.NullsFirst}
		}
		n.Keys = keys
		fs := make([]WinCall, len(n.WinFuncs))
		for i, f := range n.WinFuncs {
			fs[i] = f
			fs[i].Args = remapAll(f.Args, m, &err)
		}
		n.WinFuncs = fs
	case KAgg:
		m := posMap(n.Inputs[0].OutIDs)
		n.Groups = remapAll(n.Groups, m, &err)
		aggs := make([]AggCall, len(n.Aggs))
		for i, a := range n.Aggs {
			aggs[i] = a
			if n.AggMode == AggFinal || n.AggMode == AggMerge {
				aggs[i].Arg = nil
				if len(a.Order) > 0 {
					// only the directions are needed to finish
					aggs[i].Order = make([]SortKey, len(a.Order))
					for k, o := range a.Order {
						aggs[i].Order[k] = SortKey{Desc: o.Desc, NullsFirst: o.NullsFirst}
					}
				}
			} else {
				aggs[i].Arg = remap(a.Arg, m, &err)
				if len(a.Order) > 0 {
					aggs[i].Order = make([]SortKey, len(a.Order))
					for k, o := range a.Order {
						aggs[i].Order[k] = SortKey{Expr: remap(o.Expr, m, &err), Desc: o.Desc, NullsFirst: o.NullsFirst}
					}
				}
			}
		}
		n.Aggs = aggs
	case KSort:
		m := posMap(n.Inputs[0].OutIDs)
		keys := make([]SortKey, len(n.Keys))
		for i, k := range n.Keys {
			keys[i] = SortKey{Expr: remap(k.Expr, m, &err), Desc: k.Desc, NullsFirst: k.NullsFirst}
		}
		n.Keys = keys
	case KExchange:
		n.ExKeys = remapAll(n.ExKeys, posMap(n.Inputs[0].OutIDs), &err)
	}
	if err != nil {
		return err
	}
	own := posMap(n.OutIDs)
	var dk []int
	for _, k := range n.Dist.Keys {
		if p, ok := own[k]; ok {
			dk = append(dk, p)
		}
	}
	if len(dk) != len(n.Dist.Keys) {
		n.Dist = Dist{Kind: DistAny}
	} else {
		n.Dist.Keys = dk
	}
	return nil
}

// ---- fragments ----

// Fragment is a piece of a distributed plan between exchanges. Worker
// fragments run on every worker; coordinator fragments run once on the
// coordinator: the root (no sink) produces the query result, others send
// coordinator-computed data to the workers.
type Fragment struct {
	ID          int          `json:"id"`
	Root        *Node        `json:"root"`
	Coordinator bool         `json:"coordinator"`
	SinkKind    ExchangeKind `json:"sink_kind,omitempty"` // "" = query result
	SinkExID    int          `json:"sink_ex_id,omitempty"`
	SinkKeys    []*expr.Expr `json:"sink_keys,omitempty"`
}

// IsRoot reports whether f is the coordinator fragment producing the result.
func (f *Fragment) IsRoot() bool { return f.Coordinator && f.SinkKind == "" }

// WithGather adds the final Gather if the plan's result is distributed.
func WithGather(root *Node) *Node {
	if root.Dist.Kind == DistSingle {
		return root
	}
	return &Node{Kind: KExchange, Inputs: []*Node{root}, ExKind: ExGather, Out: root.Out, EstRows: root.EstRows, Dist: Dist{Kind: DistSingle}, Limit: -1}
}

// Fragments cuts a finalized plan at its exchanges.
func Fragments(root *Node, workers int) []*Fragment {
	root = WithGather(root)
	var frags []*Fragment
	nextEx := 1
	var cut func(n *Node) *Node
	cut = func(n *Node) *Node {
		for i, in := range n.Inputs {
			n.Inputs[i] = cut(in)
		}
		if n.Kind != KExchange {
			return n
		}
		id := nextEx
		nextEx++
		// An exchange whose input lives on the coordinator (e.g. a
		// broadcast of a small aggregated subquery) is sent by a
		// coordinator fragment: one sender.
		onCoord := n.Inputs[0].Dist.Kind == DistSingle
		senders := workers
		if onCoord {
			senders = 1
		}
		frags = append(frags, &Fragment{ID: len(frags) + 1, Root: n.Inputs[0], SinkKind: n.ExKind, SinkExID: id, SinkKeys: n.ExKeys, Coordinator: onCoord})
		return &Node{Kind: KRecv, ExID: id, ExKind: n.ExKind, Senders: senders, Out: n.Out, EstRows: n.EstRows, Dist: n.Dist, Limit: -1}
	}
	r := cut(root)
	frags = append(frags, &Fragment{ID: len(frags) + 1, Root: r, Coordinator: true})
	return frags
}

// CodegenEligible is installed by the codegen package; it reports whether
// an aggregation pipeline can be compiled to native code.
var CodegenEligible func(agg *Node) bool

func markCodegen(n *Node) {
	n.Walk(func(x *Node) {
		if x.Kind == KAgg && (x.AggMode == AggComplete || x.AggMode == AggPartial) && CodegenEligible != nil && !readsSlice(x) && CodegenEligible(x) {
			x.Codegen = true
		}
	})
}

// readsSlice reports whether a scan under n produces the SLICE_NUM()
// pseudo-column (compiled pipelines read only stored columns).
func readsSlice(n *Node) bool {
	found := false
	n.Walk(func(x *Node) {
		if x.Kind == KScan {
			for _, c := range x.ScanCols {
				if c == SliceCol {
					found = true
				}
			}
		}
	})
	return found
}
