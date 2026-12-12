package plan

import (
	"errors"
	"fmt"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// apply is a subquery turned into a join with the current query: a
// semi/anti join filtering rows, a mark join adding a boolean column, or a
// left join adding a correlated scalar subquery's value.
type apply struct {
	post      bool // attach above the aggregation
	jt        JoinType
	build     *Node
	pk, bk    []*expr.Expr
	residual  *expr.Expr
	markCond  *expr.Expr
	nullAware bool
	markID    int
	dom       *Node // the subquery's correlation domain, computed from the plan it joins
}

// subResult is a planned subquery and its correlation with this query.
type subResult struct {
	root        *Node
	items       []int
	eqOuter     []*expr.Expr // equality correlation: outer side ...
	eqInner     []*expr.Expr // ... = column of root
	others      []*expr.Expr // other correlated conjuncts (root + outer columns)
	aggregate   bool
	present     int
	emptyItem   *expr.Expr
	emptyHaving *expr.Expr
	dom         *Node
}

func (s *subResult) correlated() bool { return len(s.eqOuter) > 0 || len(s.others) > 0 }

// planSub builds a subquery with this builder as its outer query: first
// with the simple decorrelation (correlated WHERE conjuncts become join
// conditions), and when the subquery's shape needs more, in domain mode.
// With post set the subquery is joined above this query's aggregation.
func (b *builder) planSub(sel *sql.Select, exists bool, post *postAgg) (*subResult, error) {
	r, err := b.planSubMode(sel, exists, post, false)
	var ce *corrError
	if errors.As(err, &ce) {
		r, err = b.planSubMode(sel, exists, post, true)
	}
	return r, err
}

func (b *builder) planSubMode(sel *sql.Select, exists bool, post *postAgg, domain bool) (*subResult, error) {
	if exists && !selectAggregates(sel) {
		// EXISTS ignores the select list (and ORDER BY / LIMIT)
		cp := *sel
		cp.Items = []sql.SelectItem{{Expr: &sql.Node{Kind: sql.NLit, Val: types.IntValue(1)}}}
		cp.OrderBy, cp.Limit, cp.Distinct = nil, -1, false
		sel = &cp
	}
	sb := newBuilder(b.ctx, b.res, b.opts, b.sp, b)
	sb.domainMode = domain
	root, err := sb.build(sel)
	if err != nil {
		return nil, err
	}
	r := &subResult{root: root, items: sb.itemIDs, present: sb.presentID, emptyItem: sb.emptyItem,
		emptyHaving: sb.emptyHaving, aggregate: sb.presentID >= 0, dom: sb.domNode}
	switch {
	case len(sb.doms) > 0:
		for _, d := range sb.doms {
			r.eqOuter = append(r.eqOuter, nullSafe(b.col(d.outer))...)
			r.eqInner = append(r.eqInner, nullSafe(sb.col(d.out))...)
		}
	case len(sb.corrEqs) > 0:
		for _, c := range sb.corrEqs {
			r.eqOuter = append(r.eqOuter, c.outer)
			r.eqInner = append(r.eqInner, sb.col(c.outID))
		}
	default:
		remap := func(e *expr.Expr) *expr.Expr {
			return e.Remap(func(id int) int {
				if o, ok := sb.corrOut[id]; ok {
					return o
				}
				return id
			})
		}
		for _, p := range sb.corrPreds {
			if inner, outer, ok := sb.splitCorrEq(p); ok {
				r.eqOuter = append(r.eqOuter, outer)
				r.eqInner = append(r.eqInner, remap(inner))
				continue
			}
			r.others = append(r.others, remap(p))
		}
	}
	if post != nil {
		// the subquery joins the aggregation's output: outer references
		// must be GROUP BY columns
		for i, e := range r.eqOuter {
			if r.eqOuter[i], err = b.postMap(e); err != nil {
				return nil, err
			}
		}
		for i, e := range r.others {
			if r.others[i], err = b.postMap(e); err != nil {
				return nil, err
			}
		}
		if r.dom != nil {
			for i, e := range r.dom.Groups {
				if r.dom.Groups[i], err = b.postMap(e); err != nil {
					return nil, err
				}
			}
		}
	}
	return r, nil
}

func selectAggregates(sel *sql.Select) bool {
	if len(sel.GroupBy) > 0 || sel.Having != nil {
		return true
	}
	for _, it := range sel.Items {
		if it.Expr != nil && it.Expr.HasAgg() {
			return true
		}
	}
	return false
}

// keysOf casts equality pairs to common types.
func keysOf(outer, inner []*expr.Expr) (pk, bk []*expr.Expr, err error) {
	for i := range outer {
		t, err := expr.CommonType(outer[i].T, inner[i].T)
		if err != nil {
			return nil, nil, err
		}
		pk = append(pk, expr.Cast(outer[i], t))
		bk = append(bk, expr.Cast(inner[i], t))
	}
	return pk, bk, nil
}

// topLevelSubquery turns a WHERE conjunct [NOT] EXISTS (...) or
// x IN (...) into a semi/anti join. It reports false for other conjuncts.
func (b *builder) topLevelSubquery(c *sql.Node) (bool, error) {
	var sub *sql.Select
	jt := JoinSemi
	var in *sql.Node
	switch {
	case c.Kind == sql.NExists:
		sub = c.Sub
	case c.Kind == sql.NUnary && c.Op == "NOT" && c.Args[0].Kind == sql.NExists:
		sub, jt = c.Args[0].Sub, JoinAnti
	case c.Kind == sql.NIn && c.Sub != nil && !c.Neg:
		sub, in = c.Sub, c
	default:
		return false, nil
	}
	r, err := b.planSub(sub, in == nil, nil)
	if err != nil {
		return false, err
	}
	if in == nil && r.aggregate {
		// EXISTS over an ungrouped correlated aggregate: bind as a value
		return false, nil
	}
	a := &apply{jt: jt, build: r.root, markID: -1, dom: r.dom}
	outer, inner := r.eqOuter, r.eqInner
	if in != nil {
		x, item, err := b.inOperands(in, r, nil)
		if err != nil {
			return false, err
		}
		outer, inner = append(append([]*expr.Expr{}, outer...), x), append(append([]*expr.Expr{}, inner...), item)
	}
	if a.pk, a.bk, err = keysOf(outer, inner); err != nil {
		return false, err
	}
	a.residual = expr.AndAll(r.others)
	if in == nil && !r.correlated() {
		a.build = limitOne(r.root)
	}
	b.applies = append(b.applies, a)
	return true, nil
}

func limitOne(n *Node) *Node {
	return &Node{Kind: KLimit, Inputs: []*Node{n}, Out: n.Out, OutIDs: n.OutIDs, Limit: 1, EstRows: 1}
}

func (b *builder) inOperands(in *sql.Node, r *subResult, post *postAgg) (*expr.Expr, *expr.Expr, error) {
	if len(r.items) != 1 {
		return nil, nil, fmt.Errorf("subquery has too many columns")
	}
	x, err := b.bind(in.Args[0], post)
	if err != nil {
		return nil, nil, err
	}
	return x, b.col(r.items[0]), nil
}

// existsMark binds EXISTS (...) as a mark join's boolean column.
func (b *builder) existsMark(sub *sql.Select, post *postAgg) (*expr.Expr, error) {
	r, err := b.planSub(sub, true, post)
	if err != nil {
		return nil, err
	}
	if r.aggregate {
		// An ungrouped aggregate returns a row for every outer row unless
		// HAVING rejects it: join the groups that exist and decide the
		// others by HAVING over an empty group.
		a := &apply{post: post != nil, jt: JoinLeft, build: r.root, markID: -1, dom: r.dom}
		if a.pk, a.bk, err = keysOf(r.eqOuter, r.eqInner); err != nil {
			return nil, err
		}
		b.applies = append(b.applies, a)
		for _, id := range r.root.OutIDs {
			b.applyIDs[id] = true
		}
		empty := expr.Const(types.BoolValue(true))
		if r.emptyHaving != nil {
			empty = &expr.Expr{Kind: expr.KFunc, Name: "coalesce", T: types.Bool, Args: []*expr.Expr{r.emptyHaving, expr.Const(types.BoolValue(false))}}
		}
		isNull := &expr.Expr{Kind: expr.KUnary, Op: expr.IsNull, T: types.Bool, Args: []*expr.Expr{b.col(r.present)}}
		return makeCase([]*expr.Expr{isNull}, []*expr.Expr{empty}, expr.Const(types.BoolValue(true)))
	}
	a := &apply{post: post != nil, jt: JoinMark, build: r.root, dom: r.dom}
	if a.pk, a.bk, err = keysOf(r.eqOuter, r.eqInner); err != nil {
		return nil, err
	}
	a.residual = expr.AndAll(r.others)
	if !r.correlated() {
		a.build = limitOne(r.root)
	}
	return b.addMark(a, "exists"), nil
}

func (b *builder) addMark(a *apply, name string) *expr.Expr {
	a.markID = b.newID(name, types.Bool, -1, -1)
	b.applyIDs[a.markID] = true
	b.applies = append(b.applies, a)
	return b.col(a.markID)
}

// inMark binds x [NOT] IN (subquery) as a mark join: uncorrelated
// subqueries hash on x with NULL-aware semantics; correlated ones hash on
// the correlation and test x = item with 3-valued logic.
func (b *builder) inMark(n *sql.Node, post *postAgg) (*expr.Expr, error) {
	r, err := b.planSub(n.Sub, false, post)
	if err != nil {
		return nil, err
	}
	x, item, err := b.inOperands(n, r, post)
	if err != nil {
		return nil, err
	}
	a := &apply{post: post != nil, jt: JoinMark, build: r.root, dom: r.dom}
	if r.correlated() {
		if a.pk, a.bk, err = keysOf(r.eqOuter, r.eqInner); err != nil {
			return nil, err
		}
		a.residual = expr.AndAll(r.others)
		if a.markCond, err = expr.NewBin(expr.Eq, x, item); err != nil {
			return nil, err
		}
	} else {
		if a.pk, a.bk, err = keysOf([]*expr.Expr{x}, []*expr.Expr{item}); err != nil {
			return nil, err
		}
		a.nullAware = true
	}
	m := b.addMark(a, "in")
	if n.Neg {
		return notExpr(m), nil
	}
	return m, nil
}

// scalarSubquery binds (SELECT ...) used as a value. Uncorrelated ones are
// evaluated once while planning; correlated ones become a left join with
// the subquery grouped by its correlation columns.
func (b *builder) scalarSubquery(sub *sql.Select, post *postAgg) (*expr.Expr, error) {
	r, err := b.planSub(sub, false, post)
	if err != nil {
		return nil, err
	}
	if len(r.others) > 0 {
		// non-equality correlation: the domain keys the join instead
		if r, err = b.planSubMode(sub, false, post, true); err != nil {
			return nil, err
		}
	}
	if len(r.items) != 1 {
		return nil, fmt.Errorf("subquery must return only one column")
	}
	itemT := r.root.Out[0].Type
	if !r.correlated() {
		if b.opts.Subquery == nil {
			if b.opts.Estimate {
				return expr.Const(types.NullValue(itemT)), nil
			}
			return nil, fmt.Errorf("scalar subqueries need an evaluator")
		}
		v, err := b.opts.Subquery(b.ctx, sub)
		if err != nil {
			return nil, err
		}
		if v.Null {
			v = types.NullValue(itemT)
		}
		return expr.Cast(expr.Const(v), itemT), nil
	}
	a := &apply{post: post != nil, jt: JoinLeft, markID: -1, dom: r.dom}
	item := b.col(r.items[0])
	if r.aggregate {
		a.build = r.root
		if a.pk, a.bk, err = keysOf(r.eqOuter, r.eqInner); err != nil {
			return nil, err
		}
		b.applies = append(b.applies, a)
		for _, id := range r.root.OutIDs {
			b.applyIDs[id] = true
		}
		present := b.col(r.present)
		isNull := &expr.Expr{Kind: expr.KUnary, Op: expr.IsNull, T: types.Bool, Args: []*expr.Expr{present}}
		return makeCase([]*expr.Expr{isNull}, []*expr.Expr{r.emptyItem}, item)
	}
	// Not aggregated: group by the correlation columns, keeping the value
	// and a row count so a second row raises an error.
	agg := &Node{Kind: KAgg, Inputs: []*Node{r.root}, AggMode: AggComplete, Limit: -1, EstRows: r.root.EstRows}
	for _, k := range r.eqInner {
		agg.Groups = append(agg.Groups, k)
		agg.Out = append(agg.Out, types.Column{Name: k.String(), Type: k.T})
		agg.OutIDs = append(agg.OutIDs, b.newID(k.String(), k.T, -1, -1))
	}
	agg.Aggs = []AggCall{{Func: "max", Arg: item, T: item.T, InT: item.T}, {Func: "count", T: types.Int64}}
	for _, ac := range agg.Aggs {
		agg.Out = append(agg.Out, types.Column{Name: ac.String(), Type: ac.T})
		agg.OutIDs = append(agg.OutIDs, b.newID(ac.String(), ac.T, -1, -1))
	}
	g := len(r.eqInner)
	var inner []*expr.Expr
	for i := 0; i < g; i++ {
		inner = append(inner, b.col(agg.OutIDs[i]))
	}
	a.build = agg
	if a.pk, a.bk, err = keysOf(r.eqOuter, inner); err != nil {
		return nil, err
	}
	b.applies = append(b.applies, a)
	for _, id := range agg.OutIDs {
		b.applyIDs[id] = true
	}
	val, cnt := b.col(agg.OutIDs[g]), b.col(agg.OutIDs[g+1])
	return &expr.Expr{Kind: expr.KFunc, Name: "__single", T: val.T, Args: []*expr.Expr{cnt, val}}, nil
}

// attachApplies joins the pending subqueries of one stage onto root.
func (b *builder) attachApplies(root *Node, post bool) *Node {
	for _, a := range b.applies {
		if a.post != post {
			continue
		}
		if a.dom != nil {
			a.dom.domSrc = root
		}
		j := &Node{Kind: KJoin, JoinType: a.jt, Inputs: []*Node{root, a.build}, ProbeKeys: a.pk, BuildKeys: a.bk,
			Residual: a.residual, MarkCond: a.markCond, NullAware: a.nullAware, Limit: -1}
		j.Out = append(j.Out, root.Out...)
		j.OutIDs = append(j.OutIDs, root.OutIDs...)
		switch {
		case a.jt.OutputsBuild():
			j.Out = append(j.Out, a.build.Out...)
			j.OutIDs = append(j.OutIDs, a.build.OutIDs...)
		case a.jt == JoinMark:
			j.Out = append(j.Out, types.Column{Name: b.sp.cols[a.markID].name, Type: types.Bool})
			j.OutIDs = append(j.OutIDs, a.markID)
		}
		switch a.jt {
		case JoinSemi, JoinAnti:
			j.EstRows = max(1, root.EstRows/2)
		default:
			j.EstRows = root.EstRows
		}
		root = j
	}
	return root
}

// ---- window functions ----

func (b *builder) bindWindow(n *sql.Node, post *postAgg) (*expr.Expr, error) {
	if !b.winOK {
		return nil, fmt.Errorf("window functions are only allowed in the select list and ORDER BY")
	}
	b.winOK = false
	defer func() { b.winOK = true }()
	call := WinCall{Func: n.Name, Name: n.String(), Star: n.Star, IgnoreNulls: n.IgnoreNulls, FromLast: n.FromLast}
	if n.IgnoreNulls {
		call.Name += " IGNORE NULLS"
	}
	if CollectFuncs[n.Name] {
		return b.bindCollectWindow(n, post, call)
	}
	if n.Distinct {
		return nil, fmt.Errorf("DISTINCT is not supported in window functions")
	}
	var args []*expr.Expr
	for _, a := range n.Args {
		e, err := b.bind(a, post)
		if err != nil {
			return nil, err
		}
		args = append(args, e)
	}
	constInt := func(i int) (int64, error) {
		if i >= len(args) {
			return 0, nil
		}
		a := args[i]
		if a.Kind != expr.KConst || a.T != types.Int64 || a.Val.Null || a.Val.I < 0 {
			return 0, fmt.Errorf("%s: argument %d must be a non-negative integer constant", n.Name, i+1)
		}
		return a.Val.I, nil
	}
	switch {
	case n.Name == "row_number" || n.Name == "rank" || n.Name == "dense_rank":
		call.T = types.Int64
	case n.Name == "percent_rank" || n.Name == "cume_dist":
		call.T = types.Float64
	case n.Name == "ntile":
		k, err := constInt(0)
		if err != nil || len(args) != 1 || k == 0 {
			return nil, fmt.Errorf("ntile expects a positive integer constant")
		}
		call.T = types.Int64
	case n.Name == "lag" || n.Name == "lead":
		if len(args) < 1 || len(args) > 3 {
			return nil, fmt.Errorf("%s expects 1 to 3 arguments", n.Name)
		}
		if _, err := constInt(1); err != nil {
			return nil, err
		}
		call.T = args[0].T
		if len(args) == 3 {
			t, err := expr.CommonType(args[0].T, args[2].T)
			if err != nil {
				return nil, err
			}
			call.T = t
			args[2] = expr.Cast(args[2], t)
		}
		args[0] = expr.Cast(args[0], call.T)
	case n.Name == "first_value" || n.Name == "last_value":
		if len(args) != 1 {
			return nil, fmt.Errorf("%s expects one argument", n.Name)
		}
		call.T = args[0].T
	case n.Name == "nth_value":
		k, err := constInt(1)
		if err != nil || len(args) != 2 || k == 0 {
			return nil, fmt.Errorf("nth_value expects an expression and a positive integer constant")
		}
		call.T = args[0].T
	case sql.AggFuncs[n.Name]:
		if n.Star {
			if n.Name != "count" {
				return nil, fmt.Errorf("%s(*) is not supported", n.Name)
			}
			call.T = types.Int64
			break
		}
		if len(args) != 1 {
			return nil, fmt.Errorf("%s expects one argument", n.Name)
		}
		switch n.Name {
		case "count":
			call.T = types.Int64
		case "sum":
			if !args[0].T.IsNumeric() {
				return nil, fmt.Errorf("sum requires a numeric argument")
			}
			call.T = args[0].T
			if call.T.IsDecimal() {
				call.T = types.Decimal(types.MaxDecimalPrecision, call.T.Scale())
			}
		case "avg":
			if !args[0].T.IsNumeric() {
				return nil, fmt.Errorf("avg requires a numeric argument")
			}
			call.T = types.Float64
			switch {
			case args[0].T.IsDecimal():
				call.T = types.Decimal(types.MaxDecimalPrecision, args[0].T.Scale())
			case args[0].T == types.Int64:
				call.T = types.Int64 // BIGINT, the quotient truncated
			}
		default:
			call.T = args[0].T
		}
	default:
		return nil, fmt.Errorf("unknown window function %s", n.Name)
	}
	call.Args = args
	return b.addWindow(n, post, call)
}

// bindCollectWindow binds LISTAGG, MEDIAN and PERCENTILE_* used with OVER.
func (b *builder) bindCollectWindow(n *sql.Node, post *postAgg, call WinCall) (*expr.Expr, error) {
	var agg AggCall
	if err := BindCollect(n, &agg, func(x *sql.Node) (*expr.Expr, error) { return b.bind(x, post) }); err != nil {
		return nil, err
	}
	call.T = agg.T
	call.Args = []*expr.Expr{agg.Arg}
	for _, k := range agg.Order {
		call.Args = append(call.Args, k.Expr)
	}
	agg.Arg = nil
	keys := make([]SortKey, len(agg.Order))
	for i, k := range agg.Order {
		keys[i] = SortKey{Desc: k.Desc, NullsFirst: k.NullsFirst}
	}
	agg.Order = keys
	call.Collect = &agg
	call.Func = "collect:" + n.Name
	return b.addWindow(n, post, call)
}

// addWindow binds a window call's frame, partition and order and adds it
// to the query's window functions.
func (b *builder) addWindow(n *sql.Node, post *postAgg, call WinCall) (*expr.Expr, error) {
	w := n.Over
	args := call.Args
	// frame
	f := w.Frame
	switch {
	case f != nil:
		call.Rows = f.Rows
		call.Start, call.StartN, call.End, call.EndN = f.Start.Kind, f.Start.N, f.End.Kind, f.End.N
		if call.Start == sql.UnboundedFollowing || call.End == sql.UnboundedPreceding {
			return nil, fmt.Errorf("invalid window frame")
		}
	case len(w.OrderBy) > 0:
		call.Start, call.End = sql.UnboundedPreceding, sql.CurrentRow
	default:
		call.Rows, call.Start, call.End = true, sql.UnboundedPreceding, sql.UnboundedFollowing
	}
	var part []*expr.Expr
	spec := ""
	for _, p := range w.PartitionBy {
		e, err := b.bind(p, post)
		if err != nil {
			return nil, err
		}
		part = append(part, e)
		spec += "p:" + exprKey(e) + ";"
	}
	off := func(k string) bool { return k == sql.Preceding || k == sql.Following }
	rangeOff := !call.Rows && (off(call.Start) || off(call.End))
	var order []SortKey
	for _, o := range w.OrderBy {
		e, err := b.bind(o.Expr, post)
		if err != nil {
			return nil, err
		}
		if rangeOff && !e.T.IsNumeric() {
			return nil, fmt.Errorf("RANGE with an offset requires a numeric ORDER BY key")
		}
		order = append(order, SortKey{Expr: e, Desc: o.Desc, NullsFirst: o.NullsFirst()})
		spec += fmt.Sprintf("o:%s:%v:%v;", exprKey(e), o.Desc, o.NullsFirst())
	}
	if rangeOff && len(order) != 1 {
		return nil, fmt.Errorf("RANGE with an offset requires exactly one ORDER BY key")
	}
	key := spec + "|" + call.Name + "|" + call.Func + fmt.Sprintf("|%v|%s|%d|%s|%d|%v|%v|%v|", call.Rows, call.Start, call.StartN, call.End, call.EndN, call.Star, call.IgnoreNulls, call.FromLast)
	for _, a := range args {
		key += exprKey(a) + ","
	}
	if i, ok := b.winKey[key]; ok {
		return b.col(b.wins[i].id), nil
	}
	wc := &winCall{spec: spec, partition: part, order: order, call: call, id: b.newID(call.Name, call.T, -1, -1)}
	b.winKey[key] = len(b.wins)
	b.wins = append(b.wins, wc)
	return b.col(wc.id), nil
}

// windowNodes adds one Window node per distinct (PARTITION BY, ORDER BY).
func (b *builder) windowNodes(root *Node) *Node {
	done := map[string]bool{}
	for _, w := range b.wins {
		if done[w.spec] {
			continue
		}
		done[w.spec] = true
		// in a correlated subquery, windows are per outer row
		var part []*expr.Expr
		for i := range b.doms {
			part = append(part, b.domainRef(i))
		}
		part = append(part, w.partition...)
		n := &Node{Kind: KWindow, Inputs: []*Node{root}, WinPartition: part, Keys: w.order, Limit: -1, EstRows: root.EstRows}
		n.Out = append(n.Out, root.Out...)
		n.OutIDs = append(n.OutIDs, root.OutIDs...)
		for _, x := range b.wins {
			if x.spec == w.spec {
				n.WinFuncs = append(n.WinFuncs, x.call)
				n.Out = append(n.Out, types.Column{Name: x.call.Name, Type: x.call.T})
				n.OutIDs = append(n.OutIDs, x.id)
			}
		}
		root = n
	}
	return root
}
