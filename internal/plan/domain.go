package plan

import (
	"fmt"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// General decorrelation ("domain mode"). A correlated subquery is planned
// as a function of the distinct values D of the outer columns it uses:
// every outer reference binds to a column of D, which joins the
// subquery's FROM like any other relation, so outer references may appear
// anywhere (select list, HAVING, JOIN ... ON, nested subqueries, under
// GROUP BY / LIMIT / window functions). Aggregations group by D's columns
// and the subquery outputs them; the enclosing query joins the result back
// on them with NULL-safe keys. D itself is computed from a copy of the
// enclosing query's plan below the join (see fillDomains).
//
// A reference two levels out first makes the middle query a domain-mode
// subquery of its own outer query; the innermost one then refers to the
// middle query's domain column, one level out.

// domainCol returns the domain column standing for outer column outerID,
// adding it on first use.
func (b *builder) domainCol(outerID int, alloc bool) int {
	for _, d := range b.doms {
		if d.outer == outerID {
			return d.id
		}
	}
	if !alloc {
		return -1
	}
	if b.domRel < 0 {
		b.domNode = &Node{Kind: KAgg, AggMode: AggComplete, Limit: -1, EstRows: 100}
		r := &rel{alias: "", table: "(correlation domain)", ids: map[int]int{}, sub: b.domNode, domain: true}
		b.domRel = len(b.rels)
		b.rels = append(b.rels, r)
		b.sp.rels = append(b.sp.rels, r)
	}
	r := b.rels[b.domRel]
	c := b.sp.cols[outerID]
	k := len(r.cols)
	r.cols = append(r.cols, types.Column{Name: c.name, Type: c.t})
	b.domNode.Groups = append(b.domNode.Groups, b.outer.col(outerID))
	b.domNode.Out = append(b.domNode.Out, types.Column{Name: c.name, Type: c.t})
	b.domNode.OutIDs = append(b.domNode.OutIDs, b.newID(c.name, c.t, -1, -1))
	id := b.newID(c.name, c.t, b.domRel, k)
	r.ids[k] = id
	b.doms = append(b.doms, domCol{outer: outerID, id: id, gid: -1, out: -1})
	if b.aggregating {
		b.groupDomain(len(b.doms) - 1)
	}
	return id
}

// groupDomain makes domain column i a grouping key.
func (b *builder) groupDomain(i int) {
	d := &b.doms[i]
	if d.gid >= 0 {
		return
	}
	b.groups = append(b.groups, b.col(d.id))
	d.gid = b.newID(b.sp.cols[d.id].name, b.sp.cols[d.id].t, -1, -1)
	b.gIDs = append(b.gIDs, d.gid)
}

// domainRef is domain column i as seen above the aggregation.
func (b *builder) domainRef(i int) *expr.Expr {
	if d := b.doms[i]; d.gid >= 0 {
		return b.col(d.gid)
	}
	return b.col(b.doms[i].id)
}

// placeDomain puts the domain relation first when a JOIN ... ON condition
// uses it (so it is joined before the outer joins that need it); otherwise
// it is cross joined last.
func (b *builder) placeDomain(on [][]*expr.Expr) ([][]*expr.Expr, error) {
	if b.domRel < 0 {
		return on, nil
	}
	used := false
	bit := uint64(1) << uint(b.domRel)
	for _, cs := range on {
		for _, c := range cs {
			if b.relsOf(c)&bit != 0 {
				used = true
			}
		}
	}
	if !used || b.domRel == 0 {
		return on, nil
	}
	for _, r := range b.rels {
		if r.join == "right" || r.join == "full" {
			return nil, fmt.Errorf("outer column references in the ON clause of a RIGHT or FULL JOIN are not supported")
		}
	}
	d := b.domRel
	rels := append([]*rel{b.rels[d]}, b.rels[:d]...)
	rels = append(rels, b.rels[d+1:]...)
	for i := range b.sp.cols {
		c := &b.sp.cols[i]
		if c.owner != b || c.rel < 0 {
			continue
		}
		switch {
		case c.rel == d:
			c.rel = 0
		case c.rel < d:
			c.rel++
		}
	}
	b.rels = rels
	b.domRel = 0
	on2 := append([][]*expr.Expr{nil}, on[:d]...)
	return append(on2, on[d+1:]...), nil
}

// domainLimit applies LIMIT n per domain value: row_number() over the
// domain columns (ordered by the ORDER BY keys) <= n.
func (b *builder) domainLimit(root *Node, keys []SortKey, limit, offset int) *Node {
	w := &Node{Kind: KWindow, Inputs: []*Node{root}, Keys: keys, Limit: -1, EstRows: root.EstRows}
	for _, d := range b.doms {
		p := -1
		for i, id := range root.OutIDs {
			if id == d.out {
				p = i
			}
		}
		w.WinPartition = append(w.WinPartition, expr.Col(d.out, root.Out[p].Type, root.Out[p].Name))
	}
	call := WinCall{Func: "row_number", T: types.Int64, Name: "row_number()", Rows: true, Start: sql.UnboundedPreceding, End: sql.CurrentRow}
	rn := b.newID("_rn", types.Int64, -1, -1)
	w.WinFuncs = []WinCall{call}
	w.Out = append(append([]types.Column{}, root.Out...), types.Column{Name: "_rn", Type: types.Int64})
	w.OutIDs = append(append([]int{}, root.OutIDs...), rn)
	pred, _ := expr.NewBin(expr.Gt, b.col(rn), expr.Const(types.IntValue(int64(offset))))
	if limit >= 0 {
		le, _ := expr.NewBin(expr.Le, b.col(rn), expr.Const(types.IntValue(int64(limit+offset))))
		pred = expr.AndAll([]*expr.Expr{pred, le})
	}
	f := &Node{Kind: KFilter, Inputs: []*Node{w}, Pred: pred, Out: w.Out, OutIDs: w.OutIDs, EstRows: root.EstRows, Limit: -1}
	p := &Node{Kind: KProject, Inputs: []*Node{f}, Out: root.Out, OutIDs: root.OutIDs, EstRows: root.EstRows, Limit: -1}
	for i, id := range root.OutIDs {
		p.Exprs = append(p.Exprs, expr.Col(id, root.Out[i].Type, root.Out[i].Name))
	}
	return p
}

// nullSafe turns a join key into a pair that matches NULL with NULL.
func nullSafe(e *expr.Expr) []*expr.Expr {
	var zero types.Value
	switch e.T.Phys() {
	case types.Float64:
		zero = types.FloatValue(0)
	case types.String:
		zero = types.StringValue("")
	case types.Bool:
		zero = types.BoolValue(false)
	default:
		zero = types.IntValue(0)
	}
	isNull := &expr.Expr{Kind: expr.KUnary, Op: expr.IsNull, T: types.Bool, Args: []*expr.Expr{e}}
	val := &expr.Expr{Kind: expr.KFunc, Name: "coalesce", T: e.T, Args: []*expr.Expr{e, expr.Cast(expr.Const(zero), e.T)}}
	return []*expr.Expr{isNull, val}
}

// postMap rewrites references to this query's columns as references to
// the aggregation's GROUP BY outputs (a subquery attached above it).
func (b *builder) postMap(e *expr.Expr) (*expr.Expr, error) {
	k := exprKey(e)
	for i, g := range b.groups {
		if exprKey(g) == k {
			return b.col(b.gIDs[i]), nil
		}
	}
	if e.Kind == expr.KCol {
		if b.sp.cols[e.Col].owner == b {
			return nil, fmt.Errorf("subquery uses ungrouped column %q from outer query", b.sp.cols[e.Col].name)
		}
		return e, nil
	}
	c := *e
	c.Args = make([]*expr.Expr, len(e.Args))
	for i, a := range e.Args {
		var err error
		if c.Args[i], err = b.postMap(a); err != nil {
			return nil, err
		}
	}
	return &c, nil
}

// fillDomains gives every domain relation its input: the distinct outer
// column values over a copy of the plan the subquery was joined to.
func fillDomains(n *Node) error {
	if n.domSrc != nil {
		n.Inputs = []*Node{cloneTree(n.domSrc)}
		n.EstRows = n.domSrc.EstRows
	} else if n.Kind == KAgg && len(n.Inputs) == 0 {
		return fmt.Errorf("internal planner error: correlation domain without input")
	}
	for _, in := range n.Inputs {
		if err := fillDomains(in); err != nil {
			return err
		}
	}
	return nil
}

func cloneTree(n *Node) *Node {
	c := *n
	c.Inputs = nil
	if n.domSrc == nil {
		for _, in := range n.Inputs {
			c.Inputs = append(c.Inputs, cloneTree(in))
		}
	}
	c.Out = append([]types.Column(nil), n.Out...)
	c.OutIDs = append([]int(nil), n.OutIDs...)
	c.ScanCols = append([]int(nil), n.ScanCols...)
	c.Exprs = append([]*expr.Expr(nil), n.Exprs...)
	c.ProbeKeys = append([]*expr.Expr(nil), n.ProbeKeys...)
	c.BuildKeys = append([]*expr.Expr(nil), n.BuildKeys...)
	c.Groups = append([]*expr.Expr(nil), n.Groups...)
	c.Aggs = append([]AggCall(nil), n.Aggs...)
	c.WinPartition = append([]*expr.Expr(nil), n.WinPartition...)
	c.WinFuncs = append([]WinCall(nil), n.WinFuncs...)
	c.Keys = append([]SortKey(nil), n.Keys...)
	c.ExKeys = append([]*expr.Expr(nil), n.ExKeys...)
	c.Dist.Keys = append([]int(nil), n.Dist.Keys...)
	return &c
}
