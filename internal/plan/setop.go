package plan

import (
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// UnifyTypes returns the type both sides of a set operation (or the
// branches of a CASE) are converted to.
func UnifyTypes(a, b types.Type) (types.Type, error) {
	switch {
	case a == b:
		if a == types.Unknown {
			return types.String, nil
		}
		return a, nil
	case a == types.Unknown:
		return b, nil
	case b == types.Unknown:
		return a, nil
	case a.IsNumeric() && b.IsNumeric():
		return expr.CommonType(a, b)
	}
	return types.Unknown, fmt.Errorf("types %s and %s cannot be matched", a, b)
}

// project builds a projection of root computing exprs (over root's ids).
func (b *builder) project(root *Node, exprs []*expr.Expr, names []string) *Node {
	p := &Node{Kind: KProject, Inputs: []*Node{root}, EstRows: root.EstRows, Limit: -1, Exprs: exprs}
	for i, e := range exprs {
		p.Out = append(p.Out, types.Column{Name: names[i], Type: e.T})
		p.OutIDs = append(p.OutIDs, b.newID(names[i], e.T, -1, -1))
	}
	return p
}

// buildSetOp plans UNION [ALL] / INTERSECT / EXCEPT. UNION ALL is a
// UnionAll node; UNION adds a distinct aggregation; INTERSECT and EXCEPT
// tag each side's rows, union them, group by all columns and keep the
// groups present on both sides / only on the left.
func (b *builder) buildSetOp(sel *sql.Select) (*Node, error) {
	so := sel.SetOp
	side := func(q *sql.Select) (*Node, error) {
		return newBuilder(b.ctx, b.res, b.opts, b.sp, nil).build(q)
	}
	l, err := side(so.Left)
	if err != nil {
		return nil, err
	}
	r, err := side(so.Right)
	if err != nil {
		return nil, err
	}
	opName := strings.ToUpper(so.Op)
	if len(l.Out) != len(r.Out) {
		return nil, fmt.Errorf("each %s query must have the same number of columns", opName)
	}
	n := len(l.Out)
	names := make([]string, n)
	ts := make([]types.Type, n)
	for i := range l.Out {
		names[i] = l.Out[i].Name
		t, err := UnifyTypes(l.Out[i].Type, r.Out[i].Type)
		if err != nil {
			return nil, fmt.Errorf("%s %s", opName, err)
		}
		ts[i] = t
	}
	tagged := so.Op != "union"
	align := func(in *Node, tag int64) *Node {
		var es []*expr.Expr
		nm := append([]string(nil), names...)
		for i, id := range in.OutIDs {
			es = append(es, expr.Cast(expr.Col(id, in.Out[i].Type, in.Out[i].Name), ts[i]))
		}
		if tagged {
			es = append(es, expr.Const(types.IntValue(tag)), expr.Const(types.IntValue(1-tag)))
			nm = append(nm, "_left", "_right")
		}
		return b.project(in, es, nm)
	}
	l, r = align(l, 1), align(r, 0)
	u := &Node{Kind: KUnion, Inputs: []*Node{l, r}, Out: l.Out, EstRows: l.EstRows + r.EstRows, Limit: -1}
	for _, c := range l.Out {
		u.OutIDs = append(u.OutIDs, b.newID(c.Name, c.Type, -1, -1))
	}
	root := u
	if !(so.Op == "union" && so.All) {
		agg := &Node{Kind: KAgg, Inputs: []*Node{root}, AggMode: AggComplete, Limit: -1, EstRows: root.EstRows / 2}
		for i := 0; i < n; i++ {
			agg.Groups = append(agg.Groups, expr.Col(root.OutIDs[i], ts[i], names[i]))
			agg.Out = append(agg.Out, types.Column{Name: names[i], Type: ts[i]})
			agg.OutIDs = append(agg.OutIDs, b.newID(names[i], ts[i], -1, -1))
		}
		if tagged {
			for k, nm := range []string{"_left", "_right"} {
				arg := expr.Col(root.OutIDs[n+k], types.Int64, nm)
				agg.Aggs = append(agg.Aggs, AggCall{Func: "max", Arg: arg, T: types.Int64, InT: types.Int64})
				agg.Out = append(agg.Out, types.Column{Name: nm, Type: types.Int64})
				agg.OutIDs = append(agg.OutIDs, b.newID(nm, types.Int64, -1, -1))
			}
		}
		root = agg
		if tagged {
			want := int64(1) // INTERSECT: on both sides
			if so.Op == "except" {
				want = 0 // EXCEPT: not on the right
			}
			left, _ := expr.NewBin(expr.Eq, expr.Col(agg.OutIDs[n], types.Int64, "_left"), expr.Const(types.IntValue(1)))
			right, _ := expr.NewBin(expr.Eq, expr.Col(agg.OutIDs[n+1], types.Int64, "_right"), expr.Const(types.IntValue(want)))
			pred := expr.AndAll([]*expr.Expr{left, right})
			f := &Node{Kind: KFilter, Inputs: []*Node{agg}, Pred: pred, Out: agg.Out, OutIDs: agg.OutIDs, EstRows: agg.EstRows / 2, Limit: -1}
			var es []*expr.Expr
			for i := 0; i < n; i++ {
				es = append(es, expr.Col(agg.OutIDs[i], ts[i], names[i]))
			}
			root = b.project(f, es, names)
		}
	}
	// ORDER BY: result columns by name or position.
	var keys []SortKey
	for _, o := range sel.OrderBy {
		pos := -1
		switch e := o.Expr; {
		case e.Kind == sql.NLit && e.Val.Type == types.Int64:
			if i := int(e.Val.I); i >= 1 && i <= n {
				pos = i - 1
			}
		case e.Kind == sql.NCol && e.Table == "":
			for i, nm := range names {
				if strings.EqualFold(nm, e.Name) {
					pos = i
					break
				}
			}
		}
		if pos < 0 {
			return nil, fmt.Errorf("ORDER BY on a %s result must name a result column or position: %s", opName, o.Expr)
		}
		keys = append(keys, SortKey{Expr: expr.Col(root.OutIDs[pos], ts[pos], names[pos]), Desc: o.Desc, NullsFirst: o.NullsFirst()})
	}
	root = b.orderLimit(root, keys, sel.Limit, sel.Offset)
	b.itemIDs = append([]int(nil), root.OutIDs...)
	return root, nil
}
