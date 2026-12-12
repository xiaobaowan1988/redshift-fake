package sql

import (
	pg "github.com/pganalyze/pg_query_go/v6"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// GROUPING SETS, ROLLUP and CUBE are rewritten to a UNION ALL of one
// grouped query per grouping set. In each branch the grouping expressions
// outside the set become NULL and GROUPING(args) becomes its bit mask.

// groupingSet returns the alternative grouping sets of one GROUP BY item.
func (t *translator) groupingSet(gs *pg.GroupingSet) ([][]*Node, error) {
	// unit translates one element of ROLLUP / CUBE: an expression or a
	// parenthesised list of expressions.
	unit := func(n *pg.Node) ([]*Node, error) {
		if g := n.GetGroupingSet(); g != nil {
			if g.Kind == pg.GroupingSetKind_GROUPING_SET_EMPTY {
				return nil, nil
			}
			var out []*Node
			for _, c := range g.Content {
				e, err := t.expr(c)
				if err != nil {
					return nil, err
				}
				out = append(out, e)
			}
			return out, nil
		}
		if r := n.GetRowExpr(); r != nil {
			var out []*Node
			for _, c := range r.Args {
				e, err := t.expr(c)
				if err != nil {
					return nil, err
				}
				out = append(out, e)
			}
			return out, nil
		}
		e, err := t.expr(n)
		if err != nil {
			return nil, err
		}
		return []*Node{e}, nil
	}
	var units [][]*Node
	switch gs.Kind {
	case pg.GroupingSetKind_GROUPING_SET_EMPTY:
		return [][]*Node{nil}, nil
	case pg.GroupingSetKind_GROUPING_SET_SIMPLE:
		u, err := unit(&pg.Node{Node: &pg.Node_GroupingSet{GroupingSet: gs}})
		return [][]*Node{u}, err
	case pg.GroupingSetKind_GROUPING_SET_SETS:
		var out [][]*Node
		for _, c := range gs.Content {
			if g := c.GetGroupingSet(); g != nil && (g.Kind == pg.GroupingSetKind_GROUPING_SET_ROLLUP || g.Kind == pg.GroupingSetKind_GROUPING_SET_CUBE || g.Kind == pg.GroupingSetKind_GROUPING_SET_SETS) {
				alts, err := t.groupingSet(g)
				if err != nil {
					return nil, err
				}
				out = append(out, alts...)
				continue
			}
			u, err := unit(c)
			if err != nil {
				return nil, err
			}
			out = append(out, u)
		}
		return out, nil
	}
	for _, c := range gs.Content {
		u, err := unit(c)
		if err != nil {
			return nil, err
		}
		units = append(units, u)
	}
	var out [][]*Node
	if gs.Kind == pg.GroupingSetKind_GROUPING_SET_ROLLUP {
		for k := len(units); k >= 0; k-- {
			var set []*Node
			for _, u := range units[:k] {
				set = append(set, u...)
			}
			out = append(out, set)
		}
		return out, nil
	}
	// CUBE: every subset, largest first.
	n := len(units)
	for mask := (1 << n) - 1; mask >= 0; mask-- {
		var set []*Node
		for i, u := range units {
			if mask&(1<<(n-1-i)) != 0 {
				set = append(set, u...)
			}
		}
		out = append(out, set)
	}
	return out, nil
}

// expandGroupingSets turns sel into the UNION ALL of its grouping sets
// (the cross product of the alternatives of each GROUP BY item).
func expandGroupingSets(sel *Select, items [][][]*Node) {
	sets := [][]*Node{nil}
	for _, alts := range items {
		var next [][]*Node
		for _, s := range sets {
			for _, a := range alts {
				next = append(next, append(append([]*Node(nil), s...), a...))
			}
		}
		sets = next
	}
	all := map[string]bool{}
	for _, s := range sets {
		for _, e := range s {
			all[e.String()] = true
		}
	}
	var out *Select
	for _, set := range sets {
		in := map[string]bool{}
		var group []*Node
		for _, e := range set {
			if k := e.String(); !in[k] {
				in[k] = true
				group = append(group, e)
			}
		}
		b := &Select{Distinct: sel.Distinct, From: sel.From, Where: sel.Where, GroupBy: group, Limit: -1, Text: sel.Text}
		for _, it := range sel.Items {
			if it.Star {
				b.Items = append(b.Items, it)
				continue
			}
			ni := SelectItem{Expr: groupingRewrite(it.Expr, all, in), Alias: it.Alias}
			if ni.Alias == "" {
				ni.Alias = DefaultName(it.Expr)
			}
			b.Items = append(b.Items, ni)
		}
		if sel.Having != nil {
			b.Having = groupingRewrite(sel.Having, all, in)
		}
		if out == nil {
			out = b
		} else {
			out = &Select{Limit: -1, SetOp: &SetOp{Op: "union", All: true, Left: out, Right: b}, Text: sel.Text}
		}
	}
	*sel = *out
}

// groupingRewrite replaces, outside aggregate calls, the grouping
// expressions not in the current set by NULL and GROUPING() by its mask.
func groupingRewrite(n *Node, all, in map[string]bool) *Node {
	if n == nil {
		return nil
	}
	if n.Kind == NFunc && n.Name == "__grouping" {
		var mask int64
		for _, a := range n.Args {
			mask <<= 1
			if !in[a.String()] {
				mask |= 1
			}
		}
		return &Node{Kind: NLit, Val: types.IntValue(mask)}
	}
	if n.IsAgg() || n.Kind == NSubquery || n.Kind == NExists {
		return n
	}
	if k := n.String(); all[k] && !in[k] {
		return &Node{Kind: NLit, Val: types.NullValue(types.Unknown)}
	}
	if len(n.Args) == 0 {
		return n
	}
	c := *n
	c.Args = make([]*Node, len(n.Args))
	for i, a := range n.Args {
		c.Args[i] = groupingRewrite(a, all, in)
	}
	return &c
}

// HiddenPrefix starts the names of helper columns that SELECT * skips.
const HiddenPrefix = "__rsf_h"

// wrapQualify turns SELECT ... QUALIFY cond ORDER BY ... LIMIT n into
// SELECT * FROM (SELECT ..., cond AS hidden) WHERE hidden ORDER BY ...
// LIMIT n. References in cond to select-list aliases are replaced by the
// aliased expressions, as QUALIFY allows.
func wrapQualify(sel *Select) *Select {
	aliases := map[string]*Node{}
	for _, it := range sel.Items {
		if it.Alias != "" && !it.Star {
			aliases[it.Alias] = it.Expr
		}
	}
	cond := substAliases(sel.qualify, aliases)
	inner := *sel
	inner.qualify = nil
	inner.OrderBy, inner.Limit, inner.Offset = nil, -1, 0
	inner.Items = append(append([]SelectItem(nil), sel.Items...), SelectItem{Expr: cond, Alias: HiddenPrefix + "qualify"})
	out := &Select{Limit: sel.Limit, Offset: sel.Offset, Text: sel.Text,
		Items: []SelectItem{{Star: true}},
		From:  []FromItem{{Sub: &inner, Alias: "__rsf_qualify"}},
		Where: &Node{Kind: NCol, Name: HiddenPrefix + "qualify"}}
	for _, o := range sel.OrderBy {
		o.Expr = unqualify(o.Expr)
		out.OrderBy = append(out.OrderBy, o)
	}
	return out
}

func substAliases(n *Node, aliases map[string]*Node) *Node {
	if n == nil {
		return nil
	}
	if n.Kind == NCol && n.Table == "" {
		if e, ok := aliases[n.Name]; ok && !(e.Kind == NCol && e.Name == n.Name) {
			return e
		}
	}
	if len(n.Args) == 0 || n.Kind == NSubquery || n.Kind == NExists {
		return n
	}
	c := *n
	c.Args = make([]*Node, len(n.Args))
	for i, a := range n.Args {
		c.Args[i] = substAliases(a, aliases)
	}
	return &c
}

// unqualify drops table qualifiers, for ORDER BY moved above a derived
// table that exposes the columns by name.
func unqualify(n *Node) *Node {
	if n == nil {
		return nil
	}
	c := *n
	if c.Kind == NCol {
		c.Table = ""
		return &c
	}
	if len(n.Args) > 0 && n.Kind != NSubquery && n.Kind != NExists {
		c.Args = make([]*Node, len(n.Args))
		for i, a := range n.Args {
			c.Args[i] = unqualify(a)
		}
	}
	return &c
}
