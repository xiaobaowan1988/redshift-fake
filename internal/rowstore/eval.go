package rowstore

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Table is an in-memory row-store table.
type Table struct {
	Schema types.Schema
	Rows   [][]types.Value
}

// Eval is the step-0 reference executor: it evaluates a SELECT one row at
// a time with the most naive strategy possible (nested-loop cross product
// of all FROM tables, then filter, then hash-free grouping by sorting). It
// shares only scalar expression semantics with the real engine, and serves
// as the correctness oracle for the vectorized / distributed engine.
func Eval(ctx context.Context, tables map[string]*Table, sel *sql.Select) (*types.Result, error) {
	// ---- FROM: combined schema with "alias.col" names ----
	type relInfo struct {
		alias string
		t     *Table
		off   int
	}
	var rels []relInfo
	var cols []types.Column
	for _, f := range sel.From {
		t, ok := tables[f.Table]
		if !ok {
			return nil, fmt.Errorf("%w: %s", catalog.ErrNoTable, f.Table)
		}
		alias := f.Alias
		if alias == "" {
			alias = f.Table
			if _, after, ok := strings.Cut(alias, "."); ok {
				alias = after
			}
		}
		rels = append(rels, relInfo{alias: alias, t: t, off: len(cols)})
		for _, c := range t.Schema.Cols {
			cols = append(cols, types.Column{Name: alias + "." + c.Name, Type: c.Type})
		}
	}
	m := &catalog.Manifest{Schema: types.Schema{Cols: cols}}

	// qualify rewrites column references to "alias.col".
	var qualify func(n *sql.Node) (*sql.Node, error)
	qualify = func(n *sql.Node) (*sql.Node, error) {
		if n == nil {
			return nil, nil
		}
		c := *n
		if n.Kind == sql.NCol {
			if n.Table != "" {
				c.Name, c.Table = n.Table+"."+n.Name, ""
				if m.Schema.Index(c.Name) < 0 {
					return nil, fmt.Errorf("column %s does not exist", n)
				}
				return &c, nil
			}
			found := ""
			for _, r := range rels {
				if r.t.Schema.Index(n.Name) >= 0 {
					if found != "" {
						return nil, fmt.Errorf("column reference %q is ambiguous", n.Name)
					}
					found = r.alias + "." + n.Name
				}
			}
			if found == "" {
				return nil, fmt.Errorf("column %q does not exist", n.Name)
			}
			c.Name = found
			return &c, nil
		}
		c.Args = make([]*sql.Node, len(n.Args))
		for i, a := range n.Args {
			var err error
			if c.Args[i], err = qualify(a); err != nil {
				return nil, err
			}
		}
		return &c, nil
	}
	bindOn := func(mm *catalog.Manifest, n *sql.Node) (*expr.Expr, error) {
		return plan.BindScalar(ctx, mm, "", n)
	}
	bind := func(n *sql.Node) (*expr.Expr, error) {
		q, err := qualify(n)
		if err != nil {
			return nil, err
		}
		return bindOn(m, q)
	}

	// ---- joins + WHERE ----
	// Every ON / WHERE conjunct is applied at the first join step where all
	// its columns are available. A col = col conjunct between the new table
	// and earlier tables is evaluated with a lookup map; everything else
	// with a nested loop.
	type conj struct {
		e    *expr.Expr
		maxc int
	}
	var conjs []conj
	addConj := func(n *sql.Node) error {
		if n == nil {
			return nil
		}
		e, err := bind(n)
		if err != nil {
			return err
		}
		for _, c := range expr.Conjuncts(e) {
			mx := -1
			for _, col := range c.Columns() {
				mx = max(mx, col)
			}
			conjs = append(conjs, conj{c, mx})
		}
		return nil
	}
	for _, f := range sel.From {
		if err := addConj(f.On); err != nil {
			return nil, err
		}
	}
	if err := addConj(sel.Where); err != nil {
		return nil, err
	}
	rows := [][]types.Value{{}}
	for _, r := range rels {
		width := r.off + len(r.t.Schema.Cols)
		var here []*expr.Expr
		lkLeft, lkRight := -1, -1
		for _, c := range conjs {
			if c.maxc < width && (c.maxc >= r.off || r.off == 0) {
				if lkLeft < 0 && c.e.Kind == expr.KBin && c.e.Op == expr.Eq && r.off > 0 {
					a, b := c.e.Args[0], c.e.Args[1]
					if a.Kind == expr.KCol && b.Kind == expr.KCol && a.T == b.T {
						if a.Col >= r.off {
							a, b = b, a
						}
						if a.Col < r.off && b.Col >= r.off {
							lkLeft, lkRight = a.Col, b.Col-r.off
							continue
						}
					}
				}
				here = append(here, c.e)
			}
		}
		var lookup map[string][][]types.Value
		if lkLeft >= 0 {
			lookup = map[string][][]types.Value{}
			for _, right := range r.t.Rows {
				if v := right[lkRight]; !v.Null {
					k := string(types.AppendKey(nil, v))
					lookup[k] = append(lookup[k], right)
				}
			}
		}
		var next [][]types.Value
		for _, left := range rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cands := r.t.Rows
			if lookup != nil {
				v := left[lkLeft]
				if v.Null {
					continue
				}
				cands = lookup[string(types.AppendKey(nil, v))]
			}
			for _, right := range cands {
				row := make([]types.Value, len(cols))
				copy(row, left)
				copy(row[r.off:width], right)
				ok := true
				for _, c := range here {
					if !c.Eval(row).True() {
						ok = false
						break
					}
				}
				if ok {
					next = append(next, row)
				}
			}
		}
		rows = next
	}

	// ---- select list ----
	type item struct {
		node *sql.Node
		name string
	}
	var items []item
	for _, it := range sel.Items {
		if it.Star {
			for _, r := range rels {
				if it.StarTable != "" && it.StarTable != r.alias {
					continue
				}
				for _, c := range r.t.Schema.Cols {
					items = append(items, item{&sql.Node{Kind: sql.NCol, Table: r.alias, Name: c.Name}, c.Name})
				}
			}
			continue
		}
		name := it.Alias
		if name == "" {
			if it.Expr.Kind == sql.NCol {
				name = it.Expr.Name
			} else {
				name = it.Expr.String()
			}
		}
		items = append(items, item{it.Expr, name})
	}
	aggregate := len(sel.GroupBy) > 0 || sel.Having != nil
	for _, it := range items {
		aggregate = aggregate || it.node.HasAgg()
	}
	for _, o := range sel.OrderBy {
		aggregate = aggregate || o.Expr.HasAgg()
	}

	// ctxRows are the rows output expressions are evaluated on; ctxSchema
	// is their schema; rewrite maps an AST onto it.
	ctxRows := rows
	ctxSchema := m
	rewrite := qualify
	if aggregate {
		var err error
		ctxRows, ctxSchema, rewrite, err = aggregateRows(ctx, sel, rows, m, qualify, bindOn)
		if err != nil {
			return nil, err
		}
	}
	bindCtx := func(n *sql.Node) (*expr.Expr, error) {
		q, err := rewrite(n)
		if err != nil {
			return nil, err
		}
		return bindOn(ctxSchema, q)
	}
	var outExprs []*expr.Expr
	res := &types.Result{}
	for _, it := range items {
		e, err := bindCtx(it.node)
		if err != nil {
			return nil, err
		}
		outExprs = append(outExprs, e)
		res.Columns = append(res.Columns, types.Column{Name: it.name, Type: e.T})
	}
	if aggregate && sel.Having != nil {
		h, err := bindCtx(sel.Having)
		if err != nil {
			return nil, err
		}
		kept := ctxRows[:0:0]
		for _, r := range ctxRows {
			if h.Eval(r).True() {
				kept = append(kept, r)
			}
		}
		ctxRows = kept
	}
	type outRow struct {
		vals []types.Value
		ctx  []types.Value
	}
	var out []outRow
	for _, r := range ctxRows {
		vals := make([]types.Value, len(outExprs))
		for i, e := range outExprs {
			vals[i] = e.Eval(r)
		}
		out = append(out, outRow{vals, r})
	}
	if sel.Distinct {
		seen := map[string]bool{}
		kept := out[:0]
		for _, r := range out {
			var k []byte
			for _, v := range r.vals {
				k = types.AppendKey(k, v)
			}
			if !seen[string(k)] {
				seen[string(k)] = true
				kept = append(kept, r)
			}
		}
		out = kept
	}

	// ---- ORDER BY ----
	if len(sel.OrderBy) > 0 {
		type key struct {
			out  int // output column, or -1
			e    *expr.Expr
			desc bool
		}
		var keys []key
		for _, o := range sel.OrderBy {
			k := key{out: -1, desc: o.Desc}
			if o.Expr.Kind == sql.NLit && o.Expr.Val.Type == types.Int64 {
				if o.Expr.Val.I < 1 || int(o.Expr.Val.I) > len(items) {
					return nil, fmt.Errorf("ORDER BY position %d is not in select list", o.Expr.Val.I)
				}
				k.out = int(o.Expr.Val.I) - 1
			} else if o.Expr.Kind == sql.NCol && o.Expr.Table == "" {
				for i, it := range items {
					if it.name == o.Expr.Name {
						k.out = i
						break
					}
				}
			}
			if k.out < 0 {
				e, err := bindCtx(o.Expr)
				if err != nil {
					return nil, err
				}
				k.e = e
			}
			keys = append(keys, k)
		}
		sort.SliceStable(out, func(a, b int) bool {
			for _, k := range keys {
				var x, y types.Value
				if k.out >= 0 {
					x, y = out[a].vals[k.out], out[b].vals[k.out]
				} else {
					x, y = k.e.Eval(out[a].ctx), k.e.Eval(out[b].ctx)
				}
				c := types.Compare(x, y)
				if k.desc {
					c = -c
				}
				if c != 0 {
					return c < 0
				}
			}
			return false
		})
	}
	if sel.Limit >= 0 && len(out) > sel.Limit {
		out = out[:sel.Limit]
	}
	for _, r := range out {
		res.Rows = append(res.Rows, r.vals)
	}
	return res, nil
}

type aggSpec struct {
	fn   string
	star bool
	arg  *expr.Expr
	t    types.Type
}

// aggregateRows groups rows and computes every aggregate referenced by the
// query. It returns one row per group ([group values..., agg values...])
// and a rewrite function mapping post-aggregation ASTs onto that schema.
func aggregateRows(ctx context.Context, sel *sql.Select, rows [][]types.Value, m *catalog.Manifest,
	qualify func(*sql.Node) (*sql.Node, error), bindOn func(*catalog.Manifest, *sql.Node) (*expr.Expr, error)) (
	[][]types.Value, *catalog.Manifest, func(*sql.Node) (*sql.Node, error), error) {
	var groups []*expr.Expr
	var schema []types.Column
	for i, g := range sel.GroupBy {
		if g.Kind == sql.NLit && g.Val.Type == types.Int64 && g.Val.I >= 1 && int(g.Val.I) <= len(sel.Items) && !sel.Items[g.Val.I-1].Star {
			g = sel.Items[g.Val.I-1].Expr
		} else if g.Kind == sql.NCol && g.Table == "" {
			if _, err := qualify(g); err != nil {
				for _, it := range sel.Items {
					if it.Alias == g.Name {
						g = it.Expr
					}
				}
			}
		}
		q, err := qualify(g)
		if err != nil {
			return nil, nil, nil, err
		}
		e, err := bindOn(m, q)
		if err != nil {
			return nil, nil, nil, err
		}
		groups = append(groups, e)
		schema = append(schema, types.Column{Name: fmt.Sprintf("#g%d", i), Type: e.T})
	}
	var aggs []aggSpec
	aggIdx := map[string]int{}
	var rewrite func(n *sql.Node) (*sql.Node, error)
	rewrite = func(n *sql.Node) (*sql.Node, error) {
		if n == nil {
			return nil, nil
		}
		if !n.HasAgg() {
			if q, err := qualify(n); err == nil {
				if e, err := bindOn(m, q); err == nil {
					for i, g := range groups {
						if g.String() == e.String() {
							return &sql.Node{Kind: sql.NCol, Name: fmt.Sprintf("#g%d", i)}, nil
						}
					}
					if e.Kind == expr.KConst {
						return n, nil
					}
				}
			}
		}
		if n.IsAgg() {
			spec := aggSpec{fn: n.Name, star: n.Star}
			if n.Distinct {
				return nil, fmt.Errorf("DISTINCT aggregates are not supported")
			}
			if !n.Star {
				q, err := qualify(n.Args[0])
				if err != nil {
					return nil, err
				}
				if spec.arg, err = bindOn(m, q); err != nil {
					return nil, err
				}
			}
			switch {
			case n.Name == "count":
				spec.t = types.Int64
			case n.Name == "avg":
				spec.t = types.Float64
			default:
				spec.t = spec.arg.T
			}
			key := spec.fn + ":*"
			if spec.arg != nil {
				key = spec.fn + ":" + spec.arg.String()
			}
			i, ok := aggIdx[key]
			if !ok {
				i = len(aggs)
				aggIdx[key] = i
				aggs = append(aggs, spec)
			}
			return &sql.Node{Kind: sql.NCol, Name: fmt.Sprintf("#a%d", i)}, nil
		}
		if n.Kind == sql.NCol {
			return nil, fmt.Errorf("column %q must appear in the GROUP BY clause or be used in an aggregate function", n.String())
		}
		c := *n
		c.Args = make([]*sql.Node, len(n.Args))
		for i, a := range n.Args {
			var err error
			if c.Args[i], err = rewrite(a); err != nil {
				return nil, err
			}
		}
		return &c, nil
	}
	// Discover aggregates (the select list, HAVING and ORDER BY are bound
	// again later through rewrite; aggregate discovery is idempotent).
	for _, it := range sel.Items {
		if !it.Star {
			if _, err := rewrite(it.Expr); err != nil {
				return nil, nil, nil, err
			}
		}
	}
	if sel.Having != nil {
		if _, err := rewrite(sel.Having); err != nil {
			return nil, nil, nil, err
		}
	}
	for _, o := range sel.OrderBy {
		if o.Expr.Kind == sql.NLit {
			continue
		}
		if _, err := rewrite(o.Expr); err != nil && !isAlias(sel, o.Expr) {
			return nil, nil, nil, err
		}
	}
	for i, a := range aggs {
		schema = append(schema, types.Column{Name: fmt.Sprintf("#a%d", i), Type: a.t})
	}

	type state struct {
		key   []types.Value
		cnt   []int64
		sumI  []int64
		sumF  []float64
		ext   []types.Value
		order int
	}
	byKey := map[string]*state{}
	var order []*state
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		var kb []byte
		key := make([]types.Value, len(groups))
		for i, g := range groups {
			key[i] = g.Eval(row)
			kb = types.AppendKey(kb, key[i])
		}
		st, ok := byKey[string(kb)]
		if !ok {
			st = &state{key: key, cnt: make([]int64, len(aggs)), sumI: make([]int64, len(aggs)), sumF: make([]float64, len(aggs)),
				ext: make([]types.Value, len(aggs)), order: len(order)}
			byKey[string(kb)] = st
			order = append(order, st)
		}
		for i, a := range aggs {
			if a.star {
				st.cnt[i]++
				continue
			}
			v := a.arg.Eval(row)
			if v.Null {
				continue
			}
			st.cnt[i]++
			switch a.fn {
			case "sum", "avg":
				if v.Type == types.Int64 {
					st.sumI[i] += v.I
				}
				st.sumF[i] += v.AsFloat()
			case "min":
				if st.cnt[i] == 1 || types.Compare(v, st.ext[i]) < 0 {
					st.ext[i] = v
				}
			case "max":
				if st.cnt[i] == 1 || types.Compare(v, st.ext[i]) > 0 {
					st.ext[i] = v
				}
			}
		}
	}
	if len(groups) == 0 && len(order) == 0 {
		order = append(order, &state{cnt: make([]int64, len(aggs)), sumI: make([]int64, len(aggs)), sumF: make([]float64, len(aggs)), ext: make([]types.Value, len(aggs))})
	}
	var out [][]types.Value
	for _, st := range order {
		row := append([]types.Value(nil), st.key...)
		for i, a := range aggs {
			var v types.Value
			switch {
			case a.fn == "count":
				v = types.IntValue(st.cnt[i])
			case st.cnt[i] == 0:
				v = types.NullValue(a.t)
			case a.fn == "sum" && a.t == types.Int64:
				v = types.IntValue(st.sumI[i])
			case a.fn == "sum":
				v = types.FloatValue(st.sumF[i])
			case a.fn == "avg":
				v = types.FloatValue(st.sumF[i] / float64(st.cnt[i]))
			default:
				v = st.ext[i]
			}
			row = append(row, v)
		}
		out = append(out, row)
	}
	return out, &catalog.Manifest{Schema: types.Schema{Cols: schema}}, rewrite, nil
}

func isAlias(sel *sql.Select, n *sql.Node) bool {
	if n.Kind != sql.NCol || n.Table != "" {
		return false
	}
	for _, it := range sel.Items {
		if it.Alias == n.Name {
			return true
		}
	}
	return false
}
