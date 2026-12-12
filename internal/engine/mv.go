package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// Materialized views (step 6) store a query's result as an ordinary table
// with an MVDef. REFRESH recomputes it; the optimizer transparently answers
// matching queries from a fresh view, including roll-ups of a grouped view
// to fewer GROUP BY columns.

func uniqueNames(cols []types.Column) []types.Column {
	seen := map[string]int{}
	out := make([]types.Column, len(cols))
	for i, c := range cols {
		name := c.Name
		if n := seen[name]; n > 0 {
			name = fmt.Sprintf("%s_%d", name, n)
		}
		seen[c.Name]++
		t := c.Type
		if t == types.Unknown {
			t = types.String
		}
		out[i] = types.Column{Name: name, Type: t, Decl: c.Decl}
	}
	return out
}

func (s *Session) createMV(ctx context.Context, st *sql.CreateMaterializedView) (*types.Result, error) {
	for _, it := range st.Query.Items {
		if it.Star {
			return nil, errors.New("materialized views must list their columns explicitly (no *)")
		}
	}
	for _, f := range st.Query.From {
		if strings.Contains(f.Table, ".") {
			return nil, errors.New("materialized views over datashare tables are not supported")
		}
	}
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		if _, _, err := tx.view().Table(ctx, st.Name); err == nil {
			return nil, fmt.Errorf("%w: %s", catalog.ErrExists, st.Name)
		}
		batches, cols, bases, err := s.computeMV(ctx, tx, st.Query)
		if err != nil {
			return nil, err
		}
		m := &catalog.Manifest{Name: st.Name, Schema: types.Schema{Cols: uniqueNames(cols)}, DistStyle: catalog.DistEven,
			MV: &catalog.MVDef{SQL: st.Query.Text, Bases: bases}}
		if err := tx.createNew(ctx, m); err != nil {
			return nil, err
		}
		files, err := s.e.Cat.WriteFiles(m, batches, s.e.writeOpts())
		if err != nil {
			return nil, err
		}
		if err := tx.addFiles(tx.tables[st.Name], files); err != nil {
			return nil, err
		}
		return msg("CREATE MATERIALIZED VIEW"), nil
	})
}

func (s *Session) computeMV(ctx context.Context, tx *txState, q *sql.Select) ([]*vector.Batch, []types.Column, map[string]string, error) {
	bases := map[string]string{}
	for _, f := range q.From {
		_, key, err := tx.view().Table(ctx, f.Table)
		if err != nil {
			return nil, nil, nil, err
		}
		bases[f.Table] = key
	}
	saved := s.Settings.MVRewrite
	s.Settings.MVRewrite = false
	defer func() { s.Settings.MVRewrite = saved }()
	b, cols, err := s.runSelectBatches(ctx, q)
	return b, cols, bases, err
}

func (s *Session) refreshMV(ctx context.Context, name string) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, name)
		if err != nil {
			return nil, err
		}
		if t.m.MV == nil {
			return nil, fmt.Errorf("%s is not a materialized view", name)
		}
		q, err := sql.ParseSelect(t.m.MV.SQL)
		if err != nil {
			return nil, err
		}
		batches, _, bases, err := s.computeMV(ctx, tx, q)
		if err != nil {
			return nil, err
		}
		m := t.m.Clone()
		m.Files = nil
		m.Stats = nil
		m.MV = &catalog.MVDef{SQL: t.m.MV.SQL, Bases: bases}
		files, err := s.e.Cat.WriteFiles(m, batches, s.e.writeOpts())
		if err != nil {
			return nil, err
		}
		m.Files = files
		t.change.Structural = true // full replacement
		if err := tx.set(t, m); err != nil {
			return nil, err
		}
		return msg("REFRESH MATERIALIZED VIEW"), nil
	})
}

// mvFresh reports whether every base table is unchanged since refresh.
func mvFresh(ctx context.Context, res *txView, m *catalog.Manifest) bool {
	for t, key := range m.MV.Bases {
		_, cur, err := res.Table(ctx, t)
		if err != nil || cur != key {
			return false
		}
	}
	return true
}

// rewriteWithMV returns sel rewritten to read a fresh materialized view, or
// nil if none matches.
func (e *Engine) rewriteWithMV(ctx context.Context, res *txView, sel *sql.Select) (*sql.Select, string) {
	for _, name := range res.names() {
		m, _, err := res.Table(ctx, name)
		if err != nil || m.MV == nil {
			continue
		}
		for _, f := range sel.From {
			if f.Table == name {
				return nil, "" // already reads the view
			}
		}
		if !mvFresh(ctx, res, m) {
			continue
		}
		mv, err := sql.ParseSelect(m.MV.SQL)
		if err != nil {
			continue
		}
		if rw := matchMV(sel, mv, name, m); rw != nil {
			return rw, name
		}
	}
	return nil, ""
}

type mvMatcher struct {
	items   map[string]int // MV item expression text -> column index
	isAgg   []bool         // MV item is an aggregate
	cols    []types.Column
	mvAgg   bool
	rollup  bool
	aliases map[string]bool // query output aliases (ORDER BY may use them)
	table   string
}

func fromKey(f []sql.FromItem) string {
	var parts []string
	for _, x := range f {
		parts = append(parts, x.Table+" "+x.Alias+" on "+x.On.String())
	}
	return strings.Join(parts, ",")
}

func conjuncts(n *sql.Node) []*sql.Node {
	if n == nil {
		return nil
	}
	if n.Kind == sql.NBin && strings.EqualFold(n.Op, "AND") {
		return append(conjuncts(n.Args[0]), conjuncts(n.Args[1])...)
	}
	return []*sql.Node{n}
}

// simpleSelect reports whether a query uses only features the
// materialized-view matcher understands (inner joins of base tables,
// no subqueries, window functions or DISTINCT aggregates).
func simpleSelect(s *sql.Select) bool {
	for _, f := range s.From {
		if f.Sub != nil || (f.Join != "" && f.Join != "inner" && f.Join != "cross") {
			return false
		}
	}
	ok := true
	check := func(n *sql.Node) {
		if n == nil {
			return
		}
		if n.HasSubquery() || n.HasWindow() {
			ok = false
		}
		n.Walk(func(x *sql.Node) {
			if x.IsAgg() && x.Distinct {
				ok = false
			}
		})
	}
	for _, it := range s.Items {
		check(it.Expr)
	}
	check(s.Where)
	check(s.Having)
	for _, g := range s.GroupBy {
		check(g)
	}
	for _, o := range s.OrderBy {
		check(o.Expr)
	}
	return ok
}

func matchMV(q, mv *sql.Select, name string, m *catalog.Manifest) *sql.Select {
	if !simpleSelect(q) || !simpleSelect(mv) {
		return nil
	}
	if mv.Distinct || mv.Limit >= 0 || mv.Having != nil || len(mv.Items) != len(m.Schema.Cols) {
		return nil
	}
	if fromKey(q.From) != fromKey(mv.From) {
		return nil
	}
	mm := &mvMatcher{items: map[string]int{}, cols: m.Schema.Cols, aliases: map[string]bool{}, table: name}
	for i, it := range mv.Items {
		if it.Star {
			return nil
		}
		mm.items[it.Expr.String()] = i
		mm.isAgg = append(mm.isAgg, it.Expr.HasAgg())
		mm.mvAgg = mm.mvAgg || it.Expr.HasAgg()
	}
	mm.mvAgg = mm.mvAgg || len(mv.GroupBy) > 0
	for _, it := range q.Items {
		if it.Star {
			return nil
		}
		if it.Alias != "" {
			mm.aliases[it.Alias] = true
		}
	}
	// WHERE: the query must imply the view's filter; the rest is applied on
	// top of the view.
	mvConj := map[string]bool{}
	for _, c := range conjuncts(mv.Where) {
		mvConj[c.String()] = true
	}
	var extra []*sql.Node
	matched := 0
	for _, c := range conjuncts(q.Where) {
		if mvConj[c.String()] {
			matched++
		} else {
			extra = append(extra, c)
		}
	}
	if matched != len(mvConj) {
		return nil
	}
	if mm.mvAgg {
		qAgg := len(q.GroupBy) > 0 || q.Having != nil
		for _, it := range q.Items {
			qAgg = qAgg || it.Expr.HasAgg()
		}
		if !qAgg {
			return nil
		}
		mvGroups := map[string]bool{}
		for _, g := range mv.GroupBy {
			mvGroups[g.String()] = true
		}
		for _, g := range q.GroupBy {
			if !mvGroups[g.String()] {
				return nil
			}
			if _, ok := mm.items[g.String()]; !ok {
				return nil // group column not exposed by the view
			}
		}
		mm.rollup = len(q.GroupBy) != len(mv.GroupBy)
	}
	out := &sql.Select{Distinct: q.Distinct, Limit: q.Limit, From: []sql.FromItem{{Table: name}}}
	var where []*sql.Node
	for _, c := range extra {
		if mm.mvAgg && c.HasAgg() {
			return nil
		}
		r := mm.rewrite(c, true)
		if r == nil {
			return nil
		}
		where = append(where, r)
	}
	for _, w := range where {
		if out.Where == nil {
			out.Where = w
		} else {
			out.Where = &sql.Node{Kind: sql.NBin, Op: "AND", Args: []*sql.Node{out.Where, w}}
		}
	}
	for _, it := range q.Items {
		r := mm.rewrite(it.Expr, false)
		if r == nil {
			return nil
		}
		alias := it.Alias
		if alias == "" {
			if it.Expr.Kind == sql.NCol {
				alias = it.Expr.Name
			} else {
				alias = it.Expr.String()
			}
		}
		out.Items = append(out.Items, sql.SelectItem{Expr: r, Alias: alias})
	}
	if mm.rollup || !mm.mvAgg {
		for _, g := range q.GroupBy {
			r := mm.rewrite(g, true)
			if r == nil {
				return nil
			}
			out.GroupBy = append(out.GroupBy, r)
		}
	}
	if q.Having != nil {
		if mm.mvAgg && !mm.rollup {
			r := mm.rewrite(q.Having, false)
			if r == nil {
				return nil
			}
			out.Where = andNode(out.Where, r) // groups are already rows of the view
		} else {
			r := mm.rewrite(q.Having, false)
			if r == nil {
				return nil
			}
			out.Having = r
		}
	}
	for _, o := range q.OrderBy {
		r := mm.rewrite(o.Expr, false)
		if r == nil {
			return nil
		}
		out.OrderBy = append(out.OrderBy, sql.OrderItem{Expr: r, Desc: o.Desc, Nulls: o.Nulls})
	}
	out.Text = fmt.Sprintf("/* rewritten from %s */ %s", name, q.Text)
	return out
}

func andNode(a, b *sql.Node) *sql.Node {
	if a == nil {
		return b
	}
	return &sql.Node{Kind: sql.NBin, Op: "AND", Args: []*sql.Node{a, b}}
}

// rewrite maps an expression of the query onto the view's columns; nil if
// impossible. scalarOnly forbids aggregate view columns (WHERE / GROUP BY).
func (mm *mvMatcher) rewrite(n *sql.Node, scalarOnly bool) *sql.Node {
	if n == nil {
		return nil
	}
	if i, ok := mm.items[n.String()]; ok {
		col := &sql.Node{Kind: sql.NCol, Name: mm.cols[i].Name}
		if !mm.isAgg[i] {
			return col
		}
		if scalarOnly {
			return nil
		}
		if !mm.rollup {
			return col
		}
		if !n.IsAgg() || n.Distinct {
			return nil
		}
		switch n.Name {
		case "sum", "count":
			return &sql.Node{Kind: sql.NFunc, Name: "sum", Args: []*sql.Node{col}}
		case "min", "max":
			return &sql.Node{Kind: sql.NFunc, Name: n.Name, Args: []*sql.Node{col}}
		}
		return nil
	}
	switch n.Kind {
	case sql.NCol:
		if n.Table == "" && mm.aliases[n.Name] {
			return n
		}
		return nil
	case sql.NLit:
		return n
	}
	if n.IsAgg() && mm.mvAgg {
		return nil
	}
	c := *n
	c.Args = make([]*sql.Node, len(n.Args))
	for i, a := range n.Args {
		if a == nil {
			continue
		}
		if c.Args[i] = mm.rewrite(a, scalarOnly); c.Args[i] == nil {
			return nil
		}
	}
	return &c
}
