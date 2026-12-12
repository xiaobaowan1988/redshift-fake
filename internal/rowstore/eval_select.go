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

// Eval is the step-0 reference executor: it evaluates a SELECT one row at
// a time with the most naive strategy possible (nested loops over the FROM
// items, subqueries re-evaluated per outer row with the outer values
// substituted as literals, window functions by scanning each frame). It
// shares only scalar expression semantics with the real engine, and serves
// as the correctness oracle for the vectorized / distributed engine.
func Eval(ctx context.Context, tables map[string]*Table, sel *sql.Select) (*types.Result, error) {
	ev := &evaluator{ctx: ctx, tables: tables, derived: map[*sql.Select]*Table{}, memo: map[string]*types.Result{}}
	return ev.eval(sel)
}

type evaluator struct {
	ctx     context.Context
	tables  map[string]*Table
	derived map[*sql.Select]*Table
	memo    map[string]*types.Result
	keep    []*sql.Select // memo keys use addresses: keep them from being reused
}

// resolver maps an outer column reference to its value.
type resolver func(qual, name string) (types.Value, bool)

type scopeRel struct {
	alias string
	cols  []types.Column
}

// scopeOf lists the relations a SELECT's FROM clause defines.
func (ev *evaluator) scopeOf(s *sql.Select) ([]scopeRel, error) {
	var out []scopeRel
	for _, f := range s.From {
		t, alias, err := ev.fromTable(f)
		if err != nil {
			return nil, err
		}
		out = append(out, scopeRel{alias: alias, cols: t.Schema.Cols})
	}
	return out, nil
}

func (ev *evaluator) fromTable(f sql.FromItem) (*Table, string, error) {
	if f.Sub != nil {
		if t, ok := ev.derived[f.Sub]; ok {
			return t, f.Alias, nil
		}
		r, err := ev.eval(f.Sub)
		if err != nil {
			return nil, "", err
		}
		t := &Table{Rows: r.Rows}
		for i, c := range r.Columns {
			if i < len(f.Cols) {
				c.Name = f.Cols[i]
			}
			t.Schema.Cols = append(t.Schema.Cols, c)
		}
		ev.derived[f.Sub] = t
		return t, f.Alias, nil
	}
	t, ok := ev.tables[f.Table]
	if !ok {
		return nil, "", fmt.Errorf("%w: %s", catalog.ErrNoTable, f.Table)
	}
	alias := f.Alias
	if alias == "" {
		alias = f.Table
		if _, after, ok := strings.Cut(alias, "."); ok {
			alias = after
		}
	}
	return t, alias, nil
}

func inScope(sc []scopeRel, qual, name string) bool {
	for _, r := range sc {
		if qual != "" && r.alias != qual {
			continue
		}
		for _, c := range r.cols {
			if strings.EqualFold(c.Name, name) {
				return true
			}
		}
	}
	return false
}

// closeSelect replaces references to enclosing queries by literals
// obtained from outer. It returns the values it substituted.
func (ev *evaluator) closeSelect(s *sql.Select, outer resolver) (*sql.Select, []types.Value, error) {
	sc, err := ev.scopeOf(s)
	if err != nil {
		return nil, nil, err
	}
	var used []types.Value
	isItemAlias := func(name string) bool {
		for _, it := range s.Items {
			if it.Alias == name {
				return true
			}
		}
		return false
	}
	var fix func(n *sql.Node) (*sql.Node, error)
	fix = func(n *sql.Node) (*sql.Node, error) {
		if n == nil {
			return nil, nil
		}
		if n.Kind == sql.NCol {
			if inScope(sc, n.Table, n.Name) || (n.Table == "" && isItemAlias(n.Name)) {
				return n, nil
			}
			if v, ok := outer(n.Table, n.Name); ok {
				used = append(used, v)
				return &sql.Node{Kind: sql.NLit, Val: v}, nil
			}
			return n, nil
		}
		c := *n
		if n.Sub != nil {
			inner := func(q, nm string) (types.Value, bool) {
				if inScope(sc, q, nm) {
					return types.Value{}, false // a column of s
				}
				v, ok := outer(q, nm)
				if ok {
					used = append(used, v)
				}
				return v, ok
			}
			sub, _, err := ev.closeSelect(n.Sub, inner)
			if err != nil {
				return nil, err
			}
			c.Sub = sub
		}
		c.Args = make([]*sql.Node, len(n.Args))
		for i, a := range n.Args {
			var err error
			if c.Args[i], err = fix(a); err != nil {
				return nil, err
			}
		}
		return &c, nil
	}
	cp := *s
	cp.Items = make([]sql.SelectItem, len(s.Items))
	for i, it := range s.Items {
		cp.Items[i] = it
		if it.Expr != nil {
			if cp.Items[i].Expr, err = fix(it.Expr); err != nil {
				return nil, nil, err
			}
		}
	}
	cp.From = make([]sql.FromItem, len(s.From))
	for i, f := range s.From {
		cp.From[i] = f
		if cp.From[i].On, err = fix(f.On); err != nil {
			return nil, nil, err
		}
	}
	if cp.Where, err = fix(s.Where); err != nil {
		return nil, nil, err
	}
	if cp.Having, err = fix(s.Having); err != nil {
		return nil, nil, err
	}
	cp.GroupBy = make([]*sql.Node, len(s.GroupBy))
	for i, g := range s.GroupBy {
		if cp.GroupBy[i], err = fix(g); err != nil {
			return nil, nil, err
		}
	}
	cp.OrderBy = make([]sql.OrderItem, len(s.OrderBy))
	for i, o := range s.OrderBy {
		cp.OrderBy[i] = o
		if cp.OrderBy[i].Expr, err = fix(o.Expr); err != nil {
			return nil, nil, err
		}
	}
	return &cp, used, nil
}

// correlated reports whether a subquery references the enclosing query.
func (ev *evaluator) correlated(s *sql.Select) (bool, error) {
	free := false
	_, _, err := ev.closeSelect(s, func(string, string) (types.Value, bool) {
		free = true
		return types.Value{}, false
	})
	return free, err
}

// runSub evaluates a closed subquery, memoized by its outer values.
func (ev *evaluator) runSub(orig, closed *sql.Select, used []types.Value) (*types.Result, error) {
	var kb []byte
	for _, v := range used {
		kb = types.AppendKey(kb, v)
	}
	key := fmt.Sprintf("%p|%x", orig, kb)
	if r, ok := ev.memo[key]; ok {
		return r, nil
	}
	r, err := ev.eval(closed)
	if err != nil {
		return nil, err
	}
	ev.keep = append(ev.keep, orig)
	ev.memo[key] = r
	return r, nil
}

func lit(v types.Value) *sql.Node { return &sql.Node{Kind: sql.NLit, Val: v} }

// subValue turns a subquery result into the literal replacing it.
func subValue(n *sql.Node, r *types.Result, x func() (types.Value, error)) (*sql.Node, error) {
	switch n.Kind {
	case sql.NExists:
		return lit(types.BoolValue(len(r.Rows) > 0)), nil
	case sql.NSubquery:
		if len(r.Columns) != 1 {
			return nil, fmt.Errorf("subquery must return only one column")
		}
		switch len(r.Rows) {
		case 0:
			return lit(types.NullValue(r.Columns[0].Type)), nil
		case 1:
			return lit(r.Rows[0][0]), nil
		}
		return nil, fmt.Errorf("more than one row returned by a subquery used as an expression")
	}
	// x [NOT] IN (subquery), 3-valued
	if len(r.Columns) != 1 {
		return nil, fmt.Errorf("subquery has too many columns")
	}
	if len(r.Rows) == 0 {
		return lit(types.BoolValue(n.Neg)), nil
	}
	xv, err := x()
	if err != nil {
		return nil, err
	}
	res := types.BoolValue(false)
	if xv.Null {
		res = types.NullValue(types.Bool)
	} else {
		for _, row := range r.Rows {
			v := row[0]
			if v.Null {
				res = types.NullValue(types.Bool)
				continue
			}
			if types.Compare(xv, v) == 0 {
				res = types.BoolValue(true)
				break
			}
		}
	}
	if n.Neg && !res.Null {
		res = types.BoolValue(!res.True())
	}
	return lit(res), nil
}

// inlineUncorrelated evaluates every uncorrelated subquery of n once.
func (ev *evaluator) inlineUncorrelated(n *sql.Node) (*sql.Node, error) {
	if n == nil {
		return nil, nil
	}
	c := *n
	c.Args = make([]*sql.Node, len(n.Args))
	for i, a := range n.Args {
		var err error
		if c.Args[i], err = ev.inlineUncorrelated(a); err != nil {
			return nil, err
		}
	}
	if n.Sub == nil {
		return &c, nil
	}
	corr, err := ev.correlated(n.Sub)
	if err != nil {
		return nil, err
	}
	if corr {
		return &c, nil
	}
	r, err := ev.runSub(n.Sub, n.Sub, nil)
	if err != nil {
		return nil, err
	}
	if n.Kind == sql.NIn {
		// keep x, use a literal list
		if len(r.Columns) != 1 {
			return nil, fmt.Errorf("subquery has too many columns")
		}
		if len(r.Rows) == 0 {
			return lit(types.BoolValue(n.Neg)), nil
		}
		in := &sql.Node{Kind: sql.NIn, Neg: n.Neg, Args: []*sql.Node{c.Args[0]}}
		for _, row := range r.Rows {
			in.Args = append(in.Args, lit(row[0]))
		}
		return in, nil
	}
	return subValue(n, r, nil)
}

// substRow replaces correlated subqueries with their values for one row.
func (ev *evaluator) substRow(n *sql.Node, outer resolver, evalX func(*sql.Node) (types.Value, error)) (*sql.Node, error) {
	if n == nil || !n.HasSubquery() {
		return n, nil
	}
	c := *n
	c.Args = make([]*sql.Node, len(n.Args))
	for i, a := range n.Args {
		var err error
		if c.Args[i], err = ev.substRow(a, outer, evalX); err != nil {
			return nil, err
		}
	}
	if n.Sub == nil {
		return &c, nil
	}
	closed, used, err := ev.closeSelect(n.Sub, outer)
	if err != nil {
		return nil, err
	}
	r, err := ev.runSub(n.Sub, closed, used)
	if err != nil {
		return nil, err
	}
	return subValue(n, r, func() (types.Value, error) { return evalX(c.Args[0]) })
}

func (ev *evaluator) eval(sel *sql.Select) (*types.Result, error) {
	if sel.SetOp != nil {
		return ev.evalSetOp(sel)
	}
	ctx := ev.ctx
	// ---- FROM: combined schema with "alias.col" names ----
	type relInfo struct {
		alias  string
		t      *Table
		off    int
		join   string
		on     *sql.Node
		hidden map[string]bool
	}
	var rels []relInfo
	var cols []types.Column
	hasOuter := false
	for _, f := range sel.From {
		t, alias, err := ev.fromTable(f)
		if err != nil {
			return nil, err
		}
		rels = append(rels, relInfo{alias: alias, t: t, off: len(cols), join: f.Join, on: f.On, hidden: sql.UsingHidden(f)})
		if len(f.Using) > 0 {
			i := len(rels) - 1
			on, err := sql.UsingOn(sel.From, i, func(j int) string { return rels[j].alias },
				func(j int, c string) bool { return rels[j].t.Schema.Index(c) >= 0 })
			if err != nil {
				return nil, err
			}
			rels[i].on = on
		}
		for _, c := range t.Schema.Cols {
			cols = append(cols, types.Column{Name: alias + "." + c.Name, Type: c.Type})
		}
		hasOuter = hasOuter || f.Join == "left" || f.Join == "right" || f.Join == "full"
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
			if strings.HasPrefix(n.Name, "#") {
				return &c, nil
			}
			name := n.Name
			if n.Table != "" {
				c.Name, c.Table = n.Table+"."+n.Name, ""
				if m.Schema.Index(c.Name) >= 0 {
					return &c, nil
				}
				// a.b may be field b of struct column a
				name = n.Table + "." + n.Name
			}
			found := ""
			for _, r := range rels {
				if r.t.Schema.Index(name) >= 0 {
					if n.Table == "" && r.hidden[strings.ToLower(name)] {
						continue // merged USING column: the other side's copy
					}
					if found != "" {
						return nil, fmt.Errorf("column reference %q is ambiguous", name)
					}
					found = r.alias + "." + name
				}
			}
			if found == "" {
				return nil, fmt.Errorf("column %q does not exist", n)
			}
			c.Name = found
			return &c, nil
		}
		if n.Sub != nil {
			return nil, fmt.Errorf("unsupported subquery position: %s", n)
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
	rowResolver := func(row []types.Value) resolver {
		return func(qual, name string) (types.Value, bool) {
			if qual != "" {
				if i := m.Schema.Index(qual + "." + name); i >= 0 {
					return row[i], true
				}
				return types.Value{}, false
			}
			for _, r := range rels {
				if j := r.t.Schema.Index(name); j >= 0 {
					return row[r.off+j], true
				}
			}
			return types.Value{}, false
		}
	}
	// evalRow evaluates an expression with correlated subqueries for a row.
	evalRow := func(n *sql.Node, row []types.Value) (types.Value, error) {
		var evalX func(x *sql.Node) (types.Value, error)
		evalX = func(x *sql.Node) (types.Value, error) {
			e, err := bind(x)
			if err != nil {
				return types.Value{}, err
			}
			return e.Eval(row), nil
		}
		s, err := ev.substRow(n, rowResolver(row), evalX)
		if err != nil {
			return types.Value{}, err
		}
		return evalX(s)
	}

	// Uncorrelated subqueries are evaluated once, up front.
	inline := func(n *sql.Node) (*sql.Node, error) { return ev.inlineUncorrelated(n) }
	where, err := inline(sel.Where)
	if err != nil {
		return nil, err
	}
	having, err := inline(sel.Having)
	if err != nil {
		return nil, err
	}

	// ---- joins ----
	// ON conjuncts (and, without outer joins, WHERE conjuncts) are applied
	// at the first join step where all their columns are available. A
	// col = col conjunct between the new table and earlier tables is
	// evaluated with a lookup map; everything else with a nested loop.
	type conj struct {
		e    *expr.Expr
		maxc int
	}
	toConj := func(n *sql.Node) ([]conj, error) {
		if n == nil {
			return nil, nil
		}
		e, err := bind(n)
		if err != nil {
			return nil, err
		}
		var out []conj
		for _, c := range expr.Conjuncts(e) {
			mx := -1
			for _, col := range c.Columns() {
				mx = max(mx, col)
			}
			out = append(out, conj{c, mx})
		}
		return out, nil
	}
	var whereConj []conj
	var whereSub []*sql.Node // conjuncts with correlated subqueries
	for _, c := range splitAndNode(where) {
		if c.HasSubquery() {
			whereSub = append(whereSub, c)
			continue
		}
		cs, err := toConj(c)
		if err != nil {
			return nil, err
		}
		whereConj = append(whereConj, cs...)
	}
	nullRow := func(row []types.Value, from, to int) {
		for i := from; i < to; i++ {
			row[i] = types.NullValue(cols[i].Type)
		}
	}
	rows := [][]types.Value{make([]types.Value, len(cols))}
	nullRow(rows[0], 0, len(cols))
	for ri, r := range rels {
		width := r.off + len(r.t.Schema.Cols)
		onConj, err := toConj(r.on)
		if err != nil {
			return nil, err
		}
		var pool []conj
		pool = append(pool, onConj...)
		outer := r.join == "left" || r.join == "right" || r.join == "full"
		if !hasOuter {
			for _, c := range whereConj {
				if c.maxc < width && (c.maxc >= r.off || ri == 0) {
					pool = append(pool, c)
				}
			}
		}
		var here []*expr.Expr
		lkLeft, lkRight := -1, -1
		for _, c := range pool {
			if lkLeft < 0 && c.e.Kind == expr.KBin && c.e.Op == expr.Eq && r.off > 0 {
				a, b := c.e.Args[0], c.e.Args[1]
				if a.Kind == expr.KCol && b.Kind == expr.KCol && a.T == b.T {
					if a.Col >= r.off {
						a, b = b, a
					}
					if a.Col < r.off && b.Col >= r.off && b.Col < width {
						lkLeft, lkRight = a.Col, b.Col-r.off
						continue
					}
				}
			}
			here = append(here, c.e)
		}
		var lookup map[string][]int
		if lkLeft >= 0 {
			lookup = map[string][]int{}
			for j, right := range r.t.Rows {
				if v := right[lkRight]; !v.Null {
					k := string(types.AppendKey(nil, v))
					lookup[k] = append(lookup[k], j)
				}
			}
		}
		all := make([]int, len(r.t.Rows))
		for j := range all {
			all[j] = j
		}
		matchedRight := make([]bool, len(r.t.Rows))
		var next [][]types.Value
		for _, left := range rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cands := all
			if lookup != nil {
				v := left[lkLeft]
				if v.Null {
					cands = nil
				} else {
					cands = lookup[string(types.AppendKey(nil, v))]
				}
			}
			found := false
			for _, j := range cands {
				row := make([]types.Value, len(cols))
				copy(row, left)
				copy(row[r.off:width], r.t.Rows[j])
				ok := true
				for _, c := range here {
					if !c.Eval(row).True() {
						ok = false
						break
					}
				}
				if ok {
					next = append(next, row)
					found = true
					matchedRight[j] = true
				}
			}
			if !found && (r.join == "left" || r.join == "full") {
				row := make([]types.Value, len(cols))
				copy(row, left)
				nullRow(row, r.off, width)
				next = append(next, row)
			}
		}
		if outer && (r.join == "right" || r.join == "full") {
			for j, right := range r.t.Rows {
				if matchedRight[j] {
					continue
				}
				row := make([]types.Value, len(cols))
				nullRow(row, 0, len(cols))
				copy(row[r.off:width], right)
				next = append(next, row)
			}
		}
		rows = next
	}
	if hasOuter && len(whereConj) > 0 {
		kept := rows[:0:0]
		for _, row := range rows {
			ok := true
			for _, c := range whereConj {
				if !c.e.Eval(row).True() {
					ok = false
					break
				}
			}
			if ok {
				kept = append(kept, row)
			}
		}
		rows = kept
	}
	if len(whereSub) > 0 {
		kept := rows[:0:0]
		for _, row := range rows {
			ok := true
			for _, c := range whereSub {
				v, err := evalRow(c, row)
				if err != nil {
					return nil, err
				}
				if !v.True() {
					ok = false
					break
				}
			}
			if ok {
				kept = append(kept, row)
			}
		}
		rows = kept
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
					if r.hidden[strings.ToLower(c.Name)] {
						continue
					}
					items = append(items, item{&sql.Node{Kind: sql.NCol, Table: r.alias, Name: c.Name}, c.Name})
				}
			}
			continue
		}
		name := it.Alias
		if name == "" {
			name = sql.DefaultName(it.Expr)
		}
		n, err := inline(it.Expr)
		if err != nil {
			return nil, err
		}
		items = append(items, item{n, name})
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
		inSel := *sel
		inSel.Items = make([]sql.SelectItem, len(sel.Items))
		copy(inSel.Items, sel.Items)
		for i := range inSel.Items {
			if inSel.Items[i].Expr != nil {
				inSel.Items[i].Expr, _ = inline(inSel.Items[i].Expr)
				inSel.Items[i].Expr = stripSubs(inSel.Items[i].Expr)
			}
		}
		inSel.Having = stripSubs(having)
		var err error
		ctxRows, ctxSchema, rewrite, err = aggregateRows(ctx, &inSel, rows, m, qualify, bindOn)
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
	// evalAgg evaluates an expression with correlated subqueries for an
	// aggregated row: outer references resolve to grouped columns.
	evalAgg := func(n *sql.Node, row []types.Value) (types.Value, error) {
		evalX := func(x *sql.Node) (types.Value, error) {
			e, err := bindCtx(x)
			if err != nil {
				return types.Value{}, err
			}
			return e.Eval(row), nil
		}
		res := func(qual, name string) (types.Value, bool) {
			v, err := evalX(&sql.Node{Kind: sql.NCol, Table: qual, Name: name})
			return v, err == nil
		}
		s, err := ev.substRow(n, res, evalX)
		if err != nil {
			return types.Value{}, err
		}
		return evalX(s)
	}
	if aggregate && having != nil {
		var h *expr.Expr
		if !having.HasSubquery() {
			var err error
			if h, err = bindCtx(having); err != nil {
				return nil, err
			}
		}
		kept := ctxRows[:0:0]
		for _, r := range ctxRows {
			var v types.Value
			if h != nil {
				v = h.Eval(r)
			} else {
				var err error
				if v, err = evalAgg(having, r); err != nil {
					return nil, err
				}
			}
			if v.True() {
				kept = append(kept, r)
			}
		}
		ctxRows = kept
	}

	// ---- window functions: one extra context column each ----
	winCol := map[string]string{}
	var winNodes []*sql.Node
	collect := func(n *sql.Node) {
		if n == nil {
			return
		}
		n.Walk(func(x *sql.Node) {
			if x.IsWindow() {
				if _, ok := winCol[x.String()]; !ok {
					winCol[x.String()] = fmt.Sprintf("#w%d", len(winNodes))
					winNodes = append(winNodes, x)
				}
			}
		})
	}
	for _, it := range items {
		collect(it.node)
	}
	for _, o := range sel.OrderBy {
		collect(o.Expr)
	}
	if len(winNodes) > 0 {
		vals := make([][]types.Value, len(winNodes))
		var wcols []types.Column
		for i, w := range winNodes {
			v, t, err := windowRef(w, ctxRows, bindCtx)
			if err != nil {
				return nil, err
			}
			vals[i] = v
			wcols = append(wcols, types.Column{Name: winCol[w.String()], Type: t})
		}
		ext := make([][]types.Value, len(ctxRows))
		for r := range ctxRows {
			row := append([]types.Value(nil), ctxRows[r]...)
			for i := range winNodes {
				row = append(row, vals[i][r])
			}
			ext[r] = row
		}
		ctxRows = ext
		ctxSchema = &catalog.Manifest{Schema: types.Schema{Cols: append(append([]types.Column{}, ctxSchema.Schema.Cols...), wcols...)}}
		inner := rewrite
		var replaceWin func(n *sql.Node) *sql.Node
		replaceWin = func(n *sql.Node) *sql.Node {
			if n == nil {
				return nil
			}
			if n.IsWindow() {
				return &sql.Node{Kind: sql.NCol, Name: winCol[n.String()]}
			}
			c := *n
			c.Args = make([]*sql.Node, len(n.Args))
			for i, a := range n.Args {
				c.Args[i] = replaceWin(a)
			}
			return &c
		}
		rewrite = func(n *sql.Node) (*sql.Node, error) { return inner(replaceWin(n)) }
	}

	var outExprs []*expr.Expr
	res := &types.Result{}
	perRow := make([]bool, len(items))
	for i, it := range items {
		if it.node.HasSubquery() {
			perRow[i] = true
			outExprs = append(outExprs, nil)
			res.Columns = append(res.Columns, types.Column{Name: it.name})
			continue
		}
		e, err := bindCtx(it.node)
		if err != nil {
			return nil, err
		}
		outExprs = append(outExprs, e)
		res.Columns = append(res.Columns, types.Column{Name: it.name, Type: e.T})
	}
	type outRow struct {
		vals []types.Value
		ctx  []types.Value
	}
	var out []outRow
	for _, r := range ctxRows {
		vals := make([]types.Value, len(outExprs))
		for i, e := range outExprs {
			if perRow[i] {
				eval := evalRow
				if aggregate {
					eval = evalAgg
				}
				v, err := eval(items[i].node, r)
				if err != nil {
					return nil, err
				}
				vals[i] = v
				if !v.Null || res.Columns[i].Type == types.Unknown {
					res.Columns[i].Type = v.Type
				}
				continue
			}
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
			out        int // output column, or -1
			e          *expr.Expr
			desc       bool
			nullsFirst bool
		}
		var keys []key
		for _, o := range sel.OrderBy {
			k := key{out: -1, desc: o.Desc, nullsFirst: o.NullsFirst()}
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
				oe, err := inline(o.Expr)
				if err != nil {
					return nil, err
				}
				e, err := bindCtx(oe)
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
				if c := types.OrderCompare(x, y, k.desc, k.nullsFirst); c != 0 {
					return c < 0
				}
			}
			return false
		})
	}
	out = out[min(sel.Offset, len(out)):]
	if sel.Limit >= 0 && len(out) > sel.Limit {
		out = out[:sel.Limit]
	}
	for _, r := range out {
		res.Rows = append(res.Rows, r.vals)
	}
	return res, nil
}

func splitAndNode(n *sql.Node) []*sql.Node {
	if n == nil {
		return nil
	}
	if n.Kind == sql.NBin && n.Op == "AND" {
		return append(splitAndNode(n.Args[0]), splitAndNode(n.Args[1])...)
	}
	return []*sql.Node{n}
}

// windowRef computes a window function for every context row by sorting
// each partition and scanning the frame of every row.
func windowRef(w *sql.Node, rows [][]types.Value, bind func(*sql.Node) (*expr.Expr, error)) ([]types.Value, types.Type, error) {
	var part, order, args []*expr.Expr
	for _, p := range w.Over.PartitionBy {
		e, err := bind(p)
		if err != nil {
			return nil, 0, err
		}
		part = append(part, e)
	}
	for _, o := range w.Over.OrderBy {
		e, err := bind(o.Expr)
		if err != nil {
			return nil, 0, err
		}
		order = append(order, e)
	}
	for _, a := range w.Args {
		e, err := bind(a)
		if err != nil {
			return nil, 0, err
		}
		args = append(args, e)
	}
	var t types.Type
	switch w.Name {
	case "row_number", "rank", "dense_rank", "ntile", "count":
		t = types.Int64
	case "avg":
		t = types.Float64
		if len(args) == 1 && args[0].T == types.Int64 {
			t = types.Int64
		}
	case "percent_rank", "cume_dist":
		t = types.Float64
	default:
		if len(args) == 0 {
			return nil, 0, fmt.Errorf("%s needs an argument", w.Name)
		}
		t = args[0].T
		if (w.Name == "lag" || w.Name == "lead") && len(args) == 3 {
			ct, err := expr.CommonType(t, args[2].T)
			if err != nil {
				return nil, 0, err
			}
			t = ct
		}
	}
	// partitions in first-appearance order
	groups := map[string][]int{}
	var keys []string
	for i, r := range rows {
		var kb []byte
		for _, p := range part {
			kb = types.AppendKey(kb, p.Eval(r))
		}
		if _, ok := groups[string(kb)]; !ok {
			keys = append(keys, string(kb))
		}
		groups[string(kb)] = append(groups[string(kb)], i)
	}
	cmp := func(a, b int) int {
		for k, o := range order {
			ob := w.Over.OrderBy[k]
			if c := types.OrderCompare(o.Eval(rows[a]), o.Eval(rows[b]), ob.Desc, ob.NullsFirst()); c != 0 {
				return c
			}
		}
		return 0
	}
	out := make([]types.Value, len(rows))
	for _, k := range keys {
		idx := groups[k]
		sort.SliceStable(idx, func(a, b int) bool { return cmp(idx[a], idx[b]) < 0 })
		n := len(idx)
		// peer ranges and dense ranks
		first, last, dense := make([]int, n), make([]int, n), make([]int, n)
		for i := 0; i < n; i++ {
			if i > 0 && cmp(idx[i-1], idx[i]) == 0 {
				first[i], dense[i] = first[i-1], dense[i-1]
			} else {
				first[i] = i
				dense[i] = 1
				if i > 0 {
					dense[i] = dense[i-1] + 1
				}
			}
		}
		for i := n - 1; i >= 0; i-- {
			if i+1 < n && cmp(idx[i+1], idx[i]) == 0 {
				last[i] = last[i+1]
			} else {
				last[i] = i
			}
		}
		for i := 0; i < n; i++ {
			out[idx[i]] = windowValue(w, t, args, order, rows, idx, i, first[i], last[i], dense[i])
		}
	}
	return out, t, nil
}

func windowValue(w *sql.Node, t types.Type, args, order []*expr.Expr, rows [][]types.Value, idx []int, i, first, last, dense int) types.Value {
	n := len(idx)
	at := func(a *expr.Expr, j int) types.Value {
		v := a.Eval(rows[idx[j]])
		if v.Null {
			return types.NullValue(t)
		}
		if c, err := types.Cast(v, t); err == nil {
			return c
		}
		return v
	}
	switch w.Name {
	case "row_number":
		return types.IntValue(int64(i + 1))
	case "rank":
		return types.IntValue(int64(first + 1))
	case "dense_rank":
		return types.IntValue(int64(dense))
	case "percent_rank":
		if n == 1 {
			return types.FloatValue(0)
		}
		return types.FloatValue(float64(first) / float64(n-1))
	case "cume_dist":
		return types.FloatValue(float64(last+1) / float64(n))
	case "ntile":
		k := int(args[0].Eval(nil).I)
		// bucket sizes: the first n%k buckets get one extra row
		pos := 0
		for b := 0; b < k; b++ {
			size := n / k
			if b < n%k {
				size++
			}
			if i < pos+size {
				return types.IntValue(int64(b + 1))
			}
			pos += size
		}
		return types.IntValue(int64(k))
	case "lag", "lead":
		off := 1
		if len(args) > 1 {
			off = int(args[1].Eval(nil).I)
		}
		j := i - off
		if w.Name == "lead" {
			j = i + off
		}
		if j >= 0 && j < n {
			return at(args[0], j)
		}
		if len(args) > 2 {
			return at(args[2], i)
		}
		return types.NullValue(t)
	}
	// frame
	rowsMode := false
	startK, endK := sql.UnboundedPreceding, sql.UnboundedFollowing
	var startN, endN int64
	switch {
	case w.Over.Frame != nil:
		rowsMode = w.Over.Frame.Rows
		startK, startN, endK, endN = w.Over.Frame.Start.Kind, w.Over.Frame.Start.N, w.Over.Frame.End.Kind, w.Over.Frame.End.N
	case len(w.Over.OrderBy) > 0:
		endK = sql.CurrentRow
	}
	rangeOff := !rowsMode && (startK == sql.Preceding || startK == sql.Following || endK == sql.Preceding || endK == sql.Following)
	// key returns row j's ORDER BY key negated for DESC, so it ascends.
	key := func(j int) (float64, bool) {
		v := order[0].Eval(rows[idx[j]])
		if v.Null {
			return 0, false
		}
		f := v.F
		if v.Type == types.Int64 {
			f = float64(v.I)
		}
		if w.Over.OrderBy[0].Desc {
			f = -f
		}
		return f, true
	}
	bound := func(kind string, off int64, isStart bool) int {
		if rangeOff && (kind == sql.Preceding || kind == sql.Following) {
			cur, ok := key(i)
			if !ok {
				if isStart {
					return first
				}
				return last
			}
			t := cur + float64(off)
			if kind == sql.Preceding {
				t = cur - float64(off)
			}
			// As in PostgreSQL, NULL keys lie beyond every value on the
			// side they sort to.
			nullsFirst := w.Over.OrderBy[0].NullsFirst()
			if isStart { // first row with key >= t
				for j := 0; j < n; j++ {
					k, ok := key(j)
					if (ok && k >= t) || (!ok && !nullsFirst) {
						return j
					}
				}
				return n
			}
			for j := n - 1; j >= 0; j-- { // last row with key <= t
				k, ok := key(j)
				if (ok && k <= t) || (!ok && nullsFirst) {
					return j
				}
			}
			return -1
		}
		switch kind {
		case sql.UnboundedPreceding:
			return 0
		case sql.UnboundedFollowing:
			return n - 1
		case sql.Preceding:
			return i - int(off)
		case sql.Following:
			return i + int(off)
		}
		if rowsMode {
			return i
		}
		if isStart {
			return first
		}
		return last
	}
	s, e := bound(startK, startN, true), bound(endK, endN, false)
	if s < 0 {
		s = 0
	}
	if e > n-1 {
		e = n - 1
	}
	var vals []types.Value
	cnt := 0
	for j := s; j <= e; j++ {
		cnt++
		if len(args) > 0 {
			vals = append(vals, args[0].Eval(rows[idx[j]]))
		}
	}
	switch w.Name {
	case "first_value":
		if s > e {
			return types.NullValue(t)
		}
		return at(args[0], s)
	case "last_value":
		if s > e {
			return types.NullValue(t)
		}
		return at(args[0], e)
	case "count":
		if w.Star {
			return types.IntValue(int64(cnt))
		}
		c := 0
		for _, v := range vals {
			if !v.Null {
				c++
			}
		}
		return types.IntValue(int64(c))
	}
	var nn []types.Value
	for _, v := range vals {
		if !v.Null {
			nn = append(nn, v)
		}
	}
	if len(nn) == 0 {
		return types.NullValue(t)
	}
	switch w.Name {
	case "sum":
		if t == types.Int64 {
			var s int64
			for _, v := range nn {
				s += v.I
			}
			return types.IntValue(s)
		}
		var f float64
		for _, v := range nn {
			f += v.AsFloat()
		}
		return types.FloatValue(f)
	case "avg":
		if t == types.Int64 {
			var s int64
			for _, v := range nn {
				s += v.I
			}
			return types.IntValue(s / int64(len(nn)))
		}
		var f float64
		for _, v := range nn {
			f += v.AsFloat()
		}
		return types.FloatValue(f / float64(len(nn)))
	case "min", "max":
		best := nn[0]
		for _, v := range nn[1:] {
			c := types.Compare(v, best)
			if (w.Name == "min" && c < 0) || (w.Name == "max" && c > 0) {
				best = v
			}
		}
		return best
	}
	return types.NullValue(t)
}

// stripSubs replaces subqueries by placeholders (keeping the operands of
// x IN (...)), so aggregates outside them can be found and bound.
func stripSubs(n *sql.Node) *sql.Node {
	if n == nil || !n.HasSubquery() {
		return n
	}
	if n.Sub != nil {
		if len(n.Args) == 0 {
			return &sql.Node{Kind: sql.NLit, Val: types.NullValue(types.Unknown)}
		}
		return &sql.Node{Kind: sql.NFunc, Name: "coalesce", Args: []*sql.Node{stripSubs(n.Args[0])}}
	}
	c := *n
	c.Args = make([]*sql.Node, len(n.Args))
	for i, a := range n.Args {
		c.Args[i] = stripSubs(a)
	}
	return &c
}

// evalSetOp evaluates UNION [ALL] / INTERSECT / EXCEPT row by row.
func (ev *evaluator) evalSetOp(sel *sql.Select) (*types.Result, error) {
	so := sel.SetOp
	l, err := ev.eval(so.Left)
	if err != nil {
		return nil, err
	}
	r, err := ev.eval(so.Right)
	if err != nil {
		return nil, err
	}
	if len(l.Columns) != len(r.Columns) {
		return nil, fmt.Errorf("each %s query must have the same number of columns", strings.ToUpper(so.Op))
	}
	res := &types.Result{}
	for i, c := range l.Columns {
		a, b := c.Type, r.Columns[i].Type
		t := a
		switch {
		case a == b && a == types.Unknown:
			t = types.String
		case a == b:
		case a == types.Unknown:
			t = b
		case b == types.Unknown:
		case a.IsNumeric() && b.IsNumeric():
			t, _ = expr.CommonType(a, b)
		default:
			return nil, fmt.Errorf("%s types %s and %s cannot be matched", strings.ToUpper(so.Op), a, b)
		}
		res.Columns = append(res.Columns, types.Column{Name: c.Name, Type: t})
	}
	conv := func(row []types.Value) []types.Value {
		out := make([]types.Value, len(row))
		for i, v := range row {
			t := res.Columns[i].Type
			switch {
			case v.Null:
				out[i] = types.NullValue(t)
			case t == types.Float64 && v.Type == types.Int64:
				out[i] = types.FloatValue(float64(v.I))
			case v.Type != t && (t.IsDecimal() || v.Type.IsDecimal()):
				out[i], _ = types.Cast(v, t)
			default:
				out[i] = v
			}
		}
		return out
	}
	key := func(row []types.Value) string {
		var kb []byte
		for _, v := range row {
			kb = types.AppendKey(kb, v)
		}
		return string(kb)
	}
	var rows [][]types.Value
	switch {
	case so.Op == "union" && so.All:
		for _, row := range l.Rows {
			rows = append(rows, conv(row))
		}
		for _, row := range r.Rows {
			rows = append(rows, conv(row))
		}
	case so.Op == "union":
		seen := map[string]bool{}
		for _, row := range append(append([][]types.Value{}, l.Rows...), r.Rows...) {
			c := conv(row)
			if k := key(c); !seen[k] {
				seen[k] = true
				rows = append(rows, c)
			}
		}
	default:
		right := map[string]bool{}
		for _, row := range r.Rows {
			right[key(conv(row))] = true
		}
		seen := map[string]bool{}
		for _, row := range l.Rows {
			c := conv(row)
			k := key(c)
			if seen[k] || right[k] != (so.Op == "intersect") {
				continue
			}
			seen[k] = true
			rows = append(rows, c)
		}
	}
	type okey struct {
		col              int
		desc, nullsFirst bool
	}
	var keys []okey
	for _, o := range sel.OrderBy {
		col := -1
		if o.Expr.Kind == sql.NLit && o.Expr.Val.Type == types.Int64 && o.Expr.Val.I >= 1 && int(o.Expr.Val.I) <= len(res.Columns) {
			col = int(o.Expr.Val.I) - 1
		} else if o.Expr.Kind == sql.NCol && o.Expr.Table == "" {
			for i, c := range res.Columns {
				if strings.EqualFold(c.Name, o.Expr.Name) {
					col = i
					break
				}
			}
		}
		if col < 0 {
			return nil, fmt.Errorf("ORDER BY on a set operation result must name a result column: %s", o.Expr)
		}
		keys = append(keys, okey{col, o.Desc, o.NullsFirst()})
	}
	sort.SliceStable(rows, func(a, b int) bool {
		for _, k := range keys {
			if c := types.OrderCompare(rows[a][k.col], rows[b][k.col], k.desc, k.nullsFirst); c != 0 {
				return c < 0
			}
		}
		return false
	})
	rows = rows[min(sel.Offset, len(rows)):]
	if sel.Limit >= 0 && len(rows) > sel.Limit {
		rows = rows[:sel.Limit]
	}
	res.Rows = rows
	return res, nil
}
