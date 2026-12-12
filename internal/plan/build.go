package plan

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Resolver looks up tables (a catalog snapshot, possibly with a
// transaction overlay).
type Resolver interface {
	Table(ctx context.Context, name string) (*catalog.Manifest, string, error)
}

// Options control planning.
type Options struct {
	Workers     int  // number of workers the plan is distributed over
	JoinReorder bool // cost-based join ordering (false = FROM order)
	Codegen     bool // mark eligible aggregations for native code generation
	// Subquery evaluates an uncorrelated scalar subquery while planning
	// (an "init plan"); its value becomes a constant. With Estimate set
	// and no evaluator, such subqueries plan as a typed NULL.
	Subquery func(ctx context.Context, sel *sql.Select) (types.Value, error)
	Estimate bool
}

// idSpace is shared by a query's builders (the main query, its derived
// tables and subqueries) so column ids are unique across the whole plan.
type idSpace struct {
	cols  []colInfo
	rels  []*rel
	views int // view expansion depth
}

type rel struct {
	alias string
	table string
	m     *catalog.Manifest // nil for a derived table
	key   string
	sub   *Node // derived table plan
	cols  []types.Column
	ids   map[int]int // column position -> column id
	preds []*expr.Expr
	est   float64 // estimated rows after local predicates
	join  string  // FROM item join kind
	// domain is the correlation domain of a subquery planned in domain
	// mode: the distinct values of the outer columns it references.
	domain bool
	hidden map[string]bool // columns SELECT * skips (merged by USING)
}

type colInfo struct {
	name  string
	t     types.Type
	owner *builder
	rel   int // index into owner.rels; -1 for derived columns
	col   int
}

type builder struct {
	ctx   context.Context
	res   Resolver
	opts  Options
	sp    *idSpace
	outer *builder // enclosing query of a subquery
	rels  []*rel

	groups []*expr.Expr
	gIDs   []int
	aggs   []AggCall
	aggIDs []int
	aggKey map[string]int

	applies  []*apply // subquery joins
	applyIDs map[int]bool
	wins     []*winCall
	winKey   map[string]int
	winOK    bool

	// correlated subquery state
	corrPreds   []*expr.Expr
	corrInner   []int    // non-aggregate: inner column ids the correlation needs
	corrEqs     []corrEq // aggregate: grouping columns matched to outer exprs
	corrOut     map[int]int
	presentID   int
	emptyItem   *expr.Expr
	emptyHaving *expr.Expr
	itemIDs     []int

	// Domain mode (general decorrelation): outer column references bind
	// to columns of a domain relation holding their distinct values, which
	// is joined into the subquery; the subquery's results are then joined
	// back to the outer query on those columns (NULL-safe).
	domainMode  bool
	domRel      int
	domNode     *Node // the domain relation's input (filled in later)
	doms        []domCol
	aggregating bool
	udfDepth    int // nesting of SQL user-defined function expansion
}

type domCol struct {
	outer int // id in the outer query
	id    int // domain column id in this query
	gid   int // its GROUP BY output id when aggregating (-1 otherwise)
	out   int // its id in the subquery's output
}

// corrError reports a correlated subquery shape the simple decorrelation
// does not handle; planning retries the subquery in domain mode.
type corrError struct{ msg string }

func (e *corrError) Error() string { return "unsupported correlated subquery: " + e.msg }

func corrErr(format string, a ...any) error { return &corrError{fmt.Sprintf(format, a...)} }

type corrEq struct {
	outer *expr.Expr
	gid   int
	outID int
}

type winCall struct {
	spec      string
	partition []*expr.Expr
	order     []SortKey
	call      WinCall
	id        int
}

func newBuilder(ctx context.Context, res Resolver, opts Options, sp *idSpace, outer *builder) *builder {
	if sp == nil {
		sp = &idSpace{}
	}
	return &builder{ctx: ctx, res: res, opts: opts, sp: sp, outer: outer, aggKey: map[string]int{},
		applyIDs: map[int]bool{}, winKey: map[string]int{}, corrOut: map[int]int{}, presentID: -1, domRel: -1}
}

func (b *builder) newID(name string, t types.Type, rel, col int) int {
	b.sp.cols = append(b.sp.cols, colInfo{name: name, t: t, owner: b, rel: rel, col: col})
	return len(b.sp.cols) - 1
}

// declOf is the declared type of a column reference to a table column
// ("" for anything computed).
func (b *builder) declOf(e *expr.Expr) string {
	if e == nil || e.Kind != expr.KCol || e.Col < 0 || e.Col >= len(b.sp.cols) {
		return ""
	}
	c := b.sp.cols[e.Col]
	if c.rel < 0 || c.owner == nil || c.rel >= len(c.owner.rels) {
		return ""
	}
	r := c.owner.rels[c.rel]
	if c.col < 0 || c.col >= len(r.cols) || r.cols[c.col].Type != e.T {
		return ""
	}
	return r.cols[c.col].Decl
}

func (b *builder) col(id int) *expr.Expr {
	c := b.sp.cols[id]
	return expr.Col(id, c.t, c.name)
}

// BuildSelect binds and optimizes a SELECT into a (non-distributed) plan
// whose expressions reference column ids. Use Distribute and Finalize next,
// or Plan to do everything.
func BuildSelect(ctx context.Context, res Resolver, sel *sql.Select, opts Options) (*Node, *builder, error) {
	b := newBuilder(ctx, res, opts, nil, nil)
	n, err := b.build(sel)
	if err != nil {
		return nil, nil, err
	}
	if err := fillDomains(n); err != nil {
		return nil, nil, err
	}
	return n, b, nil
}

// Plan builds a fully distributed, finalized plan.
func Plan(ctx context.Context, res Resolver, sel *sql.Select, opts Options) (*Node, error) {
	if opts.Workers <= 0 {
		opts.Workers = 1
	}
	n, b, err := BuildSelect(ctx, res, sel, opts)
	if err != nil {
		return nil, err
	}
	n = b.distribute(n)
	if err := finalize(n); err != nil {
		return nil, err
	}
	if opts.Codegen {
		markCodegen(n)
	}
	return n, nil
}

// splitAnd splits an AST into its top-level AND conjuncts.
func splitAnd(n *sql.Node) []*sql.Node {
	if n == nil {
		return nil
	}
	if n.Kind == sql.NBin && n.Op == "AND" {
		return append(splitAnd(n.Args[0]), splitAnd(n.Args[1])...)
	}
	return []*sql.Node{n}
}

func (b *builder) resolveFrom(sel *sql.Select) error {
	first := len(b.rels)
	b.rewriteUnnest(sel)
	for fi, f := range sel.From {
		r := &rel{alias: f.Alias, table: f.Table, ids: map[int]int{}, join: f.Join, hidden: sql.UsingHidden(f)}
		if f.Table == seriesTable && f.Sub != nil {
			var n int64
			if b.opts.Subquery != nil {
				v, err := b.opts.Subquery(b.ctx, f.Sub)
				if err != nil {
					return err
				}
				if !v.Null {
					n = v.I
				}
			}
			r.m = seriesManifest(n)
			r.cols = r.m.Schema.Cols
			b.rels = append(b.rels, r)
			b.sp.rels = append(b.sp.rels, r)
			continue
		}
		if f.Sub == nil {
			// a view expands into a derived table
			m, _, err := b.res.Table(b.ctx, f.Table)
			if err == nil && m.View != nil {
				if b.sp.views > 32 {
					return fmt.Errorf("view %s: too many levels of view expansion", f.Table)
				}
				q, err := sql.ParseSelect(m.View.SQL)
				if err != nil {
					return fmt.Errorf("view %s: %w", f.Table, err)
				}
				f.Sub = q
				if len(f.Cols) == 0 {
					f.Cols = m.View.Cols
				}
				if f.Alias == "" {
					f.Alias = f.Table
					if _, t, ok := strings.Cut(f.Table, "."); ok {
						f.Alias = t
					}
				}
				r.alias = f.Alias
				b.sp.views++
				defer func() { b.sp.views-- }()
			}
		}
		if f.Pivot != nil {
			sb := newBuilder(b.ctx, b.res, b.opts, b.sp, nil)
			root, err := sb.build(f.Sub)
			if err != nil {
				return err
			}
			var cols []string
			for _, c := range root.Out {
				cols = append(cols, c.Name)
			}
			x, err := sql.ExpandPivot(f.Pivot, f.Sub, cols)
			if err != nil {
				return err
			}
			f.Sub, f.Pivot = x, nil
			sel.From[fi].Sub, sel.From[fi].Pivot = x, nil
		}
		if f.Sub != nil {
			sb := newBuilder(b.ctx, b.res, b.opts, b.sp, nil)
			root, err := sb.build(f.Sub)
			if err != nil {
				return err
			}
			if len(f.Cols) > len(root.Out) {
				return fmt.Errorf("table %q has %d columns available but %d columns specified", f.Alias, len(root.Out), len(f.Cols))
			}
			r.sub = root
			r.table = "(subquery)"
			for i, c := range root.Out {
				if i < len(f.Cols) {
					c.Name = f.Cols[i]
				}
				r.cols = append(r.cols, c)
			}
		} else {
			m, key, err := b.res.Table(b.ctx, f.Table)
			if err != nil {
				return err
			}
			r.m, r.key, r.cols = m, key, m.Schema.Cols
			if r.alias == "" {
				r.alias = f.Table
				if _, t, ok := strings.Cut(f.Table, "."); ok {
					r.alias = t
				}
			}
		}
		for _, o := range b.rels {
			if o.alias == r.alias {
				return fmt.Errorf("table name %q specified more than once", r.alias)
			}
		}
		b.rels = append(b.rels, r)
		b.sp.rels = append(b.sp.rels, r)
		if f.Natural && len(f.Using) == 0 {
			left := map[string]bool{}
			for _, o := range b.rels[first : len(b.rels)-1] {
				for _, c := range o.cols {
					left[strings.ToLower(c.Name)] = true
				}
			}
			for _, c := range r.cols {
				if left[strings.ToLower(c.Name)] {
					f.Using = append(f.Using, strings.ToLower(c.Name))
				}
			}
			sel.From[fi].Using = f.Using
			r.hidden = sql.UsingHidden(f)
			if len(f.Using) == 0 {
				sel.From[fi].On = &sql.Node{Kind: sql.NLit, Val: types.BoolValue(true)}
			}
		}
		if len(f.Using) > 0 && f.On == nil {
			on, err := sql.UsingOn(sel.From, fi, func(j int) string { return b.rels[first+j].alias },
				func(j int, c string) bool {
					for _, col := range b.rels[first+j].cols {
						if strings.EqualFold(col.Name, c) {
							return true
						}
					}
					return false
				})
			if err != nil {
				return err
			}
			sel.From[fi].On = on // Using stays: it hides the merged columns
		}
	}
	return nil
}

func (b *builder) boolPred(n *sql.Node, where string) (*expr.Expr, error) {
	if n.HasAgg() {
		return nil, fmt.Errorf("aggregate functions are not allowed in %s", where)
	}
	if n.HasWindow() {
		return nil, fmt.Errorf("window functions are not allowed in %s", where)
	}
	e, err := b.bind(n, nil)
	if err != nil {
		return nil, err
	}
	if e.T != types.Bool && e.T != types.Unknown {
		return nil, fmt.Errorf("argument of %s must be boolean, not %v", where, e.T)
	}
	return e, nil
}

func (b *builder) build(sel *sql.Select) (*Node, error) {
	if sel.SetOp != nil {
		return b.buildSetOp(sel)
	}
	if err := b.resolveFrom(sel); err != nil {
		return nil, err
	}

	// WHERE (pre-aggregation). Top-level [NOT] EXISTS / IN (subquery)
	// become semi/anti joins; other subqueries become mark joins or
	// scalar joins whose result columns later conjuncts reference.
	var conj []*expr.Expr
	for _, c := range splitAnd(sel.Where) {
		ok, err := b.topLevelSubquery(c)
		if err != nil {
			return nil, err
		}
		if ok {
			continue
		}
		e, err := b.boolPred(c, "WHERE")
		if err != nil {
			return nil, err
		}
		conj = append(conj, expr.Conjuncts(e)...)
	}
	on := make([][]*expr.Expr, len(sel.From))
	for i, f := range sel.From {
		if f.On == nil {
			continue
		}
		if f.On.HasSubquery() {
			return nil, fmt.Errorf("subqueries are not supported in JOIN ... ON")
		}
		e, err := b.boolPred(f.On, "JOIN/ON")
		if err != nil {
			return nil, err
		}
		on[i] = expr.Conjuncts(e)
	}
	var afterApply []*expr.Expr
	var plain []*expr.Expr
	for _, c := range conj {
		corr, usesApply := false, false
		for _, id := range c.Columns() {
			if b.isOuter(id) {
				corr = true
			}
			if b.applyIDs[id] {
				usesApply = true
			}
		}
		switch {
		case corr && usesApply:
			return nil, corrErr("correlated condition uses a nested subquery")
		case corr:
			b.corrPreds = append(b.corrPreds, c)
		case usesApply:
			afterApply = append(afterApply, c)
		default:
			plain = append(plain, c)
		}
	}
	for i := range on {
		for _, c := range on[i] {
			for _, id := range c.Columns() {
				if b.isOuter(id) {
					return nil, corrErr("correlated reference in JOIN ... ON")
				}
			}
		}
	}

	// Expand SELECT * and name the items.
	type item struct {
		node *sql.Node
		name string
	}
	var items []item
	for _, it := range sel.Items {
		if it.Star {
			found := false
			for _, r := range b.rels {
				if r.domain || (it.StarTable != "" && it.StarTable != r.alias) {
					continue
				}
				found = true
			cols:
				for _, c := range r.cols {
					if r.hidden[strings.ToLower(c.Name)] || strings.HasPrefix(c.Name, sql.HiddenPrefix) {
						continue
					}
					for _, x := range it.Exclude {
						if strings.EqualFold(x, c.Name) {
							continue cols
						}
					}
					items = append(items, item{node: &sql.Node{Kind: sql.NCol, Table: r.alias, Name: c.Name}, name: c.Name})
				}
			}
			if !found {
				return nil, fmt.Errorf("no table matches %s.*", it.StarTable)
			}
			continue
		}
		name := it.Alias
		if name == "" {
			name = sql.DefaultName(it.Expr)
		}
		items = append(items, item{node: it.Expr, name: name})
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("SELECT list is empty")
	}

	aggregate := len(sel.GroupBy) > 0 || sel.Having != nil
	for _, it := range items {
		aggregate = aggregate || it.node.HasAgg()
	}
	for _, o := range sel.OrderBy {
		aggregate = aggregate || o.Expr.HasAgg()
	}

	aliasOf := func(n *sql.Node) int {
		if n.Kind == sql.NLit && n.Val.Type == types.Int64 {
			if i := int(n.Val.I); i >= 1 && i <= len(items) {
				return i - 1
			}
		}
		if n.Kind == sql.NCol && n.Table == "" {
			for i, it := range items {
				if it.name == n.Name {
					return i
				}
			}
		}
		return -1
	}

	// GROUP BY (ordinals and output aliases allowed when not a column).
	var postMode *postAgg
	if aggregate {
		postMode = &postAgg{}
		for _, g := range sel.GroupBy {
			gn := g
			if i := aliasOf(g); i >= 0 && (g.Kind == sql.NLit || !b.isColumn(g)) {
				gn = items[i].node
			}
			if gn.HasAgg() {
				return nil, fmt.Errorf("aggregate functions are not allowed in GROUP BY")
			}
			if gn.HasWindow() {
				return nil, fmt.Errorf("window functions are not allowed in GROUP BY")
			}
			e, err := b.bind(gn, nil)
			if err != nil {
				return nil, err
			}
			b.groups = append(b.groups, e)
			b.gIDs = append(b.gIDs, b.newID(gn.String(), e.T, -1, -1))
		}
		// Domain columns are grouping keys: one group set per outer row.
		b.aggregating = true
		for i := range b.doms {
			b.groupDomain(i)
		}
	}

	// Correlation with the enclosing query (subquery builders only).
	correlated := len(b.corrPreds) > 0
	if correlated {
		if sel.Limit >= 0 || sel.Offset > 0 {
			return nil, corrErr("LIMIT")
		}
		if aggregate {
			if len(sel.GroupBy) > 0 {
				return nil, corrErr("GROUP BY with a correlated condition")
			}
			for _, p := range b.corrPreds {
				inner, outer, ok := b.splitCorrEq(p)
				if !ok {
					return nil, corrErr("aggregate subqueries need equality correlation (%s)", p)
				}
				b.groups = append(b.groups, inner)
				gid := b.newID(inner.String(), inner.T, -1, -1)
				b.gIDs = append(b.gIDs, gid)
				b.corrEqs = append(b.corrEqs, corrEq{outer: outer, gid: gid})
			}
		} else {
			seen := map[int]bool{}
			for _, p := range b.corrPreds {
				for _, id := range p.Columns() {
					if !b.isOuter(id) && !seen[id] {
						seen[id] = true
						b.corrInner = append(b.corrInner, id)
					}
				}
			}
		}
	}

	b.winOK = true
	var selExprs []*expr.Expr
	for _, it := range items {
		e, err := b.bind(it.node, postMode)
		if err != nil {
			return nil, err
		}
		selExprs = append(selExprs, e)
	}
	b.winOK = false
	var having *expr.Expr
	if sel.Having != nil {
		if sel.Having.HasWindow() {
			return nil, fmt.Errorf("window functions are not allowed in HAVING")
		}
		e, err := b.bind(sel.Having, postMode)
		if err != nil {
			return nil, err
		}
		having = e
	}
	// ORDER BY: output alias/ordinal, else an expression (hidden column).
	type orderRef struct {
		pos        int // index into items, or -1-k for hidden column k
		desc       bool
		nullsFirst bool
	}
	var orders []orderRef
	var hidden []*expr.Expr
	if !correlated {
		b.winOK = true
		for _, o := range sel.OrderBy {
			if i := aliasOf(o.Expr); i >= 0 {
				orders = append(orders, orderRef{pos: i, desc: o.Desc, nullsFirst: o.NullsFirst()})
				continue
			}
			e, err := b.bind(o.Expr, postMode)
			if err != nil {
				return nil, err
			}
			pos := -1
			for i, se := range selExprs {
				if exprKey(se) == exprKey(e) {
					pos = i
				}
			}
			if pos < 0 {
				if sel.Distinct {
					return nil, fmt.Errorf("for SELECT DISTINCT, ORDER BY expressions must appear in select list")
				}
				pos = -1 - len(hidden)
				hidden = append(hidden, e)
			}
			orders = append(orders, orderRef{pos: pos, desc: o.Desc, nullsFirst: o.NullsFirst()})
		}
		b.winOK = false
	}
	if correlated && len(b.wins) > 0 {
		return nil, corrErr("window functions")
	}
	if b.outer != nil {
		check := func(es ...*expr.Expr) error {
			for _, e := range es {
				if e == nil {
					continue
				}
				for _, id := range e.Columns() {
					if b.isOuter(id) {
						return corrErr("outer column %s referenced outside WHERE", b.sp.cols[id].name)
					}
				}
			}
			return nil
		}
		if err := check(append(append(selExprs, having), append(hidden, b.groups...)...)...); err != nil {
			return nil, err
		}
		for _, a := range b.aggs {
			if err := check(a.Arg); err != nil {
				return nil, err
			}
			for _, k := range a.Order {
				if err := check(k.Expr); err != nil {
					return nil, err
				}
			}
		}
	}
	// A correlated aggregate without GROUP BY yields one row even when no
	// inner row matches: remember the item's (and HAVING's) value over an
	// empty group (COUNT is 0, everything else NULL).
	scalarAgg := aggregate && (correlated || (len(b.doms) > 0 && len(sel.GroupBy) == 0))
	if scalarAgg {
		b.emptyItem = b.emptyValue(selExprs[0])
		if having != nil {
			b.emptyHaving = b.emptyValue(having)
			var err error
			b.emptyItem, err = makeCase([]*expr.Expr{b.emptyHaving}, []*expr.Expr{b.emptyItem}, expr.Const(types.NullValue(b.emptyItem.T)))
			if err != nil {
				return nil, err
			}
		}
	}

	// ---- build the operator tree ----
	var root *Node
	if len(b.rels) == 0 && b.domRel < 0 {
		root = &Node{Kind: KValues, Rows: [][]types.Value{{}}, EstRows: 1, Dist: Dist{Kind: DistSingle}}
		if len(plain) > 0 {
			pred := expr.AndAll(plain)
			root = &Node{Kind: KFilter, Inputs: []*Node{root}, Pred: pred, EstRows: 1, Limit: -1}
		}
	} else {
		for len(on) < len(b.rels) {
			on = append(on, nil)
		}
		var err error
		if on, err = b.placeDomain(on); err != nil {
			return nil, err
		}
		if root, err = b.joinTree(plain, on); err != nil {
			return nil, err
		}
	}
	root = b.attachApplies(root, false)
	if len(afterApply) > 0 {
		pred := expr.AndAll(afterApply)
		root = &Node{Kind: KFilter, Inputs: []*Node{root}, Pred: pred, Out: root.Out, OutIDs: root.OutIDs, EstRows: root.EstRows * b.selectivity(pred), Limit: -1}
	}

	if aggregate {
		agg := &Node{Kind: KAgg, Inputs: []*Node{root}, Groups: b.groups, Aggs: b.aggs, AggMode: AggComplete, Limit: -1}
		for i, e := range b.groups {
			agg.Out = append(agg.Out, types.Column{Name: b.sp.cols[b.gIDs[i]].name, Type: e.T})
			agg.OutIDs = append(agg.OutIDs, b.gIDs[i])
		}
		for i, a := range b.aggs {
			agg.Out = append(agg.Out, types.Column{Name: a.String(), Type: a.T})
			agg.OutIDs = append(agg.OutIDs, b.aggIDs[i])
		}
		agg.EstRows = estimateGroups(b, root.EstRows)
		root = agg
		root = b.attachApplies(root, true)
		if having != nil {
			root = &Node{Kind: KFilter, Inputs: []*Node{root}, Pred: having, Out: root.Out, OutIDs: root.OutIDs, EstRows: root.EstRows / 3, Limit: -1}
		}
	}
	root = b.windowNodes(root)

	// Projection: items, correlation columns, hidden ORDER BY columns.
	proj := &Node{Kind: KProject, Inputs: []*Node{root}, EstRows: root.EstRows, Limit: -1}
	add := func(name string, e *expr.Expr) int {
		id := b.newID(name, e.T, -1, -1)
		proj.Exprs = append(proj.Exprs, e)
		proj.Out = append(proj.Out, types.Column{Name: name, Type: e.T, Decl: b.declOf(e)})
		proj.OutIDs = append(proj.OutIDs, id)
		return id
	}
	for i, e := range selExprs {
		b.itemIDs = append(b.itemIDs, add(items[i].name, e))
	}
	for _, id := range b.corrInner {
		b.corrOut[id] = add(b.sp.cols[id].name, b.col(id))
	}
	for i := range b.corrEqs {
		b.corrEqs[i].outID = add(b.sp.cols[b.corrEqs[i].gid].name, b.col(b.corrEqs[i].gid))
	}
	for i := range b.doms {
		d := &b.doms[i]
		ref := b.col(d.id)
		if d.gid >= 0 {
			ref = b.col(d.gid)
		}
		d.out = add(b.sp.cols[d.id].name, ref)
	}
	if scalarAgg {
		b.presentID = add("_present", expr.Const(types.BoolValue(true)))
	}
	visible := len(proj.Exprs)
	for i, e := range hidden {
		add(fmt.Sprintf("_hidden%d", i), e)
	}
	root = proj

	if sel.Distinct {
		agg := &Node{Kind: KAgg, Inputs: []*Node{root}, AggMode: AggComplete, Out: root.Out, Limit: -1, EstRows: root.EstRows / 2}
		for i, id := range root.OutIDs {
			agg.Groups = append(agg.Groups, expr.Col(id, root.Out[i].Type, root.Out[i].Name))
			agg.OutIDs = append(agg.OutIDs, b.newID(root.Out[i].Name, root.Out[i].Type, -1, -1))
		}
		// downstream references use the DISTINCT output ids
		remapIDs := map[int]int{}
		for i, id := range root.OutIDs {
			remapIDs[id] = agg.OutIDs[i]
		}
		for i := range b.itemIDs {
			b.itemIDs[i] = remapIDs[b.itemIDs[i]]
		}
		for k, v := range b.corrOut {
			b.corrOut[k] = remapIDs[v]
		}
		for i := range b.corrEqs {
			b.corrEqs[i].outID = remapIDs[b.corrEqs[i].outID]
		}
		for i := range b.doms {
			b.doms[i].out = remapIDs[b.doms[i].out]
		}
		root = agg
	}

	var sortKeys []SortKey
	for _, o := range orders {
		p := o.pos
		if p < 0 {
			p = visible + (-1 - p)
		}
		id := root.OutIDs[p]
		sortKeys = append(sortKeys, SortKey{Expr: expr.Col(id, root.Out[p].Type, root.Out[p].Name), Desc: o.desc, NullsFirst: o.nullsFirst})
	}
	root = b.orderLimit(root, sortKeys, sel.Limit, sel.Offset)
	if len(hidden) > 0 {
		p := &Node{Kind: KProject, Inputs: []*Node{root}, EstRows: root.EstRows, Limit: -1}
		for i := 0; i < visible; i++ {
			p.Exprs = append(p.Exprs, expr.Col(root.OutIDs[i], root.Out[i].Type, root.Out[i].Name))
			p.Out = append(p.Out, root.Out[i])
			p.OutIDs = append(p.OutIDs, root.OutIDs[i])
		}
		root = p
	}
	return root, nil
}

// orderLimit adds ORDER BY / LIMIT / OFFSET above root.
func (b *builder) orderLimit(root *Node, sortKeys []SortKey, limit, offset int) *Node {
	limited := limit >= 0 || offset > 0
	top := limit
	if limit >= 0 {
		top = limit + offset
	}
	switch {
	case len(b.doms) > 0 && limited:
		// LIMIT per outer row: number the rows of each domain value.
		return b.domainLimit(root, sortKeys, limit, offset)
	case len(b.doms) > 0:
		// a subquery's row order is irrelevant
		return root
	case len(sortKeys) > 0:
		root = &Node{Kind: KSort, Inputs: []*Node{root}, Out: root.Out, OutIDs: root.OutIDs, Keys: sortKeys, Limit: top, EstRows: root.EstRows}
		if offset == 0 {
			return root
		}
	case !limited:
		return root
	}
	est := root.EstRows
	if limit >= 0 {
		est = min(est, float64(limit))
	}
	return &Node{Kind: KLimit, Inputs: []*Node{root}, Out: root.Out, OutIDs: root.OutIDs, Limit: limit, Offset: offset, EstRows: est}
}

// splitCorrEq splits a correlated conjunct inner = outer.
func (b *builder) splitCorrEq(p *expr.Expr) (inner, outer *expr.Expr, ok bool) {
	if p.Kind != expr.KBin || p.Op != expr.Eq {
		return nil, nil, false
	}
	side := func(e *expr.Expr) int { // 1 inner only, 2 outer only, 0 mixed/constant
		in, out := false, false
		for _, id := range e.Columns() {
			if !b.isOuter(id) {
				in = true
			} else {
				out = true
			}
		}
		switch {
		case in && !out:
			return 1
		case out && !in:
			return 2
		}
		return 0
	}
	l, r := side(p.Args[0]), side(p.Args[1])
	switch {
	case l == 1 && r == 2:
		return p.Args[0], p.Args[1], true
	case l == 2 && r == 1:
		return p.Args[1], p.Args[0], true
	}
	return nil, nil, false
}

// emptyValue rewrites a post-aggregation expression to its value over no
// input rows: COUNT columns become 0, other aggregates and group columns NULL.
func (b *builder) emptyValue(e *expr.Expr) *expr.Expr {
	repl := map[int]*expr.Expr{}
	for i, a := range b.aggs {
		if a.Func == "count" {
			repl[b.aggIDs[i]] = expr.Const(types.IntValue(0))
		} else {
			repl[b.aggIDs[i]] = expr.Const(types.NullValue(a.T))
		}
	}
	for i, g := range b.groups {
		repl[b.gIDs[i]] = expr.Const(types.NullValue(g.T))
	}
	return substitute(e, repl)
}

// substitute replaces column references by expressions.
func substitute(e *expr.Expr, repl map[int]*expr.Expr) *expr.Expr {
	if e.Kind == expr.KCol {
		if r, ok := repl[e.Col]; ok {
			return expr.Cast(r, e.T)
		}
		return e
	}
	c := *e
	c.Args = make([]*expr.Expr, len(e.Args))
	for i, a := range e.Args {
		c.Args[i] = substitute(a, repl)
	}
	return &c
}

func (b *builder) isColumn(n *sql.Node) bool {
	if n.Kind != sql.NCol {
		return false
	}
	_, err := b.lookup(n.Table, n.Name, false)
	return err == nil
}

// lookup resolves a column reference to its id, allocating it on first use.
// Names not found in this query's FROM resolve against the enclosing query
// (a correlated reference).
func (b *builder) lookup(qual, name string, alloc bool) (int, error) {
	if qual != "" && !b.hasAlias(qual) && b.hasColumn(qual+"."+name) {
		// a.b naming field b of struct column a (flattened to "a.b")
		qual, name = "", qual+"."+name
	}
	found := -1
	var fr, fc int
	for ri, r := range b.rels {
		if r.domain || (qual != "" && r.alias != qual) {
			continue
		}
		if qual == "" && r.hidden[strings.ToLower(name)] {
			continue // merged USING column: resolved on the other side
		}
		for ci, c := range r.cols {
			if strings.EqualFold(c.Name, name) {
				if found >= 0 {
					return 0, fmt.Errorf("column reference %q is ambiguous", name)
				}
				found, fr, fc = 1, ri, ci
				break
			}
		}
	}
	if found < 0 {
		if b.outer != nil {
			id, err := b.outer.lookup(qual, name, alloc)
			if err != nil || id < 0 {
				return id, err
			}
			if b.sp.cols[id].owner != b.outer {
				return 0, corrErr("reference %q to a query more than one level out", name)
			}
			if b.domainMode {
				return b.domainCol(id, alloc), nil
			}
			return id, nil
		}
		if qual != "" {
			return 0, fmt.Errorf("column %s.%s does not exist", qual, name)
		}
		return 0, fmt.Errorf("column %q does not exist", name)
	}
	r := b.rels[fr]
	if id, ok := r.ids[fc]; ok {
		return id, nil
	}
	if !alloc {
		return -1, nil
	}
	id := b.newID(r.alias+"."+r.cols[fc].Name, r.cols[fc].Type, fr, fc)
	r.ids[fc] = id
	return id, nil
}

// postAgg marks binding above an aggregation.
type postAgg struct{}

var binOps = map[string]expr.Op{
	"+": expr.Add, "-": expr.Sub, "*": expr.Mul, "/": expr.Div, "%": expr.Mod,
	"=": expr.Eq, "<>": expr.Ne, "<": expr.Lt, "<=": expr.Le, ">": expr.Gt, ">=": expr.Ge,
	"AND": expr.And, "OR": expr.Or,
}

// exprKey is a canonical string for matching bound expressions.
func exprKey(e *expr.Expr) string {
	c := e.Remap(func(i int) int { return i })
	c.Walk(func(x *expr.Expr) {
		if x.Kind == expr.KCol {
			x.Name = fmt.Sprintf("#%d", x.Col)
		}
	})
	return c.String()
}

// bind converts an AST expression. With post != nil the expression is
// evaluated above the aggregation: group-by expressions and aggregates
// become references to the aggregation's output columns.
func (b *builder) bind(n *sql.Node, post *postAgg) (*expr.Expr, error) {
	if n.Kind == sql.NFunc {
		body, err := b.expandUDF(n)
		if err != nil {
			return nil, err
		}
		if body != nil {
			b.udfDepth++
			defer func() { b.udfDepth-- }()
			return b.bind(body, post)
		}
	}
	if n.IsWindow() {
		return b.bindWindow(n, post)
	}
	if post != nil {
		if !n.HasAgg() && !n.HasSubquery() && !n.HasWindow() {
			if e, err := b.bind(n, nil); err == nil {
				k := exprKey(e)
				for i, g := range b.groups {
					if exprKey(g) == k {
						return b.col(b.gIDs[i]), nil
					}
				}
				if e.Kind == expr.KConst {
					return e, nil
				}
			}
		}
		if n.IsAgg() {
			return b.bindAgg(n)
		}
		if n.Kind == sql.NCol {
			if e, err := b.bind(n, nil); err == nil && b.isOuter(e.Col) {
				return nil, corrErr("outer column %s above an aggregation", n.String())
			}
			return nil, fmt.Errorf("column %q must appear in the GROUP BY clause or be used in an aggregate function", n.String())
		}
	} else if n.IsAgg() {
		return nil, fmt.Errorf("aggregate function %s is not allowed here", n.Name)
	}
	switch n.Kind {
	case sql.NBin:
		if (n.Op == "+" || n.Op == "-") && (isIntervalExpr(n.Args[0]) || isIntervalExpr(n.Args[1])) ||
			isIntervalLit(n.Args[0]) || isIntervalLit(n.Args[1]) {
			return b.bindIntervalArith(n, post)
		}
	case sql.NCast:
		if n.TypeName == "interval" {
			// a standalone interval is shown as text ('1 day 02:00:00')
			iv := n.Args[0]
			if iv.Kind != sql.NLit || iv.Val.Null {
				return nil, fmt.Errorf("INTERVAL must be a literal")
			}
			months, micros, err := expr.ParseInterval(iv.Val.String())
			if err != nil {
				return nil, err
			}
			return expr.Const(types.StringValue(expr.FormatMonthsInterval(months, micros))), nil
		}
	case sql.NSubquery:
		return b.scalarSubquery(n.Sub, post)
	case sql.NExists:
		return b.existsMark(n.Sub, post)
	case sql.NIn:
		if n.Sub != nil {
			return b.inMark(n, post)
		}
	}

	args := make([]*expr.Expr, len(n.Args))
	if n.Kind != sql.NCase {
		for i, a := range n.Args {
			e, err := b.bind(a, post)
			if err != nil {
				return nil, err
			}
			args[i] = e
		}
	}
	switch n.Kind {
	case sql.NCol:
		id, err := b.lookup(n.Table, n.Name, true)
		if err != nil {
			if (n.Table != "" || strings.Contains(n.Name, ".")) && !isCorrErr(err) {
				if e := b.superPath(n); e != nil {
					return e, nil
				}
			}
			return nil, err
		}
		return b.col(id), nil
	case sql.NLit:
		return expr.Const(n.Val), nil
	case sql.NBin:
		op := binOps[n.Op]
		if op >= expr.Add && op <= expr.Mod && (args[0].T.IsDecimal() || args[1].T.IsDecimal()) {
			// in decimal arithmetic an INTEGER / SMALLINT column counts
			// as NUMERIC(10,0) / NUMERIC(5,0), as in Redshift
			for i, a := range args {
				if a.T == types.Int64 {
					switch types.ParseDecl(b.declOf(a)).Kind {
					case "integer":
						args[i] = expr.Cast(a, types.Decimal(10, 0))
					case "smallint":
						args[i] = expr.Cast(a, types.Decimal(5, 0))
					}
				}
			}
		}
		return expr.NewBin(op, args[0], args[1])
	case sql.NUnary:
		a := args[0]
		switch n.Op {
		case "NOT":
			if a.T != types.Bool && a.T != types.Unknown {
				return nil, fmt.Errorf("argument of NOT must be boolean")
			}
			return notExpr(a), nil
		case "-":
			if !a.T.IsNumeric() {
				return nil, fmt.Errorf("unary minus requires a number")
			}
			return &expr.Expr{Kind: expr.KUnary, Op: expr.Neg, T: a.T, Args: []*expr.Expr{a}}, nil
		case "IS NULL":
			return &expr.Expr{Kind: expr.KUnary, Op: expr.IsNull, T: types.Bool, Args: []*expr.Expr{a}}, nil
		case "IS NOT NULL":
			return &expr.Expr{Kind: expr.KUnary, Op: expr.IsNotNull, T: types.Bool, Args: []*expr.Expr{a}}, nil
		}
	case sql.NFunc:
		if n.Name == "slice_num" && len(args) == 0 {
			return b.sliceNum(), nil
		}
		if se, ok := b.res.(SessionFuncs); ok {
			if e, handled, err := se.SessionFunc(n.Name, args); handled || err != nil {
				return e, err
			}
		}
		if n.Name == "nvl" {
			n.Name = "coalesce"
		}
		if strings.HasPrefix(n.Name, "__") {
			return nil, fmt.Errorf("unknown function %s", n.Name)
		}
		if a, ok := expr.FuncAlias[n.Name]; ok {
			n.Name = a
		}
		if n.Name == "rsf_nav" && len(args) > 0 && args[0].T != types.Super {
			args[0] = expr.Cast(args[0], types.Super)
		}
		t, err := expr.FuncType(n.Name, args)
		if err != nil {
			return nil, err
		}
		if n.Name == "coalesce" {
			for i := range args {
				args[i] = expr.Cast(args[i], t)
			}
		}
		return &expr.Expr{Kind: expr.KFunc, Name: n.Name, T: t, Args: args}, nil
	case sql.NCase:
		return b.bindCase(n, post)
	case sql.NIn:
		t := args[0].T
		for _, a := range args[1:] {
			ct, err := expr.CommonType(t, a.T)
			if err != nil {
				return nil, err
			}
			t = ct
		}
		for i := range args {
			args[i] = expr.Cast(args[i], t)
		}
		return &expr.Expr{Kind: expr.KIn, T: types.Bool, Args: args, Neg: n.Neg}, nil
	case sql.NLike:
		if args[1].Kind != expr.KConst || args[1].T != types.String {
			return nil, fmt.Errorf("LIKE pattern must be a string literal")
		}
		if args[0].T != types.String {
			return nil, fmt.Errorf("LIKE requires a string operand")
		}
		return &expr.Expr{Kind: expr.KLike, T: types.Bool, Args: args[:1], Val: args[1].Val, Neg: n.Neg}, nil
	case sql.NCast:
		t, err := types.ParseType(n.TypeName)
		if err != nil {
			return nil, err
		}
		if err := expr.CheckConstCast(args[0], t); err != nil {
			return nil, err
		}
		return expr.Cast(args[0], t), nil
	}
	return nil, fmt.Errorf("unsupported expression %s", n)
}

func notExpr(a *expr.Expr) *expr.Expr {
	return &expr.Expr{Kind: expr.KUnary, Op: expr.Not, T: types.Bool, Args: []*expr.Expr{expr.Cast(a, types.Bool)}}
}

func (b *builder) bindCase(n *sql.Node, post *postAgg) (*expr.Expr, error) {
	args := n.Args
	var operand *expr.Expr
	if n.HasOperand {
		e, err := b.bind(args[0], post)
		if err != nil {
			return nil, err
		}
		operand = e
		args = args[1:]
	}
	end := len(args)
	if n.HasElse {
		end--
	}
	var conds, vals []*expr.Expr
	for i := 0; i+1 < end; i += 2 {
		c, err := b.bind(args[i], post)
		if err != nil {
			return nil, err
		}
		if operand != nil {
			if c, err = expr.NewBin(expr.Eq, operand, c); err != nil {
				return nil, err
			}
		}
		v, err := b.bind(args[i+1], post)
		if err != nil {
			return nil, err
		}
		conds, vals = append(conds, c), append(vals, v)
	}
	els := expr.Const(types.NullValue(types.Unknown))
	if n.HasElse {
		e, err := b.bind(args[end], post)
		if err != nil {
			return nil, err
		}
		els = e
	}
	return makeCase(conds, vals, els)
}

func makeCase(conds, vals []*expr.Expr, els *expr.Expr) (*expr.Expr, error) {
	t := types.Unknown
	for _, v := range append(append([]*expr.Expr{}, vals...), els) {
		ct, err := expr.CommonType(t, v.T)
		if err != nil {
			return nil, fmt.Errorf("CASE types: %w", err)
		}
		t = ct
	}
	if t == types.Unknown {
		t = types.String
	}
	out := &expr.Expr{Kind: expr.KCase, T: t}
	for i := range conds {
		out.Args = append(out.Args, expr.Cast(conds[i], types.Bool), expr.Cast(vals[i], t))
	}
	out.Args = append(out.Args, expr.Cast(els, t))
	return out, nil
}

func (b *builder) bindAgg(n *sql.Node) (*expr.Expr, error) {
	call := AggCall{Func: n.Name, Distinct: n.Distinct}
	if n.Star {
		if n.Name != "count" {
			return nil, fmt.Errorf("%s(*) is not supported", n.Name)
		}
		call.T = types.Int64
		call.Distinct = false
	} else if CollectFuncs[n.Name] {
		if err := b.collectAgg(n, &call); err != nil {
			return nil, err
		}
	} else {
		if len(n.Args) != 1 {
			return nil, fmt.Errorf("%s expects one argument", n.Name)
		}
		if n.Args[0].HasAgg() {
			return nil, fmt.Errorf("aggregate calls cannot be nested")
		}
		if n.Args[0].HasWindow() {
			return nil, fmt.Errorf("window functions are not allowed in aggregate arguments")
		}
		arg, err := b.bind(n.Args[0], nil)
		if err != nil {
			return nil, err
		}
		if arg.T == types.Super && (n.Name == "sum" || n.Name == "avg") {
			arg = expr.Cast(arg, types.Float64)
		}
		call.Arg, call.InT = arg, arg.T
		switch n.Name {
		case "count":
			call.T = types.Int64
		case "sum":
			if !arg.T.IsNumeric() {
				return nil, fmt.Errorf("sum requires a numeric argument")
			}
			call.T = arg.T
			if arg.T.IsDecimal() {
				call.T = types.Decimal(types.MaxDecimalPrecision, arg.T.Scale())
			}
		case "avg":
			if !arg.T.IsNumeric() {
				return nil, fmt.Errorf("avg requires a numeric argument")
			}
			call.T = types.Float64
			switch {
			case arg.T.IsDecimal():
				// NUMERIC(38, s), the argument's scale
				call.T = types.Decimal(types.MaxDecimalPrecision, arg.T.Scale())
			case arg.T == types.Int64:
				call.T = types.Int64 // BIGINT, the quotient truncated
			}
		default:
			call.T = arg.T
			call.Distinct = false // min/max(DISTINCT x) = min/max(x)
		}
	}
	key := call.Func + ":" + "*"
	if call.Arg != nil {
		key = call.Func + ":" + exprKey(call.Arg)
	}
	if call.Distinct {
		key += ":distinct"
	}
	if call.IsCollect() {
		key += collectKey(call)
	}
	i, ok := b.aggKey[key]
	if !ok {
		i = len(b.aggs)
		b.aggKey[key] = i
		b.aggs = append(b.aggs, call)
		b.aggIDs = append(b.aggIDs, b.newID(call.String(), call.T, -1, -1))
	}
	return b.col(b.aggIDs[i]), nil
}

// relsOf returns the set of this query's relations an expression
// references.
func (b *builder) relsOf(e *expr.Expr) uint64 {
	var s uint64
	for _, id := range e.Columns() {
		if c := b.sp.cols[id]; c.owner == b && c.rel >= 0 {
			s |= 1 << uint(c.rel)
		}
	}
	return s
}

// leafNode builds the input of relation ri with its pushed-down predicates.
func (b *builder) leafNode(ri int) *Node {
	if b.rels[ri].sub != nil {
		return b.derivedNode(ri)
	}
	return b.scanNode(ri)
}

// derivedNode exposes a derived table's plan under this query's column ids.
func (b *builder) derivedNode(ri int) *Node {
	r := b.rels[ri]
	var cols []int
	for c := range r.ids {
		cols = append(cols, c)
	}
	sort.Ints(cols)
	if len(cols) == 0 {
		cols = []int{0}
		r.ids[0] = b.newID(r.alias+"."+r.cols[0].Name, r.cols[0].Type, ri, 0)
	}
	p := &Node{Kind: KProject, Inputs: []*Node{r.sub}, Limit: -1, EstRows: r.sub.EstRows}
	for _, c := range cols {
		p.Exprs = append(p.Exprs, expr.Col(r.sub.OutIDs[c], r.sub.Out[c].Type, r.sub.Out[c].Name))
		p.Out = append(p.Out, r.cols[c])
		p.OutIDs = append(p.OutIDs, r.ids[c])
	}
	if len(r.preds) == 0 {
		return p
	}
	return &Node{Kind: KFilter, Inputs: []*Node{p}, Pred: expr.AndAll(r.preds), Out: p.Out, OutIDs: p.OutIDs, EstRows: r.est, Limit: -1}
}

// scanNode builds the scan for relation ri with its pushed-down predicates.
func (b *builder) scanNode(ri int) *Node {
	r := b.rels[ri]
	var cols []int
	for c := range r.ids {
		cols = append(cols, c)
	}
	sort.Ints(cols)
	if len(cols) == 0 && len(r.m.Schema.Cols) > 0 {
		// COUNT(*)-style query: read the narrowest column for row counts.
		best := 0
		for i, c := range r.m.Schema.Cols {
			if c.Type != types.String && r.m.Schema.Cols[best].Type == types.String {
				best = i
			}
		}
		cols = []int{best}
		r.ids[best] = b.newID(r.alias+"."+r.m.Schema.Cols[best].Name, r.m.Schema.Cols[best].Type, ri, best)
	}
	if r.m.Virtual {
		return b.virtualNode(r, cols)
	}
	n := &Node{Kind: KScan, Table: r.table, ManifestKey: r.key, ScanCols: cols, External: r.m.External, Limit: -1, Shared: r.m.ReadOnly}
	for _, c := range cols {
		if c == SliceCol {
			n.Out = append(n.Out, types.Column{Name: "slice_num", Type: types.Int64})
			n.OutIDs = append(n.OutIDs, r.ids[c])
			continue
		}
		n.Out = append(n.Out, r.m.Schema.Cols[c])
		n.OutIDs = append(n.OutIDs, r.ids[c])
	}
	n.Filter = expr.AndAll(r.preds)
	n.EstRows = r.est
	switch {
	case r.m.External != nil:
		n.Dist = Dist{Kind: DistAny}
	case r.m.DistStyle == catalog.DistKey:
		dk := r.m.DistKeyIndex()
		if id, ok := r.ids[dk]; ok {
			n.Dist = Dist{Kind: DistHash, Keys: []int{id}}
		} else {
			n.Dist = Dist{Kind: DistAny}
		}
	default:
		n.Dist = Dist{Kind: DistAny}
	}
	return n
}

// BindScalar binds an expression over a single table's columns (column
// indexes in the result are table column positions). A nil manifest binds
// a constant expression.
func BindScalar(ctx context.Context, m *catalog.Manifest, alias string, n *sql.Node) (*expr.Expr, error) {
	b := newBuilder(ctx, nil, Options{}, nil, nil)
	if m == nil {
		m = &catalog.Manifest{}
	}
	b.rels = []*rel{{alias: alias, table: alias, m: m, cols: m.Schema.Cols, ids: map[int]int{}}}
	if n.HasAgg() {
		return nil, fmt.Errorf("aggregates are not allowed here")
	}
	if n.HasSubquery() {
		return nil, fmt.Errorf("subqueries are not allowed here")
	}
	if n.HasWindow() {
		return nil, fmt.Errorf("window functions are not allowed here")
	}
	e, err := b.bind(n, nil)
	if err != nil {
		return nil, err
	}
	return e.Remap(func(id int) int { return b.sp.cols[id].col }), nil
}

// isOuter reports whether a column id belongs to an enclosing query (a
// correlated reference).
func (b *builder) isOuter(id int) bool {
	o := b.sp.cols[id].owner
	for x := b.outer; x != nil; x = x.outer {
		if o == x {
			return true
		}
	}
	return false
}

func (b *builder) hasAlias(a string) bool {
	for _, r := range b.rels {
		if !r.domain && r.alias == a {
			return true
		}
	}
	return false
}

func (b *builder) hasColumn(name string) bool {
	for _, r := range b.rels {
		if r.domain {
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
