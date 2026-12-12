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
}

type rel struct {
	alias string
	table string
	m     *catalog.Manifest
	key   string
	ids   map[int]int // table column -> column id
	preds []*expr.Expr
	est   float64 // estimated rows after local predicates
}

type colInfo struct {
	name string
	t    types.Type
	rel  int // -1 for derived columns
	col  int
}

type builder struct {
	ctx    context.Context
	res    Resolver
	opts   Options
	rels   []*rel
	cols   []colInfo // indexed by column id
	groups []*expr.Expr
	gIDs   []int
	aggs   []AggCall
	aggIDs []int
	aggKey map[string]int
}

func (b *builder) newID(name string, t types.Type, rel, col int) int {
	b.cols = append(b.cols, colInfo{name: name, t: t, rel: rel, col: col})
	return len(b.cols) - 1
}

// BuildSelect binds and optimizes a SELECT into a (non-distributed) plan
// whose expressions reference column ids. Use Distribute and Finalize next,
// or Plan to do everything.
func BuildSelect(ctx context.Context, res Resolver, sel *sql.Select, opts Options) (*Node, *builder, error) {
	b := &builder{ctx: ctx, res: res, opts: opts, aggKey: map[string]int{}}
	n, err := b.build(sel)
	return n, b, err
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

func (b *builder) build(sel *sql.Select) (*Node, error) {
	for _, f := range sel.From {
		m, key, err := b.res.Table(b.ctx, f.Table)
		if err != nil {
			return nil, err
		}
		alias := f.Alias
		if alias == "" {
			alias = f.Table
			if _, t, ok := strings.Cut(f.Table, "."); ok {
				alias = t
			}
		}
		for _, r := range b.rels {
			if r.alias == alias {
				return nil, fmt.Errorf("table name %q specified more than once", alias)
			}
		}
		b.rels = append(b.rels, &rel{alias: alias, table: f.Table, m: m, key: key, ids: map[int]int{}})
	}

	// WHERE and ON conditions (pre-aggregation).
	var conj []*expr.Expr
	addPred := func(n *sql.Node) error {
		if n == nil {
			return nil
		}
		if n.HasAgg() {
			return fmt.Errorf("aggregate functions are not allowed in WHERE or ON")
		}
		e, err := b.bind(n, nil)
		if err != nil {
			return err
		}
		if e.T != types.Bool && e.T != types.Unknown {
			return fmt.Errorf("argument of WHERE must be boolean, not %v", e.T)
		}
		conj = append(conj, expr.Conjuncts(e)...)
		return nil
	}
	if err := addPred(sel.Where); err != nil {
		return nil, err
	}
	for _, f := range sel.From {
		if err := addPred(f.On); err != nil {
			return nil, err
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
			for ri, r := range b.rels {
				if it.StarTable != "" && it.StarTable != r.alias {
					continue
				}
				found = true
				for ci, c := range r.m.Schema.Cols {
					_ = ci
					items = append(items, item{node: &sql.Node{Kind: sql.NCol, Table: b.rels[ri].alias, Name: c.Name}, name: c.Name})
				}
			}
			if !found {
				return nil, fmt.Errorf("no table matches %s.*", it.StarTable)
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
			e, err := b.bind(gn, nil)
			if err != nil {
				return nil, err
			}
			b.groups = append(b.groups, e)
			b.gIDs = append(b.gIDs, b.newID(gn.String(), e.T, -1, -1))
		}
	}

	var selExprs []*expr.Expr
	for _, it := range items {
		e, err := b.bind(it.node, postMode)
		if err != nil {
			return nil, err
		}
		selExprs = append(selExprs, e)
	}
	var having *expr.Expr
	if sel.Having != nil {
		e, err := b.bind(sel.Having, postMode)
		if err != nil {
			return nil, err
		}
		having = e
	}
	// ORDER BY: output alias/ordinal, else an expression (hidden column).
	type orderRef struct {
		pos  int // index into the projection
		desc bool
	}
	var orders []orderRef
	var hidden []*expr.Expr
	for _, o := range sel.OrderBy {
		if i := aliasOf(o.Expr); i >= 0 {
			orders = append(orders, orderRef{pos: i, desc: o.Desc})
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
			pos = len(selExprs) + len(hidden)
			hidden = append(hidden, e)
		}
		orders = append(orders, orderRef{pos: pos, desc: o.Desc})
	}

	// ---- build the operator tree ----
	var root *Node
	if len(b.rels) == 0 {
		root = &Node{Kind: KValues, Rows: [][]types.Value{{}}, EstRows: 1, Dist: Dist{Kind: DistSingle}}
	} else {
		var err error
		if root, err = b.joinTree(conj); err != nil {
			return nil, err
		}
	}

	if aggregate {
		agg := &Node{Kind: KAgg, Inputs: []*Node{root}, Groups: b.groups, Aggs: b.aggs, AggMode: AggComplete, Limit: -1}
		for i, e := range b.groups {
			agg.Out = append(agg.Out, types.Column{Name: b.cols[b.gIDs[i]].name, Type: e.T})
			agg.OutIDs = append(agg.OutIDs, b.gIDs[i])
		}
		for i, a := range b.aggs {
			agg.Out = append(agg.Out, types.Column{Name: a.String(), Type: a.T})
			agg.OutIDs = append(agg.OutIDs, b.aggIDs[i])
		}
		agg.EstRows = estimateGroups(b, root.EstRows)
		root = agg
		if having != nil {
			root = &Node{Kind: KFilter, Inputs: []*Node{root}, Pred: having, Out: root.Out, OutIDs: root.OutIDs, EstRows: root.EstRows / 3, Limit: -1}
		}
	}

	proj := &Node{Kind: KProject, Inputs: []*Node{root}, EstRows: root.EstRows, Limit: -1}
	for i, e := range append(append([]*expr.Expr{}, selExprs...), hidden...) {
		name := fmt.Sprintf("_hidden%d", i)
		if i < len(items) {
			name = items[i].name
		}
		proj.Exprs = append(proj.Exprs, e)
		proj.Out = append(proj.Out, types.Column{Name: name, Type: e.T})
		proj.OutIDs = append(proj.OutIDs, b.newID(name, e.T, -1, -1))
	}
	root = proj

	if sel.Distinct {
		agg := &Node{Kind: KAgg, Inputs: []*Node{root}, AggMode: AggComplete, Out: root.Out, Limit: -1, EstRows: root.EstRows / 2}
		for i, id := range root.OutIDs {
			agg.Groups = append(agg.Groups, expr.Col(id, root.Out[i].Type, root.Out[i].Name))
			agg.OutIDs = append(agg.OutIDs, b.newID(root.Out[i].Name, root.Out[i].Type, -1, -1))
		}
		root = agg
	}

	if len(orders) > 0 {
		s := &Node{Kind: KSort, Inputs: []*Node{root}, Out: root.Out, OutIDs: root.OutIDs, Limit: sel.Limit, EstRows: root.EstRows}
		for _, o := range orders {
			id := root.OutIDs[o.pos]
			s.Keys = append(s.Keys, SortKey{Expr: expr.Col(id, root.Out[o.pos].Type, root.Out[o.pos].Name), Desc: o.desc})
		}
		root = s
	} else if sel.Limit >= 0 {
		root = &Node{Kind: KLimit, Inputs: []*Node{root}, Out: root.Out, OutIDs: root.OutIDs, Limit: sel.Limit, EstRows: min(root.EstRows, float64(sel.Limit))}
	}
	if len(hidden) > 0 {
		p := &Node{Kind: KProject, Inputs: []*Node{root}, EstRows: root.EstRows, Limit: -1}
		for i := range items {
			p.Exprs = append(p.Exprs, expr.Col(root.OutIDs[i], root.Out[i].Type, root.Out[i].Name))
			p.Out = append(p.Out, root.Out[i])
			p.OutIDs = append(p.OutIDs, root.OutIDs[i])
		}
		root = p
	}
	return root, nil
}

func (b *builder) isColumn(n *sql.Node) bool {
	if n.Kind != sql.NCol {
		return false
	}
	_, err := b.lookup(n.Table, n.Name, false)
	return err == nil
}

// lookup resolves a column reference to its id, allocating it on first use.
func (b *builder) lookup(qual, name string, alloc bool) (int, error) {
	found := -1
	var fr, fc int
	for ri, r := range b.rels {
		if qual != "" && r.alias != qual {
			continue
		}
		if ci := r.m.Schema.Index(name); ci >= 0 {
			if found >= 0 {
				return 0, fmt.Errorf("column reference %q is ambiguous", name)
			}
			found, fr, fc = 1, ri, ci
		}
	}
	if found < 0 {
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
	id := b.newID(r.alias+"."+r.m.Schema.Cols[fc].Name, r.m.Schema.Cols[fc].Type, fr, fc)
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
	if post != nil {
		if !n.HasAgg() {
			if e, err := b.bind(n, nil); err == nil {
				k := exprKey(e)
				for i, g := range b.groups {
					if exprKey(g) == k {
						return expr.Col(b.gIDs[i], g.T, b.cols[b.gIDs[i]].name), nil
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
			return nil, fmt.Errorf("column %q must appear in the GROUP BY clause or be used in an aggregate function", n.String())
		}
	} else if n.IsAgg() {
		return nil, fmt.Errorf("aggregate function %s is not allowed here", n.Name)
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
			return nil, err
		}
		return expr.Col(id, b.cols[id].t, b.cols[id].name), nil
	case sql.NLit:
		return expr.Const(n.Val), nil
	case sql.NBin:
		return expr.NewBin(binOps[n.Op], args[0], args[1])
	case sql.NUnary:
		a := args[0]
		switch n.Op {
		case "NOT":
			if a.T != types.Bool && a.T != types.Unknown {
				return nil, fmt.Errorf("argument of NOT must be boolean")
			}
			return &expr.Expr{Kind: expr.KUnary, Op: expr.Not, T: types.Bool, Args: []*expr.Expr{expr.Cast(a, types.Bool)}}, nil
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
		if n.Name == "nvl" {
			n.Name = "coalesce"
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
		return expr.Cast(args[0], t), nil
	}
	return nil, fmt.Errorf("unsupported expression %s", n)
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
	t := types.Unknown
	for _, v := range append(vals, els) {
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
	if n.Distinct {
		return nil, fmt.Errorf("%s(DISTINCT ...) is not supported; use GROUP BY", n.Name)
	}
	call := AggCall{Func: n.Name}
	if n.Star {
		if n.Name != "count" {
			return nil, fmt.Errorf("%s(*) is not supported", n.Name)
		}
		call.T = types.Int64
	} else {
		if len(n.Args) != 1 {
			return nil, fmt.Errorf("%s expects one argument", n.Name)
		}
		if n.Args[0].HasAgg() {
			return nil, fmt.Errorf("aggregate calls cannot be nested")
		}
		arg, err := b.bind(n.Args[0], nil)
		if err != nil {
			return nil, err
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
		case "avg":
			if !arg.T.IsNumeric() {
				return nil, fmt.Errorf("avg requires a numeric argument")
			}
			call.T = types.Float64
		default:
			call.T = arg.T
		}
	}
	key := call.Func + ":" + "*"
	if call.Arg != nil {
		key = call.Func + ":" + exprKey(call.Arg)
	}
	i, ok := b.aggKey[key]
	if !ok {
		i = len(b.aggs)
		b.aggKey[key] = i
		b.aggs = append(b.aggs, call)
		b.aggIDs = append(b.aggIDs, b.newID(call.String(), call.T, -1, -1))
	}
	return expr.Col(b.aggIDs[i], call.T, call.String()), nil
}

// relsOf returns the set of relations an expression references.
func (b *builder) relsOf(e *expr.Expr) uint64 {
	var s uint64
	for _, id := range e.Columns() {
		if r := b.cols[id].rel; r >= 0 {
			s |= 1 << uint(r)
		}
	}
	return s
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
	n := &Node{Kind: KScan, Table: r.table, ManifestKey: r.key, ScanCols: cols, External: r.m.External, Limit: -1, Shared: r.m.ReadOnly}
	for _, c := range cols {
		n.Out = append(n.Out, types.Column{Name: r.m.Schema.Cols[c].Name, Type: r.m.Schema.Cols[c].Type})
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
	b := &builder{ctx: ctx, aggKey: map[string]int{}}
	if m == nil {
		m = &catalog.Manifest{}
	}
	b.rels = []*rel{{alias: alias, table: alias, m: m, ids: map[int]int{}}}
	if n.HasAgg() {
		return nil, fmt.Errorf("aggregates are not allowed here")
	}
	e, err := b.bind(n, nil)
	if err != nil {
		return nil, err
	}
	return e.Remap(func(id int) int { return b.cols[id].col }), nil
}
