package plan

import (
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Redshift-specific binding: INTERVAL arithmetic, SUPER path navigation
// through dotted names and collecting aggregates.

func isIntervalLit(n *sql.Node) bool {
	return n != nil && n.Kind == sql.NCast && n.TypeName == "interval"
}

// isIntervalExpr reports an interval literal, optionally scaled (k * INTERVAL).
func isIntervalExpr(n *sql.Node) bool {
	return isIntervalLit(n) || (n != nil && n.Kind == sql.NBin && n.Op == "*" && len(n.Args) == 2 &&
		(isIntervalLit(n.Args[0]) || isIntervalLit(n.Args[1])))
}

// bindIntervalArith binds x ± INTERVAL 'literal' (and INTERVAL + x) as
// rsf_add_interval(x, months, micros).
func (b *builder) bindIntervalArith(n *sql.Node, post *postAgg) (*expr.Expr, error) {
	l, r := n.Args[0], n.Args[1]
	if isIntervalLit(l) && isIntervalLit(r) && (n.Op == "+" || n.Op == "-") &&
		l.Args[0].Kind == sql.NLit && r.Args[0].Kind == sql.NLit && !l.Args[0].Val.Null && !r.Args[0].Val.Null {
		m1, u1, err := expr.ParseInterval(l.Args[0].Val.String())
		if err != nil {
			return nil, err
		}
		m2, u2, err := expr.ParseInterval(r.Args[0].Val.String())
		if err != nil {
			return nil, err
		}
		if n.Op == "-" {
			m2, u2 = -m2, -u2
		}
		return expr.Const(types.StringValue(expr.FormatMonthsInterval(m1+m2, u1+u2))), nil
	}
	if isIntervalExpr(l) && !isIntervalExpr(r) && n.Op == "+" {
		l, r = r, l
	}
	if isIntervalExpr(l) || (n.Op != "+" && n.Op != "-") {
		return nil, fmt.Errorf("unsupported INTERVAL expression %s", n)
	}
	var factor *sql.Node
	if !isIntervalLit(r) {
		// k * INTERVAL 'x' or INTERVAL 'x' * k
		if isIntervalLit(r.Args[0]) {
			factor, r = r.Args[1], r.Args[0]
		} else {
			factor, r = r.Args[0], r.Args[1]
		}
	}
	iv := r.Args[0]
	if iv.Kind != sql.NLit || iv.Val.Null {
		return nil, fmt.Errorf("INTERVAL must be a literal")
	}
	months, micros, err := expr.ParseInterval(iv.Val.String())
	if err != nil {
		return nil, err
	}
	if n.Op == "-" {
		months, micros = -months, -micros
	}
	x, err := b.bind(l, post)
	if err != nil {
		return nil, err
	}
	if x.T == types.String || x.T == types.Unknown {
		x = expr.Cast(x, types.Timestamp)
	}
	if !x.T.IsTemporal() {
		return nil, fmt.Errorf("operator %s is not defined for %s and interval", n.Op, x.T.SQLName())
	}
	me, ue := expr.Const(types.IntValue(months)), expr.Const(types.IntValue(micros))
	if factor != nil {
		scale := func(v int64) (*expr.Expr, error) {
			mul := &sql.Node{Kind: sql.NBin, Op: "*", Args: []*sql.Node{{Kind: sql.NLit, Val: types.IntValue(v)}, factor}}
			return b.bind(&sql.Node{Kind: sql.NCast, TypeName: "bigint", Args: []*sql.Node{mul}}, post)
		}
		if me, err = scale(months); err != nil {
			return nil, err
		}
		if ue, err = scale(micros); err != nil {
			return nil, err
		}
	}
	return &expr.Expr{Kind: expr.KFunc, Name: "rsf_add_interval", T: types.Timestamp,
		Args: []*expr.Expr{x, me, ue}}, nil
}

// superPath resolves a dotted reference whose prefix is a SUPER column
// (doc.items, t.doc.items.price) into rsf_nav navigation.
func (b *builder) superPath(n *sql.Node) *expr.Expr {
	parts := []string{}
	if n.Table != "" {
		parts = append(parts, n.Table)
	}
	parts = append(parts, strings.Split(n.Name, ".")...)
	for split := 1; split <= 2 && split < len(parts); split++ {
		qual, col := "", parts[0]
		if split == 2 {
			qual, col = parts[0], parts[1]
		}
		id, err := b.lookup(qual, col, false)
		if err != nil {
			continue
		}
		t := types.Unknown
		if id >= 0 {
			t = b.sp.cols[id].t
		} else if c := b.colType(qual, col); c != types.Unknown {
			t = c
		}
		if t != types.Super {
			continue
		}
		if id < 0 {
			if id, err = b.lookup(qual, col, true); err != nil {
				return nil
			}
		}
		args := []*expr.Expr{b.col(id)}
		for _, p := range parts[split:] {
			args = append(args, expr.Const(types.StringValue(p)))
		}
		return &expr.Expr{Kind: expr.KFunc, Name: "rsf_nav", T: types.Super, Args: args}
	}
	return nil
}

// colType returns the declared type of an unallocated column.
func (b *builder) colType(qual, name string) types.Type {
	for _, r := range b.rels {
		if r.domain || (qual != "" && r.alias != qual) {
			continue
		}
		for _, c := range r.cols {
			if strings.EqualFold(c.Name, name) {
				return c.Type
			}
		}
	}
	return types.Unknown
}

// collectAgg binds LISTAGG, MEDIAN and PERCENTILE_CONT / PERCENTILE_DISC.
func (b *builder) collectAgg(n *sql.Node, call *AggCall) error {
	return BindCollect(n, call, func(x *sql.Node) (*expr.Expr, error) { return b.bind(x, nil) })
}

// BindCollect fills call for a collecting aggregate, binding argument and
// WITHIN GROUP expressions with bind.
func BindCollect(n *sql.Node, call *AggCall, bind func(*sql.Node) (*expr.Expr, error)) error {
	call.Func = n.Name
	bindKey := func(o sql.OrderItem) (SortKey, error) {
		e, err := bind(o.Expr)
		if err != nil {
			return SortKey{}, err
		}
		return SortKey{Expr: e, Desc: o.Desc, NullsFirst: o.NullsFirst()}, nil
	}
	if n.Star {
		return fmt.Errorf("%s(*) is not supported", n.Name)
	}
	switch n.Name {
	case "bit_and", "bit_or":
		if len(n.Args) != 1 {
			return fmt.Errorf("%s expects one argument", strings.ToUpper(n.Name))
		}
		arg, err := bind(n.Args[0])
		if err != nil {
			return err
		}
		if arg.T != types.Int64 && arg.T != types.Unknown {
			return fmt.Errorf("%s requires an integer argument", strings.ToUpper(n.Name))
		}
		call.Arg, call.InT, call.T, call.Distinct = expr.Cast(arg, types.Int64), types.Int64, types.Int64, false
	case "hll", "hll_create_sketch", "hll_combine":
		if len(n.Args) != 1 {
			return fmt.Errorf("%s expects one argument", strings.ToUpper(n.Name))
		}
		arg, err := bind(n.Args[0])
		if err != nil {
			return err
		}
		call.Arg, call.InT, call.T, call.Distinct = arg, arg.T, types.String, false
		switch n.Name {
		case "hll":
			call.T = types.Int64
		case "hll_combine":
			if arg.T != types.String && arg.T != types.Unknown {
				return fmt.Errorf("HLL_COMBINE requires an HLLSKETCH argument")
			}
			call.Arg, call.InT = expr.Cast(arg, types.String), types.String
		}
	case "listagg":
		if len(n.Args) < 1 || len(n.Args) > 2 {
			return fmt.Errorf("LISTAGG expects 1 or 2 arguments")
		}
		arg, err := bind(n.Args[0])
		if err != nil {
			return err
		}
		call.Arg, call.InT, call.T = expr.Cast(arg, types.String), types.String, types.String
		if len(n.Args) == 2 {
			d := n.Args[1]
			if d.Kind != sql.NLit || d.Val.Null {
				return fmt.Errorf("LISTAGG delimiter must be a string literal")
			}
			call.Delim = d.Val.String()
		}
		for _, o := range n.Order {
			k, err := bindKey(o)
			if err != nil {
				return err
			}
			call.Order = append(call.Order, k)
		}
		call.Dedup, call.Distinct = n.Distinct, false
	case "median":
		if len(n.Args) != 1 {
			return fmt.Errorf("MEDIAN expects one argument")
		}
		arg, err := bind(n.Args[0])
		if err != nil {
			return err
		}
		if !arg.T.IsNumeric() {
			return fmt.Errorf("MEDIAN requires a numeric argument")
		}
		call.Arg, call.InT, call.T, call.Frac = arg, arg.T, types.Float64, 0.5
		call.Order = []SortKey{{Expr: arg}}
		call.Distinct = false
	default: // percentile_cont, percentile_disc
		if len(n.Args) != 1 || n.Args[0].Kind != sql.NLit || !n.Args[0].Val.Type.IsNumeric() {
			return fmt.Errorf("%s expects a constant fraction", strings.ToUpper(n.Name))
		}
		frac := n.Args[0].Val.AsFloat()
		if frac < 0 || frac > 1 {
			return fmt.Errorf("percentile value %g is not between 0 and 1", frac)
		}
		if len(n.Order) != 1 {
			return fmt.Errorf("%s requires WITHIN GROUP (ORDER BY expr)", strings.ToUpper(n.Name))
		}
		k, err := bindKey(n.Order[0])
		if err != nil {
			return err
		}
		if n.Name == "percentile_cont" && !k.Expr.T.IsNumeric() {
			return fmt.Errorf("PERCENTILE_CONT requires a numeric ORDER BY expression")
		}
		call.Arg, call.InT, call.Frac, call.Order = k.Expr, k.Expr.T, frac, []SortKey{k}
		call.T = k.Expr.T
		if n.Name == "percentile_cont" {
			call.T = types.Float64
		}
		call.Distinct = false
	}
	return nil
}

// collectKey distinguishes collecting aggregates with the same argument.
func collectKey(a AggCall) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "|%q|%g|%v", a.Delim, a.Frac, a.Dedup)
	for _, k := range a.Order {
		fmt.Fprintf(&sb, "|%s %v %v", exprKey(k.Expr), k.Desc, k.NullsFirst)
	}
	return sb.String()
}

func isCorrErr(err error) bool {
	_, ok := err.(*corrError)
	return ok
}

// virtualNode serves a system table's rows (computed by the resolver)
// from a Values leaf on the leader.
func (b *builder) virtualNode(r *rel, cols []int) *Node {
	n := &Node{Kind: KValues, EstRows: float64(len(r.m.Rows)), Dist: Dist{Kind: DistSingle}, Limit: -1}
	for _, c := range cols {
		n.Out = append(n.Out, types.Column{Name: r.m.Schema.Cols[c].Name, Type: r.m.Schema.Cols[c].Type})
		n.OutIDs = append(n.OutIDs, r.ids[c])
	}
	n.Rows = make([][]types.Value, len(r.m.Rows))
	for i, row := range r.m.Rows {
		out := make([]types.Value, len(cols))
		for j, c := range cols {
			out[j] = row[c]
		}
		n.Rows[i] = out
	}
	if len(r.preds) == 0 {
		return n
	}
	return &Node{Kind: KFilter, Inputs: []*Node{n}, Pred: expr.AndAll(r.preds), Out: n.Out, OutIDs: n.OutIDs,
		EstRows: r.est, Limit: -1, Dist: n.Dist}
}
