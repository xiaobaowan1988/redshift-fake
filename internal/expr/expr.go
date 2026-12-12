// Package expr defines bound scalar expressions. An Expr is a plain struct
// tree (JSON-serializable, so plan fragments can be shipped to workers) with
// two evaluators: Eval (row at a time, used by the step-0 reference engine)
// and EvalVec (vectorized over a Batch).
package expr

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Kind is the node kind.
type Kind uint8

const (
	KCol Kind = iota + 1
	KConst
	KBin
	KUnary
	KCase // Args: cond1, then1, cond2, then2, ..., else
	KFunc // Name: function name
	KIn   // Args[0] IN (Args[1:]...), Neg for NOT IN
	KLike // Args[0] LIKE Val.S, Neg for NOT LIKE
	KCast // Args[0] cast to T
)

// Op is a unary or binary operator.
type Op uint8

const (
	Add Op = iota + 1
	Sub
	Mul
	Div
	Mod
	Eq
	Ne
	Lt
	Le
	Gt
	Ge
	And
	Or
	Not
	Neg
	IsNull
	IsNotNull
)

var opNames = [...]string{"", "+", "-", "*", "/", "%", "=", "<>", "<", "<=", ">", ">=", "AND", "OR", "NOT", "-", "IS NULL", "IS NOT NULL"}

func (o Op) String() string { return opNames[o] }

// IsCompare reports whether o is a comparison.
func (o Op) IsCompare() bool { return o >= Eq && o <= Ge }

// Holds applies a comparison op to a three-way compare result.
func (o Op) Holds(c int) bool {
	switch o {
	case Eq:
		return c == 0
	case Ne:
		return c != 0
	case Lt:
		return c < 0
	case Le:
		return c <= 0
	case Gt:
		return c > 0
	case Ge:
		return c >= 0
	}
	return false
}

// Flip returns the operator with operands swapped (a < b  <=>  b > a).
func (o Op) Flip() Op {
	switch o {
	case Lt:
		return Gt
	case Le:
		return Ge
	case Gt:
		return Lt
	case Ge:
		return Le
	}
	return o
}

// Expr is a bound expression. Column references index the input row/batch.
type Expr struct {
	Kind Kind        `json:"k"`
	Op   Op          `json:"o,omitempty"`
	T    types.Type  `json:"t"`
	Col  int         `json:"c,omitempty"`
	Val  types.Value `json:"v,omitempty"`
	Args []*Expr     `json:"a,omitempty"`
	Name string      `json:"n,omitempty"`
	Neg  bool        `json:"neg,omitempty"`
}

func Col(i int, t types.Type, name string) *Expr {
	return &Expr{Kind: KCol, Col: i, T: t, Name: name}
}
func Const(v types.Value) *Expr { return &Expr{Kind: KConst, Val: v, T: v.Type} }

// String renders the expression for EXPLAIN.
func (e *Expr) String() string {
	switch e.Kind {
	case KCol:
		if e.Name != "" {
			return e.Name
		}
		return fmt.Sprintf("#%d", e.Col)
	case KConst:
		return e.Val.SQL()
	case KBin:
		return fmt.Sprintf("(%s %s %s)", e.Args[0], e.Op, e.Args[1])
	case KUnary:
		switch e.Op {
		case IsNull, IsNotNull:
			return fmt.Sprintf("(%s %s)", e.Args[0], e.Op)
		}
		return fmt.Sprintf("(%s %s)", e.Op, e.Args[0])
	case KCase:
		var sb strings.Builder
		sb.WriteString("CASE")
		for i := 0; i+1 < len(e.Args); i += 2 {
			fmt.Fprintf(&sb, " WHEN %s THEN %s", e.Args[i], e.Args[i+1])
		}
		fmt.Fprintf(&sb, " ELSE %s END", e.Args[len(e.Args)-1])
		return sb.String()
	case KFunc:
		parts := make([]string, len(e.Args))
		for i, a := range e.Args {
			parts[i] = a.String()
		}
		return fmt.Sprintf("%s(%s)", e.Name, strings.Join(parts, ", "))
	case KIn:
		parts := make([]string, len(e.Args)-1)
		for i, a := range e.Args[1:] {
			parts[i] = a.String()
		}
		not := ""
		if e.Neg {
			not = "NOT "
		}
		return fmt.Sprintf("(%s %sIN (%s))", e.Args[0], not, strings.Join(parts, ", "))
	case KLike:
		not := ""
		if e.Neg {
			not = "NOT "
		}
		return fmt.Sprintf("(%s %sLIKE %s)", e.Args[0], not, e.Val.SQL())
	case KCast:
		return fmt.Sprintf("CAST(%s AS %s)", e.Args[0], e.T)
	}
	return "?"
}

// Walk visits e and its descendants.
func (e *Expr) Walk(f func(*Expr)) {
	f(e)
	for _, a := range e.Args {
		a.Walk(f)
	}
}

// Columns returns the distinct column indexes referenced.
func (e *Expr) Columns() []int {
	var out []int
	seen := map[int]bool{}
	e.Walk(func(x *Expr) {
		if x.Kind == KCol && !seen[x.Col] {
			seen[x.Col] = true
			out = append(out, x.Col)
		}
	})
	return out
}

// Remap returns a copy with every column index i replaced by m[i].
func (e *Expr) Remap(m func(int) int) *Expr {
	c := *e
	if c.Kind == KCol {
		c.Col = m(c.Col)
	}
	if len(e.Args) > 0 {
		c.Args = make([]*Expr, len(e.Args))
		for i, a := range e.Args {
			c.Args[i] = a.Remap(m)
		}
	}
	return &c
}

// Conjuncts splits an AND tree.
func Conjuncts(e *Expr) []*Expr {
	if e == nil {
		return nil
	}
	if e.Kind == KBin && e.Op == And {
		return append(Conjuncts(e.Args[0]), Conjuncts(e.Args[1])...)
	}
	return []*Expr{e}
}

// AndAll joins conjuncts (nil for none).
func AndAll(es []*Expr) *Expr {
	var out *Expr
	for _, e := range es {
		if out == nil {
			out = e
		} else {
			out = &Expr{Kind: KBin, Op: And, T: types.Bool, Args: []*Expr{out, e}}
		}
	}
	return out
}

// ---- constructors with typing ----

// Cast wraps e in a cast to t unless it already has that type.
func Cast(e *Expr, t types.Type) *Expr {
	if e.T == t {
		return e
	}
	if e.Kind == KConst {
		if v, err := types.Cast(e.Val, t); err == nil {
			return Const(v)
		}
	}
	return &Expr{Kind: KCast, T: t, Args: []*Expr{e}}
}

// CheckConstCast reports an error when a constant cannot be cast to t
// (invalid input is an error, not NULL).
func CheckConstCast(e *Expr, t types.Type) error {
	if e.Kind == KConst {
		if _, err := types.Cast(e.Val, t); err != nil {
			return err
		}
	}
	return nil
}

// CommonType returns the type two operands are coerced to.
func CommonType(a, b types.Type) (types.Type, error) {
	switch {
	case a == b:
		return a, nil
	case a == types.Unknown:
		return b, nil
	case b == types.Unknown:
		return a, nil
	case a == types.Float64 && b.IsNumeric(), b == types.Float64 && a.IsNumeric():
		return types.Float64, nil
	case (a.IsDecimal() && (b.IsDecimal() || b == types.Int64)) || (b.IsDecimal() && a == types.Int64):
		return types.DecimalCommon(a, b), nil
	case a.IsNumeric() && b.IsNumeric():
		return types.Float64, nil
	case (a == types.Bool && b == types.Int64) || (a == types.Int64 && b == types.Bool):
		return types.Int64, nil
	case a.IsTemporal() && b.IsTemporal():
		return types.Timestamp, nil
	case a.IsTemporal() && b == types.String:
		return a, nil
	case b.IsTemporal() && a == types.String:
		return b, nil
	case a == types.Super && b == types.String, a == types.String && b == types.Super:
		return types.Super, nil
	}
	return types.Unknown, fmt.Errorf("type mismatch: %v vs %v", a, b)
}

// CompareType returns the type two comparison operands are coerced to.
// Beyond CommonType it applies Redshift's implicit casts: a string
// compared with a number is cast to the number's type, and a SUPER value
// is compared as the other operand's type.
func CompareType(a, b types.Type) (types.Type, error) {
	if t, err := CommonType(a, b); err == nil {
		if t == types.Super {
			return types.String, nil
		}
		return t, nil
	}
	switch {
	case a == types.String && (b.IsNumeric() || b == types.Bool):
		return b, nil
	case b == types.String && (a.IsNumeric() || a == types.Bool):
		return a, nil
	case a == types.Super:
		return b, nil
	case b == types.Super:
		return a, nil
	}
	return types.Unknown, fmt.Errorf("operator does not exist: %s = %s", a.SQLName(), b.SQLName())
}

// CompareSuper reports whether comparing a SUPER operand with another
// type (it is compared through its scalar value).
func superScalarCast(e *Expr, t types.Type) *Expr {
	if e.T == types.Super && t != types.Super {
		return &Expr{Kind: KCast, T: t, Args: []*Expr{e}}
	}
	return Cast(e, t)
}

// NewBin builds a typed binary expression, inserting casts.
func NewBin(op Op, l, r *Expr) (*Expr, error) {
	switch {
	case op == And || op == Or:
		if (l.T != types.Bool && l.T != types.Unknown) || (r.T != types.Bool && r.T != types.Unknown) {
			return nil, fmt.Errorf("%s requires boolean operands", op)
		}
		return &Expr{Kind: KBin, Op: op, T: types.Bool, Args: []*Expr{Cast(l, types.Bool), Cast(r, types.Bool)}}, nil
	case op.IsCompare():
		ct, err := CompareType(l.T, r.T)
		if err != nil {
			return nil, err
		}
		if ct == types.Unknown {
			ct = types.Int64
		}
		return &Expr{Kind: KBin, Op: op, T: types.Bool, Args: []*Expr{superScalarCast(l, ct), superScalarCast(r, ct)}}, nil
	case (op == Add || op == Sub) && (l.T.IsTemporal() || r.T.IsTemporal()):
		return temporalArith(op, l, r)
	default:
		if l.T == types.Super {
			l = superScalarCast(l, types.Float64)
		}
		if r.T == types.Super {
			r = superScalarCast(r, types.Float64)
		}
		if !(l.T.IsNumeric() || l.T == types.Unknown) || !(r.T.IsNumeric() || r.T == types.Unknown) {
			return nil, fmt.Errorf("operator %s requires numeric operands", op)
		}
		if (l.T.IsDecimal() || r.T.IsDecimal()) && l.T != types.Float64 && r.T != types.Float64 {
			// exact arithmetic: the operands keep their scales; the
			// result type follows Redshift's precision and scale rules
			lt, rt := intLiteralType(l), intLiteralType(r)
			if lt == types.Unknown {
				lt = rt
			}
			if rt == types.Unknown {
				rt = lt
			}
			t := types.DecimalArith(arithSym[op], lt, rt)
			return &Expr{Kind: KBin, Op: op, T: t, Args: []*Expr{Cast(l, lt), Cast(r, rt)}}, nil
		}
		ct, _ := CommonType(l.T, r.T)
		if ct == types.Unknown {
			ct = types.Int64
		}
		if op == Div && ct == types.Int64 {
			// integer division stays integral, like Redshift
		}
		return &Expr{Kind: KBin, Op: op, T: ct, Args: []*Expr{Cast(l, ct), Cast(r, ct)}}, nil
	}
}

// ---- row-at-a-time evaluation ----

// Eval evaluates e on one row.
func (e *Expr) Eval(row []types.Value) types.Value {
	switch e.Kind {
	case KCol:
		return row[e.Col]
	case KConst:
		return e.Val
	case KCast:
		v, err := types.Cast(e.Args[0].Eval(row), e.T)
		if err != nil {
			panic(RuntimeError(err.Error()))
		}
		return v
	case KBin:
		if e.Op == And || e.Op == Or {
			return logic(e.Op, e.Args[0].Eval(row), func() types.Value { return e.Args[1].Eval(row) })
		}
		return binScalar(e.Op, e.T, e.Args[0].Eval(row), e.Args[1].Eval(row))
	case KUnary:
		v := e.Args[0].Eval(row)
		switch e.Op {
		case IsNull:
			return types.BoolValue(v.Null)
		case IsNotNull:
			return types.BoolValue(!v.Null)
		case Not:
			if v.Null {
				return types.NullValue(types.Bool)
			}
			return types.BoolValue(v.I == 0)
		case Neg:
			if v.Null {
				return v
			}
			if v.Type == types.Float64 {
				return types.FloatValue(-v.F)
			}
			if v.Type.IsDecimal() {
				return types.DecimalNeg(v)
			}
			return types.IntValue(-v.I)
		}
	case KCase:
		for i := 0; i+1 < len(e.Args); i += 2 {
			if e.Args[i].Eval(row).True() {
				return castOrNull(e.Args[i+1].Eval(row), e.T)
			}
		}
		return castOrNull(e.Args[len(e.Args)-1].Eval(row), e.T)
	case KIn:
		v := e.Args[0].Eval(row)
		if v.Null {
			return types.NullValue(types.Bool)
		}
		found, sawNull := false, false
		for _, a := range e.Args[1:] {
			c := a.Eval(row)
			if c.Null {
				sawNull = true
			} else if types.Compare(v, c) == 0 {
				found = true
				break
			}
		}
		if !found && sawNull {
			return types.NullValue(types.Bool)
		}
		return types.BoolValue(found != e.Neg)
	case KLike:
		v := e.Args[0].Eval(row)
		if v.Null {
			return types.NullValue(types.Bool)
		}
		return types.BoolValue(e.likeRegexp().MatchString(v.S) != e.Neg)
	case KFunc:
		args := make([]types.Value, len(e.Args))
		for i, a := range e.Args {
			args[i] = a.Eval(row)
		}
		return e.callFunc(args)
	}
	return types.NullValue(e.T)
}

// roundType is the result type of ROUND / TRUNC / FLOOR / CEIL of a
// decimal: the input's integer digits (one more for a carry when
// rounding up) and the digits kept after the point.
func roundType(name string, args []*Expr) types.Type {
	t := args[0].T
	p, s := t.Prec(), t.Scale()
	n := 0
	if len(args) == 2 {
		if args[1].Kind != KConst || args[1].Val.Null {
			return t
		}
		n = int(ival(args[1].Val))
	}
	if n >= s {
		return t
	}
	n = max(n, 0)
	carry := 1
	if name == "trunc" {
		carry = 0
	}
	return types.Decimal(min(max(p-s+n+carry, 1), types.MaxDecimalPrecision), n)
}

func castOrError(v types.Value, t types.Type) types.Value {
	c, err := types.Cast(v, t)
	if err != nil {
		panic(RuntimeError(err.Error()))
	}
	return c
}

func castOrNull(v types.Value, t types.Type) types.Value {
	c, err := types.Cast(v, t)
	if err != nil {
		return types.NullValue(t)
	}
	return c
}

// logic implements SQL three-valued AND/OR with short circuit.
func logic(op Op, l types.Value, r func() types.Value) types.Value {
	if op == And {
		if !l.Null && l.I == 0 {
			return types.BoolValue(false)
		}
		rv := r()
		if !rv.Null && rv.I == 0 {
			return types.BoolValue(false)
		}
		if l.Null || rv.Null {
			return types.NullValue(types.Bool)
		}
		return types.BoolValue(true)
	}
	if !l.Null && l.I != 0 {
		return types.BoolValue(true)
	}
	rv := r()
	if !rv.Null && rv.I != 0 {
		return types.BoolValue(true)
	}
	if l.Null || rv.Null {
		return types.NullValue(types.Bool)
	}
	return types.BoolValue(false)
}

// intLiteralType types an integer constant in decimal arithmetic by its
// digits (a column or expression counts as BIGINT, NUMERIC(19,0)).
func intLiteralType(e *Expr) types.Type {
	if e.Kind == KConst && e.T == types.Int64 && !e.Val.Null {
		x := e.Val.I
		if x < 0 {
			x = -x
		}
		return types.Decimal(len(strconv.FormatInt(x, 10)), 0)
	}
	return e.T
}

// arithSym names the arithmetic operators for types.DecimalArith.
var arithSym = map[Op]byte{Add: '+', Sub: '-', Mul: '*', Div: '/', Mod: '%'}

func binScalar(op Op, t types.Type, a, b types.Value) types.Value {
	if a.Null || b.Null {
		return types.NullValue(t)
	}
	if op.IsCompare() {
		return types.BoolValue(op.Holds(types.Compare(a, b)))
	}
	if t.IsDecimal() {
		v, err := types.DecimalOp(arithSym[op], t, a, b)
		if err != nil {
			panic(RuntimeError(err.Error()))
		}
		return v
	}
	if t == types.Float64 {
		x, y := a.AsFloat(), b.AsFloat()
		switch op {
		case Add:
			return types.FloatValue(x + y)
		case Sub:
			return types.FloatValue(x - y)
		case Mul:
			return types.FloatValue(x * y)
		case Div:
			if y == 0 {
				return types.NullValue(t)
			}
			return types.FloatValue(x / y)
		case Mod:
			if y == 0 {
				return types.NullValue(t)
			}
			return types.FloatValue(math.Mod(x, y))
		}
	}
	x, y := a.I, b.I
	switch op {
	case Add:
		return types.IntValue(x + y)
	case Sub:
		return types.IntValue(x - y)
	case Mul:
		return types.IntValue(x * y)
	case Div:
		if y == 0 {
			return types.NullValue(t)
		}
		return types.IntValue(x / y)
	case Mod:
		if y == 0 {
			return types.NullValue(t)
		}
		return types.IntValue(x % y)
	}
	return types.NullValue(t)
}

// ---- functions ----

// FuncType returns the result type of a scalar function, validating args.
func FuncType(name string, args []*Expr) (types.Type, error) {
	need := func(n int) error {
		if len(args) != n {
			return fmt.Errorf("%s expects %d arguments", name, n)
		}
		return nil
	}
	if a, ok := FuncAlias[name]; ok {
		name = a
	}
	if d, ok := funcs[name]; ok {
		if len(args) < d.min || (d.max >= 0 && len(args) > d.max) {
			if d.min == d.max {
				return 0, fmt.Errorf("function %s expects %d arguments", name, d.min)
			}
			return 0, fmt.Errorf("wrong number of arguments to function %s", name)
		}
		return d.typ(args)
	}
	switch name {
	case "abs":
		if err := need(1); err != nil {
			return 0, err
		}
		if !args[0].T.IsNumeric() {
			return 0, fmt.Errorf("abs expects a number")
		}
		return args[0].T, nil
	case "round", "floor", "ceil", "sqrt", "ln", "exp":
		if len(args) < 1 || len(args) > 2 || (name != "round" && len(args) != 1) {
			return 0, fmt.Errorf("bad arguments to %s", name)
		}
		if name != "sqrt" && name != "ln" && name != "exp" && args[0].T.IsDecimal() {
			return roundType(name, args), nil
		}
		return types.Float64, nil
	case "lower", "upper":
		if err := need(1); err != nil {
			return 0, err
		}
		return types.String, nil
	case "trim":
		if len(args) != 1 && len(args) != 2 {
			return 0, fmt.Errorf("trim expects 1 or 2 arguments")
		}
		return types.String, nil
	case "length":
		if err := need(1); err != nil {
			return 0, err
		}
		return types.Int64, nil
	case "substr", "substring":
		if len(args) != 2 && len(args) != 3 {
			return 0, fmt.Errorf("substr expects 2 or 3 arguments")
		}
		return types.String, nil
	case "concat":
		if len(args) < 1 {
			return 0, fmt.Errorf("concat expects arguments")
		}
		return types.String, nil
	case "regexp_like":
		if err := need(2); err != nil {
			return 0, err
		}
		if args[1].Kind != KConst || args[1].T != types.String {
			return 0, fmt.Errorf("regexp_like pattern must be a string literal")
		}
		if _, err := regexp.Compile(args[1].Val.S); err != nil {
			return 0, err
		}
		return types.Bool, nil
	case "coalesce", "nvl":
		if len(args) < 1 {
			return 0, fmt.Errorf("coalesce expects arguments")
		}
		t := types.Unknown
		for _, a := range args {
			ct, err := CommonType(t, a.T)
			if err != nil {
				return 0, err
			}
			t = ct
		}
		return t, nil
	case "__single":
		// __single(count, value): value, or a runtime error when the
		// correlated scalar subquery produced more than one row.
		if err := need(2); err != nil {
			return 0, err
		}
		return args[1].T, nil
	}
	return 0, fmt.Errorf("unknown function %s", name)
}

// RuntimeError is a query error raised while evaluating an expression.
// Evaluation panics with it; the executor turns the panic into an error.
type RuntimeError = types.RuntimeError

var reCache sync.Map // pattern -> *regexp.Regexp

func cachedRegexp(pat string) *regexp.Regexp {
	if r, ok := reCache.Load(pat); ok {
		return r.(*regexp.Regexp)
	}
	r := regexp.MustCompile(pat)
	reCache.Store(pat, r)
	return r
}

// LikeToRegexp translates a SQL LIKE pattern.
func LikeToRegexp(p string) string {
	var sb strings.Builder
	sb.WriteString("(?s)^")
	rs := []rune(p)
	for i := 0; i < len(rs); i++ {
		c := rs[i]
		switch c {
		case '\\':
			if i+1 < len(rs) {
				i++
				sb.WriteString(regexp.QuoteMeta(string(rs[i])))
			} else {
				sb.WriteString(`\\`)
			}
		case '%':
			sb.WriteString(".*")
		case '_':
			sb.WriteString(".")
		default:
			sb.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	sb.WriteString("$")
	return sb.String()
}

func (e *Expr) likeRegexp() *regexp.Regexp { return cachedRegexp(LikeToRegexp(e.Val.S)) }

func (e *Expr) callFunc(a []types.Value) types.Value {
	if d, ok := funcs[e.Name]; ok {
		if !d.nullOK {
			for _, v := range a {
				if v.Null {
					return types.NullValue(e.T)
				}
			}
		}
		return d.eval(e, a)
	}
	if e.Name == "__single" {
		if !a[0].Null && a[0].I > 1 {
			panic(RuntimeError("more than one row returned by a subquery used as an expression"))
		}
		return castOrNull(a[1], e.T)
	}
	if e.Name == "coalesce" || e.Name == "nvl" {
		for _, v := range a {
			if !v.Null {
				return castOrNull(v, e.T)
			}
		}
		return types.NullValue(e.T)
	}
	if e.Name == "concat" {
		var sb strings.Builder
		for _, v := range a {
			if v.Null {
				return types.NullValue(types.String)
			}
			sb.WriteString(v.String())
		}
		return types.StringValue(sb.String())
	}
	for _, v := range a {
		if v.Null {
			return types.NullValue(e.T)
		}
	}
	if len(a) > 0 && a[0].Type.IsDecimal() {
		switch e.Name {
		case "abs":
			if types.DecimalSign(a[0]) < 0 {
				return types.DecimalNeg(a[0])
			}
			return a[0]
		case "round":
			n := 0
			if len(a) == 2 {
				n = int(ival(a[1]))
			}
			return castOrError(types.DecimalRound(a[0], n, false), e.T)
		case "floor", "ceil":
			return castOrError(types.DecimalFloor(a[0], e.Name == "ceil"), e.T)
		}
	}
	switch e.Name {
	case "abs":
		if a[0].Type == types.Float64 {
			return types.FloatValue(math.Abs(a[0].F))
		}
		if a[0].I < 0 {
			return types.IntValue(-a[0].I)
		}
		return a[0]
	case "round":
		d := 0.0
		if len(a) == 2 {
			d = a[1].AsFloat()
		}
		p := math.Pow(10, d)
		return types.FloatValue(math.Round(a[0].AsFloat()*p) / p)
	case "floor":
		return types.FloatValue(math.Floor(a[0].AsFloat()))
	case "ceil":
		return types.FloatValue(math.Ceil(a[0].AsFloat()))
	case "sqrt":
		return types.FloatValue(math.Sqrt(a[0].AsFloat()))
	case "ln":
		return types.FloatValue(math.Log(a[0].AsFloat()))
	case "exp":
		return types.FloatValue(math.Exp(a[0].AsFloat()))
	case "lower":
		return types.StringValue(strings.ToLower(a[0].String()))
	case "upper":
		return types.StringValue(strings.ToUpper(a[0].String()))
	case "trim":
		if len(a) == 2 {
			return types.StringValue(strings.Trim(a[0].String(), a[1].String()))
		}
		return types.StringValue(strings.Trim(a[0].String(), " "))
	case "length":
		// Redshift LEN ignores trailing blanks
		return types.IntValue(int64(len([]rune(strings.TrimRight(a[0].String(), " ")))))
	case "substr", "substring":
		r := []rune(a[0].String())
		start := int(a[1].AsFloat()) - 1
		end := len(r)
		if len(a) == 3 {
			end = start + int(a[2].AsFloat())
		}
		start, end = max(0, min(start, len(r))), max(0, min(end, len(r)))
		if end < start {
			end = start
		}
		return types.StringValue(string(r[start:end]))
	case "regexp_like":
		return types.BoolValue(cachedRegexp(a[1].S).MatchString(a[0].String()))
	}
	return types.NullValue(e.T)
}

// temporalArith types date/timestamp addition and subtraction:
// date ± integer days, date - date (days), timestamp - timestamp
// (an interval, rendered as text).
func temporalArith(op Op, l, r *Expr) (*Expr, error) {
	fn := func(name string, t types.Type, args ...*Expr) (*Expr, error) {
		return &Expr{Kind: KFunc, Name: name, T: t, Args: args}, nil
	}
	isInt := func(t types.Type) bool { return t == types.Int64 || t == types.Unknown }
	switch {
	case l.T == types.Date && isInt(r.T):
		if op == Sub {
			r = &Expr{Kind: KUnary, Op: Neg, T: types.Int64, Args: []*Expr{Cast(r, types.Int64)}}
		}
		return fn("rsf_date_add_days", types.Date, l, Cast(r, types.Int64))
	case op == Add && isInt(l.T) && r.T == types.Date:
		return fn("rsf_date_add_days", types.Date, r, Cast(l, types.Int64))
	case op == Sub && l.T == types.Date && r.T == types.Date:
		return fn("rsf_date_diff_days", types.Int64, l, r)
	case op == Sub && l.T.IsTemporal() && (r.T.IsTemporal() || r.T == types.String):
		return fn("rsf_ts_diff", types.String, l, Cast(r, types.Timestamp))
	}
	return nil, fmt.Errorf("operator %s is not defined for %s and %s (use DATEADD or an INTERVAL)", op, l.T.SQLName(), r.T.SQLName())
}

// EvalSafe evaluates e, returning a runtime error (division by zero, a bad
// cast, a failing function) as an error instead of a panic.
func (e *Expr) EvalSafe(row []types.Value) (v types.Value, err error) {
	defer func() {
		if r := recover(); r != nil {
			re, ok := r.(RuntimeError)
			if !ok {
				panic(r)
			}
			err = re
		}
	}()
	return e.Eval(row), nil
}
