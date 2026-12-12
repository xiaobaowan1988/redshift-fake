// Package types holds the schema, value and query-plan types shared by the
// row-store baseline (step 0) and the columnar vectorized engine (steps 1–2).
package types

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Type is a column's physical type.
type Type uint8

const (
	Int64 Type = iota + 1
	Float64
	String
)

func (t Type) String() string {
	switch t {
	case Int64:
		return "int64"
	case Float64:
		return "float64"
	case String:
		return "string"
	}
	return fmt.Sprintf("type(%d)", uint8(t))
}

// ParseType parses the names produced by Type.String.
func ParseType(s string) (Type, error) {
	switch strings.ToLower(s) {
	case "int64", "int", "bigint":
		return Int64, nil
	case "float64", "float", "double":
		return Float64, nil
	case "string", "varchar", "text":
		return String, nil
	}
	return 0, fmt.Errorf("unknown type %q", s)
}

// Column describes one column of a table.
type Column struct {
	Name string
	Type Type
}

// Schema is an ordered list of columns.
type Schema struct {
	Cols []Column
}

// Index returns the position of the named column (case-insensitive) or -1.
func (s *Schema) Index(name string) int {
	for i, c := range s.Cols {
		if strings.EqualFold(c.Name, name) {
			return i
		}
	}
	return -1
}

// Value is a single, possibly NULL, scalar.
type Value struct {
	Type Type
	Null bool
	I    int64
	F    float64
	S    string
}

func NullValue(t Type) Value     { return Value{Type: t, Null: true} }
func IntValue(i int64) Value     { return Value{Type: Int64, I: i} }
func FloatValue(f float64) Value { return Value{Type: Float64, F: f} }
func StringValue(s string) Value { return Value{Type: String, S: s} }
func (v Value) IsNumeric() bool  { return v.Type == Int64 || v.Type == Float64 }
func (v Value) AsFloat() float64 {
	if v.Type == Int64 {
		return float64(v.I)
	}
	return v.F
}

func (v Value) String() string {
	if v.Null {
		return "NULL"
	}
	switch v.Type {
	case Int64:
		return strconv.FormatInt(v.I, 10)
	case Float64:
		return strconv.FormatFloat(v.F, 'f', -1, 64)
	case String:
		return v.S
	}
	return "?"
}

// ParseValue parses s as a value of type t.
func ParseValue(t Type, s string) (Value, error) {
	switch t {
	case Int64:
		i, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return Value{}, err
		}
		return IntValue(i), nil
	case Float64:
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return Value{}, err
		}
		return FloatValue(f), nil
	case String:
		return StringValue(s), nil
	}
	return Value{}, fmt.Errorf("cannot parse type %v", t)
}

// Compare orders two non-NULL values. Int64 and Float64 compare numerically.
// NULL sorts before everything.
func Compare(a, b Value) int {
	if a.Null || b.Null {
		switch {
		case a.Null && b.Null:
			return 0
		case a.Null:
			return -1
		default:
			return 1
		}
	}
	if a.Type == Int64 && b.Type == Int64 {
		return cmp3(a.I, b.I)
	}
	if a.IsNumeric() && b.IsNumeric() {
		return cmp3(a.AsFloat(), b.AsFloat())
	}
	return strings.Compare(a.S, b.S)
}

func cmp3[T int64 | float64](a, b T) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// CmpOp is a comparison operator used in WHERE predicates.
type CmpOp uint8

const (
	EQ CmpOp = iota + 1
	NE
	LT
	LE
	GT
	GE
)

func (op CmpOp) String() string {
	return [...]string{"", "=", "!=", "<", "<=", ">", ">="}[op]
}

// Holds reports whether a comparison result c (from Compare(col, literal))
// satisfies op.
func (op CmpOp) Holds(c int) bool {
	switch op {
	case EQ:
		return c == 0
	case NE:
		return c != 0
	case LT:
		return c < 0
	case LE:
		return c <= 0
	case GT:
		return c > 0
	case GE:
		return c >= 0
	}
	return false
}

// AggFunc is an aggregate function.
type AggFunc uint8

const (
	Sum AggFunc = iota + 1
	Count
	Min
	Max
	Avg
)

func (f AggFunc) String() string {
	return [...]string{"", "sum", "count", "min", "max", "avg"}[f]
}

// ---- Unbound (parsed) query ----

// Predicate is `Col Op Val`. Predicates in a Query are ANDed.
type Predicate struct {
	Col string
	Op  CmpOp
	Val Value
}

// AggExpr is an aggregate call. Col == "*" means COUNT(*).
type AggExpr struct {
	Func AggFunc
	Col  string
}

// SelectItem is either a plain column or an aggregate.
type SelectItem struct {
	Col string
	Agg *AggExpr
}

func (s SelectItem) Name() string {
	if s.Agg != nil {
		return fmt.Sprintf("%s(%s)", s.Agg.Func, s.Agg.Col)
	}
	return s.Col
}

// Query is the parsed form of
// SELECT items FROM table [WHERE p AND ...] [GROUP BY cols] [LIMIT n].
type Query struct {
	Table   string
	Star    bool
	Select  []SelectItem
	Where   []Predicate
	GroupBy []string
	Limit   int // -1 = no limit
}

// ---- Bound query ----

type BoundPred struct {
	Col int
	Op  CmpOp
	Val Value // already coerced to the column's type
}

type BoundAgg struct {
	Func    AggFunc
	Col     int  // -1 for COUNT(*)
	InType  Type // input column type (0 for COUNT(*))
	OutType Type
}

// OutCol maps one result column to a group-by key, an aggregate, or a
// projected column.
type OutCol struct {
	Name     string
	GroupIdx int // index into GroupBy, or -1
	AggIdx   int // index into Aggs, or -1
	ProjCol  int // schema column for projection queries, or -1
}

// BoundQuery is a Query resolved against a schema.
type BoundQuery struct {
	Schema    *Schema
	Preds     []BoundPred
	GroupBy   []int
	Aggs      []BoundAgg
	Out       []OutCol
	Aggregate bool // false = plain projection
	Limit     int
}

// Names returns the result column names.
func (b *BoundQuery) Names() []string {
	n := make([]string, len(b.Out))
	for i, o := range b.Out {
		n[i] = o.Name
	}
	return n
}

// FilterCols returns the distinct columns referenced by predicates.
func (b *BoundQuery) FilterCols() []int {
	var cols []int
	for _, p := range b.Preds {
		cols = appendUnique(cols, p.Col)
	}
	return cols
}

// OutputCols returns the distinct columns needed after filtering.
func (b *BoundQuery) OutputCols() []int {
	var cols []int
	for _, g := range b.GroupBy {
		cols = appendUnique(cols, g)
	}
	for _, a := range b.Aggs {
		if a.Col >= 0 {
			cols = appendUnique(cols, a.Col)
		}
	}
	for _, o := range b.Out {
		if o.ProjCol >= 0 {
			cols = appendUnique(cols, o.ProjCol)
		}
	}
	return cols
}

func appendUnique(s []int, v int) []int {
	for _, x := range s {
		if x == v {
			return s
		}
	}
	return append(s, v)
}

// Bind resolves names and coerces literals.
func Bind(q *Query, s *Schema) (*BoundQuery, error) {
	b := &BoundQuery{Schema: s, Limit: q.Limit}
	col := func(name string) (int, error) {
		i := s.Index(name)
		if i < 0 {
			return 0, fmt.Errorf("unknown column %q", name)
		}
		return i, nil
	}
	for _, p := range q.Where {
		ci, err := col(p.Col)
		if err != nil {
			return nil, err
		}
		v, err := coerce(p.Val, s.Cols[ci].Type)
		if err != nil {
			return nil, fmt.Errorf("predicate on %s: %w", p.Col, err)
		}
		b.Preds = append(b.Preds, BoundPred{Col: ci, Op: p.Op, Val: v})
	}
	for _, g := range q.GroupBy {
		ci, err := col(g)
		if err != nil {
			return nil, err
		}
		b.GroupBy = append(b.GroupBy, ci)
	}
	for _, it := range q.Select {
		if it.Agg != nil {
			b.Aggregate = true
		}
	}
	if len(b.GroupBy) > 0 {
		b.Aggregate = true
	}

	if q.Star {
		if b.Aggregate {
			return nil, fmt.Errorf("SELECT * cannot be combined with aggregates or GROUP BY")
		}
		for i, c := range s.Cols {
			b.Out = append(b.Out, OutCol{Name: c.Name, GroupIdx: -1, AggIdx: -1, ProjCol: i})
		}
		return b, nil
	}

	for _, it := range q.Select {
		oc := OutCol{Name: it.Name(), GroupIdx: -1, AggIdx: -1, ProjCol: -1}
		switch {
		case it.Agg != nil:
			ba := BoundAgg{Func: it.Agg.Func, Col: -1}
			if it.Agg.Col == "*" {
				if it.Agg.Func != Count {
					return nil, fmt.Errorf("%s(*) is not supported", it.Agg.Func)
				}
				ba.OutType = Int64
			} else {
				ci, err := col(it.Agg.Col)
				if err != nil {
					return nil, err
				}
				ba.Col, ba.InType = ci, s.Cols[ci].Type
				switch it.Agg.Func {
				case Count:
					ba.OutType = Int64
				case Sum:
					if ba.InType == String {
						return nil, fmt.Errorf("sum(%s): column is a string", it.Agg.Col)
					}
					ba.OutType = ba.InType
				case Avg:
					if ba.InType == String {
						return nil, fmt.Errorf("avg(%s): column is a string", it.Agg.Col)
					}
					ba.OutType = Float64
				default:
					ba.OutType = ba.InType
				}
			}
			oc.AggIdx = len(b.Aggs)
			b.Aggs = append(b.Aggs, ba)
		case b.Aggregate:
			ci, err := col(it.Col)
			if err != nil {
				return nil, err
			}
			gi := -1
			for k, g := range b.GroupBy {
				if g == ci {
					gi = k
				}
			}
			if gi < 0 {
				return nil, fmt.Errorf("column %q must appear in GROUP BY", it.Col)
			}
			oc.GroupIdx = gi
		default:
			ci, err := col(it.Col)
			if err != nil {
				return nil, err
			}
			oc.ProjCol = ci
		}
		b.Out = append(b.Out, oc)
	}
	return b, nil
}

func coerce(v Value, t Type) (Value, error) {
	switch {
	case v.Type == t:
		return v, nil
	case t == Float64 && v.Type == Int64:
		return FloatValue(float64(v.I)), nil
	case t == Int64 && v.Type == Float64:
		if v.F != math.Trunc(v.F) {
			return Value{}, fmt.Errorf("literal %v is not an integer", v.F)
		}
		return IntValue(int64(v.F)), nil
	}
	return Value{}, fmt.Errorf("cannot compare %v column with %v literal", t, v.Type)
}

// ---- Results ----

// Result is a materialized query result.
type Result struct {
	Columns []string
	Rows    [][]Value
}

// SortRows orders rows lexicographically so both engines produce identical
// output regardless of scan order or parallelism.
func SortRows(rows [][]Value) {
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		for k := range a {
			if c := Compare(a[k], b[k]); c != 0 {
				return c < 0
			}
		}
		return false
	})
}

// Finish sorts rows and applies LIMIT.
func (r *Result) Finish(limit int) {
	SortRows(r.Rows)
	if limit >= 0 && len(r.Rows) > limit {
		r.Rows = r.Rows[:limit]
	}
}

// Equal compares two results, allowing a relative tolerance on floats
// (parallel summation order differs between engines).
func (r *Result) Equal(o *Result, relEps float64) error {
	if len(r.Columns) != len(o.Columns) {
		return fmt.Errorf("column count %d vs %d", len(r.Columns), len(o.Columns))
	}
	if len(r.Rows) != len(o.Rows) {
		return fmt.Errorf("row count %d vs %d", len(r.Rows), len(o.Rows))
	}
	for i := range r.Rows {
		for j := range r.Rows[i] {
			a, b := r.Rows[i][j], o.Rows[i][j]
			if a.Null != b.Null {
				return fmt.Errorf("row %d col %s: %v vs %v", i, r.Columns[j], a, b)
			}
			if a.Null {
				continue
			}
			if a.Type == Float64 || b.Type == Float64 {
				x, y := a.AsFloat(), b.AsFloat()
				if math.Abs(x-y) > relEps*math.Max(1, math.Max(math.Abs(x), math.Abs(y))) {
					return fmt.Errorf("row %d col %s: %v vs %v", i, r.Columns[j], a, b)
				}
				continue
			}
			if Compare(a, b) != 0 {
				return fmt.Errorf("row %d col %s: %v vs %v", i, r.Columns[j], a, b)
			}
		}
	}
	return nil
}

// Format renders the result as an aligned text table.
func (r *Result) Format() string {
	w := make([]int, len(r.Columns))
	cells := make([][]string, len(r.Rows))
	for j, c := range r.Columns {
		w[j] = len(c)
	}
	for i, row := range r.Rows {
		cells[i] = make([]string, len(row))
		for j, v := range row {
			s := v.String()
			if v.Type == Float64 && !v.Null {
				s = strconv.FormatFloat(v.F, 'f', 2, 64)
			}
			cells[i][j] = s
			w[j] = max(w[j], len(s))
		}
	}
	var sb strings.Builder
	line := func(vals []string) {
		for j, v := range vals {
			if j > 0 {
				sb.WriteString(" | ")
			}
			fmt.Fprintf(&sb, "%-*s", w[j], v)
		}
		sb.WriteByte('\n')
	}
	line(r.Columns)
	for j := range w {
		if j > 0 {
			sb.WriteString("-+-")
		}
		sb.WriteString(strings.Repeat("-", w[j]))
	}
	sb.WriteByte('\n')
	for _, c := range cells {
		line(c)
	}
	fmt.Fprintf(&sb, "(%d rows)\n", len(r.Rows))
	return sb.String()
}
