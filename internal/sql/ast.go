// Package sql parses the engine's SQL dialect into an AST.
package sql

import (
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// NodeKind is an AST expression kind.
type NodeKind uint8

const (
	NCol NodeKind = iota + 1
	NLit
	NBin      // Op: + - * / % = <> < <= > >= AND OR
	NUnary    // Op: NOT, -, IS NULL, IS NOT NULL
	NFunc     // Name, Args; Star for COUNT(*); Distinct
	NCase     // Args: [operand?] when/then pairs, else; HasOperand
	NIn       // Args[0] IN Args[1:]
	NLike     // Args[0] LIKE Args[1]
	NCast     // Args[0] AS TypeName
	NParam    // $n placeholder: Val.I = n
	NSubquery // scalar subquery: Sub
	NExists   // EXISTS (Sub)
)

// Window is a window specification (OVER clause).
type Window struct {
	PartitionBy []*Node
	OrderBy     []OrderItem
	Frame       *Frame // nil = default frame
}

// Frame is a ROWS/RANGE frame.
type Frame struct {
	Rows       bool // ROWS (true) or RANGE
	Start, End Bound
}

// Bound kinds.
const (
	UnboundedPreceding = "unbounded preceding"
	Preceding          = "preceding"
	CurrentRow         = "current row"
	Following          = "following"
	UnboundedFollowing = "unbounded following"
)

// Bound is one end of a frame.
type Bound struct {
	Kind string
	N    int64
}

func (b Bound) String() string {
	if b.Kind == Preceding || b.Kind == Following {
		return fmt.Sprintf("%d %s", b.N, strings.ToUpper(b.Kind))
	}
	return strings.ToUpper(b.Kind)
}

func (w *Window) String() string {
	var parts []string
	if len(w.PartitionBy) > 0 {
		ps := make([]string, len(w.PartitionBy))
		for i, e := range w.PartitionBy {
			ps[i] = e.String()
		}
		parts = append(parts, "PARTITION BY "+strings.Join(ps, ", "))
	}
	if len(w.OrderBy) > 0 {
		os := make([]string, len(w.OrderBy))
		for i, o := range w.OrderBy {
			os[i] = o.Expr.String()
			if o.Desc {
				os[i] += " DESC"
			}
		}
		parts = append(parts, "ORDER BY "+strings.Join(os, ", "))
	}
	if f := w.Frame; f != nil {
		m := "RANGE"
		if f.Rows {
			m = "ROWS"
		}
		parts = append(parts, fmt.Sprintf("%s BETWEEN %s AND %s", m, f.Start, f.End))
	}
	return strings.Join(parts, " ")
}

// Node is an expression AST node.
type Node struct {
	Kind       NodeKind
	Op         string
	Table      string // column qualifier
	Name       string // column or function name (lower case)
	Val        types.Value
	Args       []*Node
	Star       bool
	Distinct   bool
	Neg        bool
	HasOperand bool
	HasElse    bool
	TypeName   string
	Sub        *Select // NSubquery, NExists, NIn over a subquery
	Over       *Window // window function call
	// Order is an aggregate's ORDER BY (LISTAGG(...) WITHIN GROUP (ORDER
	// BY ...), or inside the call).
	Order       []OrderItem
	WithinGroup bool
	// IgnoreNulls and FromLast modify FIRST_VALUE, LAST_VALUE, NTH_VALUE,
	// LAG and LEAD.
	IgnoreNulls bool
	FromLast    bool
}

// String renders the node back to SQL (used for naming and matching).
func (n *Node) String() string {
	if n == nil {
		return ""
	}
	switch n.Kind {
	case NCol:
		if n.Table != "" {
			return n.Table + "." + n.Name
		}
		return n.Name
	case NLit:
		return n.Val.SQL()
	case NParam:
		return fmt.Sprintf("$%d", n.Val.I)
	case NBin:
		return fmt.Sprintf("(%s %s %s)", n.Args[0], n.Op, n.Args[1])
	case NUnary:
		switch n.Op {
		case "IS NULL", "IS NOT NULL":
			return fmt.Sprintf("(%s %s)", n.Args[0], n.Op)
		case "-":
			return fmt.Sprintf("(-%s)", n.Args[0])
		}
		return fmt.Sprintf("(%s %s)", n.Op, n.Args[0])
	case NFunc:
		if n.Star {
			if n.Over != nil {
				return n.Name + "(*) OVER (" + n.Over.String() + ")"
			}
			return n.Name + "(*)"
		}
		parts := make([]string, len(n.Args))
		for i, a := range n.Args {
			parts[i] = a.String()
		}
		d := ""
		if n.Distinct {
			d = "DISTINCT "
		}
		f := fmt.Sprintf("%s(%s%s)", n.Name, d, strings.Join(parts, ", "))
		if n.Over != nil {
			f += " OVER (" + n.Over.String() + ")"
		}
		return f
	case NCase:
		var sb strings.Builder
		sb.WriteString("CASE")
		args := n.Args
		if n.HasOperand {
			fmt.Fprintf(&sb, " %s", args[0])
			args = args[1:]
		}
		end := len(args)
		if n.HasElse {
			end--
		}
		for i := 0; i+1 < end; i += 2 {
			fmt.Fprintf(&sb, " WHEN %s THEN %s", args[i], args[i+1])
		}
		if n.HasElse {
			fmt.Fprintf(&sb, " ELSE %s", args[end])
		}
		sb.WriteString(" END")
		return sb.String()
	case NSubquery:
		return "(" + n.Sub.Text + ")"
	case NExists:
		return "EXISTS (" + n.Sub.Text + ")"
	case NIn:
		if n.Sub != nil {
			not := ""
			if n.Neg {
				not = "NOT "
			}
			return fmt.Sprintf("(%s %sIN (%s))", n.Args[0], not, n.Sub.Text)
		}
		parts := make([]string, len(n.Args)-1)
		for i, a := range n.Args[1:] {
			parts[i] = a.String()
		}
		not := ""
		if n.Neg {
			not = "NOT "
		}
		return fmt.Sprintf("(%s %sIN (%s))", n.Args[0], not, strings.Join(parts, ", "))
	case NLike:
		not := ""
		if n.Neg {
			not = "NOT "
		}
		return fmt.Sprintf("(%s %sLIKE %s)", n.Args[0], not, n.Args[1])
	case NCast:
		return fmt.Sprintf("CAST(%s AS %s)", n.Args[0], n.TypeName)
	}
	return "?"
}

// Walk visits n and its descendants.
func (n *Node) Walk(f func(*Node)) {
	if n == nil {
		return
	}
	f(n)
	for _, a := range n.Args {
		a.Walk(f)
	}
	if n.Over != nil {
		for _, e := range n.Over.PartitionBy {
			e.Walk(f)
		}
		for _, o := range n.Over.OrderBy {
			o.Expr.Walk(f)
		}
	}
}

// AggFuncs are the aggregate function names.
var AggFuncs = map[string]bool{"sum": true, "count": true, "min": true, "max": true, "avg": true,
	"listagg": true, "median": true, "percentile_cont": true, "percentile_disc": true, "bit_and": true, "bit_or": true,
	"hll": true, "hll_create_sketch": true, "hll_combine": true}

// IsAgg reports whether n is an aggregate call.
func (n *Node) IsAgg() bool { return n.Kind == NFunc && AggFuncs[n.Name] && n.Over == nil }

// IsWindow reports whether n is a window function call.
func (n *Node) IsWindow() bool { return n.Kind == NFunc && n.Over != nil }

// HasWindow reports whether n contains a window function call.
func (n *Node) HasWindow() bool {
	found := false
	n.Walk(func(x *Node) {
		if x.IsWindow() {
			found = true
		}
	})
	return found
}

// HasSubquery reports whether n contains a subquery.
func (n *Node) HasSubquery() bool {
	found := false
	n.Walk(func(x *Node) {
		if x.Sub != nil {
			found = true
		}
	})
	return found
}

// HasAgg reports whether n contains an aggregate call.
func (n *Node) HasAgg() bool {
	found := false
	n.Walk(func(x *Node) {
		if x.IsAgg() {
			found = true
		}
	})
	return found
}

// ---- statements ----

// Stmt is any statement.
type Stmt interface{ stmt() }

type SelectItem struct {
	Expr      *Node
	Alias     string
	Star      bool
	StarTable string
	Exclude   []string // SELECT * EXCLUDE c, ...
}

type FromItem struct {
	Table string // possibly db.table
	Alias string
	On    *Node   // JOIN ... ON condition (nil for the first table or a comma join)
	Join  string  // "", inner, left, right, full, cross ("" = first item or comma)
	Sub   *Select // derived table or CTE reference
	Cols  []string
	Using []string // JOIN ... USING (cols)
	// Natural is NATURAL JOIN: Using becomes the common column names
	// when the query is bound.
	Natural bool
	// Pivot is a PIVOT or UNPIVOT applied to the derived table Sub; the
	// binder expands it once Sub's columns are known.
	Pivot *Pivot
}

type OrderItem struct {
	Expr *Node
	Desc bool
	// Nulls is "first", "last" or "" (default: last for ASC, first for
	// DESC, as in Redshift and PostgreSQL).
	Nulls string
}

// NullsFirst reports where NULLs sort for this item.
func (o OrderItem) NullsFirst() bool {
	switch o.Nulls {
	case "first":
		return true
	case "last":
		return false
	}
	return o.Desc
}

// SetOp is a UNION / INTERSECT / EXCEPT of two queries.
type SetOp struct {
	Op          string // union, intersect, except
	All         bool
	Left, Right *Select
}

type Select struct {
	Distinct bool
	Items    []SelectItem
	From     []FromItem
	Where    *Node
	GroupBy  []*Node
	Having   *Node
	OrderBy  []OrderItem
	Limit    int // -1 = none
	Offset   int
	// SetOp, when set, makes this query a set operation: Items, From,
	// Where, GroupBy and Having are empty; OrderBy / Limit / Offset apply
	// to the combined result.
	SetOp *SetOp
	Text  string

	qualify *Node // QUALIFY condition, until wrapQualify

	// Recursive are the WITH RECURSIVE tables the statement uses; they
	// are computed before the query and read like tables by name.
	Recursive []RecursiveCTE
}

// RecursiveCTE is name(cols) AS (anchor UNION [ALL] step), where step
// reads name: the rows produced by the previous iteration.
type RecursiveCTE struct {
	Name   string
	Cols   []string
	Anchor *Select
	Step   *Select
	All    bool
}

type ColDef struct {
	Name string
	Type types.Type
	Decl string // declared type (types.DeclType)
}

type CreateTable struct {
	Name        string
	Cols        []ColDef
	DistStyle   string // EVEN, KEY, ALL
	DistKey     string
	SortKey     []string
	Interleaved bool
	IfNotExists bool
	Temp        bool
	As          *Select // CREATE TABLE ... AS SELECT
	// Constraints are recorded for the optimizer and the catalog views;
	// like Redshift, only NOT NULL is enforced.
	NotNull     []string
	PrimaryKey  []string
	Unique      [][]string
	ForeignKeys []ForeignKey
	Identity    []string
	Defaults    map[string]*Node
	// Like is CREATE TABLE t (LIKE src [INCLUDING DEFAULTS]).
	Like         string
	LikeDefaults bool
}

type ForeignKey struct {
	Cols     []string
	RefTable string
	RefCols  []string
}

// CreateView is CREATE [OR REPLACE] VIEW name [(cols)] AS query.
type CreateView struct {
	Name    string
	Cols    []string
	Query   *Select
	Replace bool
}

// Unload is UNLOAD ('query') TO 'path' [options].
type Unload struct {
	Query       *Select
	Path        string
	Format      string // text (delimited), csv, parquet, json
	Header      bool
	Delimiter   string
	NullAs      string
	PartitionBy []string
	Compression string // gzip, bzip2, zstd
	Single      bool   // PARALLEL OFF
	AddQuotes   bool
	Escape      bool
	// FixedWidth is FIXEDWIDTH 'label:width,...' (Format "fixedwidth").
	FixedWidth string
}

// Noop is a statement accepted for compatibility that does nothing
// (e.g. SET TRANSACTION ..., DISCARD ALL).
// Note: some DDL statements live in ddl.go.
type Noop struct{ What string }

// Prepare is PREPARE name [(types)] AS statement.
type Prepare struct {
	Name  string
	Types []string // declared parameter types ("" = unspecified)
	Query string   // statement text with $n placeholders
}

// ExecutePrepared is EXECUTE name [(args)]; Args are SQL expressions.
type ExecutePrepared struct {
	Name string
	Args []string
}

// Deallocate is DEALLOCATE [PREPARE] name | ALL.
type Deallocate struct {
	Name string
	All  bool
}

type CreateExternalTable struct {
	Name     string
	Cols     []ColDef
	Format   string // parquet, csv, iceberg
	Location string
	Header   bool
}

type CreateMaterializedView struct {
	Name  string
	Query *Select
}

type RefreshMaterializedView struct{ Name string }

type Drop struct {
	What     string // table, view (materialized), plainview, schema, function
	Name     string // the first object
	Names    []string
	IfExists bool
	Cascade  bool
}

type Insert struct {
	Table string
	Cols  []string
	Rows  [][]*Node
	Query *Select
	// DefaultValues is INSERT ... DEFAULT VALUES: one row of defaults.
	DefaultValues bool
}

type Copy struct {
	Table     string
	Cols      []string // column list; nil: all columns
	Path      string
	Format    string // text (delimited), csv, json, avro, parquet, orc, fixedwidth
	CSV       bool   // CSV quoting rules (otherwise plain delimited text)
	Header    bool
	Delimiter string
	MaxError  int // bad rows skipped (and logged to stl_load_errors) before failing
	// JSONPaths is FORMAT AS JSON 'auto' | 'auto ignorecase' | 'noshred' | a
	// jsonpaths file.
	JSONPaths        string
	Quote            string
	NullAs           string
	NullSet          bool
	Compression      string // gzip, bzip2, lzop, zstd
	EmptyAsNull      bool
	BlanksAsNull     bool
	TrimBlanks       bool
	RemoveQuotes     bool
	Escape           bool
	TruncateColumns  bool
	ExplicitIDs      bool
	FillRecord       bool
	IgnoreBlankLines bool
	// FixedWidth is FIXEDWIDTH 'label:width,...' (Format "fixedwidth").
	FixedWidth string
}

type Delete struct {
	Table string
	Alias string
	Using []FromItem // DELETE ... USING
	Where *Node
}

type SetClause struct {
	Col  string
	Expr *Node
}

type Update struct {
	Table string
	Alias string
	Sets  []SetClause
	From  []FromItem // UPDATE ... FROM
	Where *Node
}

type Vacuum struct {
	Table     string
	Mode      string // full, sort only, delete only, reindex, recluster
	Threshold int    // TO n PERCENT; 0 = default (95)
}

type Analyze struct{ Table string }

type Explain struct {
	Stmt    Stmt
	Analyze bool
}

type Begin struct{}
type Commit struct{}
type Rollback struct{}

type Show struct{ What string }

type Set struct {
	Name  string
	Value string
}

type CreateDatashare struct{ Name string }

type AlterDatashare struct {
	Name  string
	Table string
}

type CreateDatabaseFromShare struct {
	Database string
	Share    string
	Producer string
}

func (*Select) stmt()                  {}
func (*CreateTable) stmt()             {}
func (*CreateExternalTable) stmt()     {}
func (*CreateMaterializedView) stmt()  {}
func (*RefreshMaterializedView) stmt() {}
func (*Drop) stmt()                    {}
func (*Insert) stmt()                  {}
func (*Copy) stmt()                    {}
func (*Delete) stmt()                  {}
func (*Update) stmt()                  {}
func (*Vacuum) stmt()                  {}
func (*Analyze) stmt()                 {}
func (*Explain) stmt()                 {}
func (*Begin) stmt()                   {}
func (*Commit) stmt()                  {}
func (*Rollback) stmt()                {}
func (*Show) stmt()                    {}
func (*Set) stmt()                     {}
func (*CreateDatashare) stmt()         {}
func (*AlterDatashare) stmt()          {}
func (*CreateDatabaseFromShare) stmt() {}
func (*CreateView) stmt()              {}
func (*Unload) stmt()                  {}
func (*Noop) stmt()                    {}
func (*Prepare) stmt()                 {}
func (*ExecutePrepared) stmt()         {}
func (*Deallocate) stmt()              {}

// UsingOn turns FROM item i's JOIN ... USING (cols) into its ON condition:
// each column is matched with the one earlier FROM item that has it.
// alias(j) names item j; has(j, c) reports whether item j has column c.
func UsingOn(from []FromItem, i int, alias func(j int) string, has func(j int, c string) bool) (*Node, error) {
	f := from[i]
	on := f.On
	for k := len(f.Using) - 1; k >= 0; k-- {
		c := f.Using[k]
		left := -1
		for j := 0; j < i; j++ {
			if has(j, c) {
				if left >= 0 {
					return nil, fmt.Errorf("common column name %q appears more than once in left table", c)
				}
				left = j
			}
		}
		if left < 0 || !has(i, c) {
			return nil, fmt.Errorf("column %q specified in USING clause does not exist in both tables", c)
		}
		eq := &Node{Kind: NBin, Op: "=", Args: []*Node{{Kind: NCol, Table: alias(left), Name: c}, {Kind: NCol, Table: alias(i), Name: c}}}
		if on == nil {
			on = eq
		} else {
			on = &Node{Kind: NBin, Op: "AND", Args: []*Node{eq, on}}
		}
	}
	return on, nil
}

// UsingHidden returns the columns of FROM item i that SELECT * leaves out
// because a USING join merged them with the left side's.
func UsingHidden(f FromItem) map[string]bool {
	if len(f.Using) == 0 || f.Join == "full" {
		return nil
	}
	m := map[string]bool{}
	for _, c := range f.Using {
		m[strings.ToLower(c)] = true
	}
	return m
}

// Tables lists every table name a query references: FROM items, derived
// tables, subqueries in expressions and set operation branches.
func (s *Select) Tables() []string {
	var out []string
	var visit func(*Select)
	var node func(*Node)
	node = func(n *Node) {
		n.Walk(func(x *Node) {
			if x.Sub != nil {
				visit(x.Sub)
			}
		})
	}
	visit = func(s *Select) {
		if s == nil {
			return
		}
		if s.SetOp != nil {
			visit(s.SetOp.Left)
			visit(s.SetOp.Right)
		}
		for _, it := range s.Items {
			node(it.Expr)
		}
		for _, f := range s.From {
			if f.Sub != nil {
				visit(f.Sub)
			} else {
				out = append(out, f.Table)
			}
			node(f.On)
		}
		node(s.Where)
		node(s.Having)
		for _, g := range s.GroupBy {
			node(g)
		}
		for _, o := range s.OrderBy {
			node(o.Expr)
		}
	}
	visit(s)
	return out
}

// Nodes returns every expression node of the query, its subqueries and
// derived tables.
func (s *Select) Nodes() []*Node {
	var out []*Node
	var visit func(*Select)
	node := func(n *Node) {
		n.Walk(func(x *Node) {
			out = append(out, x)
			if x.Sub != nil {
				visit(x.Sub)
			}
		})
	}
	visit = func(s *Select) {
		if s == nil {
			return
		}
		if s.SetOp != nil {
			visit(s.SetOp.Left)
			visit(s.SetOp.Right)
		}
		for _, it := range s.Items {
			node(it.Expr)
		}
		for _, f := range s.From {
			visit(f.Sub)
			node(f.On)
		}
		node(s.Where)
		node(s.Having)
		for _, g := range s.GroupBy {
			node(g)
		}
		for _, o := range s.OrderBy {
			node(o.Expr)
		}
		for _, r := range s.Recursive {
			visit(r.Anchor)
			visit(r.Step)
		}
	}
	visit(s)
	return out
}

// ColumnsOf conservatively lists the columns of table the query may read:
// columns referenced through an alias of the table, unqualified names the
// table has, and all columns for * or alias.*. columnsOf returns a table's
// columns.
func (s *Select) ColumnsOf(table, rel string, columnsOf func(string) []string) []string {
	all := columnsOf(table)
	has := map[string]bool{}
	for _, c := range all {
		has[c] = true
	}
	aliases := map[string]bool{table: true, rel: true}
	var visit func(*Select)
	var stars bool
	used := map[string]bool{}
	visit = func(s *Select) {
		if s == nil {
			return
		}
		if s.SetOp != nil {
			visit(s.SetOp.Left)
			visit(s.SetOp.Right)
		}
		for _, f := range s.From {
			if f.Sub != nil {
				visit(f.Sub)
			} else if f.Table == table && f.Alias != "" {
				aliases[f.Alias] = true
			}
		}
		for _, it := range s.Items {
			if it.Star && (it.StarTable == "" || aliases[it.StarTable]) {
				stars = true
			}
		}
	}
	visit(s)
	for _, n := range s.Nodes() {
		if n.Kind != NCol {
			continue
		}
		name := n.Name
		if i := strings.IndexByte(name, '.'); i >= 0 && n.Table == "" {
			// SUPER navigation: first part is the column
			name = name[:i]
		}
		if (n.Table == "" || aliases[n.Table]) && has[name] {
			used[name] = true
		}
	}
	if stars {
		return all
	}
	var out []string
	for _, c := range all {
		if used[c] {
			out = append(out, c)
		}
	}
	return out
}
