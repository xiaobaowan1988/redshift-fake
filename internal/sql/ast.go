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
	NParam    // unused placeholder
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
var AggFuncs = map[string]bool{"sum": true, "count": true, "min": true, "max": true, "avg": true}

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
}

type FromItem struct {
	Table string // possibly db.table
	Alias string
	On    *Node   // JOIN ... ON condition (nil for the first table or a comma join)
	Join  string  // "", inner, left, right, full, cross ("" = first item or comma)
	Sub   *Select // derived table or CTE reference
	Cols  []string
}

type OrderItem struct {
	Expr *Node
	Desc bool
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
	Text     string
}

type ColDef struct {
	Name string
	Type types.Type
}

type CreateTable struct {
	Name        string
	Cols        []ColDef
	DistStyle   string // EVEN, KEY, ALL
	DistKey     string
	SortKey     []string
	IfNotExists bool
	As          *Select // CREATE TABLE ... AS SELECT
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
	What     string // table, view
	Name     string
	IfExists bool
}

type Insert struct {
	Table string
	Cols  []string
	Rows  [][]*Node
	Query *Select
}

type Copy struct {
	Table     string
	Path      string
	Format    string
	Header    bool
	Delimiter string
}

type Delete struct {
	Table string
	Where *Node
}

type SetClause struct {
	Col  string
	Expr *Node
}

type Update struct {
	Table string
	Sets  []SetClause
	Where *Node
}

type Vacuum struct {
	Table string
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
