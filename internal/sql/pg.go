package sql

import (
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"

	pg "github.com/pganalyze/pg_query_go/v6"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Layer 3 of the front end: PostgreSQL's own grammar (libpg_query, through
// pg_query_go) parses the statement, and this translator turns its AST into
// the engine's. Redshift-only syntax was removed by the pre-lexer (layer 2)
// or is routed to the dedicated parser in parser.go (COPY, UNLOAD, VACUUM,
// external tables, datashares).

// Parse parses one statement.
func Parse(src string) (Stmt, error) {
	stmts, err := ParseMulti(src)
	if err != nil {
		return nil, err
	}
	if len(stmts) != 1 {
		return nil, fmt.Errorf("expected one statement, got %d", len(stmts))
	}
	return stmts[0], nil
}

// ParseSelect parses a single query.
func ParseSelect(src string) (*Select, error) {
	s, err := Parse(src)
	if err != nil {
		return nil, err
	}
	sel, ok := s.(*Select)
	if !ok {
		return nil, fmt.Errorf("not a SELECT statement")
	}
	return sel, nil
}

// ParseMulti parses a ';'-separated script.
func ParseMulti(src string) ([]Stmt, error) {
	parts, err := pg.SplitWithScanner(src, true)
	if err != nil {
		return nil, fmt.Errorf("syntax error: %v", err)
	}
	var out []Stmt
	for _, part := range parts {
		part = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(part), ";"))
		if part == "" || onlyComments(part) {
			continue
		}
		s, err := parseOne(part)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

func onlyComments(s string) bool {
	toks, err := scanTokens(s)
	return err == nil && len(toks) == 0
}

// native reports whether a statement goes to the dedicated parser.
func native(src string) bool {
	w := firstWords(src, 4)
	at := func(i int) string {
		if i < len(w) {
			return w[i]
		}
		return ""
	}
	switch at(0) {
	case "copy", "unload", "vacuum":
		return true
	case "show":
		return nativeShow(at(1), at(2), at(3))
	case "grant", "revoke":
		return true
	case "create":
		switch at(1) {
		case "external", "datashare", "user", "group", "role":
			return true
		case "database":
			return at(3) == "from"
		}
	case "drop":
		switch at(1) {
		case "user", "group", "role":
			return true
		}
	case "alter":
		if at(1) == "datashare" || nativeSecurity("alter", at(1), at(2)) {
			return true
		}
		if at(1) == "table" {
			// Redshift-only forms: ALTER DISTSTYLE/DISTKEY/SORTKEY/ENCODE,
			// APPEND FROM
			w := firstWords(src, 12)
			k := 3
			for k+1 < len(w) && w[k] == "." {
				k += 2
			}
			if k < len(w) {
				switch w[k] {
				case "append":
					return true
				case "alter":
					if k+1 < len(w) {
						switch w[k+1] {
						case "diststyle", "distkey", "sortkey", "compound", "interleaved", "encode":
							return true
						case "column":
							// ALTER COLUMN c ENCODE e
							return k+3 < len(w) && w[k+3] == "encode"
						}
					}
				}
			}
		}
	case "analyze":
		return at(1) == "compression"
	}
	return false
}

func parseOne(src string) (Stmt, error) {
	if native(src) {
		return parseNative(src)
	}
	text, meta, err := prelex(src)
	if err != nil {
		return nil, err
	}
	res, err := pg.Parse(text)
	if err != nil {
		return nil, fmt.Errorf("syntax error: %v", err)
	}
	pgVersion.Store(res.Version)
	if len(res.Stmts) != 1 {
		return nil, fmt.Errorf("expected one statement, got %d", len(res.Stmts))
	}
	t := &translator{src: src, meta: meta}
	s, err := t.stmt(res.Stmts[0].Stmt, meta)
	if err != nil {
		return nil, err
	}
	if len(t.recursive) > 0 {
		var q *Select
		switch x := s.(type) {
		case *Select:
			q = x
		case *Insert:
			q = x.Query
		case *CreateTable:
			q = x.As
		case *Explain:
			q, _ = x.Stmt.(*Select)
		}
		if q == nil {
			return nil, errUnsupported("WITH RECURSIVE in this statement")
		}
		q.Recursive = t.recursive
	}
	return s, nil
}

// parseNative parses one statement with the dedicated parser.
func parseNative(src string) (Stmt, error) {
	toks, err := lex(src)
	if err != nil {
		return nil, err
	}
	p := &parser{src: src, toks: toks}
	s, err := p.statement()
	if err != nil {
		return nil, err
	}
	p.acceptSym(";")
	if p.peek().kind != tEOF {
		return nil, p.errf("unexpected trailing input")
	}
	return s, nil
}

// pgVersion is the parse tree version Deparse expects.
var pgVersion = func() *atomic.Int32 { v := new(atomic.Int32); v.Store(170007); return v }()

type pgCte struct {
	name  string
	cols  []string
	q     *pg.Node
	scope []pgCte
}

type translator struct {
	src  string
	ctes []pgCte
	wins map[string]*pg.WindowDef
	// grouping is set when the query being translated calls GROUPING().
	grouping bool
	meta     *rsMeta
	// recursive are the WITH RECURSIVE tables of the statement.
	recursive []RecursiveCTE
}

func errUnsupported(what string) error { return fmt.Errorf("%s is not supported", what) }

// ---- statements ----

func (t *translator) stmt(n *pg.Node, m *rsMeta) (Stmt, error) {
	if s, ok, err := t.ddlStmt(n); ok {
		return s, err
	}
	switch x := n.Node.(type) {
	case *pg.Node_SelectStmt:
		s := x.SelectStmt
		if into := s.IntoClause; into != nil { // SELECT ... INTO t
			s.IntoClause = nil
			sel, err := t.topSelect(n, m)
			if err != nil {
				return nil, err
			}
			sel.Text = deparse(n)
			return &CreateTable{Name: rangeVarName(into.GetRel()), As: sel, Temp: into.GetRel().GetRelpersistence() == "t"}, nil
		}
		return t.topSelect(n, m)
	case *pg.Node_ExplainStmt:
		e := &Explain{}
		for _, o := range x.ExplainStmt.Options {
			if d := o.GetDefElem(); d != nil && d.Defname == "analyze" {
				e.Analyze = d.Arg == nil || defBool(d.Arg)
			}
		}
		s, err := t.stmt(x.ExplainStmt.Query, m)
		if err != nil {
			return nil, err
		}
		e.Stmt = s
		return e, nil
	case *pg.Node_InsertStmt:
		return t.insert(x.InsertStmt)
	case *pg.Node_UpdateStmt:
		u := x.UpdateStmt
		if len(u.ReturningList) > 0 {
			return nil, errUnsupported("RETURNING")
		}
		if err := t.pushWith(u.WithClause); err != nil {
			return nil, err
		}
		up := &Update{Table: rangeVarName(u.Relation)}
		if u.Relation.Alias != nil {
			up.Alias = u.Relation.Alias.Aliasname
		}
		for i, f := range u.FromClause {
			fis, err := t.fromItem(f, i > 0)
			if err != nil {
				return nil, err
			}
			up.From = append(up.From, fis...)
		}
		for _, tg := range u.TargetList {
			rt := tg.GetResTarget()
			if len(rt.Indirection) > 0 {
				return nil, errUnsupported("assignment to a field")
			}
			if ma := rt.Val.GetMultiAssignRef(); ma != nil {
				// SET (a, b) = (x, y)
				row := ma.Source.GetRowExpr()
				if row == nil {
					return nil, errUnsupported("SET (columns) = (subquery)")
				}
				if int(ma.Colno) > len(row.Args) {
					return nil, fmt.Errorf("number of columns does not match number of values")
				}
				e, err := t.expr(row.Args[ma.Colno-1])
				if err != nil {
					return nil, err
				}
				up.Sets = append(up.Sets, SetClause{Col: rt.Name, Expr: e})
				continue
			}
			e, err := t.expr(rt.Val)
			if err != nil {
				return nil, err
			}
			up.Sets = append(up.Sets, SetClause{Col: rt.Name, Expr: e})
		}
		var err error
		if up.Where, err = t.expr(u.WhereClause); err != nil {
			return nil, err
		}
		return up, nil
	case *pg.Node_DeleteStmt:
		d := x.DeleteStmt
		if len(d.ReturningList) > 0 {
			return nil, errUnsupported("RETURNING")
		}
		if err := t.pushWith(d.WithClause); err != nil {
			return nil, err
		}
		del := &Delete{Table: rangeVarName(d.Relation)}
		if d.Relation.Alias != nil {
			del.Alias = d.Relation.Alias.Aliasname
		}
		for i, f := range d.UsingClause {
			fis, err := t.fromItem(f, i > 0)
			if err != nil {
				return nil, err
			}
			del.Using = append(del.Using, fis...)
		}
		var err error
		if del.Where, err = t.expr(d.WhereClause); err != nil {
			return nil, err
		}
		return del, nil
	case *pg.Node_CreateStmt:
		return t.createTable(x.CreateStmt, m)
	case *pg.Node_CreateTableAsStmt:
		c := x.CreateTableAsStmt
		sel, err := t.topSelect(c.Query, m)
		if err != nil {
			return nil, err
		}
		name := rangeVarName(c.Into.GetRel())
		if cols := strList(c.Into.GetColNames()); len(cols) > 0 {
			sel = wrapColumns(sel, cols)
		}
		switch c.Objtype {
		case pg.ObjectType_OBJECT_MATVIEW:
			return &CreateMaterializedView{Name: name, Query: sel}, nil
		case pg.ObjectType_OBJECT_TABLE:
			ct := &CreateTable{Name: name, As: sel, IfNotExists: c.IfNotExists,
				Temp: c.Into.GetRel().GetRelpersistence() == "t"}
			applyMeta(ct, m)
			return ct, nil
		}
		return nil, errUnsupported("CREATE " + c.Objtype.String())
	case *pg.Node_ViewStmt:
		v := x.ViewStmt
		sel, err := t.topSelect(v.Query, m)
		if err != nil {
			return nil, err
		}
		return &CreateView{Name: rangeVarName(v.View), Cols: strList(v.Aliases), Query: sel, Replace: v.Replace}, nil
	case *pg.Node_RefreshMatViewStmt:
		return &RefreshMaterializedView{Name: rangeVarName(x.RefreshMatViewStmt.Relation)}, nil
	case *pg.Node_DropStmt:
		d := x.DropStmt
		dr := &Drop{IfExists: d.MissingOk, Cascade: d.Behavior == pg.DropBehavior_DROP_CASCADE}
		switch d.RemoveType {
		case pg.ObjectType_OBJECT_TABLE, pg.ObjectType_OBJECT_FOREIGN_TABLE:
			dr.What = "table"
		case pg.ObjectType_OBJECT_MATVIEW:
			dr.What = "view"
		case pg.ObjectType_OBJECT_VIEW:
			dr.What = "plainview"
		case pg.ObjectType_OBJECT_SCHEMA:
			dr.What = "schema"
		case pg.ObjectType_OBJECT_FUNCTION:
			dr.What = "function"
		case pg.ObjectType_OBJECT_PROCEDURE:
			dr.What = "procedure"
		case pg.ObjectType_OBJECT_ROLE, pg.ObjectType_OBJECT_DATABASE:
			return &Noop{What: "DROP " + strings.TrimPrefix(d.RemoveType.String(), "OBJECT_")}, nil
		default:
			return nil, errUnsupported("DROP " + strings.TrimPrefix(d.RemoveType.String(), "OBJECT_"))
		}
		dr.Names = dropNames(d)
		if len(dr.Names) == 0 {
			return nil, fmt.Errorf("syntax error: DROP needs a name")
		}
		dr.Name = dr.Names[0]
		return dr, nil
	case *pg.Node_TransactionStmt:
		switch x.TransactionStmt.Kind {
		case pg.TransactionStmtKind_TRANS_STMT_BEGIN, pg.TransactionStmtKind_TRANS_STMT_START:
			return &Begin{}, nil
		case pg.TransactionStmtKind_TRANS_STMT_COMMIT:
			return &Commit{}, nil
		case pg.TransactionStmtKind_TRANS_STMT_ROLLBACK:
			return &Rollback{}, nil
		}
		return nil, errUnsupported(strings.TrimPrefix(x.TransactionStmt.Kind.String(), "TRANS_STMT_"))
	case *pg.Node_VariableSetStmt:
		v := x.VariableSetStmt
		if strings.EqualFold(v.Name, "session_authorization") {
			if v.Kind == pg.VariableSetKind_VAR_SET_VALUE && len(v.Args) == 1 {
				return &SessionAuth{User: constText(v.Args[0])}, nil
			}
			return &SessionAuth{}, nil
		}
		switch v.Kind {
		case pg.VariableSetKind_VAR_SET_VALUE:
			var vals []string
			for _, a := range v.Args {
				vals = append(vals, constText(a))
			}
			return &Set{Name: strings.ToLower(v.Name), Value: strings.ToLower(strings.Join(vals, ", "))}, nil
		case pg.VariableSetKind_VAR_SET_DEFAULT, pg.VariableSetKind_VAR_RESET:
			return &Set{Name: strings.ToLower(v.Name), Value: "default"}, nil
		case pg.VariableSetKind_VAR_RESET_ALL:
			return &Set{Name: "all", Value: "default"}, nil
		}
		return &Noop{What: "SET " + v.Name}, nil
	case *pg.Node_VariableShowStmt:
		return &Show{What: strings.ToLower(x.VariableShowStmt.Name)}, nil
	case *pg.Node_VacuumStmt:
		v := x.VacuumStmt
		if v.IsVacuumcmd {
			return nil, errUnsupported("this VACUUM form")
		}
		a := &Analyze{}
		if len(v.Rels) > 0 {
			a.Table = rangeVarName(v.Rels[0].GetVacuumRelation().GetRelation())
		}
		return a, nil
	case *pg.Node_PrepareStmt:
		return t.prepare(x.PrepareStmt)
	case *pg.Node_ExecuteStmt:
		ex := &ExecutePrepared{Name: x.ExecuteStmt.Name}
		for _, a := range x.ExecuteStmt.Params {
			sel := &pg.Node{Node: &pg.Node_SelectStmt{SelectStmt: &pg.SelectStmt{TargetList: []*pg.Node{
				{Node: &pg.Node_ResTarget{ResTarget: &pg.ResTarget{Val: a}}}}}}}
			txt := strings.TrimSpace(strings.TrimPrefix(deparse(sel), "SELECT "))
			if txt == "" {
				return nil, fmt.Errorf("invalid EXECUTE argument")
			}
			ex.Args = append(ex.Args, txt)
		}
		return ex, nil
	case *pg.Node_DeallocateStmt:
		return &Deallocate{Name: x.DeallocateStmt.Name, All: x.DeallocateStmt.Isall || x.DeallocateStmt.Name == ""}, nil
	case *pg.Node_DiscardStmt, *pg.Node_ListenStmt, *pg.Node_UnlistenStmt:
		return &Noop{What: fmt.Sprintf("%T", x)}, nil
	}
	return nil, fmt.Errorf("unsupported statement %s", strings.TrimPrefix(fmt.Sprintf("%T", n.Node), "*pg_query.Node_"))
}

// prepare translates PREPARE. The statement text is taken from the
// original source (after "AS") so Redshift syntax in it survives.
func (t *translator) prepare(p *pg.PrepareStmt) (Stmt, error) {
	out := &Prepare{Name: p.Name}
	for _, a := range p.Argtypes {
		tn := a.GetTypeName()
		if tn == nil {
			return nil, fmt.Errorf("invalid PREPARE parameter type")
		}
		out.Types = append(out.Types, typeName(tn))
	}
	src := t.src
	i := prepareBodyStart(src)
	if i < 0 {
		return nil, fmt.Errorf("syntax error: PREPARE requires AS")
	}
	out.Query = strings.TrimRight(strings.TrimSpace(src[i:]), "; \t\n")
	return out, nil
}

// prepareBodyStart finds the start of the statement in
// PREPARE name [(types)] AS statement.
func prepareBodyStart(src string) int {
	depth := 0
	for i := 0; i < len(src); i++ {
		switch c := src[i]; {
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == '"':
			for i++; i < len(src) && src[i] != '"'; i++ {
			}
		case depth == 0 && (c == 'a' || c == 'A') && i+2 <= len(src):
			if strings.EqualFold(src[i:i+2], "as") && i > 0 && isSpace(src[i-1]) && (i+2 == len(src) || isSpace(src[i+2])) {
				return i + 2
			}
		}
	}
	return -1
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

func defBool(n *pg.Node) bool {
	switch strings.ToLower(constText(n)) {
	case "false", "off", "0", "no":
		return false
	}
	return true
}

func applyMeta(ct *CreateTable, m *rsMeta) {
	if m == nil {
		return
	}
	ct.DistStyle, ct.DistKey, ct.SortKey, ct.Interleaved = m.distStyle, m.distKey, m.sortKey, m.interleave
	ct.Identity = m.identity
}

// wrapColumns renames a query's output columns: SELECT * FROM (q) q(cols).
func wrapColumns(q *Select, cols []string) *Select {
	return &Select{Items: []SelectItem{{Star: true}}, From: []FromItem{{Sub: q, Alias: "q", Cols: cols}}, Limit: -1, Text: q.Text}
}

func (t *translator) topSelect(n *pg.Node, m *rsMeta) (*Select, error) {
	s := n.GetSelectStmt()
	if s == nil {
		return nil, fmt.Errorf("expected a query")
	}
	sel, err := t.selectStmt(s)
	if err != nil {
		return nil, err
	}
	if m != nil && m.top >= 0 && sel.Limit < 0 {
		sel.Limit = m.top
	}
	sel.Text = strings.TrimSpace(t.src)
	if strings.HasPrefix(strings.ToLower(sel.Text), "explain") || !startsQuery(sel.Text) {
		sel.Text = deparse(n)
	}
	return sel, nil
}

func startsQuery(s string) bool {
	w := firstWords(s, 1)
	return len(w) == 1 && (w[0] == "select" || w[0] == "with" || w[0] == "(" || w[0] == "values")
}

func deparse(n *pg.Node) string {
	out, err := pg.Deparse(&pg.ParseResult{Version: pgVersion.Load(), Stmts: []*pg.RawStmt{{Stmt: n}}})
	if err != nil {
		return ""
	}
	return out
}

func (t *translator) insert(in *pg.InsertStmt) (Stmt, error) {
	if in.OnConflictClause != nil {
		return nil, errUnsupported("ON CONFLICT")
	}
	if len(in.ReturningList) > 0 {
		return nil, errUnsupported("RETURNING")
	}
	if err := t.pushWith(in.WithClause); err != nil {
		return nil, err
	}
	ins := &Insert{Table: rangeVarName(in.Relation)}
	for _, c := range in.Cols {
		ins.Cols = append(ins.Cols, c.GetResTarget().Name)
	}
	if in.SelectStmt == nil { // DEFAULT VALUES
		ins.DefaultValues = true
		return ins, nil
	}
	s := in.SelectStmt.GetSelectStmt()
	if len(s.ValuesLists) > 0 && s.Op == pg.SetOperation_SETOP_NONE && len(s.SortClause) == 0 && s.LimitCount == nil {
		for _, row := range s.ValuesLists {
			var r []*Node
			for _, v := range row.GetList().Items {
				if v.GetSetToDefault() != nil {
					r = append(r, &Node{Kind: NFunc, Name: DefaultMarker})
					continue
				}
				e, err := t.expr(v)
				if err != nil {
					return nil, err
				}
				r = append(r, e)
			}
			ins.Rows = append(ins.Rows, r)
		}
		return ins, nil
	}
	q, err := t.selectStmt(s)
	if err != nil {
		return nil, err
	}
	q.Text = deparse(in.SelectStmt)
	ins.Query = q
	return ins, nil
}

func (t *translator) createTable(c *pg.CreateStmt, m *rsMeta) (Stmt, error) {
	if len(c.InhRelations) > 0 || c.Partspec != nil || c.OfTypename != nil {
		return nil, errUnsupported("this CREATE TABLE form")
	}
	ct := &CreateTable{Name: rangeVarName(c.Relation), IfNotExists: c.IfNotExists,
		Temp: c.Relation.GetRelpersistence() == "t"}
	applyMeta(ct, m)
	constraint := func(col string, k *pg.Constraint) error {
		cols := strList(k.Keys)
		if col != "" && len(cols) == 0 {
			cols = []string{col}
		}
		switch k.Contype {
		case pg.ConstrType_CONSTR_NOTNULL:
			ct.NotNull = append(ct.NotNull, col)
		case pg.ConstrType_CONSTR_PRIMARY:
			ct.PrimaryKey = cols
			ct.NotNull = append(ct.NotNull, cols...)
		case pg.ConstrType_CONSTR_UNIQUE:
			ct.Unique = append(ct.Unique, cols)
		case pg.ConstrType_CONSTR_FOREIGN:
			fk := ForeignKey{Cols: strList(k.FkAttrs), RefTable: rangeVarName(k.Pktable), RefCols: strList(k.PkAttrs)}
			if len(fk.Cols) == 0 {
				fk.Cols = []string{col}
			}
			ct.ForeignKeys = append(ct.ForeignKeys, fk)
		case pg.ConstrType_CONSTR_DEFAULT:
			e, err := t.expr(k.RawExpr)
			if err != nil {
				return err
			}
			if ct.Defaults == nil {
				ct.Defaults = map[string]*Node{}
			}
			ct.Defaults[col] = e
		case pg.ConstrType_CONSTR_IDENTITY:
			ct.Identity = append(ct.Identity, col)
		case pg.ConstrType_CONSTR_NULL, pg.ConstrType_CONSTR_CHECK:
			// accepted, not enforced (Redshift ignores CHECK)
		default:
			return errUnsupported("constraint " + k.Contype.String())
		}
		return nil
	}
	for _, el := range c.TableElts {
		switch e := el.Node.(type) {
		case *pg.Node_ColumnDef:
			cd := e.ColumnDef
			typ, decl, err := declOf(cd.TypeName)
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", cd.Colname, err)
			}
			ct.Cols = append(ct.Cols, ColDef{Name: cd.Colname, Type: typ, Decl: decl})
			if cd.IsNotNull {
				ct.NotNull = append(ct.NotNull, cd.Colname)
			}
			for _, k := range cd.Constraints {
				if err := constraint(cd.Colname, k.GetConstraint()); err != nil {
					return nil, err
				}
			}
		case *pg.Node_Constraint:
			if err := constraint("", e.Constraint); err != nil {
				return nil, err
			}
		case *pg.Node_TableLikeClause:
			ct.Like = rangeVarName(e.TableLikeClause.Relation)
			ct.LikeDefaults = e.TableLikeClause.Options&(1<<3) != 0 || e.TableLikeClause.Options == 0x7fffffff
		default:
			return nil, errUnsupported("table element")
		}
	}
	for _, k := range c.Constraints {
		if err := constraint("", k.GetConstraint()); err != nil {
			return nil, err
		}
	}
	return ct, nil
}

// ---- names and types ----

func strList(ns []*pg.Node) []string {
	var out []string
	for _, n := range ns {
		if s := n.GetString_(); s != nil {
			out = append(out, s.Sval)
		} else if rt := n.GetResTarget(); rt != nil {
			out = append(out, rt.Name)
		}
	}
	return out
}

// qualName maps a possibly qualified name to the engine's: public.t and
// db.public.t (datashares) drop "public"; system schemas keep their name.
func qualName(parts []string) string {
	switch len(parts) {
	case 1:
		return parts[0]
	case 2:
		if parts[0] == "public" {
			return parts[1]
		}
		return parts[0] + "." + parts[1]
	}
	if parts[len(parts)-2] == "public" {
		return parts[0] + "." + parts[len(parts)-1]
	}
	return strings.Join(parts, ".")
}

func rangeVarName(r *pg.RangeVar) string {
	if r == nil {
		return ""
	}
	var parts []string
	for _, p := range []string{r.Catalogname, r.Schemaname, r.Relname} {
		if p != "" {
			parts = append(parts, p)
		}
	}
	return qualName(parts)
}

// typeName returns a type's engine-level name (as types.ParseType reads it).
func typeName(tn *pg.TypeName) string {
	names := strList(tn.Names)
	if len(names) == 0 {
		return ""
	}
	n := names[len(names)-1]
	switch n {
	case "int2", "int4", "int8", "smallint", "integer", "bigint", "int":
		return "bigint"
	case "float4", "float8", "real", "double", "float":
		return "double"
	case "numeric", "decimal":
		return "numeric"
	case "varchar", "bpchar", "text", "char", "character", "nvarchar", "nchar", "string", "name":
		return "varchar"
	case "bool", "boolean":
		return "boolean"
	case "timestamptz":
		return "timestamptz"
	}
	return n
}

func typeOf(tn *pg.TypeName) (types.Type, error) {
	if len(tn.ArrayBounds) > 0 {
		return types.Unknown, errUnsupported("ARRAY columns")
	}
	return types.ParseType(typeName(tn))
}

// castDecl is the declared type an explicit CAST conforms its value to:
// smallint, integer and real always, numeric / varchar / char when the
// cast gives a precision or length ("" otherwise).
func castDecl(tn *pg.TypeName) string {
	_, decl, err := declOf(tn)
	if err != nil || decl == "" {
		return ""
	}
	d := types.ParseDecl(decl)
	switch d.Kind {
	case "smallint", "integer", "real", "numeric", "varchar", "char":
		// Without modifiers Redshift casts to numeric(18,0), varchar(256)
		// and char(1): the value is rounded or truncated to that.
		return decl
	}
	return ""
}

// declOf resolves a column's type: the storage type and the declared type
// with its length / precision.
func declOf(tn *pg.TypeName) (types.Type, string, error) {
	if len(tn.ArrayBounds) > 0 {
		return types.Unknown, "", errUnsupported("ARRAY columns")
	}
	names := strList(tn.Names)
	if len(names) == 0 {
		return types.Unknown, "", fmt.Errorf("missing type name")
	}
	var mods []int
	for _, m := range tn.Typmods {
		if c := m.GetAConst(); c != nil {
			if iv, ok := c.Val.(*pg.A_Const_Ival); ok {
				mods = append(mods, int(iv.Ival.Ival))
				continue
			}
		}
		return types.Unknown, "", fmt.Errorf("invalid type modifier")
	}
	name := names[len(names)-1]
	if name == "timestamptz" || name == "timetz" {
		mods = nil // fractional-second precision
	}
	if (name == "timestamp" || name == "time") && len(mods) > 0 {
		mods = nil
	}
	t, decl, err := types.DeclType(name, mods)
	if err != nil {
		return types.Unknown, "", err
	}
	return t, decl, nil
}

// constText renders a constant (SET values, DefElem arguments).
func constText(n *pg.Node) string {
	switch x := n.Node.(type) {
	case *pg.Node_AConst:
		switch v := x.AConst.Val.(type) {
		case *pg.A_Const_Ival:
			return strconv.Itoa(int(v.Ival.Ival))
		case *pg.A_Const_Fval:
			return v.Fval.Fval
		case *pg.A_Const_Sval:
			return v.Sval.Sval
		case *pg.A_Const_Boolval:
			return strconv.FormatBool(v.Boolval.Boolval)
		}
		return ""
	case *pg.Node_String_:
		return x.String_.Sval
	case *pg.Node_Integer:
		return strconv.Itoa(int(x.Integer.Ival))
	case *pg.Node_Float:
		return x.Float.Fval
	case *pg.Node_Boolean:
		return strconv.FormatBool(x.Boolean.Boolval)
	case *pg.Node_TypeCast:
		return constText(x.TypeCast.Arg)
	case *pg.Node_ColumnRef:
		return strings.Join(strList(x.ColumnRef.Fields), ".")
	}
	return ""
}

// ---- queries ----

func (t *translator) pushWith(w *pg.WithClause) error {
	if w == nil {
		return nil
	}
	for _, c := range w.Ctes {
		cte := c.GetCommonTableExpr()
		if w.Recursive {
			if rc, ok, err := t.recursiveCTE(cte); ok || err != nil {
				if err != nil {
					return err
				}
				t.recursive = append(t.recursive, rc)
				continue
			}
		}
		scope := append([]pgCte(nil), t.ctes...)
		t.ctes = append(t.ctes, pgCte{name: cte.Ctename, cols: strList(cte.Aliascolnames), q: cte.Ctequery, scope: scope})
	}
	return nil
}

func (t *translator) cte(name string) (*Select, []string, bool, error) {
	for i := len(t.ctes) - 1; i >= 0; i-- {
		d := t.ctes[i]
		if d.name != name {
			continue
		}
		saved := t.ctes
		t.ctes = d.scope
		sel, err := t.subSelect(d.q)
		t.ctes = saved
		return sel, d.cols, true, err
	}
	return nil, nil, false, nil
}

// subSelect translates a nested query and gives it its SQL text.
func (t *translator) subSelect(n *pg.Node) (*Select, error) {
	s := n.GetSelectStmt()
	if s == nil {
		return nil, fmt.Errorf("expected a query")
	}
	sel, err := t.selectStmt(s)
	if err != nil {
		return nil, err
	}
	sel.Text = deparse(n)
	return sel, nil
}

func (t *translator) selectStmt(s *pg.SelectStmt) (*Select, error) {
	saved, savedWins := t.ctes, t.wins
	defer func() { t.ctes, t.wins = saved, savedWins }()
	if err := t.pushWith(s.WithClause); err != nil {
		return nil, err
	}
	if len(s.LockingClause) > 0 {
		return nil, errUnsupported("FOR UPDATE / FOR SHARE")
	}
	sel := &Select{Limit: -1}
	switch {
	case s.Op != pg.SetOperation_SETOP_NONE:
		l, err := t.subSelect(&pg.Node{Node: &pg.Node_SelectStmt{SelectStmt: s.Larg}})
		if err != nil {
			return nil, err
		}
		r, err := t.subSelect(&pg.Node{Node: &pg.Node_SelectStmt{SelectStmt: s.Rarg}})
		if err != nil {
			return nil, err
		}
		op := map[pg.SetOperation]string{pg.SetOperation_SETOP_UNION: "union", pg.SetOperation_SETOP_INTERSECT: "intersect", pg.SetOperation_SETOP_EXCEPT: "except"}[s.Op]
		if s.All && op != "union" {
			return nil, errUnsupported(strings.ToUpper(op) + " ALL")
		}
		sel.SetOp = &SetOp{Op: op, All: s.All, Left: l, Right: r}
	case len(s.ValuesLists) > 0:
		v, err := t.values(s.ValuesLists)
		if err != nil {
			return nil, err
		}
		*sel = *v
	default:
		if err := t.selectBody(s, sel); err != nil {
			return nil, err
		}
	}
	for _, o := range s.SortClause {
		oi, err := t.sortBy(o.GetSortBy())
		if err != nil {
			return nil, err
		}
		sel.OrderBy = append(sel.OrderBy, oi)
	}
	if s.LimitOption == pg.LimitOption_LIMIT_OPTION_WITH_TIES {
		return nil, errUnsupported("FETCH ... WITH TIES")
	}
	var err error
	if sel.Limit, err = limitValue(s.LimitCount, -1); err != nil {
		return nil, err
	}
	if sel.Offset, err = limitValue(s.LimitOffset, 0); err != nil {
		return nil, err
	}
	if sel.qualify != nil {
		sel = wrapQualify(sel)
	}
	return sel, nil
}

func limitValue(n *pg.Node, none int) (int, error) {
	if n == nil {
		return none, nil
	}
	c := n.GetAConst()
	if c == nil {
		return 0, fmt.Errorf("LIMIT / OFFSET must be a constant")
	}
	if c.Isnull { // LIMIT ALL
		return none, nil
	}
	v, err := strconv.ParseInt(constText(n), 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("LIMIT / OFFSET must be a non-negative integer")
	}
	return int(v), nil
}

// values turns VALUES (...), (...) into a UNION ALL of one-row queries
// with columns column1, column2, ...
func (t *translator) values(rows []*pg.Node) (*Select, error) {
	var out *Select
	for _, row := range rows {
		one := &Select{Limit: -1}
		for i, v := range row.GetList().Items {
			e, err := t.expr(v)
			if err != nil {
				return nil, err
			}
			one.Items = append(one.Items, SelectItem{Expr: e, Alias: fmt.Sprintf("column%d", i+1)})
		}
		one.Text = "VALUES (...)"
		if out == nil {
			out = one
			continue
		}
		out = &Select{Limit: -1, SetOp: &SetOp{Op: "union", All: true, Left: out, Right: one}, Text: "VALUES (...)"}
	}
	return out, nil
}

func (t *translator) selectBody(s *pg.SelectStmt, sel *Select) error {
	outerGrouping := t.grouping
	t.grouping = false
	defer func() { t.grouping = outerGrouping }()
	if len(s.DistinctClause) > 0 {
		if len(s.DistinctClause) == 1 && s.DistinctClause[0].Node == nil {
			sel.Distinct = true
		} else {
			return errUnsupported("DISTINCT ON")
		}
	}
	if len(s.WindowClause) > 0 {
		t.wins = map[string]*pg.WindowDef{}
		for k, v := range t.wins {
			t.wins[k] = v
		}
		for _, w := range s.WindowClause {
			wd := w.GetWindowDef()
			if wd.Name == "__rsf_qualify" && len(wd.PartitionClause) == 1 {
				q, err := t.expr(wd.PartitionClause[0])
				if err != nil {
					return err
				}
				sel.qualify = q
				continue
			}
			t.wins[wd.Name] = wd
		}
	}
	for _, tg := range s.TargetList {
		rt := tg.GetResTarget()
		if cr := rt.Val.GetColumnRef(); cr != nil && len(cr.Fields) > 0 && cr.Fields[len(cr.Fields)-1].GetAStar() != nil {
			item := SelectItem{Star: true}
			if len(cr.Fields) > 1 {
				item.StarTable = qualName(strList(cr.Fields[:len(cr.Fields)-1]))
			}
			sel.Items = append(sel.Items, item)
			continue
		}
		if fc := rt.Val.GetFuncCall(); fc != nil && len(sel.Items) > 0 && sel.Items[len(sel.Items)-1].Star {
			if names := strList(fc.Funcname); len(names) == 1 && names[0] == excludeMarker {
				last := &sel.Items[len(sel.Items)-1]
				for _, a := range fc.Args {
					cr := a.GetColumnRef()
					if cr == nil {
						return errUnsupported("EXCLUDE of an expression")
					}
					f := strList(cr.Fields)
					last.Exclude = append(last.Exclude, f[len(f)-1])
				}
				continue
			}
		}
		e, err := t.expr(rt.Val)
		if err != nil {
			return err
		}
		sel.Items = append(sel.Items, SelectItem{Expr: e, Alias: rt.Name})
	}
	for i, f := range s.FromClause {
		items, err := t.fromItem(f, i > 0)
		if err != nil {
			return err
		}
		sel.From = append(sel.From, items...)
	}
	if err := t.applyPivots(sel); err != nil {
		return err
	}
	if len(sel.From) == 0 {
		if err := selectListSRF(sel); err != nil {
			return err
		}
	}
	var err error
	if sel.Where, err = t.expr(s.WhereClause); err != nil {
		return err
	}
	if err := outerPlus(sel); err != nil {
		return err
	}
	var gsets [][][]*Node // per GROUP BY item, its alternative sets
	if len(s.GroupClause) == 1 {
		if cr := s.GroupClause[0].GetColumnRef(); cr != nil {
			if f := strList(cr.Fields); len(f) == 1 && f[0] == groupAllMarker {
				// GROUP BY ALL: every select item without an aggregate
				for _, it := range sel.Items {
					if it.Star {
						return errUnsupported("GROUP BY ALL with SELECT *")
					}
					if !it.Expr.HasAgg() && !it.Expr.HasWindow() && !isConstNode(it.Expr) {
						sel.GroupBy = append(sel.GroupBy, it.Expr)
					}
				}
				if sel.Having, err = t.expr(s.HavingClause); err != nil {
					return err
				}
				return nil
			}
		}
	}
	for _, g := range s.GroupClause {
		if gs := g.GetGroupingSet(); gs != nil {
			alts, err := t.groupingSet(gs)
			if err != nil {
				return err
			}
			gsets = append(gsets, alts)
			continue
		}
		e, err := t.expr(g)
		if err != nil {
			return err
		}
		sel.GroupBy = append(sel.GroupBy, e)
		gsets = append(gsets, [][]*Node{{e}})
	}
	if sel.Having, err = t.expr(s.HavingClause); err != nil {
		return err
	}
	if t.grouping || len(gsets) != len(sel.GroupBy) {
		expandGroupingSets(sel, gsets)
	}
	return nil
}

func (t *translator) sortBy(sb *pg.SortBy) (OrderItem, error) {
	e, err := t.expr(sb.Node)
	if err != nil {
		return OrderItem{}, err
	}
	oi := OrderItem{Expr: e}
	switch sb.SortbyDir {
	case pg.SortByDir_SORTBY_DESC:
		oi.Desc = true
	case pg.SortByDir_SORTBY_USING:
		return oi, errUnsupported("ORDER BY ... USING")
	}
	switch sb.SortbyNulls {
	case pg.SortByNulls_SORTBY_NULLS_FIRST:
		oi.Nulls = "first"
	case pg.SortByNulls_SORTBY_NULLS_LAST:
		oi.Nulls = "last"
	}
	return oi, nil
}

// fromItem flattens a FROM element into the engine's left-deep list.
func (t *translator) fromItem(n *pg.Node, comma bool) ([]FromItem, error) {
	switch x := n.Node.(type) {
	case *pg.Node_RangeVar:
		fi, err := t.rangeVar(x.RangeVar)
		return []FromItem{fi}, err
	case *pg.Node_RangeSubselect:
		rs := x.RangeSubselect
		if rs.Lateral {
			return nil, errUnsupported("LATERAL")
		}
		sub, err := t.subSelect(rs.Subquery)
		if err != nil {
			return nil, err
		}
		fi := FromItem{Sub: sub}
		if rs.Alias != nil {
			fi.Alias, fi.Cols = rs.Alias.Aliasname, strList(rs.Alias.Colnames)
		} else {
			return nil, fmt.Errorf("subquery in FROM must have an alias")
		}
		return []FromItem{fi}, nil
	case *pg.Node_JoinExpr:
		j := x.JoinExpr
		if j.Alias != nil {
			return nil, errUnsupported("an alias on a join")
		}
		left, err := t.fromItem(j.Larg, false)
		if err != nil {
			return nil, err
		}
		right, err := t.fromItem(j.Rarg, true)
		if err != nil {
			return nil, err
		}
		if len(right) != 1 {
			return nil, errUnsupported("a parenthesized join on the right of a join")
		}
		r := right[0]
		switch j.Jointype {
		case pg.JoinType_JOIN_INNER:
			r.Join = "inner"
			if j.Quals == nil && len(j.UsingClause) == 0 && !j.IsNatural {
				r.Join = "cross"
			}
		case pg.JoinType_JOIN_LEFT:
			r.Join = "left"
		case pg.JoinType_JOIN_RIGHT:
			r.Join = "right"
		case pg.JoinType_JOIN_FULL:
			r.Join = "full"
		default:
			return nil, errUnsupported("join type " + j.Jointype.String())
		}
		r.Natural = j.IsNatural
		r.Using = strList(j.UsingClause)
		if r.On, err = t.expr(j.Quals); err != nil {
			return nil, err
		}
		return append(left, r), nil
	case *pg.Node_RangeFunction:
		rf := x.RangeFunction
		if rf.Lateral || rf.Ordinality || len(rf.Functions) != 1 {
			return nil, errUnsupported("this function form in FROM")
		}
		fc := rf.Functions[0].GetList().Items[0].GetFuncCall()
		if fc == nil {
			return nil, errUnsupported("a function in FROM")
		}
		name := strings.ToLower(qualName(strList(fc.Funcname)))
		var args []*Node
		for _, a := range fc.Args {
			e, err := t.expr(a)
			if err != nil {
				return nil, err
			}
			args = append(args, e)
		}
		var alias string
		var cols []string
		if rf.Alias != nil {
			alias = rf.Alias.Aliasname
			cols = strList(rf.Alias.Colnames)
		}
		for _, cd := range rf.Coldeflist { // AS alias(col type, ...)
			cols = append(cols, cd.GetColumnDef().Colname)
		}
		sub, defCols, err := tableFunction(name, args)
		if err != nil {
			return nil, err
		}
		if alias == "" {
			alias = name
		}
		if len(cols) == 0 {
			cols = defCols
			if len(cols) == 1 && rf.Alias != nil {
				cols = []string{alias}
			}
		}
		fi := FromItem{Sub: sub, Alias: alias, Cols: cols}
		if comma {
			fi.Join = ""
		}
		return []FromItem{fi}, nil
	}
	return nil, errUnsupported(fmt.Sprintf("FROM element %T", n.Node))
}

func (t *translator) rangeVar(r *pg.RangeVar) (FromItem, error) {
	fi := FromItem{Table: rangeVarName(r)}
	if r.Schemaname == "" && r.Catalogname == "" {
		sub, cols, ok, err := t.cte(r.Relname)
		if err != nil {
			return fi, err
		}
		if ok {
			fi.Sub, fi.Cols, fi.Alias = sub, cols, r.Relname
		}
	}
	if r.Alias != nil {
		fi.Alias = r.Alias.Aliasname
		if cols := strList(r.Alias.Colnames); len(cols) > 0 {
			if fi.Sub == nil {
				fi.Sub = &Select{Items: []SelectItem{{Star: true}}, From: []FromItem{{Table: fi.Table}}, Limit: -1, Text: "SELECT * FROM " + fi.Table}
			}
			fi.Cols = cols
		}
	}
	return fi, nil
}

// ---- expressions ----

func lit(v types.Value) *Node { return &Node{Kind: NLit, Val: v} }

func fn(name string, args ...*Node) *Node { return &Node{Kind: NFunc, Name: name, Args: args} }

func not(n *Node) *Node { return &Node{Kind: NUnary, Op: "NOT", Args: []*Node{n}} }

func caseWhen(cond, then, els *Node) *Node {
	return &Node{Kind: NCase, Args: []*Node{cond, then, els}, HasElse: true}
}

func (t *translator) exprs(ns []*pg.Node) ([]*Node, error) {
	out := make([]*Node, 0, len(ns))
	for _, n := range ns {
		e, err := t.expr(n)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

func (t *translator) expr(n *pg.Node) (*Node, error) {
	if n == nil {
		return nil, nil
	}
	switch x := n.Node.(type) {
	case *pg.Node_ColumnRef:
		f := strList(x.ColumnRef.Fields)
		if len(f) != len(x.ColumnRef.Fields) {
			return nil, fmt.Errorf("syntax error: * is not allowed here")
		}
		switch len(f) {
		case 1:
			switch f[0] {
			case "sysdate", "current_user_id":
				return fn(f[0]), nil
			}
			return &Node{Kind: NCol, Name: f[0]}, nil
		default:
			return &Node{Kind: NCol, Table: f[0], Name: strings.Join(f[1:], ".")}, nil
		}
	case *pg.Node_AConst:
		return constNode(x.AConst)
	case *pg.Node_ParamRef:
		return &Node{Kind: NParam, Val: types.IntValue(int64(x.ParamRef.Number))}, nil
	case *pg.Node_TypeCast:
		a, err := t.expr(x.TypeCast.Arg)
		if err != nil {
			return nil, err
		}
		tn := typeName(x.TypeCast.TypeName)
		if len(x.TypeCast.TypeName.ArrayBounds) > 0 {
			return nil, errUnsupported("array types")
		}
		if tn == "interval" {
			return &Node{Kind: NCast, TypeName: "interval", Args: []*Node{a}}, nil
		}
		switch tn {
		case "regclass", "regtype", "regproc", "regprocedure", "regnamespace", "regrole", "regoper":
			// object identifier types: name <-> OID conversions
			return &Node{Kind: NFunc, Name: "rsf_" + tn, Args: []*Node{a}}, nil
		}
		cast := &Node{Kind: NCast, TypeName: tn, Args: []*Node{a}}
		if t, decl, err := declOf(x.TypeCast.TypeName); err == nil && t.IsDecimal() {
			cast.TypeName = decl // numeric(p,s): the cast rounds and checks
			return cast, nil
		}
		if decl := castDecl(x.TypeCast.TypeName); decl != "" {
			return &Node{Kind: NFunc, Name: "rsf_conform", Args: []*Node{cast, lit(types.StringValue(decl))}}, nil
		}
		return cast, nil
	case *pg.Node_CollateClause:
		return t.expr(x.CollateClause.Arg)
	case *pg.Node_BoolExpr:
		args, err := t.exprs(x.BoolExpr.Args)
		if err != nil {
			return nil, err
		}
		switch x.BoolExpr.Boolop {
		case pg.BoolExprType_NOT_EXPR:
			return not(args[0]), nil
		case pg.BoolExprType_AND_EXPR:
			return foldBin("AND", args), nil
		default:
			return foldBin("OR", args), nil
		}
	case *pg.Node_NullTest:
		a, err := t.expr(x.NullTest.Arg)
		if err != nil {
			return nil, err
		}
		op := "IS NULL"
		if x.NullTest.Nulltesttype == pg.NullTestType_IS_NOT_NULL {
			op = "IS NOT NULL"
		}
		return &Node{Kind: NUnary, Op: op, Args: []*Node{a}}, nil
	case *pg.Node_BooleanTest:
		a, err := t.expr(x.BooleanTest.Arg)
		if err != nil {
			return nil, err
		}
		tr, fa := lit(types.BoolValue(true)), lit(types.BoolValue(false))
		switch x.BooleanTest.Booltesttype {
		case pg.BoolTestType_IS_TRUE:
			return caseWhen(a, tr, fa), nil
		case pg.BoolTestType_IS_NOT_TRUE:
			return caseWhen(a, fa, tr), nil
		case pg.BoolTestType_IS_FALSE:
			return caseWhen(not(a), tr, fa), nil
		case pg.BoolTestType_IS_NOT_FALSE:
			return caseWhen(not(a), fa, tr), nil
		case pg.BoolTestType_IS_UNKNOWN:
			return &Node{Kind: NUnary, Op: "IS NULL", Args: []*Node{a}}, nil
		default:
			return &Node{Kind: NUnary, Op: "IS NOT NULL", Args: []*Node{a}}, nil
		}
	case *pg.Node_AExpr:
		return t.aexpr(x.AExpr)
	case *pg.Node_FuncCall:
		return t.funcCall(x.FuncCall)
	case *pg.Node_CaseExpr:
		c := x.CaseExpr
		nd := &Node{Kind: NCase}
		if c.Arg != nil {
			a, err := t.expr(c.Arg)
			if err != nil {
				return nil, err
			}
			nd.HasOperand = true
			nd.Args = append(nd.Args, a)
		}
		for _, w := range c.Args {
			cw := w.GetCaseWhen()
			cond, err := t.expr(cw.Expr)
			if err != nil {
				return nil, err
			}
			res, err := t.expr(cw.Result)
			if err != nil {
				return nil, err
			}
			nd.Args = append(nd.Args, cond, res)
		}
		if c.Defresult != nil {
			d, err := t.expr(c.Defresult)
			if err != nil {
				return nil, err
			}
			nd.Args = append(nd.Args, d)
			nd.HasElse = true
		}
		return nd, nil
	case *pg.Node_CoalesceExpr:
		args, err := t.exprs(x.CoalesceExpr.Args)
		if err != nil {
			return nil, err
		}
		return fn("coalesce", args...), nil
	case *pg.Node_MinMaxExpr:
		args, err := t.exprs(x.MinMaxExpr.Args)
		if err != nil {
			return nil, err
		}
		if x.MinMaxExpr.Op == pg.MinMaxOp_IS_GREATEST {
			return fn("greatest", args...), nil
		}
		return fn("least", args...), nil
	case *pg.Node_SqlvalueFunction:
		switch x.SqlvalueFunction.Op {
		case pg.SQLValueFunctionOp_SVFOP_CURRENT_DATE:
			return fn("current_date"), nil
		case pg.SQLValueFunctionOp_SVFOP_CURRENT_TIMESTAMP, pg.SQLValueFunctionOp_SVFOP_CURRENT_TIMESTAMP_N,
			pg.SQLValueFunctionOp_SVFOP_LOCALTIMESTAMP, pg.SQLValueFunctionOp_SVFOP_LOCALTIMESTAMP_N:
			return fn("getdate"), nil
		case pg.SQLValueFunctionOp_SVFOP_CURRENT_USER, pg.SQLValueFunctionOp_SVFOP_USER, pg.SQLValueFunctionOp_SVFOP_CURRENT_ROLE:
			return fn("current_user"), nil
		case pg.SQLValueFunctionOp_SVFOP_SESSION_USER:
			return fn("session_user"), nil
		case pg.SQLValueFunctionOp_SVFOP_CURRENT_CATALOG:
			return fn("current_database"), nil
		case pg.SQLValueFunctionOp_SVFOP_CURRENT_SCHEMA:
			return fn("current_schema"), nil
		case pg.SQLValueFunctionOp_SVFOP_CURRENT_TIME, pg.SQLValueFunctionOp_SVFOP_CURRENT_TIME_N,
			pg.SQLValueFunctionOp_SVFOP_LOCALTIME, pg.SQLValueFunctionOp_SVFOP_LOCALTIME_N:
			return fn("current_time"), nil
		}
		return nil, errUnsupported(x.SqlvalueFunction.Op.String())
	case *pg.Node_JsonSerializeExpr:
		if x.JsonSerializeExpr.Expr == nil {
			return nil, errUnsupported("JSON_SERIALIZE")
		}
		a, err := t.expr(x.JsonSerializeExpr.Expr.RawExpr)
		if err != nil {
			return nil, err
		}
		return fn("json_serialize", a), nil
	case *pg.Node_SetToDefault:
		return &Node{Kind: NFunc, Name: DefaultMarker}, nil
	case *pg.Node_SubLink:
		return t.subLink(x.SubLink)
	case *pg.Node_AIndirection:
		base, err := t.expr(x.AIndirection.Arg)
		if err != nil {
			return nil, err
		}
		nav := fn("rsf_nav", base)
		for _, step := range x.AIndirection.Indirection {
			switch s := step.Node.(type) {
			case *pg.Node_String_:
				nav.Args = append(nav.Args, lit(types.StringValue(s.String_.Sval)))
			case *pg.Node_AIndices:
				if s.AIndices.IsSlice || s.AIndices.Uidx == nil {
					return nil, errUnsupported("array slices")
				}
				i, err := t.expr(s.AIndices.Uidx)
				if err != nil {
					return nil, err
				}
				nav.Args = append(nav.Args, i)
			default:
				return nil, errUnsupported("this field access")
			}
		}
		return nav, nil
	case *pg.Node_GroupingFunc:
		g := &Node{Kind: NFunc, Name: "__grouping"}
		for _, a := range x.GroupingFunc.Args {
			e, err := t.expr(a)
			if err != nil {
				return nil, err
			}
			g.Args = append(g.Args, e)
		}
		t.grouping = true
		return g, nil
	case *pg.Node_RowExpr:
		return nil, errUnsupported("row constructors")
	case *pg.Node_AArrayExpr:
		return nil, errUnsupported("ARRAY constructors")
	}
	return nil, errUnsupported(fmt.Sprintf("expression %s", strings.TrimPrefix(fmt.Sprintf("%T", n.Node), "*pg_query.Node_")))
}

func foldBin(op string, args []*Node) *Node {
	l := args[0]
	for _, r := range args[1:] {
		l = bin(op, l, r)
	}
	return l
}

func constNode(c *pg.A_Const) (*Node, error) {
	if c.Isnull {
		return lit(types.NullValue(types.Unknown)), nil
	}
	switch v := c.Val.(type) {
	case *pg.A_Const_Ival:
		return lit(types.IntValue(int64(v.Ival.Ival))), nil
	case *pg.A_Const_Fval:
		s := v.Fval.Fval
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			return lit(types.IntValue(i)), nil
		}
		if strings.HasPrefix(s, "-") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return lit(types.IntValue(i)), nil
			}
		}
		num, err := types.NumberLiteral(s)
		if err != nil {
			return nil, err
		}
		return lit(num), nil
	case *pg.A_Const_Sval:
		return lit(types.StringValue(v.Sval.Sval)), nil
	case *pg.A_Const_Boolval:
		return lit(types.BoolValue(v.Boolval.Boolval)), nil
	case *pg.A_Const_Bsval:
		return nil, errUnsupported("bit strings")
	}
	return nil, fmt.Errorf("bad constant")
}

var binOps = map[string]string{"=": "=", "<>": "<>", "!=": "<>", "<": "<", "<=": "<=", ">": ">", ">=": ">=",
	"+": "+", "-": "-", "*": "*", "/": "/", "%": "%"}

func (t *translator) aexpr(a *pg.A_Expr) (*Node, error) {
	op := ""
	if names := strList(a.Name); len(names) > 0 {
		op = names[len(names)-1]
	}
	l, err := t.expr(a.Lexpr)
	if err != nil {
		return nil, err
	}
	// list right sides: IN, BETWEEN
	var list []*Node
	if rl := a.Rexpr.GetList(); rl != nil {
		if list, err = t.exprs(rl.Items); err != nil {
			return nil, err
		}
	}
	var r *Node
	if list == nil {
		if r, err = t.expr(a.Rexpr); err != nil {
			return nil, err
		}
	}
	switch a.Kind {
	case pg.A_Expr_Kind_AEXPR_OP:
		if l == nil { // prefix operator
			switch op {
			case "-":
				if r.Kind == NLit && !r.Val.Null {
					switch r.Val.Type {
					case types.Int64:
						r.Val.I = -r.Val.I
						return r, nil
					case types.Float64:
						r.Val.F = -r.Val.F
						return r, nil
					}
				}
				return &Node{Kind: NUnary, Op: "-", Args: []*Node{r}}, nil
			case "+":
				return r, nil
			case "~":
				return fn("rsf_bitnot", r), nil
			case "|/":
				return fn("sqrt", r), nil
			case "||/":
				return fn("cbrt", r), nil
			case "@":
				return fn("abs", r), nil
			}
			return nil, errUnsupported("prefix operator " + op)
		}
		switch op {
		case "||":
			return fn("concat", l, r), nil
		case "~":
			return fn("regexp_like", l, r), nil
		case "!~":
			return not(fn("regexp_like", l, r)), nil
		case "~*", "!~*":
			if r.Kind == NLit && r.Val.Type == types.String && !r.Val.Null {
				r = lit(types.StringValue("(?i)" + r.Val.S))
			} else {
				r = fn("concat", lit(types.StringValue("(?i)")), r)
			}
			if op == "!~*" {
				return not(fn("regexp_like", l, r)), nil
			}
			return fn("regexp_like", l, r), nil
		case "^":
			return fn("power", l, r), nil
		case "&":
			return fn("rsf_bitand", l, r), nil
		case "|":
			return fn("rsf_bitor", l, r), nil
		case "#":
			return fn("rsf_bitxor", l, r), nil
		case "<<":
			return fn("rsf_shl", l, r), nil
		case ">>":
			return fn("rsf_shr", l, r), nil
		}
		if b, ok := binOps[op]; ok {
			return bin(b, l, r), nil
		}
		return nil, errUnsupported("operator " + op)
	case pg.A_Expr_Kind_AEXPR_LIKE, pg.A_Expr_Kind_AEXPR_ILIKE:
		if r.Kind == NFunc && r.Name == "like_escape" && len(r.Args) == 2 {
			p, e := r.Args[0], r.Args[1]
			if p.Kind != NLit || e.Kind != NLit || p.Val.Null || e.Val.Null {
				return nil, fmt.Errorf("LIKE ... ESCAPE needs constant pattern and escape strings")
			}
			r = lit(types.StringValue(expr.LikeEscape(p.Val.S, e.Val.S)))
		}
		if a.Kind == pg.A_Expr_Kind_AEXPR_ILIKE {
			l = fn("lower", l)
			if r.Kind == NLit && r.Val.Type == types.String && !r.Val.Null {
				r = lit(types.StringValue(strings.ToLower(r.Val.S)))
			} else {
				r = fn("lower", r)
			}
		}
		return &Node{Kind: NLike, Neg: strings.HasPrefix(op, "!"), Args: []*Node{l, r}}, nil
	case pg.A_Expr_Kind_AEXPR_IN:
		return &Node{Kind: NIn, Neg: op == "<>", Args: append([]*Node{l}, list...)}, nil
	case pg.A_Expr_Kind_AEXPR_BETWEEN, pg.A_Expr_Kind_AEXPR_NOT_BETWEEN,
		pg.A_Expr_Kind_AEXPR_BETWEEN_SYM, pg.A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM:
		lo, hi := list[0], list[1]
		b := bin("AND", bin(">=", l, lo), bin("<=", l, hi))
		if a.Kind == pg.A_Expr_Kind_AEXPR_BETWEEN_SYM || a.Kind == pg.A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM {
			b = bin("OR", b, bin("AND", bin(">=", l, hi), bin("<=", l, lo)))
		}
		if a.Kind == pg.A_Expr_Kind_AEXPR_NOT_BETWEEN || a.Kind == pg.A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM {
			b = not(b)
		}
		return b, nil
	case pg.A_Expr_Kind_AEXPR_NULLIF:
		return caseWhen(bin("=", l, r), lit(types.NullValue(types.Unknown)), l), nil
	case pg.A_Expr_Kind_AEXPR_DISTINCT, pg.A_Expr_Kind_AEXPR_NOT_DISTINCT:
		ln := &Node{Kind: NUnary, Op: "IS NULL", Args: []*Node{l}}
		rn := &Node{Kind: NUnary, Op: "IS NULL", Args: []*Node{r}}
		// distinct: CASE WHEN l IS NULL THEN r IS NOT NULL WHEN r IS NULL THEN true ELSE l <> r END
		d := &Node{Kind: NCase, HasElse: true, Args: []*Node{
			ln, &Node{Kind: NUnary, Op: "IS NOT NULL", Args: []*Node{r}},
			rn, lit(types.BoolValue(true)),
			bin("<>", l, r)}}
		if a.Kind == pg.A_Expr_Kind_AEXPR_NOT_DISTINCT {
			return not(d), nil
		}
		return d, nil
	case pg.A_Expr_Kind_AEXPR_SIMILAR:
		pat, esc := r, lit(types.StringValue(`\`))
		if r.Kind == NFunc && r.Name == "similar_to_escape" && len(r.Args) >= 1 {
			pat = r.Args[0]
			if len(r.Args) == 2 {
				esc = r.Args[1]
			}
		}
		var m *Node
		if pat.Kind == NLit && esc.Kind == NLit && !pat.Val.Null && !esc.Val.Null {
			m = fn("regexp_like", l, lit(types.StringValue(expr.SimilarToRegexp(pat.Val.S, esc.Val.S))))
		} else {
			m = fn("rsf_similar", l, pat, esc)
		}
		if op == "!~" {
			return not(m), nil
		}
		return m, nil
	}
	return nil, errUnsupported("operator " + a.Kind.String())
}

// funcNames maps PostgreSQL's internal names for SQL-syntax functions.
var funcNames = map[string]string{
	"substring": "substr", "btrim": "trim", "char_length": "length", "character_length": "length",
}

func (t *translator) funcCall(f *pg.FuncCall) (*Node, error) {
	names := strList(f.Funcname)
	name := strings.ToLower(names[len(names)-1])
	if m, ok := funcNames[name]; ok {
		name = m
	}
	nd := &Node{Kind: NFunc, Name: name, Star: f.AggStar, Distinct: f.AggDistinct}
	if name == listaggDistinctMarker {
		nd.Name, nd.Distinct = "listagg", true
	}
	if name == approxCountMarker {
		nd.Name = "count"
		if !f.AggDistinct {
			return nil, fmt.Errorf("APPROXIMATE COUNT needs DISTINCT")
		}
	}
	args := f.Args
	// DATEADD(day, ...), DATEDIFF(week, ...), DATE_TRUNC: the first
	// argument is a date part written as a bare word.
	switch name {
	case "dateadd", "datediff", "date_add", "date_diff", "datepart", "date_part":
		if len(args) > 0 {
			if cr := args[0].GetColumnRef(); cr != nil && len(cr.Fields) == 1 {
				nd.Args = append(nd.Args, lit(types.StringValue(strings.ToLower(constText(args[0])))))
				args = args[1:]
			}
		}
	}
	rest, err := t.exprs(args)
	if err != nil {
		return nil, err
	}
	nd.Args = append(nd.Args, rest...)
	if name == "position" && len(nd.Args) == 2 && f.Funcformat == pg.CoercionForm_COERCE_SQL_SYNTAX {
		nd.Args[0], nd.Args[1] = nd.Args[1], nd.Args[0] // POSITION(a IN b) = position(b, a) internally
		nd.Name = "strpos"
	}
	if f.AggFilter != nil {
		cond, err := t.expr(f.AggFilter)
		if err != nil {
			return nil, err
		}
		switch {
		case nd.Star:
			nd.Star = false
			nd.Args = []*Node{caseWhen(cond, lit(types.IntValue(1)), lit(types.NullValue(types.Unknown)))}
		case len(nd.Args) == 1:
			nd.Args[0] = caseWhen(cond, nd.Args[0], lit(types.NullValue(types.Unknown)))
		default:
			return nil, errUnsupported("FILTER on this aggregate")
		}
	}
	if len(f.AggOrder) > 0 {
		for _, o := range f.AggOrder {
			oi, err := t.sortBy(o.GetSortBy())
			if err != nil {
				return nil, err
			}
			nd.Order = append(nd.Order, oi)
		}
		nd.WithinGroup = f.AggWithinGroup
	}
	if f.Over != nil {
		w, err := t.window(f.Over)
		if err != nil {
			return nil, err
		}
		nd.Over = w
	}
	return rewriteFunc(nd)
}

// rewriteFunc expresses Redshift functions in terms of the engine's
// built-ins: NVL2 and DECODE become CASE, the variance family and
// BOOL_AND / BOOL_OR become SUM / COUNT / MIN / MAX arithmetic.
func rewriteFunc(nd *Node) (*Node, error) {
	for {
		if n, ok := strings.CutPrefix(nd.Name, ignoreNullsPrefix); ok {
			nd.Name, nd.IgnoreNulls = n, true
		} else if n, ok := strings.CutPrefix(nd.Name, fromLastPrefix); ok {
			nd.Name, nd.FromLast = n, true
		} else {
			break
		}
	}
	agg := func(name string, distinct bool, arg *Node) *Node {
		return &Node{Kind: NFunc, Name: name, Distinct: distinct, Args: []*Node{arg}, Over: nd.Over}
	}
	isNull := func(n *Node) *Node { return &Node{Kind: NUnary, Op: "IS NULL", Args: []*Node{n}} }
	switch nd.Name {
	case "any_value":
		if len(nd.Args) != 1 {
			return nil, fmt.Errorf("ANY_VALUE expects one argument")
		}
		return agg("max", false, nd.Args[0]), nil
	case "ratio_to_report":
		if len(nd.Args) != 1 || nd.Over == nil {
			return nil, fmt.Errorf("RATIO_TO_REPORT expects one argument and an OVER clause")
		}
		if len(nd.Over.OrderBy) > 0 || nd.Over.Frame != nil {
			return nil, fmt.Errorf("RATIO_TO_REPORT takes only PARTITION BY")
		}
		x := &Node{Kind: NCast, TypeName: "double", Args: []*Node{nd.Args[0]}}
		return bin("/", x, agg("sum", false, x)), nil
	case "nvl2":
		if len(nd.Args) != 3 {
			return nil, fmt.Errorf("NVL2 expects 3 arguments")
		}
		return caseWhen(&Node{Kind: NUnary, Op: "IS NOT NULL", Args: []*Node{nd.Args[0]}}, nd.Args[1], nd.Args[2]), nil
	case "decode":
		if len(nd.Args) < 3 {
			return nil, fmt.Errorf("DECODE expects at least 3 arguments")
		}
		e := nd.Args[0]
		c := &Node{Kind: NCase}
		rest := nd.Args[1:]
		for len(rest) >= 2 {
			match := bin("OR", bin("=", e, rest[0]), bin("AND", isNull(e), isNull(rest[0])))
			c.Args = append(c.Args, match, rest[1])
			rest = rest[2:]
		}
		if len(rest) == 1 {
			c.Args, c.HasElse = append(c.Args, rest[0]), true
		}
		return c, nil
	case "stddev", "stddev_samp", "stddev_pop", "variance", "var_samp", "var_pop":
		if len(nd.Args) != 1 || nd.Star {
			return nil, fmt.Errorf("%s expects one argument", strings.ToUpper(nd.Name))
		}
		if nd.Distinct {
			return nil, errUnsupported(strings.ToUpper(nd.Name) + "(DISTINCT ...)")
		}
		x := &Node{Kind: NCast, TypeName: "double", Args: []*Node{nd.Args[0]}}
		n, s, q := agg("count", false, x), agg("sum", false, x), agg("sum", false, bin("*", x, x))
		pop := strings.HasSuffix(nd.Name, "_pop")
		den, minN := bin("-", n, lit(types.IntValue(1))), int64(1)
		if pop {
			den, minN = n, 0
		}
		nz := func(x *Node) *Node { // NULLIF(x, 0): no division by zero
			return caseWhen(bin("=", x, lit(types.IntValue(0))), lit(types.NullValue(types.Unknown)), x)
		}
		v := bin("/", bin("-", q, bin("/", bin("*", s, s), nz(n))), nz(den))
		v = fn("greatest", v, lit(types.FloatValue(0)))
		if strings.HasPrefix(nd.Name, "stddev") {
			v = fn("sqrt", v)
		}
		return caseWhen(bin(">", n, lit(types.IntValue(minN))), v, lit(types.NullValue(types.Unknown))), nil
	case "bool_and", "bool_or":
		if len(nd.Args) != 1 {
			return nil, fmt.Errorf("%s expects one argument", strings.ToUpper(nd.Name))
		}
		a := nd.Args[0]
		as01 := &Node{Kind: NCase, Args: []*Node{a, lit(types.IntValue(1)), not(a), lit(types.IntValue(0))}}
		m := "min"
		if nd.Name == "bool_or" {
			m = "max"
		}
		return bin("=", agg(m, false, as01), lit(types.IntValue(1))), nil
	}
	return nd, nil
}

// PostgreSQL frame option bits.
const (
	frameNondefault         = 0x1
	frameRows               = 0x4
	frameGroups             = 0x8
	frameStartUnboundedPrec = 0x20
	frameEndUnboundedFoll   = 0x100
	frameStartCurrentRow    = 0x200
	frameEndCurrentRow      = 0x400
	frameStartOffsetPrec    = 0x800
	frameEndOffsetPrec      = 0x1000
	frameStartOffsetFoll    = 0x2000
	frameEndOffsetFoll      = 0x4000
	frameEndUnboundedPrec   = 0x40
	frameStartUnboundedFoll = 0x80
	frameExclusionMask      = 0x8000 | 0x10000 | 0x20000
	frameStartMask          = frameStartUnboundedPrec | frameStartUnboundedFoll | frameStartCurrentRow | frameStartOffsetPrec | frameStartOffsetFoll
	frameEndMask            = frameEndUnboundedPrec | frameEndUnboundedFoll | frameEndCurrentRow | frameEndOffsetPrec | frameEndOffsetFoll
	_                       = frameStartMask + frameEndMask
)

func (t *translator) window(wd *pg.WindowDef) (*Window, error) {
	// named windows: OVER w, OVER (w ORDER BY ...)
	ref := wd.Name
	if ref == "" {
		ref = wd.Refname
	}
	if ref != "" {
		base, ok := t.wins[ref]
		if !ok {
			return nil, fmt.Errorf("window %q does not exist", ref)
		}
		merged := &pg.WindowDef{PartitionClause: wd.PartitionClause, OrderClause: wd.OrderClause,
			FrameOptions: wd.FrameOptions, StartOffset: wd.StartOffset, EndOffset: wd.EndOffset}
		if len(merged.PartitionClause) == 0 {
			merged.PartitionClause = base.PartitionClause
		}
		if len(merged.OrderClause) == 0 {
			merged.OrderClause = base.OrderClause
		}
		if merged.FrameOptions&frameNondefault == 0 {
			merged.FrameOptions, merged.StartOffset, merged.EndOffset = base.FrameOptions, base.StartOffset, base.EndOffset
		}
		wd = merged
	}
	w := &Window{}
	var err error
	if w.PartitionBy, err = t.exprs(wd.PartitionClause); err != nil {
		return nil, err
	}
	for _, o := range wd.OrderClause {
		oi, err := t.sortBy(o.GetSortBy())
		if err != nil {
			return nil, err
		}
		w.OrderBy = append(w.OrderBy, oi)
	}
	fo := wd.FrameOptions
	if fo&frameNondefault == 0 {
		return w, nil
	}
	if fo&frameGroups != 0 {
		return nil, errUnsupported("GROUPS frames")
	}
	if fo&frameExclusionMask != 0 {
		return nil, errUnsupported("frame EXCLUDE")
	}
	f := &Frame{Rows: fo&frameRows != 0}
	offset := func(n *pg.Node) (int64, error) {
		e, err := t.expr(n)
		if err != nil {
			return 0, err
		}
		if e.Kind != NLit || e.Val.Type != types.Int64 || e.Val.I < 0 {
			return 0, fmt.Errorf("frame offsets must be non-negative integer constants")
		}
		return e.Val.I, nil
	}
	switch {
	case fo&frameStartUnboundedPrec != 0:
		f.Start = Bound{Kind: UnboundedPreceding}
	case fo&frameStartCurrentRow != 0:
		f.Start = Bound{Kind: CurrentRow}
	case fo&frameStartOffsetPrec != 0:
		n, err := offset(wd.StartOffset)
		if err != nil {
			return nil, err
		}
		f.Start = Bound{Kind: Preceding, N: n}
	case fo&frameStartOffsetFoll != 0:
		n, err := offset(wd.StartOffset)
		if err != nil {
			return nil, err
		}
		f.Start = Bound{Kind: Following, N: n}
	default:
		f.Start = Bound{Kind: UnboundedFollowing}
	}
	switch {
	case fo&frameEndUnboundedFoll != 0:
		f.End = Bound{Kind: UnboundedFollowing}
	case fo&frameEndCurrentRow != 0:
		f.End = Bound{Kind: CurrentRow}
	case fo&frameEndOffsetPrec != 0:
		n, err := offset(wd.EndOffset)
		if err != nil {
			return nil, err
		}
		f.End = Bound{Kind: Preceding, N: n}
	case fo&frameEndOffsetFoll != 0:
		n, err := offset(wd.EndOffset)
		if err != nil {
			return nil, err
		}
		f.End = Bound{Kind: Following, N: n}
	default:
		f.End = Bound{Kind: UnboundedPreceding}
	}
	w.Frame = f
	return w, nil
}

func (t *translator) subLink(s *pg.SubLink) (*Node, error) {
	sub, err := t.subSelect(s.Subselect)
	if err != nil {
		return nil, err
	}
	op := ""
	if names := strList(s.OperName); len(names) > 0 {
		op = names[len(names)-1]
	}
	switch s.SubLinkType {
	case pg.SubLinkType_EXISTS_SUBLINK:
		return &Node{Kind: NExists, Sub: sub}, nil
	case pg.SubLinkType_EXPR_SUBLINK:
		return &Node{Kind: NSubquery, Sub: sub}, nil
	case pg.SubLinkType_ANY_SUBLINK, pg.SubLinkType_ALL_SUBLINK:
		all := s.SubLinkType == pg.SubLinkType_ALL_SUBLINK
		if op == "" {
			op = "="
		}
		if op == "!=" {
			op = "<>"
		}
		var ls []*Node
		if row := s.Testexpr.GetRowExpr(); row != nil {
			for _, a := range row.Args {
				e, err := t.expr(a)
				if err != nil {
					return nil, err
				}
				ls = append(ls, e)
			}
		} else {
			l, err := t.expr(s.Testexpr)
			if err != nil {
				return nil, err
			}
			ls = []*Node{l}
		}
		if len(ls) == 1 {
			switch {
			case !all && op == "=":
				return &Node{Kind: NIn, Args: ls, Sub: sub}, nil
			case all && op == "<>":
				return &Node{Kind: NIn, Neg: true, Args: ls, Sub: sub}, nil
			}
		}
		return quantified(ls, op, all, sub)
	}
	return nil, errUnsupported("this subquery form")
}

// DefaultMarker stands for DEFAULT in INSERT VALUES and UPDATE SET.
const DefaultMarker = "__rsf_default"

func isConstNode(n *Node) bool {
	c := true
	n.Walk(func(x *Node) {
		if x.Kind == NCol || x.Kind == NSubquery || x.Kind == NExists || x.Kind == NFunc && x.Name == "random" {
			c = false
		}
	})
	return c
}

// quantified rewrites x op ANY|ALL (subquery) for any comparison and for
// row values ((a, b) IN (SELECT ...)) with SQL's three-valued result:
//
//	ANY: CASE WHEN EXISTS (row where the comparison is true) THEN true
//	          WHEN EXISTS (row where it is NULL) THEN NULL ELSE false END
//	ALL: CASE WHEN EXISTS (row where it is false) THEN false
//	          WHEN EXISTS (row where it is NULL) THEN NULL ELSE true END
//
// A row comparison is the AND (=) or OR (<>) of its column comparisons.
func quantified(ls []*Node, op string, all bool, sub *Select) (*Node, error) {
	if len(ls) > 1 && op != "=" && op != "<>" {
		return nil, errUnsupported("row comparison " + op + " ANY/ALL")
	}
	if len(sub.Items) != len(ls) {
		for _, it := range sub.Items {
			if it.Star {
				goto ok
			}
		}
		return nil, fmt.Errorf("subquery has too few or too many columns")
	}
ok:
	alias := "__rsf_q"
	cols := make([]string, len(ls))
	for i := range cols {
		cols[i] = fmt.Sprintf("__rsf_q%d", i+1)
	}
	cmp := func() *Node {
		var out *Node
		for i, l := range ls {
			c := &Node{Kind: NBin, Op: op, Args: []*Node{l, {Kind: NCol, Table: alias, Name: cols[i]}}}
			switch {
			case out == nil:
				out = c
			case op == "=":
				out = &Node{Kind: NBin, Op: "AND", Args: []*Node{out, c}}
			default:
				out = &Node{Kind: NBin, Op: "OR", Args: []*Node{out, c}}
			}
		}
		return out
	}
	exists := func(where *Node) *Node {
		return &Node{Kind: NExists, Sub: &Select{Limit: -1,
			Items: []SelectItem{{Expr: &Node{Kind: NLit, Val: types.IntValue(1)}}},
			From:  []FromItem{{Sub: sub, Alias: alias, Cols: cols}},
			Where: where}}
	}
	lit := func(b bool) *Node { return &Node{Kind: NLit, Val: types.BoolValue(b)} }
	decide := cmp()
	if all {
		decide = &Node{Kind: NUnary, Op: "NOT", Args: []*Node{cmp()}}
	}
	isNull := &Node{Kind: NUnary, Op: "IS NULL", Args: []*Node{cmp()}}
	return &Node{Kind: NCase, HasElse: true, Args: []*Node{
		exists(decide), lit(!all),
		exists(isNull), {Kind: NLit, Val: types.NullValue(types.Bool)},
		lit(all),
	}}, nil
}
