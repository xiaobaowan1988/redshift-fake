package sql

import (
	"fmt"
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"
)

// ---- statements for schemas, ALTER TABLE and other DDL ----

// CreateSchema is CREATE SCHEMA [IF NOT EXISTS] name.
type CreateSchema struct {
	Name        string
	IfNotExists bool
	// External is the source of CREATE EXTERNAL SCHEMA (e.g. "data
	// catalog"), ExternalDB its DATABASE.
	External, ExternalDB string
}

// AlterTable is ALTER TABLE name op[, op...].
type AlterTable struct {
	Name     string
	IfExists bool
	Ops      []AlterOp
}

// Alter operation kinds.
const (
	AlterAddColumn     = "add column"
	AlterDropColumn    = "drop column"
	AlterRenameTable   = "rename table"
	AlterRenameColumn  = "rename column"
	AlterColumnType    = "alter column type"
	AlterColumnDefault = "alter column default"
	AlterNotNull       = "alter column not null"
	AlterDist          = "alter diststyle"
	AlterSortKey       = "alter sortkey"
	AlterAppend        = "append from"
	AlterConstraint    = "add constraint"
	AlterDropConstr    = "drop constraint"
	AlterNoop          = "noop" // OWNER TO, ENCODE, ROW LEVEL SECURITY, ...
)

// AlterOp is one ALTER TABLE action.
type AlterOp struct {
	Kind      string
	Col       ColDef
	NotNull   bool
	Default   *Node // ADD COLUMN ... DEFAULT, ALTER COLUMN SET DEFAULT (nil: drop)
	Name      string
	NewName   string
	IfExists  bool
	DistStyle string
	DistKey   string
	SortKey   []string // nil with SortKey kind: SORTKEY NONE/AUTO
	From      string   // APPEND FROM source
	// Constraint is an ADD CONSTRAINT clause (only its key lists are set).
	Constraint *CreateTable
}

// Truncate is TRUNCATE [TABLE] t[, ...].
type Truncate struct{ Tables []string }

// Comment is COMMENT ON TABLE|COLUMN|VIEW ... IS 'text' (or NULL).
type Comment struct {
	Table, Column string
	Text          string
	Null          bool
}

// CreateFunction is a scalar SQL UDF: CREATE [OR REPLACE] FUNCTION
// f(types) RETURNS type ... AS $$ SELECT expr $$ LANGUAGE sql.
type CreateFunction struct {
	Name     string
	Replace  bool
	ArgTypes []string
	Ret      string
	Body     string
	Volatile string
	// Procedure is CREATE PROCEDURE; Language is sql, plpgsql or
	// plpythonu. ArgNames and ArgModes (in, out, inout) are the declared
	// parameters.
	Procedure bool
	// SecurityDefiner is SECURITY DEFINER (run as the owner).
	SecurityDefiner bool
	Language        string
	ArgNames        []string
	ArgModes        []string
}

// Call is CALL procedure(args).
type Call struct {
	Name string
	Args []*Node
}

func (*Call) stmt() {}

// AnalyzeCompression is ANALYZE COMPRESSION [table].
type AnalyzeCompression struct{ Table string }

func (*CreateSchema) stmt()       {}
func (*AlterTable) stmt()         {}
func (*Truncate) stmt()           {}
func (*Comment) stmt()            {}
func (*CreateFunction) stmt()     {}
func (*AnalyzeCompression) stmt() {}

// ---- translation from the PostgreSQL parse tree ----

func (t *translator) alterTable(a *pg.AlterTableStmt) (Stmt, error) {
	at := &AlterTable{Name: rangeVarName(a.Relation), IfExists: a.MissingOk}
	switch a.Objtype {
	case pg.ObjectType_OBJECT_TABLE, pg.ObjectType_OBJECT_VIEW, pg.ObjectType_OBJECT_MATVIEW, pg.ObjectType_OBJECT_FOREIGN_TABLE:
	default:
		return &Noop{What: "ALTER " + strings.TrimPrefix(a.Objtype.String(), "OBJECT_")}, nil
	}
	if len(a.Cmds) == 1 {
		if cmd := a.Cmds[0].GetAlterTableCmd(); cmd != nil && cmd.Subtype == pg.AlterTableType_AT_ChangeOwner && cmd.Newowner != nil {
			return &AlterOwner{Kind: "table", Name: at.Name, Owner: roleName(cmd.Newowner)}, nil
		}
	}
	for _, c := range a.Cmds {
		cmd := c.GetAlterTableCmd()
		if cmd == nil {
			continue
		}
		op := AlterOp{Name: cmd.Name, IfExists: cmd.MissingOk}
		switch cmd.Subtype {
		case pg.AlterTableType_AT_AddColumn:
			cd := cmd.Def.GetColumnDef()
			typ, decl, err := declOf(cd.TypeName)
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", cd.Colname, err)
			}
			op.Kind, op.Col, op.NotNull = AlterAddColumn, ColDef{Name: cd.Colname, Type: typ, Decl: decl}, cd.IsNotNull
			for _, k := range cd.Constraints {
				kc := k.GetConstraint()
				switch kc.Contype {
				case pg.ConstrType_CONSTR_DEFAULT:
					e, err := t.expr(kc.RawExpr)
					if err != nil {
						return nil, err
					}
					op.Default = e
				case pg.ConstrType_CONSTR_NOTNULL, pg.ConstrType_CONSTR_PRIMARY:
					op.NotNull = true
				}
			}
		case pg.AlterTableType_AT_DropColumn:
			op.Kind = AlterDropColumn
		case pg.AlterTableType_AT_AlterColumnType:
			cd := cmd.Def.GetColumnDef()
			typ, decl, err := declOf(cd.TypeName)
			if err != nil {
				return nil, err
			}
			op.Kind, op.Col = AlterColumnType, ColDef{Name: cmd.Name, Type: typ, Decl: decl}
		case pg.AlterTableType_AT_ColumnDefault:
			op.Kind = AlterColumnDefault
			if cmd.Def != nil {
				e, err := t.expr(cmd.Def)
				if err != nil {
					return nil, err
				}
				op.Default = e
			}
		case pg.AlterTableType_AT_SetNotNull, pg.AlterTableType_AT_DropNotNull:
			op.Kind, op.NotNull = AlterNotNull, cmd.Subtype == pg.AlterTableType_AT_SetNotNull
		case pg.AlterTableType_AT_AddConstraint:
			k := cmd.Def.GetConstraint()
			ct := &CreateTable{}
			switch k.Contype {
			case pg.ConstrType_CONSTR_PRIMARY:
				ct.PrimaryKey = strList(k.Keys)
			case pg.ConstrType_CONSTR_UNIQUE:
				ct.Unique = [][]string{strList(k.Keys)}
			case pg.ConstrType_CONSTR_FOREIGN:
				ct.ForeignKeys = []ForeignKey{{Cols: strList(k.FkAttrs), RefTable: rangeVarName(k.Pktable), RefCols: strList(k.PkAttrs)}}
			}
			op.Kind, op.Constraint, op.Name = AlterConstraint, ct, k.Conname
		case pg.AlterTableType_AT_DropConstraint:
			op.Kind = AlterDropConstr
		default:
			op.Kind = AlterNoop // OWNER TO, SET options, row level security, ...
		}
		at.Ops = append(at.Ops, op)
	}
	return at, nil
}

func (t *translator) rename(r *pg.RenameStmt) (Stmt, error) {
	switch r.RenameType {
	case pg.ObjectType_OBJECT_TABLE, pg.ObjectType_OBJECT_VIEW, pg.ObjectType_OBJECT_MATVIEW:
		return &AlterTable{Name: rangeVarName(r.Relation), IfExists: r.MissingOk,
			Ops: []AlterOp{{Kind: AlterRenameTable, NewName: r.Newname}}}, nil
	case pg.ObjectType_OBJECT_COLUMN:
		return &AlterTable{Name: rangeVarName(r.Relation), IfExists: r.MissingOk,
			Ops: []AlterOp{{Kind: AlterRenameColumn, Name: r.Subname, NewName: r.Newname}}}, nil
	case pg.ObjectType_OBJECT_SCHEMA:
		return &RenameSchema{Name: strings.ToLower(r.Subname), NewName: strings.ToLower(r.Newname)}, nil
	}
	return &Noop{What: "ALTER " + strings.TrimPrefix(r.RenameType.String(), "OBJECT_")}, nil
}

func (t *translator) comment(c *pg.CommentStmt) (Stmt, error) {
	var parts []string
	if l := c.Object.GetList(); l != nil {
		parts = strList(l.Items)
	}
	out := &Comment{Text: c.Comment, Null: c.Comment == ""}
	switch c.Objtype {
	case pg.ObjectType_OBJECT_TABLE, pg.ObjectType_OBJECT_VIEW, pg.ObjectType_OBJECT_MATVIEW:
		out.Table = qualName(parts)
	case pg.ObjectType_OBJECT_COLUMN:
		if len(parts) < 2 {
			return nil, fmt.Errorf("COMMENT ON COLUMN needs table.column")
		}
		out.Table, out.Column = qualName(parts[:len(parts)-1]), parts[len(parts)-1]
	default:
		return &Noop{What: "COMMENT"}, nil
	}
	return out, nil
}

func (t *translator) createFunction(f *pg.CreateFunctionStmt) (Stmt, error) {
	cf := &CreateFunction{Name: qualName(strList(f.Funcname)), Replace: f.Replace, Volatile: "volatile", Procedure: f.IsProcedure}
	for _, p := range f.Parameters {
		fp := p.GetFunctionParameter()
		mode := "in"
		switch fp.Mode {
		case pg.FunctionParameterMode_FUNC_PARAM_OUT, pg.FunctionParameterMode_FUNC_PARAM_TABLE:
			mode = "out"
		case pg.FunctionParameterMode_FUNC_PARAM_INOUT:
			mode = "inout"
		case pg.FunctionParameterMode_FUNC_PARAM_VARIADIC:
			return nil, errUnsupported("VARIADIC parameters")
		}
		at := typeName(fp.ArgType)
		if t, decl, err := declOf(fp.ArgType); err == nil && t.IsDecimal() {
			at = decl // numeric(p,s) keeps its precision and scale
		}
		cf.ArgTypes = append(cf.ArgTypes, at)
		cf.ArgNames = append(cf.ArgNames, fp.Name)
		cf.ArgModes = append(cf.ArgModes, mode)
	}
	if f.ReturnType != nil {
		cf.Ret = typeName(f.ReturnType)
	}
	lang := ""
	for _, o := range f.Options {
		d := o.GetDefElem()
		if d == nil {
			continue
		}
		switch d.Defname {
		case "as":
			if l := d.Arg.GetList(); l != nil {
				cf.Body = strings.Join(strList(l.Items), "")
			}
		case "language":
			lang = strings.ToLower(constText(d.Arg))
		case "volatility":
			cf.Volatile = strings.ToLower(constText(d.Arg))
		case "security":
			cf.SecurityDefiner = constText(d.Arg) == "true"
		}
	}
	cf.Language = lang
	switch {
	case cf.Procedure && lang == "plpgsql":
		if cf.Ret != "" {
			return nil, fmt.Errorf("procedures cannot have a return type")
		}
		text, err := ProcedureText(cf)
		if err != nil {
			return nil, err
		}
		cf.Body = text
	case cf.Procedure:
		return nil, errUnsupported("procedures in language " + lang)
	case lang == "sql":
	case lang == "plpythonu" || lang == "plpython3u":
		cf.Language = "plpythonu"
		for i, m := range cf.ArgModes {
			if m != "in" {
				return nil, errUnsupported("OUT parameters in functions")
			}
			if cf.ArgNames[i] == "" {
				cf.ArgNames[i] = fmt.Sprintf("arg%d", i+1)
			}
		}
	default:
		return nil, errUnsupported("functions in language " + lang)
	}
	return cf, nil
}

// ddlStmt translates the DDL statements of this file; ok is false for other
// node types.
func (t *translator) ddlStmt(n *pg.Node) (Stmt, bool, error) {
	switch x := n.Node.(type) {
	case *pg.Node_MergeStmt:
		s, err := t.merge(x.MergeStmt)
		return s, true, err
	case *pg.Node_CreateSchemaStmt:
		if len(x.CreateSchemaStmt.SchemaElts) > 0 {
			return nil, true, errUnsupported("CREATE SCHEMA with schema elements")
		}
		name := x.CreateSchemaStmt.Schemaname
		if name == "" && x.CreateSchemaStmt.Authrole != nil {
			name = x.CreateSchemaStmt.Authrole.Rolename
		}
		return &CreateSchema{Name: name, IfNotExists: x.CreateSchemaStmt.IfNotExists}, true, nil
	case *pg.Node_AlterTableStmt:
		s, err := t.alterTable(x.AlterTableStmt)
		return s, true, err
	case *pg.Node_RenameStmt:
		s, err := t.rename(x.RenameStmt)
		return s, true, err
	case *pg.Node_CommentStmt:
		s, err := t.comment(x.CommentStmt)
		return s, true, err
	case *pg.Node_TruncateStmt:
		tr := &Truncate{}
		for _, r := range x.TruncateStmt.Relations {
			tr.Tables = append(tr.Tables, rangeVarName(r.GetRangeVar()))
		}
		return tr, true, nil
	case *pg.Node_CreateFunctionStmt:
		s, err := t.createFunction(x.CreateFunctionStmt)
		return s, true, err
	case *pg.Node_CallStmt:
		fc := x.CallStmt.Funccall
		c := &Call{Name: qualName(strList(fc.Funcname))}
		for _, a := range fc.Args {
			e, err := t.expr(a)
			if err != nil {
				return nil, true, err
			}
			c.Args = append(c.Args, e)
		}
		return c, true, nil
	case *pg.Node_GrantStmt:
		if x.GrantStmt.IsGrant {
			return &Noop{What: "GRANT"}, true, nil
		}
		return &Noop{What: "REVOKE"}, true, nil
	case *pg.Node_GrantRoleStmt:
		if x.GrantRoleStmt.IsGrant {
			return &Noop{What: "GRANT ROLE"}, true, nil
		}
		return &Noop{What: "REVOKE ROLE"}, true, nil
	case *pg.Node_CreateRoleStmt:
		switch x.CreateRoleStmt.StmtType {
		case pg.RoleStmtType_ROLESTMT_USER:
			return &Noop{What: "CREATE USER"}, true, nil
		case pg.RoleStmtType_ROLESTMT_GROUP:
			return &Noop{What: "CREATE GROUP"}, true, nil
		}
		return &Noop{What: "CREATE ROLE"}, true, nil
	case *pg.Node_AlterRoleStmt, *pg.Node_AlterRoleSetStmt:
		return &Noop{What: "ALTER USER"}, true, nil
	case *pg.Node_DropRoleStmt:
		return &Noop{What: "DROP USER"}, true, nil
	case *pg.Node_AlterDefaultPrivilegesStmt:
		return &Noop{What: "ALTER DEFAULT PRIVILEGES"}, true, nil
	case *pg.Node_AlterObjectSchemaStmt:
		a := x.AlterObjectSchemaStmt
		switch a.ObjectType {
		case pg.ObjectType_OBJECT_TABLE, pg.ObjectType_OBJECT_VIEW, pg.ObjectType_OBJECT_MATVIEW:
			rel := strings.ToLower(a.Relation.Relname)
			nn := strings.ToLower(a.Newschema) + "." + rel
			return &AlterTable{Name: rangeVarName(a.Relation), IfExists: a.MissingOk,
				Ops: []AlterOp{{Kind: AlterRenameTable, NewName: nn}}}, true, nil
		}
		return &Noop{What: "ALTER " + strings.TrimPrefix(a.ObjectType.String(), "OBJECT_")}, true, nil
	case *pg.Node_CreatedbStmt:
		return &Noop{What: "CREATE DATABASE"}, true, nil
	case *pg.Node_DropdbStmt:
		return &Noop{What: "DROP DATABASE"}, true, nil
	case *pg.Node_AlterOwnerStmt:
		a := x.AlterOwnerStmt
		owner := roleName(a.Newowner)
		switch a.ObjectType {
		case pg.ObjectType_OBJECT_TABLE, pg.ObjectType_OBJECT_VIEW, pg.ObjectType_OBJECT_MATVIEW:
			if a.Relation != nil {
				return &AlterOwner{Kind: "table", Name: rangeVarName(a.Relation), Owner: owner}, true, nil
			}
		case pg.ObjectType_OBJECT_SCHEMA:
			return &AlterOwner{Kind: "schema", Name: strings.ToLower(constText(a.Object)), Owner: owner}, true, nil
		case pg.ObjectType_OBJECT_DATABASE:
			return &AlterOwner{Kind: "database", Name: strings.ToLower(constText(a.Object)), Owner: owner}, true, nil
		case pg.ObjectType_OBJECT_FUNCTION, pg.ObjectType_OBJECT_PROCEDURE:
			if ow := a.Object.GetObjectWithArgs(); ow != nil {
				kind := "function"
				if a.ObjectType == pg.ObjectType_OBJECT_PROCEDURE {
					kind = "procedure"
				}
				return &AlterOwner{Kind: kind, Name: qualName(strList(ow.Objname)) + "/" + fmt.Sprint(len(ow.Objargs)), Owner: owner}, true, nil
			}
		}
		return &Noop{What: "ALTER OWNER"}, true, nil
	case *pg.Node_LockStmt:
		return &Noop{What: "LOCK TABLE"}, true, nil
	case *pg.Node_CheckPointStmt:
		return &Noop{What: "CHECKPOINT"}, true, nil
	}
	return nil, false, nil
}

// dropObjects translates DROP for several objects and the object kinds the
// main translator does not handle.
func dropNames(d *pg.DropStmt) []string {
	var out []string
	for _, o := range d.Objects {
		switch {
		case o.GetList() != nil:
			out = append(out, qualName(strList(o.GetList().Items)))
		case o.GetString_() != nil:
			out = append(out, o.GetString_().Sval)
		case o.GetObjectWithArgs() != nil:
			ow := o.GetObjectWithArgs()
			n := len(ow.Objargs)
			if len(ow.Objfuncargs) > 0 {
				n = 0
				for _, a := range ow.Objfuncargs {
					if fp := a.GetFunctionParameter(); fp == nil || fp.Mode != pg.FunctionParameterMode_FUNC_PARAM_OUT {
						n++
					}
				}
			}
			if ow.ArgsUnspecified {
				n = -1
			}
			out = append(out, fmt.Sprintf("%s/%d", qualName(strList(ow.Objname)), n))
		}
	}
	return out
}

// Merge is MERGE INTO target USING source ON cond followed by WHEN
// clauses, each with an optional AND condition. The first clause whose
// condition holds decides what happens to a row.
type Merge struct {
	Table, Alias string
	Source       FromItem
	On           *Node
	Matched      []MergeAction // WHEN MATCHED [AND c] THEN UPDATE | DELETE | DO NOTHING
	NotMatched   []MergeAction // WHEN NOT MATCHED [AND c] THEN INSERT | DO NOTHING
	// NotMatchedBySource is WHEN NOT MATCHED BY SOURCE [AND c] THEN
	// UPDATE | DELETE | DO NOTHING (conditions see target columns only).
	NotMatchedBySource []MergeAction
	// RemoveDuplicates is MERGE ... REMOVE DUPLICATES: matched rows are
	// replaced by the source rows, and all source rows are inserted.
	RemoveDuplicates bool
}

// MergeAction is one WHEN clause of MERGE.
type MergeAction struct {
	Cond       *Node       // nil: always
	Update     []SetClause // UPDATE SET
	Delete     bool        // DELETE
	Insert     bool        // INSERT
	InsertCols []string
	InsertVals []*Node // nil with Insert: INSERT DEFAULT VALUES
}

func (*Merge) stmt() {}

// RenameSchema is ALTER SCHEMA name RENAME TO new.
type RenameSchema struct{ Name, NewName string }

func (*RenameSchema) stmt() {}

func (t *translator) merge(m *pg.MergeStmt) (Stmt, error) {
	if len(m.ReturningList) > 0 {
		return nil, errUnsupported("MERGE ... RETURNING")
	}
	if err := t.pushWith(m.WithClause); err != nil {
		return nil, err
	}
	out := &Merge{Table: rangeVarName(m.Relation)}
	if m.Relation.Alias != nil {
		out.Alias = m.Relation.Alias.Aliasname
	}
	src, err := t.fromItem(m.SourceRelation, true)
	if err != nil {
		return nil, err
	}
	if len(src) != 1 {
		return nil, errUnsupported("MERGE with a join as source")
	}
	out.Source = src[0]
	if out.On, err = t.expr(m.JoinCondition); err != nil {
		return nil, err
	}
	for _, w := range m.MergeWhenClauses {
		c := w.GetMergeWhenClause()
		var act MergeAction
		if c.Condition != nil {
			if act.Cond, err = t.expr(c.Condition); err != nil {
				return nil, err
			}
		}
		switch c.CommandType {
		case pg.CmdType_CMD_UPDATE:
			for _, tg := range c.TargetList {
				rt := tg.GetResTarget()
				e, err := t.expr(rt.Val)
				if err != nil {
					return nil, err
				}
				act.Update = append(act.Update, SetClause{Col: rt.Name, Expr: e})
			}
		case pg.CmdType_CMD_DELETE:
			act.Delete = true
		case pg.CmdType_CMD_INSERT:
			act.Insert = true
			for _, tg := range c.TargetList {
				act.InsertCols = append(act.InsertCols, tg.GetResTarget().Name)
			}
			for _, v := range c.Values {
				e, err := t.expr(v)
				if err != nil {
					return nil, err
				}
				act.InsertVals = append(act.InsertVals, e)
			}
			if len(act.InsertVals) == 1 && act.InsertVals[0].Kind == NCol && act.InsertVals[0].Name == "__rsf_remove_duplicates" {
				out.RemoveDuplicates = true
				continue
			}
		case pg.CmdType_CMD_NOTHING:
		default:
			return nil, errUnsupported("this MERGE action")
		}
		switch c.MatchKind {
		case pg.MergeMatchKind_MERGE_WHEN_MATCHED:
			out.Matched = append(out.Matched, act)
		case pg.MergeMatchKind_MERGE_WHEN_NOT_MATCHED_BY_TARGET:
			out.NotMatched = append(out.NotMatched, act)
		default:
			out.NotMatchedBySource = append(out.NotMatchedBySource, act)
		}
	}
	return out, nil
}

// roleName is the name a RoleSpec designates (CURRENT_USER / SESSION_USER
// are resolved by the engine).
func roleName(r *pg.RoleSpec) string {
	if r == nil {
		return ""
	}
	switch r.Roletype {
	case pg.RoleSpecType_ROLESPEC_CURRENT_USER, pg.RoleSpecType_ROLESPEC_CURRENT_ROLE:
		return "current_user"
	case pg.RoleSpecType_ROLESPEC_SESSION_USER:
		return "session_user"
	case pg.RoleSpecType_ROLESPEC_PUBLIC:
		return "public"
	}
	return r.Rolename
}
