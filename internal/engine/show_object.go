package engine

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Redshift's metadata SHOW commands. The listing forms are queries over
// the SVV_ALL_* views; SHOW TABLE / VIEW / PROCEDURE render DDL.

func sqlQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func (s *Session) showObject(ctx context.Context, st *sql.ShowObject) (*types.Result, error) {
	last := func(n int) []string {
		if len(st.Name) > n {
			return st.Name[len(st.Name)-n:]
		}
		return st.Name
	}
	var q, where, order string
	switch st.Kind {
	case "tables":
		q = "select database_name, schema_name, table_name, table_type, table_acl, remarks from svv_all_tables"
		where = "schema_name = " + sqlQuote(last(1)[0])
		if st.Like != "" {
			where += " and table_name like " + sqlQuote(st.Like)
		}
		order = "table_name"
	case "columns":
		n := last(2)
		if len(n) < 2 {
			n = append([]string{"public"}, n...)
		}
		q = "select database_name, schema_name, table_name, column_name, ordinal_position, column_default, is_nullable, data_type, " +
			"character_maximum_length, numeric_precision, numeric_scale, remarks from svv_all_columns"
		where = "schema_name = " + sqlQuote(n[0]) + " and table_name = " + sqlQuote(n[1])
		if st.Like != "" {
			where += " and column_name like " + sqlQuote(st.Like)
		}
		order = "ordinal_position"
	case "schemas":
		q = "select database_name, schema_name, schema_owner, schema_type, schema_acl, source_database, schema_option from svv_all_schemas"
		where = "database_name = " + sqlQuote(last(1)[0])
		if st.Like != "" {
			where += " and schema_name like " + sqlQuote(st.Like)
		}
		order = "schema_name"
	case "databases":
		q = "select database_name, database_owner, database_type, database_acl, database_options as parameters, " +
			"database_isolation_level from svv_redshift_databases"
		where = "true"
		if st.Like != "" {
			where = "database_name like " + sqlQuote(st.Like)
		}
		order = "database_name"
	case "functions":
		return s.showFunctions(ctx, st)
	case "grants":
		return s.showGrants(ctx, st)
	default:
		return s.showDDL(ctx, st)
	}
	text := q + " where " + where + " order by " + order
	if st.Limit >= 0 {
		text += fmt.Sprintf(" limit %d", st.Limit)
	}
	stmts, err := sql.ParseMulti(text)
	if err != nil {
		return nil, err
	}
	return s.exec(ctx, stmts[0])
}

// showName resolves a SHOW object name to its catalog name.
func showName(parts []string) string {
	if len(parts) > 2 {
		parts = parts[len(parts)-2:]
	}
	if len(parts) == 2 && parts[0] == "public" {
		parts = parts[1:]
	}
	return strings.Join(parts, ".")
}

func (s *Session) showDDL(ctx context.Context, st *sql.ShowObject) (*types.Result, error) {
	res, err := s.resolver(ctx)
	if err != nil {
		return nil, err
	}
	name := showName(st.Name)
	one := func(title, ddl string) *types.Result {
		return &types.Result{Columns: []types.Column{col(title, tStr)}, Rows: [][]types.Value{{s2v(ddl)}}}
	}
	if st.Kind == "procedure" {
		keys := res.funcKeys(name, true)
		sort.Strings(keys)
		for _, k := range keys {
			if f := res.funcByKey(k); f != nil {
				return one("Stored Procedure Definition", procDDL(name, f)), nil
			}
		}
		return nil, fmt.Errorf("procedure %s does not exist", strings.Join(st.Name, "."))
	}
	m, _, err := res.Table(ctx, name)
	if err != nil {
		return nil, err
	}
	qual := nsName(m.Name) + "." + relName(m.Name)
	switch st.Kind {
	case "view":
		switch {
		case m.MV != nil:
			return one("Show View DDL statement", "CREATE MATERIALIZED VIEW "+qual+" AS\n"+strings.TrimSpace(m.MV.SQL)+";"), nil
		case m.View != nil:
			return one("Show View DDL statement", "CREATE OR REPLACE VIEW "+qual+" AS\n"+strings.TrimSpace(m.View.SQL)+";"), nil
		}
		return nil, fmt.Errorf("%s is not a view", qual)
	case "external table":
		if m.External == nil {
			return nil, fmt.Errorf("%s is not an external table", qual)
		}
		return one("Show External Table DDL statement", tableDDL(qual, m)), nil
	}
	if m.View != nil || m.MV != nil {
		return nil, fmt.Errorf("%s is a view; use SHOW VIEW", qual)
	}
	return one("Show Table DDL statement", tableDDL(qual, m)), nil
}

func s2v(v string) types.Value { return types.StringValue(v) }

// tableDDL renders CREATE [EXTERNAL] TABLE for m.
func tableDDL(qual string, m *catalog.Manifest) string {
	var sb strings.Builder
	if m.External != nil {
		sb.WriteString("CREATE EXTERNAL TABLE " + qual + " (\n")
	} else if m.Temp {
		sb.WriteString("CREATE TEMP TABLE " + relName(m.Name) + " (\n")
	} else {
		sb.WriteString("CREATE TABLE " + qual + " (\n")
	}
	var lines []string
	for _, c := range m.Schema.Cols {
		l := "    " + quoteIdentIfNeeded(c.Name) + " " + describeCol(c).full
		if m.External == nil {
			if d, ok := defaultOf(m, c.Name); ok {
				l += " DEFAULT " + d
			}
			if m.Constraints.IsNotNull(c.Name) {
				l += " NOT NULL"
			}
		}
		lines = append(lines, l)
	}
	if m.External == nil && m.Constraints != nil {
		if len(m.Constraints.PrimaryKey) > 0 {
			lines = append(lines, "    PRIMARY KEY ("+strings.Join(m.Constraints.PrimaryKey, ", ")+")")
		}
		for _, u := range m.Constraints.Unique {
			lines = append(lines, "    UNIQUE ("+strings.Join(u, ", ")+")")
		}
		for _, fk := range m.Constraints.ForeignKeys {
			ref := fk.RefTable
			if len(fk.RefCols) > 0 {
				ref += " (" + strings.Join(fk.RefCols, ", ") + ")"
			}
			lines = append(lines, "    FOREIGN KEY ("+strings.Join(fk.Cols, ", ")+") REFERENCES "+ref)
		}
	}
	sb.WriteString(strings.Join(lines, ",\n"))
	sb.WriteString("\n)")
	if m.External != nil {
		format := strings.ToUpper(m.External.Format)
		switch format {
		case "CSV":
			sb.WriteString("\nROW FORMAT DELIMITED FIELDS TERMINATED BY ','\nSTORED AS TEXTFILE")
		case "":
		default:
			sb.WriteString("\nSTORED AS " + format)
		}
		sb.WriteString("\nLOCATION " + sqlQuote(m.External.Location) + ";")
		return sb.String()
	}
	switch {
	case m.DistKey != "":
		sb.WriteString("\nDISTSTYLE KEY\nDISTKEY (" + m.DistKey + ")")
	case m.DistStyle != "":
		sb.WriteString("\nDISTSTYLE " + strings.ToUpper(m.DistStyle))
	default:
		sb.WriteString("\nDISTSTYLE AUTO")
	}
	if len(m.SortKey) > 0 {
		sb.WriteString("\nSORTKEY (" + strings.Join(m.SortKey, ", ") + ")")
	}
	sb.WriteString(";")
	return sb.String()
}

func quoteIdentIfNeeded(n string) string {
	for _, r := range n {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_') {
			return `"` + strings.ReplaceAll(n, `"`, `""`) + `"`
		}
	}
	return n
}

func procDDL(name string, f *catalog.FuncDef) string {
	args := make([]string, len(f.ArgTypes))
	for k, t := range f.ArgTypes {
		a := t
		if k < len(f.ArgNames) && f.ArgNames[k] != "" {
			a = f.ArgNames[k] + " " + t
		}
		if k < len(f.ArgModes) && f.ArgModes[k] != "" && f.ArgModes[k] != "in" {
			a = strings.ToUpper(f.ArgModes[k]) + " " + a
		}
		args[k] = a
	}
	lang := f.Language
	if lang == "" {
		lang = "plpgsql"
	}
	return fmt.Sprintf("CREATE OR REPLACE PROCEDURE %s(%s)\n LANGUAGE %s\nAS $$\n%s\n$$", name, strings.Join(args, ", "), lang, strings.TrimSpace(f.Body))
}

func (s *Session) showFunctions(ctx context.Context, st *sql.ShowObject) (*types.Result, error) {
	res, err := s.resolver(ctx)
	if err != nil {
		return nil, err
	}
	r := &types.Result{Columns: []types.Column{col("database_name", tStr), col("schema_name", tStr), col("function_name", tStr),
		col("function_type", tStr), col("argument_type", tStr), col("result_type", tStr)}}
	keys := make([]string, 0, len(res.snap.Cat.Functions))
	for k := range res.snap.Cat.Functions {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		f := res.snap.Cat.Functions[k]
		typ := "REGULAR FUNCTION"
		if f.Procedure {
			typ = "STORED PROCEDURE"
		}
		if st.Like != "" && !regexp.MustCompile(expr.LikeToRegexp(st.Like)).MatchString(f.Name) {
			continue
		}
		r.Rows = append(r.Rows, []types.Value{s2v(expr.CurrentDatabase), s2v("public"), s2v(f.Name), s2v(typ),
			s2v(strings.Join(f.ArgTypes, ", ")), s2v(f.Ret)})
		if st.Limit >= 0 && int64(len(r.Rows)) >= st.Limit {
			break
		}
	}
	return r, nil
}

// showGrants lists the privileges on an object (SHOW GRANTS ON ...) and/or
// those that apply to a user, group or role (SHOW GRANTS FOR ...).
func (s *Session) showGrants(ctx context.Context, st *sql.ShowObject) (*types.Result, error) {
	res := &types.Result{Columns: []types.Column{
		col("database_name", tStr), col("schema_name", tStr), col("object_name", tStr), col("object_type", tStr),
		col("privilege_type", tStr), col("identity_id", tInt), col("identity_name", tStr), col("identity_type", tStr),
		col("admin_option", tBool), col("privilege_scope", tStr), col("grantor_name", tStr)}}
	v, err := s.resolver(ctx)
	if err != nil {
		return nil, err
	}
	sec := v.security()
	kind, object := st.On, ""
	switch kind {
	case "":
	case "table", "view":
		kind = "table"
		m, _, err := v.Table(ctx, strings.Join(st.Name, "."))
		if err != nil || m == nil {
			return nil, fmt.Errorf("relation %q does not exist", strings.Join(st.Name, "."))
		}
		object = m.Name
	case "function", "procedure":
		object = strings.ToLower(st.Name[len(st.Name)-1])
	default:
		object = strings.ToLower(st.Name[len(st.Name)-1])
	}
	forName := strings.ToLower(st.For)
	if forName != "" && v.userID(forName) == 0 && sec.Groups[forName] == nil && sec.Roles[forName] == nil && forName != "public" {
		return nil, fmt.Errorf("user, group or role %q does not exist", st.For)
	}
	db := expr.CurrentDatabase
	for _, g := range sec.Grants {
		if kind != "" {
			if g.Kind != kind {
				continue
			}
			if kind == "function" || kind == "procedure" {
				if n, _ := funcParts(g.Object); n != object {
					continue
				}
			} else if g.Object != object {
				continue
			}
		}
		if g.Kind == "system" {
			continue
		}
		if forName != "" {
			direct := g.Grantee == forName || (forName == "public" && g.GKind == catalog.GranteePublic)
			if !direct && (g.GKind == catalog.GranteePublic || !sec.Applies(g, forName)) {
				continue
			}
		}
		schema, name, otype := null(tStr), s2(g.Object), strings.ToUpper(g.Kind)
		switch g.Kind {
		case "table":
			schema, name = s2(nsName(g.Object)), s2(relName(g.Object))
			if m, _, err := v.Table(ctx, g.Object); err == nil && m != nil && (m.View != nil || m.MV != nil) {
				otype = "VIEW"
			}
			if g.Column != "" {
				otype = "COLUMN"
				name = s2(relName(g.Object) + "." + g.Column)
			}
		case "schema":
			schema, name = s2(g.Object), null(tStr)
		case "function", "procedure":
			n, _ := funcParts(g.Object)
			schema, name = s2(nsName(n)), s2(relName(n))
		}
		id, in, it := identity(sec, g.Grantee, g.GKind)
		grantor := g.Grantor
		if grantor == "" {
			grantor = BootstrapUser
		}
		res.Rows = append(res.Rows, []types.Value{s2(db), schema, name, s2(otype), s2(g.Privilege), types.IntValue(id),
			s2(in), s2(it), types.BoolValue(g.Grantable), s2("TABLES"), s2(grantor)})
		if g.Kind != "table" {
			res.Rows[len(res.Rows)-1][9] = s2(strings.ToUpper(g.Kind) + "S")
		}
	}
	sort.SliceStable(res.Rows, func(a, b int) bool {
		x, y := res.Rows[a], res.Rows[b]
		for _, k := range []int{1, 2, 6, 4} {
			if x[k].String() != y[k].String() {
				return x[k].String() < y[k].String()
			}
		}
		return false
	})
	if st.Limit >= 0 && int64(len(res.Rows)) > st.Limit {
		res.Rows = res.Rows[:st.Limit]
	}
	return res, nil
}

func s2(v string) types.Value { return types.StringValue(v) }
