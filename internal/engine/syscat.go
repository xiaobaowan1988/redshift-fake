package engine

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// The virtual system catalog: pg_catalog tables, information_schema views
// and the Redshift system tables and views (PG_TABLE_DEF, SVV_TABLE_INFO,
// STL_LOAD_ERRORS, STL_QUERY, ...). They are computed from the catalog
// snapshot when a query references them and served by the planner as
// in-memory rows.

// ---- load errors (STL_LOAD_ERRORS) ----

// LoadError is one rejected input row of a COPY.
type LoadError struct {
	Table    string
	File     string
	Line     int
	Column   string
	Type     string
	Position int
	RawLine  string
	RawField string
	Code     int
	Reason   string
	Time     time.Time
	Query    int64
}

type loadErrors struct {
	mu   sync.Mutex
	rows []LoadError
}

// loadErrorSink records a COPY's rejected rows and fails the load once
// more than max rows were rejected.
type loadErrorSink struct {
	e     *Engine
	table string
	max   int
	n     int
	query int64
}

func (s *loadErrorSink) add(le LoadError) error {
	if s.query == 0 {
		s.query = s.e.queryID.Add(1)
	}
	le.Table, le.Time, le.Query = s.table, time.Now().UTC(), s.query
	if len(le.RawLine) > 1024 {
		le.RawLine = le.RawLine[:1024]
	}
	le.Reason = truncate(le.Reason, 100)
	s.e.loadErrs.mu.Lock()
	s.e.loadErrs.rows = append(s.e.loadErrs.rows, le)
	if len(s.e.loadErrs.rows) > 10000 {
		s.e.loadErrs.rows = s.e.loadErrs.rows[len(s.e.loadErrs.rows)-10000:]
	}
	s.e.loadErrs.mu.Unlock()
	s.n++
	if s.n > s.max {
		return fmt.Errorf("load into table '%s' failed: line %d: %s (check 'stl_load_errors' system table for details)", s.table, le.Line, le.Reason)
	}
	return nil
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// ---- name resolution ----

type sysTable struct {
	cols []types.Column
	rows func(ctx context.Context, c *sysContext) ([][]types.Value, error)
}

// sysContext is what a system table is computed from.
type sysContext struct {
	s      *Session
	res    *txView
	tables []*catalog.Manifest // user tables, views and MVs, by name
}

func (c *sysContext) load(ctx context.Context) error {
	if c.tables != nil {
		return nil
	}
	c.tables = []*catalog.Manifest{}
	for _, name := range c.res.names() {
		m, _, err := c.res.Table(ctx, name)
		if err != nil {
			continue
		}
		c.tables = append(c.tables, m)
	}
	return nil
}

func col(name string, t types.Type) types.Column { return types.Column{Name: name, Type: t} }

var (
	tInt  = types.Int64
	tStr  = types.String
	tBool = types.Bool
	tF    = types.Float64
	tTS   = types.Timestamp
)

// Namespace OIDs.
const (
	oidPgCatalog  = expr.OIDPgCatalog
	oidPublic     = expr.OIDPublic
	oidInfoSchema = expr.OIDInfoSchema
)

func tableOID(name string) int64 { return expr.RelOID(name) }

// nsName and relName split a catalog name into schema and relation.
func nsName(name string) string  { sc, _ := schemaOf(name); return sc }
func relName(name string) string { _, r := schemaOf(name); return r }

// nsOID is the pg_namespace OID of schema sc.
func nsOID(sc string) int64 {
	if sc == "public" {
		return oidPublic
	}
	return 20000 + expr.RelOID(sc)%10000
}

// userSchemas lists the schemas made with CREATE SCHEMA, sorted.
func (c *sysContext) userSchemas() []string {
	out := c.res.schemaNames()
	sort.Strings(out)
	return out
}

func s(v string) types.Value { return types.StringValue(v) }
func i(v int64) types.Value  { return types.IntValue(v) }
func b(v bool) types.Value   { return types.BoolValue(v) }
func null(t types.Type) types.Value {
	return types.NullValue(t)
}

func relKind(m *catalog.Manifest) string {
	if m.View != nil || m.MV != nil {
		return "v"
	}
	return "r"
}

func tableType(m *catalog.Manifest) string {
	switch {
	case m.View != nil || m.MV != nil:
		return "VIEW"
	case m.External != nil:
		return "EXTERNAL TABLE"
	case m.Temp:
		return "LOCAL TEMPORARY"
	}
	return "BASE TABLE"
}

// typeSQL renders a column type as Redshift's format_type does.
func typeSQL(t types.Type) string {
	switch t {
	case types.String:
		return "character varying(256)"
	}
	return t.SQLName()
}

func typeLen(t types.Type) int64 {
	switch t {
	case types.Int64, types.Float64, types.Timestamp:
		return 8
	case types.Date:
		return 4
	case types.Bool:
		return 1
	}
	return -1
}

func isPK(m *catalog.Manifest, c string) bool {
	if m.Constraints == nil {
		return false
	}
	for _, k := range m.Constraints.PrimaryKey {
		if k == c {
			return true
		}
	}
	return false
}

func defaultOf(m *catalog.Manifest, c string) (string, bool) {
	if m.Constraints == nil {
		return "", false
	}
	for _, id := range m.Constraints.Identity {
		if id == c {
			return `"identity"(` + fmt.Sprint(tableOID(m.Name)) + `, 0, '1,1'::text)`, true
		}
	}
	d, ok := m.Constraints.Defaults[c]
	return d, ok
}

func sortKeyOrd(m *catalog.Manifest, c string) int64 {
	for k, sk := range m.SortKey {
		if sk == c {
			return int64(k + 1)
		}
	}
	return 0
}

var sysTables map[string]*sysTable

func init() {
	sysTables = map[string]*sysTable{
		"pg_namespace": {
			cols: []types.Column{col("oid", tInt), col("nspname", tStr), col("nspowner", tInt), col("nspacl", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				out := [][]types.Value{
					{i(oidPgCatalog), s("pg_catalog"), i(1), null(tStr)},
					{i(oidPublic), s("public"), i(1), null(tStr)},
					{i(oidInfoSchema), s("information_schema"), i(1), null(tStr)},
				}
				for _, n := range c.userSchemas() {
					out = append(out, []types.Value{i(nsOID(n)), s(n), i(100), null(tStr)})
				}
				return out, nil
			},
		},
		"pg_class": {
			cols: []types.Column{col("oid", tInt), col("relname", tStr), col("relnamespace", tInt), col("reltype", tInt), col("relowner", tInt),
				col("relam", tInt), col("relfilenode", tInt), col("reltablespace", tInt), col("relpages", tInt), col("reltuples", tF),
				col("reltoastrelid", tInt), col("relhasindex", tBool), col("relisshared", tBool), col("relpersistence", tStr), col("relkind", tStr),
				col("relnatts", tInt), col("relchecks", tInt), col("relhasrules", tBool), col("relhastriggers", tBool), col("relhassubclass", tBool),
				col("relacl", tStr), col("reloptions", tStr), col("relhasoids", tBool), col("reloftype", tInt), col("relispartition", tBool),
				col("relrowsecurity", tBool), col("relforcerowsecurity", tBool), col("relreplident", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					oid := tableOID(m.Name)
					pers := "p"
					if m.Temp {
						pers = "t"
					}
					out = append(out, []types.Value{i(oid), s(relName(m.Name)), i(nsOID(nsName(m.Name))), i(0), i(100), i(0), i(oid), i(0),
						i(int64(len(m.Files))), types.FloatValue(float64(m.LiveRows())), i(0), b(false), b(false), s(pers), s(relKind(m)),
						i(int64(len(m.Schema.Cols))), i(0), b(m.View != nil), b(false), b(false), null(tStr), null(tStr),
						b(false), i(0), b(false), b(false), b(false), s("d")})
				}
				return out, nil
			},
		},
		"pg_attribute": {
			cols: []types.Column{col("attrelid", tInt), col("attname", tStr), col("atttypid", tInt), col("attstattarget", tInt), col("attlen", tInt),
				col("attnum", tInt), col("attndims", tInt), col("atttypmod", tInt), col("attbyval", tBool), col("attnotnull", tBool),
				col("atthasdef", tBool), col("attisdropped", tBool), col("attislocal", tBool), col("attinhcount", tInt),
				col("attidentity", tStr), col("attisdistkey", tBool), col("attsortkeyord", tInt), col("attencodingtype", tInt),
				col("attcollation", tInt), col("attgenerated", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					oid := tableOID(m.Name)
					for k, cl := range m.Schema.Cols {
						_, hasDef := defaultOf(m, cl.Name)
						ident := ""
						if m.Constraints != nil {
							for _, id := range m.Constraints.Identity {
								if id == cl.Name {
									ident = "a"
								}
							}
						}
						typmod := int64(-1)
						if cl.Type == types.String {
							typmod = 256 + 4
						}
						out = append(out, []types.Value{i(oid), s(cl.Name), i(expr.TypeOID(cl.Type)), i(-1), i(typeLen(cl.Type)),
							i(int64(k + 1)), i(0), i(typmod), b(typeLen(cl.Type) > 0), b(m.Constraints.IsNotNull(cl.Name)),
							b(hasDef), b(false), b(true), i(0), s(ident), b(m.DistKey == cl.Name), i(sortKeyOrd(m, cl.Name)), i(0),
							i(0), s("")})
					}
				}
				return out, nil
			},
		},
		"pg_type": {
			cols: []types.Column{col("oid", tInt), col("typname", tStr), col("typnamespace", tInt), col("typowner", tInt), col("typlen", tInt),
				col("typbyval", tBool), col("typtype", tStr), col("typcategory", tStr), col("typisdefined", tBool), col("typdelim", tStr),
				col("typrelid", tInt), col("typelem", tInt), col("typarray", tInt), col("typnotnull", tBool), col("typbasetype", tInt),
				col("typtypmod", tInt), col("typndims", tInt), col("typcollation", tInt)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, t := range []struct {
					oid      int64
					name     string
					len      int64
					cat      string
					elem, ar int64
				}{
					{16, "bool", 1, "B", 0, 1000}, {18, "char", 1, "S", 0, 1002}, {19, "name", 64, "S", 0, 1003}, {20, "int8", 8, "N", 0, 1016},
					{21, "int2", 2, "N", 0, 1005}, {23, "int4", 4, "N", 0, 1007}, {25, "text", -1, "S", 0, 1009}, {26, "oid", 4, "N", 0, 1028},
					{700, "float4", 4, "N", 0, 1021}, {701, "float8", 8, "N", 0, 1022}, {1042, "bpchar", -1, "S", 0, 1014},
					{1043, "varchar", -1, "S", 0, 1015}, {1082, "date", 4, "D", 0, 1182}, {1083, "time", 8, "D", 0, 1183},
					{1114, "timestamp", 8, "D", 0, 1115}, {1184, "timestamptz", 8, "D", 0, 1185}, {1700, "numeric", -1, "N", 0, 1231},
					{4000, "super", -1, "U", 0, 0}, {1016, "_int8", -1, "A", 20, 0}, {1009, "_text", -1, "A", 25, 0},
				} {
					out = append(out, []types.Value{i(t.oid), s(t.name), i(oidPgCatalog), i(1), i(t.len), b(t.len > 0 && t.len <= 8),
						s("b"), s(t.cat), b(true), s(","), i(0), i(t.elem), i(t.ar), b(false), i(0), i(-1), i(0), i(0)})
				}
				return out, nil
			},
		},
		"pg_collation": {
			cols: []types.Column{col("oid", tInt), col("collname", tStr), col("collnamespace", tInt), col("collowner", tInt),
				col("collencoding", tInt), col("collcollate", tStr), col("collctype", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				return [][]types.Value{{i(100), s("default"), i(oidPgCatalog), i(1), i(-1), s(""), s("")},
					{i(950), s("C"), i(oidPgCatalog), i(1), i(-1), s("C"), s("C")}}, nil
			},
		},
		"pg_inherits": {
			cols: []types.Column{col("inhrelid", tInt), col("inhparent", tInt), col("inhseqno", tInt), col("inhdetachpending", tBool)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) { return nil, nil },
		},
		"pg_database": {
			cols: []types.Column{col("oid", tInt), col("datname", tStr), col("datdba", tInt), col("encoding", tInt), col("datistemplate", tBool),
				col("datallowconn", tBool), col("datconnlimit", tInt), col("datacl", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				return [][]types.Value{{i(16384), s(expr.CurrentDatabase), i(100), i(6), b(false), b(true), i(-1), null(tStr)}}, nil
			},
		},
		"pg_user": {
			cols: []types.Column{col("usename", tStr), col("usesysid", tInt), col("usecreatedb", tBool), col("usesuper", tBool),
				col("usecatupd", tBool), col("passwd", tStr), col("valuntil", tTS), col("useconfig", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				return [][]types.Value{
					{s("rdsdb"), i(1), b(true), b(true), b(true), s("********"), null(tTS), null(tStr)},
					{s(expr.CurrentUser), i(100), b(true), b(true), b(false), s("********"), null(tTS), null(tStr)},
				}, nil
			},
		},
		"pg_roles": {
			cols: []types.Column{col("oid", tInt), col("rolname", tStr), col("rolsuper", tBool), col("rolinherit", tBool),
				col("rolcreaterole", tBool), col("rolcreatedb", tBool), col("rolcanlogin", tBool), col("rolconnlimit", tInt)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				return [][]types.Value{{i(100), s(expr.CurrentUser), b(true), b(true), b(true), b(true), b(true), i(-1)}}, nil
			},
		},
		"pg_tables": {
			cols: []types.Column{col("schemaname", tStr), col("tablename", tStr), col("tableowner", tStr), col("tablespace", tStr),
				col("hasindexes", tBool), col("hasrules", tBool), col("hastriggers", tBool)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					if relKind(m) == "r" {
						out = append(out, []types.Value{s(nsName(m.Name)), s(relName(m.Name)), s(expr.CurrentUser), null(tStr), b(false), b(false), b(false)})
					}
				}
				return out, nil
			},
		},
		"pg_views": {
			cols: []types.Column{col("schemaname", tStr), col("viewname", tStr), col("viewowner", tStr), col("definition", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					if def := viewSQL(m); def != "" {
						out = append(out, []types.Value{s(nsName(m.Name)), s(relName(m.Name)), s(expr.CurrentUser), s(def)})
					}
				}
				return out, nil
			},
		},
		"pg_settings": {
			cols: []types.Column{col("name", tStr), col("setting", tStr), col("unit", tStr), col("category", tStr),
				col("short_desc", tStr), col("context", tStr), col("vartype", tStr), col("source", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, kv := range settingsList(c.s) {
					out = append(out, []types.Value{s(kv[0]), s(kv[1]), null(tStr), s("Ungrouped"), s(""), s("user"), s("string"), s("session")})
				}
				return out, nil
			},
		},
		"pg_description": {
			cols: []types.Column{col("objoid", tInt), col("classoid", tInt), col("objsubid", tInt), col("description", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) { return nil, nil },
		},
		"pg_index": {
			cols: []types.Column{col("indexrelid", tInt), col("indrelid", tInt), col("indnatts", tInt), col("indisunique", tBool),
				col("indisprimary", tBool), col("indisclustered", tBool), col("indkey", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) { return nil, nil },
		},
		"pg_proc": {
			cols: []types.Column{col("oid", tInt), col("proname", tStr), col("pronamespace", tInt), col("proowner", tInt),
				col("prolang", tInt), col("proisagg", tBool), col("prorettype", tInt), col("pronargs", tInt)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) { return nil, nil },
		},
		"pg_attrdef": {
			cols: []types.Column{col("oid", tInt), col("adrelid", tInt), col("adnum", tInt), col("adbin", tStr), col("adsrc", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					for k, cl := range m.Schema.Cols {
						if d, ok := defaultOf(m, cl.Name); ok {
							out = append(out, []types.Value{i(tableOID(m.Name)*100 + int64(k)), i(tableOID(m.Name)), i(int64(k + 1)), s(d), s(d)})
						}
					}
				}
				return out, nil
			},
		},
		"pg_constraint": {
			cols: []types.Column{col("oid", tInt), col("conname", tStr), col("connamespace", tInt), col("contype", tStr),
				col("conrelid", tInt), col("confrelid", tInt), col("conkey", tStr), col("confkey", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, con := range constraintsOf(c) {
					var confrel int64
					if con.refTable != "" {
						confrel = tableOID(con.refTable)
					}
					out = append(out, []types.Value{i(tableOID(con.name)), s(con.name), i(oidPublic), s(map[string]string{"PRIMARY KEY": "p", "UNIQUE": "u", "FOREIGN KEY": "f"}[con.kind]),
						i(tableOID(con.table)), i(confrel), s(intArray(con.colNums)), s(intArray(con.refNums))})
				}
				return out, nil
			},
		},

		// ---- information_schema ----
		"information_schema.schemata": {
			cols: []types.Column{col("catalog_name", tStr), col("schema_name", tStr), col("schema_owner", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, n := range append([]string{"pg_catalog", "public", "information_schema"}, c.userSchemas()...) {
					out = append(out, []types.Value{s(expr.CurrentDatabase), s(n), s(expr.CurrentUser)})
				}
				return out, nil
			},
		},
		"information_schema.tables": {
			cols: []types.Column{col("table_catalog", tStr), col("table_schema", tStr), col("table_name", tStr), col("table_type", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					tt := tableType(m)
					if tt == "EXTERNAL TABLE" {
						tt = "BASE TABLE"
					}
					out = append(out, []types.Value{s(expr.CurrentDatabase), s(nsName(m.Name)), s(relName(m.Name)), s(tt)})
				}
				return out, nil
			},
		},
		"information_schema.columns": {
			cols: []types.Column{col("table_catalog", tStr), col("table_schema", tStr), col("table_name", tStr), col("column_name", tStr),
				col("ordinal_position", tInt), col("column_default", tStr), col("is_nullable", tStr), col("data_type", tStr),
				col("character_maximum_length", tInt), col("numeric_precision", tInt), col("numeric_scale", tInt),
				col("datetime_precision", tInt), col("udt_name", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					for k, cl := range m.Schema.Cols {
						def := null(tStr)
						if d, ok := defaultOf(m, cl.Name); ok {
							def = s(d)
						}
						nullable := "YES"
						if m.Constraints.IsNotNull(cl.Name) {
							nullable = "NO"
						}
						maxLen, prec, scale, dtp := null(tInt), null(tInt), null(tInt), null(tInt)
						switch cl.Type {
						case types.String:
							maxLen = i(256)
						case types.Int64:
							prec, scale = i(64), i(0)
						case types.Float64:
							prec = i(53)
						case types.Date:
							dtp = i(0)
						case types.Timestamp:
							dtp = i(6)
						}
						out = append(out, []types.Value{s(expr.CurrentDatabase), s(nsName(m.Name)), s(relName(m.Name)), s(cl.Name), i(int64(k + 1)), def,
							s(nullable), s(cl.Type.SQLName()), maxLen, prec, scale, dtp, s(expr.TypeNameByOID(expr.TypeOID(cl.Type)))})
					}
				}
				return out, nil
			},
		},
		"information_schema.views": {
			cols: []types.Column{col("table_catalog", tStr), col("table_schema", tStr), col("table_name", tStr), col("view_definition", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					if def := viewSQL(m); def != "" {
						out = append(out, []types.Value{s(expr.CurrentDatabase), s(nsName(m.Name)), s(relName(m.Name)), s(def)})
					}
				}
				return out, nil
			},
		},
		"information_schema.table_constraints": {
			cols: []types.Column{col("constraint_catalog", tStr), col("constraint_schema", tStr), col("constraint_name", tStr),
				col("table_catalog", tStr), col("table_schema", tStr), col("table_name", tStr), col("constraint_type", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, con := range constraintsOf(c) {
					out = append(out, []types.Value{s(expr.CurrentDatabase), s("public"), s(con.name), s(expr.CurrentDatabase), s("public"),
						s(con.table), s(con.kind)})
				}
				return out, nil
			},
		},
		"information_schema.key_column_usage": {
			cols: []types.Column{col("constraint_catalog", tStr), col("constraint_schema", tStr), col("constraint_name", tStr),
				col("table_schema", tStr), col("table_name", tStr), col("column_name", tStr), col("ordinal_position", tInt)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, con := range constraintsOf(c) {
					for k, cn := range con.cols {
						out = append(out, []types.Value{s(expr.CurrentDatabase), s("public"), s(con.name), s("public"), s(con.table), s(cn), i(int64(k + 1))})
					}
				}
				return out, nil
			},
		},

		// ---- Redshift ----
		"pg_table_def": {
			cols: []types.Column{col("schemaname", tStr), col("tablename", tStr), col("column", tStr), col("type", tStr),
				col("encoding", tStr), col("distkey", tBool), col("sortkey", tInt), col("notnull", tBool)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					if m.External != nil {
						continue
					}
					for _, cl := range m.Schema.Cols {
						enc := "az64"
						if cl.Type == types.String || cl.Type == types.Super {
							enc = "lzo"
						}
						if sortKeyOrd(m, cl.Name) == 1 {
							enc = "none"
						}
						out = append(out, []types.Value{s(nsName(m.Name)), s(relName(m.Name)), s(cl.Name), s(typeSQL(cl.Type)), s(enc),
							b(m.DistKey == cl.Name), i(sortKeyOrd(m, cl.Name)), b(m.Constraints.IsNotNull(cl.Name))})
					}
				}
				return out, nil
			},
		},
		"svv_table_info": {
			cols: []types.Column{col("database", tStr), col("schema", tStr), col("table_id", tInt), col("table", tStr), col("encoded", tStr),
				col("diststyle", tStr), col("sortkey1", tStr), col("max_varchar", tInt), col("sortkey1_enc", tStr), col("sortkey_num", tInt),
				col("size", tInt), col("pct_used", tF), col("empty", tInt), col("unsorted", tF), col("stats_off", tF), col("tbl_rows", tInt),
				col("skew_sortkey1", tF), col("skew_rows", tF), col("estimated_visible_rows", tInt), col("vacuum_sort_benefit", tF)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					if m.View != nil || m.External != nil {
						continue
					}
					var bytes, rows, deleted int64
					buckets := map[int]int64{}
					for _, f := range m.Files {
						bytes += f.Bytes
						rows += f.Rows
						deleted += f.Deleted
						buckets[f.Bucket] += f.Live()
					}
					ds := strings.ToUpper(m.DistStyle)
					if m.DistKey != "" {
						ds = "KEY(" + m.DistKey + ")"
					}
					sk1, skNum := null(tStr), int64(len(m.SortKey))
					if skNum > 0 {
						sk1 = s(m.SortKey[0])
					}
					statsOff := 100.0
					if m.Stats != nil && rows > 0 {
						statsOff = 0
						if live := m.LiveRows(); live > 0 {
							d := float64(live-m.Stats.Rows) / float64(live) * 100
							if d < 0 {
								d = -d
							}
							statsOff = min(100, d)
						}
					}
					skew := 1.0
					if len(buckets) > 0 {
						var mx, mn int64 = 0, -1
						for _, n := range buckets {
							mx = max(mx, n)
							if mn < 0 || n < mn {
								mn = n
							}
						}
						if mn > 0 {
							skew = float64(mx) / float64(mn)
						}
					}
					maxVarchar := int64(0)
					for _, cl := range m.Schema.Cols {
						if cl.Type == types.String {
							maxVarchar = 256
						}
					}
					out = append(out, []types.Value{s(expr.CurrentDatabase), s("public"), i(tableOID(m.Name)), s(m.Name), s("Y"), s(ds), sk1,
						i(maxVarchar), s("none"), i(skNum), i((bytes + (1<<20 - 1)) >> 20), types.FloatValue(0), i(0), types.FloatValue(0),
						types.FloatValue(statsOff), i(rows), null(tF), types.FloatValue(skew), i(rows - deleted), null(tF)})
				}
				return out, nil
			},
		},
		"svv_tables": {
			cols: []types.Column{col("table_catalog", tStr), col("table_schema", tStr), col("table_name", tStr), col("table_type", tStr), col("remarks", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					out = append(out, []types.Value{s(expr.CurrentDatabase), s(nsName(m.Name)), s(relName(m.Name)), s(tableType(m)), null(tStr)})
				}
				return out, nil
			},
		},
		"svv_columns": {
			cols: []types.Column{col("table_catalog", tStr), col("table_schema", tStr), col("table_name", tStr), col("column_name", tStr),
				col("ordinal_position", tInt), col("column_default", tStr), col("is_nullable", tStr), col("data_type", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					for k, cl := range m.Schema.Cols {
						def := null(tStr)
						if d, ok := defaultOf(m, cl.Name); ok {
							def = s(d)
						}
						nullable := "YES"
						if m.Constraints.IsNotNull(cl.Name) {
							nullable = "NO"
						}
						out = append(out, []types.Value{s(expr.CurrentDatabase), s(nsName(m.Name)), s(relName(m.Name)), s(cl.Name), i(int64(k + 1)), def, s(nullable), s(cl.Type.SQLName())})
					}
				}
				return out, nil
			},
		},
		"svv_external_tables": {
			cols: []types.Column{col("schemaname", tStr), col("tablename", tStr), col("location", tStr), col("input_format", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					if m.External != nil {
						out = append(out, []types.Value{s(nsName(m.Name)), s(relName(m.Name)), s(m.External.Location), s(m.External.Format)})
					}
				}
				return out, nil
			},
		},
		"stl_load_errors": {
			cols: []types.Column{col("userid", tInt), col("slice", tInt), col("tbl", tInt), col("starttime", tTS), col("session", tInt),
				col("query", tInt), col("filename", tStr), col("line_number", tInt), col("colname", tStr), col("type", tStr),
				col("col_length", tStr), col("position", tInt), col("raw_line", tStr), col("raw_field_value", tStr),
				col("err_code", tInt), col("err_reason", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				e := c.s.e
				e.loadErrs.mu.Lock()
				errs := append([]LoadError(nil), e.loadErrs.rows...)
				e.loadErrs.mu.Unlock()
				var out [][]types.Value
				for _, le := range errs {
					out = append(out, []types.Value{i(100), i(0), i(tableOID(le.Table)), types.TimestampValue(types.TimeToMicros(le.Time)), i(1),
						i(le.Query), s(le.File), i(int64(le.Line)), s(le.Column), s(le.Type), s(""), i(int64(le.Position)),
						s(le.RawLine), s(le.RawField), i(int64(le.Code)), s(le.Reason)})
				}
				return out, nil
			},
		},
		"stl_query": {
			cols: []types.Column{col("userid", tInt), col("query", tStr), col("label", tStr), col("pid", tInt), col("database", tStr),
				col("querytxt", tStr), col("starttime", tTS), col("endtime", tTS), col("aborted", tInt), col("elapsed", tInt),
				col("rows", tInt), col("result_cache_hit", tBool), col("queue", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, q := range c.s.e.History() {
					if !c.seesAllLogs() && q.User != c.s.User() {
						continue // users see their own queries
					}
					aborted := int64(0)
					if q.Error != "" {
						aborted = 1
					}
					start := types.TimeToMicros(q.Started.UTC())
					label := q.Queue
					if label == "" {
						label = "default"
					}
					uid := c.res.userID(q.User)
					if uid == 0 {
						uid = catalog.BootstrapID
					}
					out = append(out, []types.Value{i(uid), s(q.ID), s(label), i(1), s(expr.CurrentDatabase), s(truncate(q.SQL, 4000)),
						types.TimestampValue(start), types.TimestampValue(start + q.Elapsed.Microseconds()), i(aborted),
						i(q.Elapsed.Microseconds()), i(int64(q.Rows)), b(q.CacheHit), s(q.Queue)})
				}
				return out, nil
			},
		},
	}
	// aliases
	for _, n := range []string{"pg_namespace", "pg_class", "pg_attribute", "pg_type", "pg_database", "pg_user", "pg_roles", "pg_tables",
		"pg_views", "pg_settings", "pg_description", "pg_index", "pg_proc", "pg_attrdef", "pg_constraint", "pg_table_def", "pg_collation", "pg_inherits"} {
		sysTables["pg_catalog."+n] = sysTables[n]
	}
	sysTables["svl_qlog"] = sysTables["stl_query"]
	sysTables["sys_query_history"] = sysTables["stl_query"]
	sysTables["sys_load_error_detail"] = sysTables["stl_load_errors"]
	sysTables["pg_catalog.svv_table_info"] = sysTables["svv_table_info"]
}

func viewSQL(m *catalog.Manifest) string {
	switch {
	case m.View != nil:
		return m.View.SQL
	case m.MV != nil:
		return m.MV.SQL
	}
	return ""
}

func intArray(ns []int) string {
	parts := make([]string, len(ns))
	for k, n := range ns {
		parts[k] = fmt.Sprint(n)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

type constraintInfo struct {
	name, table, kind string // kind: PRIMARY KEY, UNIQUE, FOREIGN KEY
	cols              []string
	colNums           []int
	refTable          string
	refNums           []int
}

func constraintsOf(c *sysContext) []constraintInfo {
	var out []constraintInfo
	byName := map[string]*catalog.Manifest{}
	for _, m := range c.tables {
		byName[m.Name] = m
	}
	nums := func(m *catalog.Manifest, cols []string) []int {
		var r []int
		if m == nil {
			return r
		}
		for _, cn := range cols {
			r = append(r, m.Schema.Index(cn)+1)
		}
		return r
	}
	for _, m := range c.tables {
		cs := m.Constraints
		if cs == nil {
			continue
		}
		if len(cs.PrimaryKey) > 0 {
			out = append(out, constraintInfo{name: m.Name + "_pkey", table: m.Name, kind: "PRIMARY KEY", cols: cs.PrimaryKey, colNums: nums(m, cs.PrimaryKey)})
		}
		for k, u := range cs.Unique {
			out = append(out, constraintInfo{name: fmt.Sprintf("%s_%s_key%d", m.Name, strings.Join(u, "_"), k), table: m.Name, kind: "UNIQUE", cols: u, colNums: nums(m, u)})
		}
		for k, fk := range cs.ForeignKeys {
			ref := byName[fk.RefTable]
			refCols := fk.RefCols
			if len(refCols) == 0 && ref != nil && ref.Constraints != nil {
				refCols = ref.Constraints.PrimaryKey
			}
			out = append(out, constraintInfo{name: fmt.Sprintf("%s_%s_fkey%d", m.Name, strings.Join(fk.Cols, "_"), k), table: m.Name,
				kind: "FOREIGN KEY", cols: fk.Cols, colNums: nums(m, fk.Cols), refTable: fk.RefTable, refNums: nums(ref, refCols)})
		}
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].name < out[b].name })
	return out
}

// settingsList returns the session's parameters and engine settings.
func settingsList(s *Session) [][2]string {
	var out [][2]string
	for k, v := range s.Params {
		out = append(out, [2]string{k, v})
	}
	st := s.Settings
	out = append(out, [2]string{"enable_result_cache_for_session", onOff(st.ResultCache)}, [2]string{"join_reorder", onOff(st.JoinReorder)},
		[2]string{"codegen", onOff(st.Codegen)}, [2]string{"mv_rewrite", onOff(st.MVRewrite)}, [2]string{"query_group", st.Queue},
		[2]string{"query_memory", fmt.Sprint(st.MemBudget)})
	sort.Slice(out, func(a, b int) bool { return out[a][0] < out[b][0] })
	return out
}

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

// IsSystemTable reports whether name is a system table or catalog view.
func IsSystemTable(name string) bool {
	_, ok := sysTables[strings.ToLower(name)]
	return ok
}

// systemTable builds the virtual manifest of a system table.
func (v *txView) systemTable(ctx context.Context, name string) (*catalog.Manifest, bool, error) {
	st, ok := sysTables[strings.ToLower(name)]
	if !ok || v.s == nil {
		return nil, false, nil
	}
	if v.sys == nil {
		v.sys = &sysContext{s: v.s, res: &txView{snap: v.snap, tx: v.tx}}
	}
	if err := v.sys.load(ctx); err != nil {
		return nil, true, err
	}
	rows, err := st.rows(ctx, v.sys)
	if err != nil {
		return nil, true, err
	}
	return &catalog.Manifest{Name: name, Schema: types.Schema{Cols: st.cols}, DistStyle: catalog.DistAll, Virtual: true, Rows: rows}, true, nil
}
