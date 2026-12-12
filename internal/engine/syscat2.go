package engine

import (
	"context"
	"sort"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// The SVV_ALL_* / SVV_REDSHIFT_* metadata views, SVV_EXTERNAL_SCHEMAS and
// the STV_TBL_PERM / STV_RECENTS state tables.

// allSchemas lists every schema: the system schemas, public and the user
// schemas, with the external source of external schemas.
func (c *sysContext) allSchemas() []string {
	out := []string{"information_schema", "pg_catalog", "public"}
	for _, sc := range c.userSchemas() {
		if sc != "public" {
			out = append(out, sc)
		}
	}
	sort.Strings(out)
	return out
}

func (c *sysContext) externalSchemas() map[string]catalog.ExternalSchema {
	if c.res.snap == nil {
		return nil
	}
	return c.res.snap.Cat.ExternalSchemas
}

func schemaRows(c *sysContext, withSource bool) [][]types.Value {
	ext := c.externalSchemas()
	var out [][]types.Value
	for _, sc := range c.allSchemas() {
		kind, src := "local", null(tStr)
		if es, ok := ext[sc]; ok {
			kind = "external"
			if es.Database != "" {
				src = s(es.Database)
			}
		}
		row := []types.Value{s(expr.CurrentDatabase), s(sc), i(100), s(kind), null(tStr)}
		if withSource {
			row = append(row, src)
		}
		out = append(out, append(row, null(tStr)))
	}
	return out
}

func tableRows(c *sysContext, includeExternal bool) [][]types.Value {
	var out [][]types.Value
	for _, m := range c.tables {
		if m.External != nil && !includeExternal {
			continue
		}
		out = append(out, []types.Value{s(expr.CurrentDatabase), s(nsName(m.Name)), s(relName(m.Name)),
			s(strings.TrimPrefix(tableType(m), "BASE ")), null(tStr), null(tStr)})
	}
	return out
}

func columnRows(c *sysContext, includeExternal bool) [][]types.Value {
	var out [][]types.Value
	for _, m := range c.tables {
		if m.External != nil && !includeExternal {
			continue
		}
		for k, cl := range m.Schema.Cols {
			def := null(tStr)
			if d, ok := defaultOf(m, cl.Name); ok {
				def = s(d)
			}
			nullable := "YES"
			if m.Constraints.IsNotNull(cl.Name) {
				nullable = "NO"
			}
			prec, scale := null(tInt), null(tInt)
			switch cl.Type {
			case types.Int64:
				prec, scale = i(64), i(0)
			case types.Float64:
				prec = i(53)
			}
			out = append(out, []types.Value{s(expr.CurrentDatabase), s(nsName(m.Name)), s(relName(m.Name)), s(cl.Name),
				i(int64(k + 1)), def, s(nullable), s(cl.Type.SQLName()), null(tInt), prec, scale, null(tStr)})
		}
	}
	return out
}

func init() {
	schemaCols := []types.Column{col("database_name", tStr), col("schema_name", tStr), col("schema_owner", tInt), col("schema_type", tStr),
		col("schema_acl", tStr)}
	tableCols := []types.Column{col("database_name", tStr), col("schema_name", tStr), col("table_name", tStr), col("table_type", tStr),
		col("table_acl", tStr), col("remarks", tStr)}
	columnCols := []types.Column{col("database_name", tStr), col("schema_name", tStr), col("table_name", tStr), col("column_name", tStr),
		col("ordinal_position", tInt), col("column_default", tStr), col("is_nullable", tStr), col("data_type", tStr),
		col("character_maximum_length", tInt), col("numeric_precision", tInt), col("numeric_scale", tInt), col("remarks", tStr)}
	with := func(cols []types.Column, extra ...types.Column) []types.Column {
		return append(append([]types.Column{}, cols...), extra...)
	}
	add := map[string]*sysTable{
		"svv_all_schemas": {
			cols: with(schemaCols, col("source_database", tStr), col("schema_option", tStr)),
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) { return schemaRows(c, true), nil },
		},
		"svv_redshift_schemas": {
			cols: with(schemaCols, col("schema_option", tStr)),
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, r := range schemaRows(c, false) {
					if r[3].S == "local" {
						out = append(out, r)
					}
				}
				return out, nil
			},
		},
		"svv_all_tables": {
			cols: tableCols,
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) { return tableRows(c, true), nil },
		},
		"svv_redshift_tables": {
			cols: tableCols,
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) { return tableRows(c, false), nil },
		},
		"svv_all_columns": {
			cols: columnCols,
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) { return columnRows(c, true), nil },
		},
		"svv_redshift_columns": {
			cols: columnCols,
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) { return columnRows(c, false), nil },
		},
		"svv_redshift_databases": {
			cols: []types.Column{col("database_name", tStr), col("database_owner", tInt), col("database_type", tStr),
				col("database_acl", tStr), col("database_options", tStr), col("database_isolation_level", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				return [][]types.Value{{s(expr.CurrentDatabase), i(100), s("local"), null(tStr), null(tStr), s("Snapshot Isolation")}}, nil
			},
		},
		"svv_external_schemas": {
			cols: []types.Column{col("esoid", tInt), col("eskind", tInt), col("schemaname", tStr), col("esowner", tInt),
				col("databasename", tStr), col("esoptions", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				ext := c.externalSchemas()
				names := make([]string, 0, len(ext))
				for n := range ext {
					names = append(names, n)
				}
				sort.Strings(names)
				for _, n := range names {
					es := ext[n]
					kind := int64(1) // data catalog
					switch strings.ToLower(es.Source) {
					case "hive metastore", "hive":
						kind = 2
					case "postgres":
						kind = 3
					case "redshift":
						kind = 6
					case "mysql":
						kind = 7
					}
					out = append(out, []types.Value{i(nsOID(n)), i(kind), s(n), i(100), s(es.Database), null(tStr)})
				}
				return out, nil
			},
		},
		"stv_tbl_perm": {
			cols: []types.Column{col("slice", tInt), col("id", tInt), col("name", tStr), col("rows", tInt), col("sorted_rows", tInt),
				col("temp", tInt), col("db_id", tInt), col("insert_pristine", tInt), col("delete_pristine", tInt),
				col("backup", tInt), col("dist_style", tInt), col("block_count", tInt)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, m := range c.tables {
					if m.View != nil || m.MV != nil || m.External != nil {
						continue
					}
					perSlice := map[int][2]int64{}
					for _, f := range m.Files {
						v := perSlice[f.Bucket]
						v[0] += f.Live()
						v[1]++
						perSlice[f.Bucket] = v
					}
					if len(perSlice) == 0 {
						perSlice[0] = [2]int64{}
					}
					slices := make([]int, 0, len(perSlice))
					for sl := range perSlice {
						slices = append(slices, sl)
					}
					sort.Ints(slices)
					dist := int64(0)
					switch strings.ToLower(m.DistStyle) {
					case "key":
						dist = 1
					case "all":
						dist = 8
					case "auto":
						dist = 10
					}
					if m.DistKey != "" {
						dist = 1
					}
					temp := int64(0)
					if strings.HasPrefix(nsName(m.Name), "pg_temp") {
						temp = 1
					}
					for _, sl := range slices {
						v := perSlice[sl]
						out = append(out, []types.Value{i(int64(sl)), i(tableOID(m.Name)), s(relName(m.Name)), i(v[0]), i(v[0]),
							i(temp), i(1), i(0), i(0), i(1), i(dist), i(v[1])})
					}
				}
				return out, nil
			},
		},
		"stv_recents": {
			cols: []types.Column{col("userid", tInt), col("status", tStr), col("starttime", tTS), col("duration", tInt),
				col("user_name", tStr), col("db_name", tStr), col("query", tStr), col("pid", tInt)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, q := range c.s.e.History() {
					out = append(out, []types.Value{i(100), s("Done"), types.TimestampValue(types.TimeToMicros(q.Started.UTC())),
						i(q.Elapsed.Microseconds()), s(expr.CurrentUser), s(expr.CurrentDatabase), s(truncate(q.SQL, 600)), i(1)})
				}
				return out, nil
			},
		},
	}
	for k, v := range add {
		sysTables[k] = v
	}
}
