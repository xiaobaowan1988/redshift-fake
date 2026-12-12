package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Schemas, search_path resolution and SQL user-defined functions.

// searchPath returns the user schemas of the session's search_path.
func (s *Session) searchPath() []string {
	var out []string
	for _, p := range strings.Split(s.Params["search_path"], ",") {
		p = strings.ToLower(strings.Trim(strings.TrimSpace(p), `"'`))
		switch p {
		case "", "$user", "public", "pg_catalog":
			continue
		}
		out = append(out, p)
	}
	return out
}

// hasSchema reports whether a user schema exists in the transaction.
func (tx *txState) hasSchema(name string) bool {
	if v, ok := tx.schemas[name]; ok {
		return v
	}
	return tx.snap.HasSchema(name)
}

// exists reports whether a local table (any kind) exists.
func (tx *txState) exists(name string) bool {
	if t, ok := tx.tables[name]; ok {
		return t.m != nil
	}
	return tx.snap.ManifestKey(name) != ""
}

// resolve maps an unqualified name to schema.name when the table is not
// in public but in a schema of the search_path.
func (tx *txState) resolve(name string) string {
	return resolveName(name, tx.path, func(n string) bool { return tx.exists(n) })
}

func (v *txView) resolve(name string) string {
	var path []string
	switch {
	case v.tx != nil:
		path = v.tx.path
	case v.s != nil:
		path = v.s.searchPath()
	}
	if len(path) == 0 {
		return name
	}
	return resolveName(name, path, func(n string) bool {
		if v.tx != nil {
			return v.tx.exists(n)
		}
		return v.snap.ManifestKey(n) != ""
	})
}

func resolveName(name string, path []string, exists func(string) bool) string {
	if strings.Contains(name, ".") || len(path) == 0 || exists(name) {
		return name
	}
	for _, sc := range path {
		if q := sc + "." + name; exists(q) {
			return q
		}
	}
	return name
}

// schemaOf splits a catalog name into schema and relation.
func schemaOf(name string) (string, string) {
	if sc, rel, ok := strings.Cut(name, "."); ok {
		return sc, rel
	}
	return "public", name
}

// qualifyNew names a table being created: schema-qualified names need an
// existing schema; unqualified names go to the first schema of the
// search_path.
func (s *Session) qualifyNew(tx *txState, name string) (string, error) {
	if sc, rel, ok := strings.Cut(name, "."); ok {
		if sc == "public" {
			return rel, nil
		}
		if !tx.hasSchema(sc) {
			if _, mounted := tx.snap.Cat.Databases[sc]; mounted {
				return "", errors.New("cannot create tables in another database")
			}
			return "", fmt.Errorf("schema %q does not exist", sc)
		}
		return name, nil
	}
	for _, sc := range tx.path {
		if tx.hasSchema(sc) {
			return sc + "." + name, nil
		}
	}
	return name, nil
}

func (s *Session) createSchema(ctx context.Context, st *sql.CreateSchema) (*types.Result, error) {
	name := strings.ToLower(st.Name)
	switch name {
	case "public", "pg_catalog", "information_schema":
		if st.IfNotExists {
			return msg("CREATE SCHEMA"), nil
		}
		return nil, fmt.Errorf("schema %q already exists", name)
	}
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		if tx.hasSchema(name) {
			if st.IfNotExists {
				return msg("CREATE SCHEMA"), nil
			}
			return nil, fmt.Errorf("schema %q already exists", name)
		}
		if tx.schemas == nil {
			tx.schemas = map[string]bool{}
		}
		tx.schemas[name] = true
		tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
			if c.Schemas[name] {
				return fmt.Errorf("schema %q already exists", name)
			}
			if c.Schemas == nil {
				c.Schemas = map[string]bool{}
			}
			c.Schemas[name] = true
			return nil
		})
		return msg("CREATE SCHEMA"), nil
	})
}

func (s *Session) dropSchemas(ctx context.Context, st *sql.Drop) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		for _, name := range st.Names {
			name = strings.ToLower(name)
			if !tx.hasSchema(name) {
				if st.IfExists {
					continue
				}
				return nil, fmt.Errorf("schema %q does not exist", name)
			}
			var members []string
			for _, n := range tx.view().names() {
				if strings.HasPrefix(n, name+".") {
					members = append(members, n)
				}
			}
			if len(members) > 0 && !st.Cascade {
				return nil, fmt.Errorf("cannot drop schema %s because other objects depend on it (%s); use DROP ... CASCADE", name, strings.Join(members, ", "))
			}
			for _, n := range members {
				t, err := tx.table(ctx, n)
				if err != nil {
					return nil, err
				}
				tx.drop(t)
			}
			if tx.schemas == nil {
				tx.schemas = map[string]bool{}
			}
			tx.schemas[name] = false
			tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
				delete(c.Schemas, name)
				return nil
			})
		}
		return msg("DROP SCHEMA"), nil
	})
}

// schemaNames lists the user schemas visible in the transaction.
func (v *txView) schemaNames() []string {
	set := map[string]bool{}
	for n := range v.snap.Cat.Schemas {
		set[n] = true
	}
	if v.tx != nil {
		for n, ok := range v.tx.schemas {
			set[n] = ok
		}
	}
	var out []string
	for n, ok := range set {
		if ok {
			out = append(out, n)
		}
	}
	return out
}

// ---- SQL UDFs ----

// Function implements plan.FuncResolver.
func (v *txView) Function(name string, n int) *catalog.FuncDef {
	key := catalog.FuncKey(name, n)
	if v.tx != nil {
		if f, ok := v.tx.funcs[key]; ok {
			return f
		}
	}
	return v.snap.Cat.Functions[key]
}

func (s *Session) createFunction(ctx context.Context, st *sql.CreateFunction) (*types.Result, error) {
	body := strings.TrimSpace(st.Body)
	stmt, err := sql.Parse(body)
	if err != nil {
		return nil, fmt.Errorf("invalid function body: %w", err)
	}
	sel, ok := stmt.(*sql.Select)
	if !ok || len(sel.Items) != 1 || len(sel.From) > 0 || sel.Items[0].Star {
		return nil, errors.New("a SQL function body must be a single SELECT of one expression without FROM")
	}
	for _, r := range sql.ScanParams(body) {
		if r.N > len(st.ArgTypes) {
			return nil, fmt.Errorf("function body refers to $%d but the function has %d arguments", r.N, len(st.ArgTypes))
		}
	}
	def := &catalog.FuncDef{Name: st.Name, ArgTypes: st.ArgTypes, Ret: st.Ret, Body: body, Volatile: st.Volatile}
	key := catalog.FuncKey(st.Name, len(st.ArgTypes))
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		if !st.Replace && tx.view().Function(st.Name, len(st.ArgTypes)) != nil {
			return nil, fmt.Errorf("function %s already exists with the same argument types", st.Name)
		}
		if tx.funcs == nil {
			tx.funcs = map[string]*catalog.FuncDef{}
		}
		tx.funcs[key] = def
		tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
			if c.Functions == nil {
				c.Functions = map[string]*catalog.FuncDef{}
			}
			c.Functions[key] = def
			return nil
		})
		return msg("CREATE FUNCTION"), nil
	})
}

func (s *Session) dropFunctions(ctx context.Context, st *sql.Drop) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		for _, key := range st.Names {
			name, _, _ := strings.Cut(key, "/")
			if !strings.Contains(key, "/") {
				key += "/0"
			}
			var n int
			fmt.Sscanf(key[strings.LastIndex(key, "/")+1:], "%d", &n)
			if tx.view().Function(name, n) == nil {
				if st.IfExists {
					continue
				}
				return nil, fmt.Errorf("function %s does not exist", name)
			}
			if tx.funcs == nil {
				tx.funcs = map[string]*catalog.FuncDef{}
			}
			tx.funcs[key] = nil
			k := key
			tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
				delete(c.Functions, k)
				return nil
			})
		}
		return msg("DROP FUNCTION"), nil
	})
}
