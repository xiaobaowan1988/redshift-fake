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
		if id := tx.view().userID(tx.user); tx.user != "" && tx.user != BootstrapUser && id != 0 {
			if err := tx.secMutate(func(sec *catalog.Security) error {
				sec.Owners[catalog.ObjectKey("schema", name)] = id
				return nil
			}); err != nil {
				return nil, err
			}
		}
		tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
			if c.Schemas[name] {
				return fmt.Errorf("schema %q already exists", name)
			}
			if c.Schemas == nil {
				c.Schemas = map[string]bool{}
			}
			c.Schemas[name] = true
			if st.External != "" {
				if c.ExternalSchemas == nil {
					c.ExternalSchemas = map[string]catalog.ExternalSchema{}
				}
				c.ExternalSchemas[name] = catalog.ExternalSchema{Source: st.External, Database: st.ExternalDB}
			}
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
				dropped := t.name
				tx.secMaybe(func(sec *catalog.Security) { sec.DropObject("table", dropped) })
			}
			if tx.schemas == nil {
				tx.schemas = map[string]bool{}
			}
			tx.schemas[name] = false
			tx.secMaybe(func(sec *catalog.Security) {
				sec.DropObject("schema", name)
				out := sec.DefaultPrivs[:0]
				for _, d := range sec.DefaultPrivs {
					if d.Schema != name {
						out = append(out, d)
					}
				}
				sec.DefaultPrivs = out
			})
			tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
				delete(c.Schemas, name)
				delete(c.ExternalSchemas, name)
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
	return v.funcByKey(catalog.FuncKey(name, n))
}

// Procedure returns procedure name with n IN / INOUT parameters.
func (v *txView) Procedure(name string, n int) *catalog.FuncDef {
	return v.funcByKey(catalog.ProcKey(name, n))
}

func (v *txView) funcByKey(key string) *catalog.FuncDef {
	if v.tx != nil {
		if f, ok := v.tx.funcs[key]; ok {
			return f
		}
	}
	return v.snap.Cat.Functions[key]
}

// funcKeys lists the keys of the functions (or procedures) named name.
func (v *txView) funcKeys(name string, procs bool) []string {
	prefix := catalog.FuncKey(name, 0)
	prefix = prefix[:len(prefix)-1]
	if procs {
		prefix = "proc:" + prefix
	}
	set := map[string]bool{}
	for k, f := range v.snap.Cat.Functions {
		set[k] = f != nil
	}
	if v.tx != nil {
		for k, f := range v.tx.funcs {
			set[k] = f != nil
		}
	}
	var out []string
	for k, ok := range set {
		if ok && strings.HasPrefix(k, prefix) && !strings.Contains(k[len(prefix):], "/") {
			out = append(out, k)
		}
	}
	return out
}

func (s *Session) createFunction(ctx context.Context, st *sql.CreateFunction) (*types.Result, error) {
	def := &catalog.FuncDef{Name: st.Name, ArgTypes: st.ArgTypes, Ret: st.Ret, Volatile: st.Volatile,
		ArgNames: st.ArgNames, ArgModes: st.ArgModes, Procedure: st.Procedure, SecurityDefiner: st.SecurityDefiner}
	key := catalog.FuncKey(st.Name, len(st.ArgTypes))
	what := "FUNCTION"
	switch {
	case st.Procedure:
		def.Language, def.Body, what = "plpgsql", st.Body, "PROCEDURE"
		key = catalog.ProcKey(st.Name, def.InArgs())
	case st.Language == "plpythonu":
		def.Language, def.Body = "plpythonu", st.Body
		if _, err := types.ParseType(st.Ret); err != nil {
			return nil, err
		}
	default:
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
		def.Body = body
	}
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		prev := tx.view().funcByKey(key)
		if !st.Replace && prev != nil {
			return nil, fmt.Errorf("%s %s already exists with the same argument types", strings.ToLower(what), st.Name)
		}
		if prev != nil {
			def.OwnerID = prev.OwnerID // OR REPLACE keeps the owner and privileges
		} else {
			if id := tx.view().userID(tx.user); tx.user != BootstrapUser && id != catalog.BootstrapID {
				def.OwnerID = id
			}
			kind := "function"
			if st.Procedure {
				kind = "procedure"
			}
			if err := tx.applyDefaultPrivs(kind, strings.TrimPrefix(key, "proc:"), "public", tx.user); err != nil {
				return nil, err
			}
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
		return msg("CREATE %s", what), nil
	})
}

// dropFunctions drops functions (or procedures: st.What "procedure").
// Names are name/arity; arity -1 (no argument list) drops the only
// overload.
func (s *Session) dropFunctions(ctx context.Context, st *sql.Drop) (*types.Result, error) {
	procs := st.What == "procedure"
	what := "FUNCTION"
	if procs {
		what = "PROCEDURE"
	}
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		for _, nk := range st.Names {
			name, ar, ok := strings.Cut(nk, "/")
			n := -1
			if ok {
				fmt.Sscanf(ar, "%d", &n)
			}
			key := ""
			if n >= 0 {
				key = catalog.FuncKey(name, n)
				if procs {
					key = catalog.ProcKey(name, n)
				}
				if tx.view().funcByKey(key) == nil {
					key = ""
				}
			}
			if key == "" {
				// an argument list counting OUT parameters, or none: the
				// only overload of that name
				if keys := tx.view().funcKeys(name, procs); len(keys) == 1 {
					key = keys[0]
				} else if len(keys) > 1 {
					return nil, fmt.Errorf("%s name %q is not unique", strings.ToLower(what), name)
				}
			}
			if key == "" {
				if st.IfExists {
					continue
				}
				return nil, fmt.Errorf("%s %s does not exist", strings.ToLower(what), name)
			}
			if tx.funcs == nil {
				tx.funcs = map[string]*catalog.FuncDef{}
			}
			tx.funcs[key] = nil
			k := key
			kind := "function"
			if procs {
				kind = "procedure"
			}
			tx.secMaybe(func(sec *catalog.Security) { sec.DropObject(kind, strings.TrimPrefix(k, "proc:")) })
			tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
				delete(c.Functions, k)
				return nil
			})
		}
		return msg("DROP %s", what), nil
	})
}

// renameSchema renames a user schema and moves its tables, views and
// materialized views.
func (s *Session) renameSchema(ctx context.Context, st *sql.RenameSchema) (*types.Result, error) {
	old, nw := st.Name, st.NewName
	switch old {
	case "public", "pg_catalog", "information_schema":
		return nil, fmt.Errorf("cannot rename schema %s", old)
	}
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		if !tx.hasSchema(old) {
			return nil, fmt.Errorf("schema %q does not exist", old)
		}
		if tx.hasSchema(nw) || nw == "public" {
			return nil, fmt.Errorf("schema %q already exists", nw)
		}
		if tx.schemas == nil {
			tx.schemas = map[string]bool{}
		}
		tx.schemas[nw] = true
		for _, n := range tx.view().names() {
			if !strings.HasPrefix(n, old+".") {
				continue
			}
			t, err := tx.table(ctx, n)
			if err != nil {
				return nil, err
			}
			if _, err := s.alterOne(ctx, tx, t, sql.AlterOp{Kind: sql.AlterRenameTable, NewName: nw + "." + strings.TrimPrefix(n, old+".")}); err != nil {
				return nil, err
			}
		}
		tx.schemas[old] = false
		tx.secMaybe(func(sec *catalog.Security) {
			sec.RenameObject("schema", old, nw)
			for i := range sec.DefaultPrivs {
				if sec.DefaultPrivs[i].Schema == old {
					sec.DefaultPrivs[i].Schema = nw
				}
			}
		})
		tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
			if !c.Schemas[old] {
				return fmt.Errorf("schema %q does not exist", old)
			}
			delete(c.Schemas, old)
			c.Schemas[nw] = true
			if es, ok := c.ExternalSchemas[old]; ok {
				delete(c.ExternalSchemas, old)
				c.ExternalSchemas[nw] = es
			}
			return nil
		})
		return msg("ALTER SCHEMA"), nil
	})
}
