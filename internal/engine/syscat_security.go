package engine

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Users, groups, roles and privileges in the system catalog: PG_USER,
// PG_GROUP, SVL_USER_INFO, SVV_ROLES, SVV_*_PRIVILEGES, ACL columns and
// object owners.

// rdsdbID is the internal rdsdb superuser's usesysid.
const rdsdbID = 1

// sysUser is a row of PG_USER.
type sysUser struct {
	name                     string
	id                       int64
	createdb, super, catupd  bool
	validUntil               string
	config                   map[string]string
	connLimit, sessionTimout int64
	syslog                   string
}

// users lists rdsdb, the bootstrap superuser and the catalog users.
func (c *sysContext) users() []sysUser {
	out := []sysUser{
		{name: "rdsdb", id: rdsdbID, createdb: true, super: true, catupd: true, syslog: "UNRESTRICTED"},
		{name: BootstrapUser, id: catalog.BootstrapID, createdb: true, super: true, syslog: "UNRESTRICTED"},
	}
	sec := c.res.security()
	for _, n := range sortedKeys(sec.Users) {
		u := sec.Users[n]
		if n == BootstrapUser {
			continue
		}
		sl := u.SyslogAccess
		if sl == "" {
			sl = "RESTRICTED"
			if u.Superuser {
				sl = "UNRESTRICTED"
			}
		}
		out = append(out, sysUser{name: u.Name, id: u.ID, createdb: u.CreateDB || u.Superuser, super: u.Superuser,
			validUntil: u.ValidUntil, config: u.Config, connLimit: u.ConnLimit, sessionTimout: u.SessionTimout, syslog: sl})
	}
	return out
}

func configArray(m map[string]string) types.Value {
	if len(m) == 0 {
		return null(tStr)
	}
	var kv []string
	for _, k := range sortedKeys(m) {
		kv = append(kv, `"`+k+"="+m[k]+`"`)
	}
	return s("{" + strings.Join(kv, ",") + "}")
}

func validUntil(v string) types.Value {
	if v == "" {
		return null(tTS)
	}
	if strings.EqualFold(v, "infinity") {
		return null(tTS)
	}
	us, err := types.ParseTimestamp(v)
	if err != nil {
		return null(tTS)
	}
	return types.Value{Type: types.Timestamp, I: us}
}

// identity describes a grantee: its id, name and type (user, group, role
// or public).
func identity(sec *catalog.Security, name, kind string) (int64, string, string) {
	switch kind {
	case catalog.GranteePublic, "":
		return 0, "public", "public"
	case catalog.GranteeGroup:
		if g := sec.Groups[name]; g != nil {
			return g.ID, name, "group"
		}
		return 0, name, "group"
	case catalog.GranteeRole:
		if r := sec.Roles[name]; r != nil {
			return r.ID, name, "role"
		}
		return 0, name, "role"
	}
	if name == BootstrapUser {
		return catalog.BootstrapID, name, "user"
	}
	if u := sec.Users[name]; u != nil {
		return u.ID, name, "user"
	}
	return 0, name, "user"
}

// grantsOf returns the grants of one object kind, in a stable order.
func grantsOf(sec *catalog.Security, kinds ...string) []catalog.Grant {
	var out []catalog.Grant
	for _, g := range sec.Grants {
		for _, k := range kinds {
			if g.Kind == k {
				out = append(out, g)
			}
		}
	}
	sort.SliceStable(out, func(a, b int) bool {
		x, y := out[a], out[b]
		if x.Object != y.Object {
			return x.Object < y.Object
		}
		if x.Grantee != y.Grantee {
			return x.Grantee < y.Grantee
		}
		return x.Privilege < y.Privilege
	})
	return out
}

// aclLetters maps privileges to ACL item letters.
var aclLetters = map[string]string{
	"SELECT": "r", "INSERT": "a", "UPDATE": "w", "DELETE": "d", "RULE": "R", "REFERENCES": "x", "TRIGGER": "t",
	"DROP": "D", "TRUNCATE": "P", "ALTER": "A", "EXECUTE": "X", "USAGE": "U", "CREATE": "C", "TEMP": "T",
}

var aclOrder = "arwdRxtDPAXUCT"

// ownerACL is the implicit set of an owner's privileges per object kind.
var ownerACL = map[string]string{
	"table": "arwdRxtDPA", "schema": "UC", "database": "CT", "function": "X", "procedure": "X", "language": "U",
}

// acl renders an object's ACL ("{grantee=privs/grantor,...}"): NULL when
// nothing was granted, as in PostgreSQL.
func (c *sysContext) acl(kind, object string, ownerID int64) types.Value {
	sec := c.res.security()
	type key struct{ grantee, grantor string }
	items := map[key]map[byte]bool{}
	var order []key
	for _, g := range sec.Grants {
		if g.Kind != kind || g.Object != object || g.Column != "" {
			continue
		}
		name := g.Grantee
		switch g.GKind {
		case catalog.GranteePublic, "":
			name = ""
		case catalog.GranteeGroup:
			name = "group " + g.Grantee
		case catalog.GranteeRole:
			name = "role " + g.Grantee
		}
		grantor := g.Grantor
		if grantor == "" {
			grantor = c.res.userName(ownerID)
		}
		k := key{name, grantor}
		if items[k] == nil {
			items[k] = map[byte]bool{}
			order = append(order, k)
		}
		l := aclLetters[g.Privilege]
		if l == "" {
			continue
		}
		items[k][l[0]] = true
		if g.Grantable {
			items[k]['*'+l[0]] = true // marker: grantable
		}
	}
	if len(order) == 0 {
		return null(tStr)
	}
	owner := c.res.userName(ownerID)
	parts := []string{owner + "=" + ownerACL[kind] + "/" + owner}
	for _, k := range order {
		var sb strings.Builder
		for _, l := range []byte(aclOrder) {
			if items[k][l] {
				sb.WriteByte(l)
				if items[k]['*'+l] {
					sb.WriteByte('*')
				}
			}
		}
		parts = append(parts, k.grantee+"="+sb.String()+"/"+k.grantor)
	}
	return s("{" + strings.Join(parts, ",") + "}")
}

// seesAllLogs reports whether the session user sees every user's rows in
// the STL / SVL / SYS log views: superusers and users with SYSLOG ACCESS
// UNRESTRICTED.
func (c *sysContext) seesAllLogs() bool {
	user := c.s.User()
	if c.res.superuser(user) {
		return true
	}
	u := c.res.security().Users[user]
	return u == nil || strings.EqualFold(u.SyslogAccess, "unrestricted")
}

// tableOwner is a table's owner usesysid.
func tableOwner(m *catalog.Manifest) int64 {
	if m.OwnerID == 0 {
		return catalog.BootstrapID
	}
	return m.OwnerID
}

// objectOwner is the owner usesysid of a schema or database.
func (c *sysContext) objectOwner(kind, name string) int64 {
	switch {
	case kind == "schema" && (name == "pg_catalog" || name == "information_schema"):
		return rdsdbID
	}
	return c.res.security().OwnerID(kind, name)
}

// funcParts splits a "name/arity" function key.
func funcParts(key string) (string, string) {
	n, a, _ := strings.Cut(key, "/")
	return n, a
}

func (c *sysContext) funcArgs(kind, key string) string {
	k := key
	if kind == "procedure" {
		k = "proc:" + key
	}
	if f := c.res.funcByKey(k); f != nil {
		return strings.Join(f.ArgTypes, ", ")
	}
	return ""
}

func init() {
	privCols := func(lead ...types.Column) []types.Column {
		return append(lead, col("privilege_type", tStr), col("identity_id", tInt), col("identity_name", tStr),
			col("identity_type", tStr), col("admin_option", tBool))
	}
	idRow := func(sec *catalog.Security, g catalog.Grant) []types.Value {
		id, n, t := identity(sec, g.Grantee, g.GKind)
		return []types.Value{s(strings.ToUpper(g.Privilege)), i(id), s(n), s(t), b(g.Grantable)}
	}
	add := map[string]*sysTable{
		"pg_user": {
			cols: []types.Column{col("usename", tStr), col("usesysid", tInt), col("usecreatedb", tBool), col("usesuper", tBool),
				col("usecatupd", tBool), col("passwd", tStr), col("valuntil", tTS), col("useconfig", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, u := range c.users() {
					out = append(out, []types.Value{s(u.name), i(u.id), b(u.createdb), b(u.super), b(u.catupd), s("********"),
						validUntil(u.validUntil), configArray(u.config)})
				}
				return out, nil
			},
		},
		"pg_user_info": {
			cols: []types.Column{col("usename", tStr), col("usesysid", tInt), col("usecreatedb", tBool), col("usesuper", tBool),
				col("usecatupd", tBool), col("passwd", tStr), col("valuntil", tTS), col("useconfig", tStr), col("useconnlimit", tStr),
				col("usesessiontimeout", tInt)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, u := range c.users() {
					limit := "UNLIMITED"
					if u.connLimit > 0 {
						limit = fmt.Sprint(u.connLimit)
					}
					out = append(out, []types.Value{s(u.name), i(u.id), b(u.createdb), b(u.super), b(u.catupd), s("********"),
						validUntil(u.validUntil), configArray(u.config), s(limit), i(u.sessionTimout)})
				}
				return out, nil
			},
		},
		"svl_user_info": {
			cols: []types.Column{col("usename", tStr), col("usesysid", tInt), col("usecreatedb", tBool), col("usesuper", tBool),
				col("usecatupd", tBool), col("useconnlimit", tStr), col("syslogaccess", tStr), col("last_ddl_ts", tTS),
				col("sessiontimeout", tInt), col("external_user_id", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, u := range c.users() {
					limit := "UNLIMITED"
					if u.connLimit > 0 {
						limit = fmt.Sprint(u.connLimit)
					}
					out = append(out, []types.Value{s(u.name), i(u.id), b(u.createdb), b(u.super), b(u.catupd), s(limit),
						s(u.syslog), null(tTS), i(u.sessionTimout), null(tStr)})
				}
				return out, nil
			},
		},
		"pg_roles": {
			cols: []types.Column{col("oid", tInt), col("rolname", tStr), col("rolsuper", tBool), col("rolinherit", tBool),
				col("rolcreaterole", tBool), col("rolcreatedb", tBool), col("rolcanlogin", tBool), col("rolconnlimit", tInt)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				var out [][]types.Value
				for _, u := range c.users() {
					limit := int64(-1)
					if u.connLimit > 0 {
						limit = u.connLimit
					}
					out = append(out, []types.Value{i(u.id), s(u.name), b(u.super), b(true), b(u.super), b(u.createdb), b(true), i(limit)})
				}
				sec := c.res.security()
				for _, n := range sortedKeys(sec.Roles) {
					r := sec.Roles[n]
					out = append(out, []types.Value{i(r.ID), s(r.Name), b(false), b(true), b(false), b(false), b(false), i(-1)})
				}
				return out, nil
			},
		},
		"pg_group": {
			cols: []types.Column{col("groname", tStr), col("grosysid", tInt), col("grolist", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, n := range sortedKeys(sec.Groups) {
					g := sec.Groups[n]
					var ids []string
					for _, m := range g.Members {
						id, _, _ := identity(sec, m, catalog.GranteeUser)
						ids = append(ids, fmt.Sprint(id))
					}
					list := null(tStr)
					if len(ids) > 0 {
						list = s("{" + strings.Join(ids, ",") + "}")
					}
					out = append(out, []types.Value{s(g.Name), i(g.ID), list})
				}
				return out, nil
			},
		},
		"svv_roles": {
			cols: []types.Column{col("role_id", tInt), col("role_name", tStr), col("role_owner", tStr), col("external_id", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, n := range sortedKeys(sec.Roles) {
					r := sec.Roles[n]
					out = append(out, []types.Value{i(r.ID), s(r.Name), s(r.Owner), null(tStr)})
				}
				return out, nil
			},
		},
		"svv_user_grants": {
			cols: []types.Column{col("user_id", tInt), col("user_name", tStr), col("role_id", tInt), col("role_name", tStr),
				col("admin_option", tBool)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, n := range sortedKeys(sec.Roles) {
					r := sec.Roles[n]
					for _, u := range r.Users {
						id, _, _ := identity(sec, u, catalog.GranteeUser)
						out = append(out, []types.Value{i(id), s(u), i(r.ID), s(r.Name), b(false)})
					}
				}
				return out, nil
			},
		},
		"svv_role_grants": {
			cols: []types.Column{col("role_id", tInt), col("role_name", tStr), col("granted_role_id", tInt), col("granted_role_name", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, n := range sortedKeys(sec.Roles) {
					r := sec.Roles[n]
					for _, to := range r.Roles {
						if tr := sec.Roles[to]; tr != nil {
							out = append(out, []types.Value{i(tr.ID), s(tr.Name), i(r.ID), s(r.Name)})
						}
					}
				}
				return out, nil
			},
		},
		"svv_system_privileges": {
			cols: []types.Column{col("system_privilege", tStr), col("identity_id", tInt), col("identity_name", tStr), col("identity_type", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, n := range sortedKeys(sec.Roles) {
					r := sec.Roles[n]
					for _, p := range r.SysPrivs {
						out = append(out, []types.Value{s(p), i(r.ID), s(r.Name), s("role")})
					}
				}
				for _, g := range grantsOf(sec, "system") {
					id, n, t := identity(sec, g.Grantee, g.GKind)
					out = append(out, []types.Value{s(g.Privilege), i(id), s(n), s(t)})
				}
				return out, nil
			},
		},
		"svv_relation_privileges": {
			cols: privCols(col("namespace_name", tStr), col("relation_name", tStr)),
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, g := range grantsOf(sec, "table") {
					if g.Column != "" {
						continue
					}
					out = append(out, append([]types.Value{s(nsName(g.Object)), s(relName(g.Object))}, idRow(sec, g)...))
				}
				return out, nil
			},
		},
		"svv_column_privileges": {
			cols: privCols(col("namespace_name", tStr), col("relation_name", tStr), col("column_name", tStr)),
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, g := range grantsOf(sec, "table") {
					if g.Column == "" {
						continue
					}
					out = append(out, append([]types.Value{s(nsName(g.Object)), s(relName(g.Object)), s(g.Column)}, idRow(sec, g)...))
				}
				return out, nil
			},
		},
		"svv_schema_privileges": {
			cols: privCols(col("namespace_name", tStr)),
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, g := range grantsOf(sec, "schema") {
					out = append(out, append([]types.Value{s(g.Object)}, idRow(sec, g)...))
				}
				return out, nil
			},
		},
		"svv_database_privileges": {
			cols: privCols(col("database_name", tStr)),
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, g := range grantsOf(sec, "database") {
					out = append(out, append([]types.Value{s(g.Object)}, idRow(sec, g)...))
				}
				return out, nil
			},
		},
		"svv_function_privileges": {
			cols: privCols(col("namespace_name", tStr), col("function_name", tStr), col("argument_types", tStr), col("function_type", tStr)),
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, g := range grantsOf(sec, "function", "procedure") {
					name, _ := funcParts(g.Object)
					out = append(out, append([]types.Value{s(nsName(name)), s(relName(name)), s(c.funcArgs(g.Kind, g.Object)), s(g.Kind)},
						idRow(sec, g)...))
				}
				return out, nil
			},
		},
		"svv_language_privileges": {
			cols: privCols(col("language_name", tStr)),
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, g := range grantsOf(sec, "language") {
					out = append(out, append([]types.Value{s(g.Object)}, idRow(sec, g)...))
				}
				return out, nil
			},
		},
		"svv_default_privileges": {
			cols: []types.Column{col("schema_name", tStr), col("object_type", tStr), col("owner_id", tInt), col("owner_name", tStr),
				col("owner_type", tStr), col("privilege_type", tStr), col("grantee_id", tInt), col("grantee_name", tStr),
				col("grantee_type", tStr), col("admin_option", tBool)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				sec := c.res.security()
				var out [][]types.Value
				for _, d := range sec.DefaultPrivs {
					sc := null(tStr)
					if d.Schema != "" {
						sc = s(d.Schema)
					}
					ownerID, ownerName := int64(0), d.Owner
					if d.Owner != "" {
						ownerID, _, _ = identity(sec, d.Owner, catalog.GranteeUser)
					}
					gid, gn, gt := identity(sec, d.Grantee, d.GKind)
					for _, p := range d.Privileges {
						out = append(out, []types.Value{sc, s(strings.ToUpper(strings.TrimSuffix(d.Kind, "s"))), i(ownerID), s(ownerName),
							s("user"), s(p), i(gid), s(gn), s(gt), b(d.Grantable)})
					}
				}
				return out, nil
			},
		},
		"pg_namespace": {
			cols: []types.Column{col("oid", tInt), col("nspname", tStr), col("nspowner", tInt), col("nspacl", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				out := [][]types.Value{
					{i(oidPgCatalog), s("pg_catalog"), i(rdsdbID), null(tStr)},
					{i(oidPublic), s("public"), i(c.objectOwner("schema", "public")), c.acl("schema", "public", c.objectOwner("schema", "public"))},
					{i(oidInfoSchema), s("information_schema"), i(rdsdbID), null(tStr)},
				}
				for _, n := range c.userSchemas() {
					o := c.objectOwner("schema", n)
					out = append(out, []types.Value{i(nsOID(n)), s(n), i(o), c.acl("schema", n, o)})
				}
				return out, nil
			},
		},
		"pg_database": {
			cols: []types.Column{col("oid", tInt), col("datname", tStr), col("datdba", tInt), col("encoding", tInt), col("datistemplate", tBool),
				col("datallowconn", tBool), col("datconnlimit", tInt), col("datacl", tStr)},
			rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
				db := expr.CurrentDatabase
				o := c.objectOwner("database", db)
				return [][]types.Value{{i(16384), s(db), i(o), i(6), b(false), b(true), i(-1), c.acl("database", db, o)}}, nil
			},
		},
	}
	// keep the existing column layouts of pg_class / pg_tables / pg_views
	// and fill in owners and ACLs
	wrap := func(name string, fix func(c *sysContext, rows [][]types.Value) [][]types.Value) {
		t := sysTables[name]
		if t == nil {
			return
		}
		inner := t.rows
		add[name] = &sysTable{cols: t.cols, rows: func(ctx context.Context, c *sysContext) ([][]types.Value, error) {
			rows, err := inner(ctx, c)
			if err != nil {
				return nil, err
			}
			return fix(c, rows), nil
		}}
	}
	colIdx := func(name, colName string) int {
		for k, cl := range sysTables[name].cols {
			if cl.Name == colName {
				return k
			}
		}
		return -1
	}
	byName := func(c *sysContext) map[string]*catalog.Manifest {
		m := map[string]*catalog.Manifest{}
		for _, t := range c.tables {
			m[nsName(t.Name)+"."+relName(t.Name)] = t
		}
		return m
	}
	relowner, relacl := colIdx("pg_class", "relowner"), colIdx("pg_class", "relacl")
	wrap("pg_class", func(c *sysContext, rows [][]types.Value) [][]types.Value {
		// rows follow c.tables
		for k, m := range c.tables {
			if k < len(rows) {
				o := tableOwner(m)
				rows[k][relowner] = i(o)
				rows[k][relacl] = c.acl("table", m.Name, o)
			}
		}
		return rows
	})
	for _, v := range []struct{ name, sc, rel, owner string }{
		{"pg_tables", "schemaname", "tablename", "tableowner"},
		{"pg_views", "schemaname", "viewname", "viewowner"},
	} {
		sc, rel, own := colIdx(v.name, v.sc), colIdx(v.name, v.rel), colIdx(v.name, v.owner)
		wrap(v.name, func(c *sysContext, rows [][]types.Value) [][]types.Value {
			ms := byName(c)
			for _, r := range rows {
				if m := ms[r[sc].S+"."+r[rel].S]; m != nil {
					r[own] = s(c.res.userName(tableOwner(m)))
				}
			}
			return rows
		})
	}
	for k, v := range add {
		sysTables[k] = v
	}
	for _, n := range []string{"pg_user", "pg_roles", "pg_group", "pg_namespace", "pg_database", "pg_class", "pg_tables", "pg_views", "pg_user_info"} {
		sysTables["pg_catalog."+n] = sysTables[n]
	}
}
