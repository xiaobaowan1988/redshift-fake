package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Execution of CREATE / ALTER / DROP USER | GROUP | ROLE, GRANT / REVOKE,
// ALTER DEFAULT PRIVILEGES, ALTER ... OWNER TO and SET SESSION
// AUTHORIZATION.

func (s *Session) userStmt(ctx context.Context, st *sql.UserStmt) (*types.Result, error) {
	me := s.User()
	tag := strings.ToUpper(st.Action + " " + st.Kind)
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		v := tx.view()
		v.s = s
		super := v.superuser(me)
		self := st.Kind == "user" && st.Action == "alter" && len(st.Names) == 1 && st.Names[0] == me
		if !super {
			allowed := false
			if self && st.Superuser == nil && st.CreateDB == nil && st.ConnLimit == nil && st.RenameTo == "" &&
				st.SyslogAccess == "" && st.ValidUntil == nil {
				allowed = true // users may change their own password and settings
			}
			if st.Kind == "role" && st.Action != "create" {
				if r := v.security().Roles[st.Names[0]]; r != nil && r.Owner == me {
					allowed = true
				}
			}
			if !allowed {
				return nil, permissionDenied("to %s: must be superuser", strings.ToLower(tag))
			}
		}
		var err error
		switch st.Kind {
		case "user":
			err = s.userDDL(ctx, tx, v, st)
		case "group":
			err = groupDDL(tx, st)
		case "role":
			err = roleDDL(tx, st, me)
		}
		if err != nil {
			return nil, err
		}
		return msg("%s", tag), nil
	})
}

func (s *Session) userDDL(ctx context.Context, tx *txState, v *txView, st *sql.UserStmt) error {
	switch st.Action {
	case "create":
		name := st.Names[0]
		if name == BootstrapUser || name == "public" {
			return fmt.Errorf("user %q already exists", name)
		}
		u := &catalog.User{Name: name}
		if err := applyUserOptions(u, st); err != nil {
			return err
		}
		if st.Password == nil && !st.PasswordDisable {
			return fmt.Errorf("CREATE USER requires PASSWORD 'password' or PASSWORD DISABLE")
		}
		return tx.secMutate(func(sec *catalog.Security) error {
			if sec.Users[name] != nil {
				return fmt.Errorf("user %q already exists", name)
			}
			for _, g := range st.InGroups {
				if sec.Groups[g] == nil {
					return fmt.Errorf("group %q does not exist", g)
				}
			}
			x := *u
			x.ID = sec.NewID()
			sec.Users[name] = &x
			for _, g := range st.InGroups {
				gr := sec.Groups[g]
				if !containsStr(gr.Members, name) {
					gr.Members = append(gr.Members, name)
				}
			}
			return nil
		})
	case "alter":
		name := st.Names[0]
		if name == BootstrapUser && (st.RenameTo != "" || st.Superuser != nil) {
			return fmt.Errorf("cannot alter the bootstrap superuser %q", name)
		}
		return tx.secMutate(func(sec *catalog.Security) error {
			u := sec.Users[name]
			if u == nil {
				return fmt.Errorf("user %q does not exist", name)
			}
			if err := applyUserOptions(u, st); err != nil {
				return err
			}
			if st.SetParam != "" {
				if u.Config == nil {
					u.Config = map[string]string{}
				}
				if strings.EqualFold(st.SetValue, "default") {
					delete(u.Config, strings.ToLower(st.SetParam))
				} else {
					u.Config[strings.ToLower(st.SetParam)] = st.SetValue
				}
			}
			if st.ResetParam != "" {
				delete(u.Config, strings.ToLower(st.ResetParam))
			}
			if st.RenameTo != "" {
				nw := st.RenameTo
				if sec.Users[nw] != nil || nw == BootstrapUser {
					return fmt.Errorf("user %q already exists", nw)
				}
				delete(sec.Users, name)
				u.Name = nw
				// a renamed user's MD5 password no longer matches (it is
				// salted with the name), as in Redshift
				if st.Password == nil {
					u.PasswordMD5, u.SCRAM = "", ""
				}
				sec.Users[nw] = u
				renameGrantee(sec, catalog.GranteeUser, name, nw)
				for _, g := range sec.Groups {
					for i, m := range g.Members {
						if m == name {
							g.Members[i] = nw
						}
					}
				}
				for _, r := range sec.Roles {
					for i, m := range r.Users {
						if m == name {
							r.Users[i] = nw
						}
					}
					if r.Owner == name {
						r.Owner = nw
					}
				}
			}
			return nil
		})
	case "drop":
		for _, name := range st.Names {
			if name == BootstrapUser {
				return fmt.Errorf("cannot drop the bootstrap superuser %q", name)
			}
			sec := v.security()
			u := sec.Users[name]
			if u == nil {
				if st.IfExists {
					continue
				}
				return fmt.Errorf("user %q does not exist", name)
			}
			if name == s.User() || name == s.SessionUser() {
				return fmt.Errorf("current user cannot be dropped")
			}
			if obj := v.ownedBy(ctx, u.ID); obj != "" {
				return fmt.Errorf("user %q can't be dropped because the user owns some object (%s)", name, obj)
			}
			for _, g := range sec.Grants {
				if g.GKind == catalog.GranteeUser && g.Grantee == name {
					return fmt.Errorf("user %q can't be dropped because the user has a privilege on some object (%s %s)", name, g.Kind, displayName(g.Object))
				}
			}
			if err := tx.secMutate(func(sec *catalog.Security) error {
				delete(sec.Users, name)
				for _, g := range sec.Groups {
					g.Members = removeStr(g.Members, name)
				}
				for _, r := range sec.Roles {
					r.Users = removeStr(r.Users, name)
				}
				out := sec.DefaultPrivs[:0]
				for _, d := range sec.DefaultPrivs {
					if d.Owner != name && !(d.GKind == catalog.GranteeUser && d.Grantee == name) {
						out = append(out, d)
					}
				}
				sec.DefaultPrivs = out
				return nil
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func applyUserOptions(u *catalog.User, st *sql.UserStmt) error {
	if st.PasswordDisable {
		u.PasswordMD5, u.SCRAM = "", ""
	}
	if st.Password != nil {
		if err := setPassword(u, *st.Password); err != nil {
			return err
		}
	}
	if st.Superuser != nil {
		u.Superuser = *st.Superuser
		u.CreateUsr = *st.Superuser
	}
	if st.CreateDB != nil {
		u.CreateDB = *st.CreateDB
	}
	if st.ValidUntil != nil {
		v := *st.ValidUntil
		if !strings.EqualFold(v, "infinity") {
			if _, err := types.ParseTimestamp(v); err != nil {
				return fmt.Errorf("invalid VALID UNTIL value %q", v)
			}
		}
		u.ValidUntil = v
	}
	if st.ConnLimit != nil {
		u.ConnLimit = max(*st.ConnLimit, 0)
		if *st.ConnLimit < 0 {
			u.ConnLimit = 0
		}
	}
	if st.SyslogAccess != "" {
		if st.SyslogAccess != "RESTRICTED" && st.SyslogAccess != "UNRESTRICTED" {
			return fmt.Errorf("SYSLOG ACCESS must be RESTRICTED or UNRESTRICTED")
		}
		u.SyslogAccess = st.SyslogAccess
	}
	if st.SessionTimeout != nil {
		if t := *st.SessionTimeout; t != 0 && (t < 60 || t > 1728000) {
			return fmt.Errorf("SESSION TIMEOUT must be between 60 and 1728000 seconds")
		}
		u.SessionTimout = *st.SessionTimeout
	}
	return nil
}

func renameGrantee(sec *catalog.Security, kind, from, to string) {
	for i := range sec.Grants {
		if sec.Grants[i].GKind == kind && sec.Grants[i].Grantee == from {
			sec.Grants[i].Grantee = to
		}
	}
	for i := range sec.DefaultPrivs {
		if sec.DefaultPrivs[i].GKind == kind && sec.DefaultPrivs[i].Grantee == from {
			sec.DefaultPrivs[i].Grantee = to
		}
		if kind == catalog.GranteeUser && sec.DefaultPrivs[i].Owner == from {
			sec.DefaultPrivs[i].Owner = to
		}
	}
}

func dropGrantee(sec *catalog.Security, kind, name string) {
	out := sec.Grants[:0]
	for _, g := range sec.Grants {
		if !(g.GKind == kind && g.Grantee == name) {
			out = append(out, g)
		}
	}
	sec.Grants = out
	dp := sec.DefaultPrivs[:0]
	for _, d := range sec.DefaultPrivs {
		if !(d.GKind == kind && d.Grantee == name) {
			dp = append(dp, d)
		}
	}
	sec.DefaultPrivs = dp
}

func groupDDL(tx *txState, st *sql.UserStmt) error {
	return tx.secMutate(func(sec *catalog.Security) error {
		switch st.Action {
		case "create":
			name := st.Names[0]
			if sec.Groups[name] != nil {
				return fmt.Errorf("group %q already exists", name)
			}
			for _, u := range st.AddUsers {
				if sec.Users[u] == nil && u != BootstrapUser {
					return fmt.Errorf("user %q does not exist", u)
				}
			}
			sec.Groups[name] = &catalog.Group{Name: name, ID: sec.NewID(), Members: append([]string(nil), st.AddUsers...)}
		case "alter":
			name := st.Names[0]
			g := sec.Groups[name]
			if g == nil {
				return fmt.Errorf("group %q does not exist", name)
			}
			for _, u := range st.AddUsers {
				if sec.Users[u] == nil && u != BootstrapUser {
					return fmt.Errorf("user %q does not exist", u)
				}
				if !containsStr(g.Members, u) {
					g.Members = append(g.Members, u)
				}
			}
			for _, u := range st.DropUsers {
				g.Members = removeStr(g.Members, u)
			}
			if st.RenameTo != "" {
				if sec.Groups[st.RenameTo] != nil {
					return fmt.Errorf("group %q already exists", st.RenameTo)
				}
				delete(sec.Groups, name)
				g.Name = st.RenameTo
				sec.Groups[st.RenameTo] = g
				renameGrantee(sec, catalog.GranteeGroup, name, st.RenameTo)
			}
		case "drop":
			for _, name := range st.Names {
				if sec.Groups[name] == nil {
					if st.IfExists {
						continue
					}
					return fmt.Errorf("group %q does not exist", name)
				}
				for _, g := range sec.Grants {
					if g.GKind == catalog.GranteeGroup && g.Grantee == name {
						return fmt.Errorf("group %q can't be dropped because the group has a privilege on some object (%s %s)", name, g.Kind, displayName(g.Object))
					}
				}
				delete(sec.Groups, name)
			}
		}
		return nil
	})
}

func roleDDL(tx *txState, st *sql.UserStmt, me string) error {
	return tx.secMutate(func(sec *catalog.Security) error {
		switch st.Action {
		case "create":
			name := st.Names[0]
			if sec.Roles[name] != nil {
				return fmt.Errorf("role %q already exists", name)
			}
			sec.Roles[name] = &catalog.Role{Name: name, ID: sec.NewID(), Owner: me}
		case "alter":
			name := st.Names[0]
			r := sec.Roles[name]
			if r == nil {
				return fmt.Errorf("role %q does not exist", name)
			}
			if st.OwnerTo != "" {
				if sec.Users[st.OwnerTo] == nil && st.OwnerTo != BootstrapUser {
					return fmt.Errorf("user %q does not exist", st.OwnerTo)
				}
				r.Owner = st.OwnerTo
			}
			if st.RenameTo != "" {
				if sec.Roles[st.RenameTo] != nil {
					return fmt.Errorf("role %q already exists", st.RenameTo)
				}
				delete(sec.Roles, name)
				r.Name = st.RenameTo
				sec.Roles[st.RenameTo] = r
				renameGrantee(sec, catalog.GranteeRole, name, st.RenameTo)
				for _, o := range sec.Roles {
					for i, x := range o.Roles {
						if x == name {
							o.Roles[i] = st.RenameTo
						}
					}
				}
			}
		case "drop":
			for _, name := range st.Names {
				r := sec.Roles[name]
				if r == nil {
					if st.IfExists {
						continue
					}
					return fmt.Errorf("role %q does not exist", name)
				}
				if !st.Force {
					if len(r.Users) > 0 || len(r.Roles) > 0 {
						return fmt.Errorf("cannot drop role %q: it is granted to users or roles (use DROP ROLE %s FORCE)", name, name)
					}
				}
				delete(sec.Roles, name)
				dropGrantee(sec, catalog.GranteeRole, name)
				for _, o := range sec.Roles {
					o.Roles = removeStr(o.Roles, name)
				}
			}
		}
		return nil
	})
}

// ownedBy names an object owned by user id ("" when there is none).
func (v *txView) ownedBy(ctx context.Context, id int64) string {
	for _, name := range v.names() {
		if m, _, err := v.Table(ctx, name); err == nil && m.OwnerID == id {
			return "table " + name
		}
	}
	sec := v.security()
	for _, k := range sortedKeys(sec.Owners) {
		if sec.Owners[k] == id {
			return strings.Replace(k, ":", " ", 1)
		}
	}
	for k, f := range v.allFuncs() {
		if f != nil && f.OwnerID == id {
			return "function " + displayName(strings.TrimPrefix(k, "proc:"))
		}
	}
	return ""
}

// allFuncs lists the functions and procedures the view sees.
func (v *txView) allFuncs() map[string]*catalog.FuncDef {
	out := map[string]*catalog.FuncDef{}
	for k, f := range v.snap.Cat.Functions {
		out[k] = f
	}
	if v.tx != nil {
		for k, f := range v.tx.funcs {
			if f == nil {
				delete(out, k)
			} else {
				out[k] = f
			}
		}
	}
	return out
}

// ---- GRANT / REVOKE ----

var validPrivs = map[string][]string{
	"table":     {"SELECT", "INSERT", "UPDATE", "DELETE", "DROP", "REFERENCES", "ALTER", "TRUNCATE"},
	"schema":    {"CREATE", "USAGE", "ALTER", "DROP"},
	"database":  {"CREATE", "TEMP", "ALTER"},
	"function":  {"EXECUTE"},
	"procedure": {"EXECUTE"},
	"language":  {"USAGE"},
}

func (s *Session) grant(ctx context.Context, st *sql.GrantStmt) (*types.Result, error) {
	me := s.User()
	tag := "GRANT"
	if st.Revoke {
		tag = "REVOKE"
	}
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		v := tx.view()
		v.s = s
		switch st.ObjKind {
		case "other":
			return msg("%s", tag), nil
		case "role":
			return msg("%s ROLE", tag), s.grantRoles(tx, v, st, me)
		case "system":
			return msg("%s", tag), s.grantSystem(tx, v, st, me)
		}
		objects, err := s.grantObjects(ctx, v, st)
		if err != nil {
			return nil, err
		}
		// expand privileges
		type pc struct{ priv, col string }
		var privs []pc
		for _, p := range st.Privs {
			names := []string{p.Name}
			if p.Name == "ALL" {
				names = validPrivs[st.ObjKind]
				if len(p.Cols) > 0 {
					names = []string{"SELECT", "UPDATE"}
				}
			} else if !containsStr(validPrivs[st.ObjKind], p.Name) {
				return nil, fmt.Errorf("invalid privilege type %s for %s", p.Name, st.ObjKind)
			}
			if len(p.Cols) > 0 && st.ObjKind != "table" {
				return nil, fmt.Errorf("column privileges are only valid for tables")
			}
			for _, n := range names {
				if len(p.Cols) == 0 {
					privs = append(privs, pc{priv: n})
				}
				for _, c := range p.Cols {
					if n != "SELECT" && n != "UPDATE" {
						return nil, fmt.Errorf("invalid privilege type %s for column", n)
					}
					privs = append(privs, pc{priv: n, col: strings.ToLower(c)})
				}
			}
		}
		// grantees
		sec := v.security()
		for _, g := range st.Grantees {
			if err := checkGrantee(sec, g); err != nil {
				return nil, err
			}
			if g.Kind == "role" && st.GrantOption && !st.Revoke {
				return nil, fmt.Errorf("WITH GRANT OPTION cannot be granted to a role")
			}
			if g.Kind == "public" && st.GrantOption && !st.Revoke {
				return nil, fmt.Errorf("WITH GRANT OPTION cannot be granted to PUBLIC")
			}
		}
		for _, obj := range objects {
			for _, p := range privs {
				if !v.canGrant(ctx, me, st.ObjKind, obj, p.priv) {
					return nil, permissionDenied("for %s %s", kindLabel(st.ObjKind), displayName(obj))
				}
				if p.col != "" {
					m, _, err := v.Table(ctx, obj)
					if err != nil {
						return nil, err
					}
					if m.Schema.Index(p.col) < 0 {
						return nil, fmt.Errorf("column %q of relation %q does not exist", p.col, relName(obj))
					}
				}
			}
		}
		err = tx.secMutate(func(sec *catalog.Security) error {
			for _, obj := range objects {
				for _, p := range privs {
					for _, g := range st.Grantees {
						base := catalog.Grant{Kind: st.ObjKind, Object: obj, Column: p.col, Privilege: p.priv, Grantee: g.Name, GKind: g.Kind}
						if st.Revoke {
							revokeGrant(sec, base, st.GrantOption)
							continue
						}
						base.Grantable = st.GrantOption
						base.Grantor = me
						addGrant(sec, base)
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		return msg("%s", tag), nil
	})
}

func checkGrantee(sec *catalog.Security, g sql.Grantee) error {
	switch g.Kind {
	case "user":
		if sec.Users[g.Name] == nil && g.Name != BootstrapUser {
			return fmt.Errorf("user %q does not exist", g.Name)
		}
	case "group":
		if sec.Groups[g.Name] == nil {
			return fmt.Errorf("group %q does not exist", g.Name)
		}
	case "role":
		if sec.Roles[g.Name] == nil {
			return fmt.Errorf("role %q does not exist", g.Name)
		}
	}
	return nil
}

func sameGrant(a, b catalog.Grant) bool {
	return a.Kind == b.Kind && a.Object == b.Object && a.Column == b.Column && a.Privilege == b.Privilege &&
		a.Grantee == b.Grantee && a.GKind == b.GKind
}

func addGrant(sec *catalog.Security, g catalog.Grant) {
	for i, x := range sec.Grants {
		if sameGrant(x, g) {
			if g.Grantable {
				sec.Grants[i].Grantable = true
			}
			return
		}
	}
	sec.Grants = append(sec.Grants, g)
}

// revokeGrant removes a privilege (or only its grant option); revoking a
// table privilege also revokes the same column privileges.
func revokeGrant(sec *catalog.Security, g catalog.Grant, optionOnly bool) {
	out := sec.Grants[:0]
	for _, x := range sec.Grants {
		match := sameGrant(x, g) || (g.Column == "" && x.Column != "" && sameGrant(catalog.Grant{Kind: x.Kind, Object: x.Object,
			Privilege: x.Privilege, Grantee: x.Grantee, GKind: x.GKind}, g))
		if match {
			if optionOnly {
				x.Grantable = false
				out = append(out, x)
			}
			continue
		}
		out = append(out, x)
	}
	sec.Grants = out
}

// grantObjects resolves the objects a GRANT names to their catalog keys.
func (s *Session) grantObjects(ctx context.Context, v *txView, st *sql.GrantStmt) ([]string, error) {
	var out []string
	if st.AllInSchema {
		for _, sc := range st.Objects {
			if sc != "public" && !v.hasSchemaNamed(sc) {
				return nil, fmt.Errorf("schema %q does not exist", sc)
			}
			switch st.ObjKind {
			case "table":
				for _, name := range v.names() {
					if nsName(name) == sc {
						out = append(out, name)
					}
				}
			case "function", "procedure":
				for k, f := range v.allFuncs() {
					if f != nil && f.Procedure == (st.ObjKind == "procedure") && nsName(f.Name) == sc {
						out = append(out, strings.TrimPrefix(k, "proc:"))
					}
				}
			}
		}
		return out, nil
	}
	for _, o := range st.Objects {
		switch st.ObjKind {
		case "table":
			m, _, err := v.Table(ctx, o)
			if err != nil {
				return nil, err
			}
			if m.Virtual {
				return nil, fmt.Errorf("cannot grant privileges on system table %s", o)
			}
			out = append(out, m.Name)
		case "schema":
			if o != "public" && !v.hasSchemaNamed(o) {
				return nil, fmt.Errorf("schema %q does not exist", o)
			}
			out = append(out, o)
		case "database":
			if o != expr.CurrentDatabase {
				return nil, fmt.Errorf("database %q does not exist", o)
			}
			out = append(out, o)
		case "function", "procedure":
			key := o
			if st.ObjKind == "procedure" {
				key = "proc:" + o
			}
			if v.funcByKey(key) == nil {
				return nil, fmt.Errorf("%s %s does not exist", st.ObjKind, displayName(o))
			}
			out = append(out, o)
		case "language":
			switch o {
			case "sql", "plpgsql", "plpythonu":
			default:
				return nil, fmt.Errorf("language %q does not exist", o)
			}
			out = append(out, o)
		}
	}
	return out, nil
}

func (s *Session) grantRoles(tx *txState, v *txView, st *sql.GrantStmt, me string) error {
	sec := v.security()
	for _, r := range st.Objects {
		role := sec.Roles[r]
		if role == nil {
			return fmt.Errorf("role %q does not exist", r)
		}
		if !v.superuser(me) && role.Owner != me {
			return permissionDenied("to grant role %s", r)
		}
	}
	for _, g := range st.Grantees {
		if g.Kind == "user" && sec.Users[g.Name] == nil && g.Name != BootstrapUser && sec.Roles[g.Name] != nil {
			g.Kind = "role" // GRANT ROLE r TO r2
		}
		if err := checkGrantee(sec, g); err != nil {
			return err
		}
	}
	return tx.secMutate(func(sec *catalog.Security) error {
		for _, r := range st.Objects {
			role := sec.Roles[r]
			if role == nil {
				return fmt.Errorf("role %q does not exist", r)
			}
			for _, g := range st.Grantees {
				kind := g.Kind
				if kind == "user" && sec.Users[g.Name] == nil && g.Name != BootstrapUser && sec.Roles[g.Name] != nil {
					kind = "role"
				}
				switch kind {
				case "user":
					if st.Revoke {
						role.Users = removeStr(role.Users, g.Name)
					} else if !containsStr(role.Users, g.Name) {
						role.Users = append(role.Users, g.Name)
					}
				case "role":
					if g.Name == r {
						return fmt.Errorf("a role cannot be granted to itself")
					}
					if st.Revoke {
						role.Roles = removeStr(role.Roles, g.Name)
					} else if !containsStr(role.Roles, g.Name) {
						role.Roles = append(role.Roles, g.Name)
					}
				default:
					return fmt.Errorf("roles can only be granted to users and roles")
				}
			}
		}
		return nil
	})
}

func (s *Session) grantSystem(tx *txState, v *txView, st *sql.GrantStmt, me string) error {
	if !v.superuser(me) {
		return permissionDenied("to grant system privileges: must be superuser")
	}
	sec := v.security()
	for _, g := range st.Grantees {
		if g.Kind != "role" {
			return fmt.Errorf("system privileges can only be granted to roles")
		}
		if sec.Roles[g.Name] == nil {
			return fmt.Errorf("role %q does not exist", g.Name)
		}
	}
	return tx.secMutate(func(sec *catalog.Security) error {
		for _, g := range st.Grantees {
			r := sec.Roles[g.Name]
			for _, p := range st.Privs {
				if st.Revoke {
					r.SysPrivs = removeStr(r.SysPrivs, p.Name)
				} else if !containsStr(r.SysPrivs, p.Name) {
					r.SysPrivs = append(r.SysPrivs, p.Name)
				}
			}
		}
		return nil
	})
}

// ---- ALTER DEFAULT PRIVILEGES ----

func (s *Session) defaultPrivs(ctx context.Context, st *sql.DefaultPrivsStmt) (*types.Result, error) {
	me := s.User()
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		v := tx.view()
		v.s = s
		owners := st.ForUsers
		if len(owners) == 0 {
			owners = []string{me}
		}
		sec := v.security()
		for _, o := range owners {
			if o != me && !v.superuser(me) {
				return nil, permissionDenied("to change default privileges for other users")
			}
			if sec.Users[o] == nil && o != BootstrapUser {
				return nil, fmt.Errorf("user %q does not exist", o)
			}
		}
		for _, sc := range st.Schemas {
			if sc != "public" && !v.hasSchemaNamed(sc) {
				return nil, fmt.Errorf("schema %q does not exist", sc)
			}
		}
		var privs []string
		for _, p := range st.Grant.Privs {
			if p.Name == "ALL" {
				privs = append(privs, validPrivs[st.Grant.ObjKind]...)
				continue
			}
			if !containsStr(validPrivs[st.Grant.ObjKind], p.Name) {
				return nil, fmt.Errorf("invalid privilege type %s for %ss", p.Name, st.Grant.ObjKind)
			}
			privs = append(privs, p.Name)
		}
		for _, g := range st.Grant.Grantees {
			if err := checkGrantee(sec, g); err != nil {
				return nil, err
			}
		}
		schemas := st.Schemas
		if len(schemas) == 0 {
			schemas = []string{""}
		}
		err := tx.secMutate(func(sec *catalog.Security) error {
			for _, o := range owners {
				for _, sc := range schemas {
					for _, g := range st.Grant.Grantees {
						match := func(d catalog.DefaultPriv) bool {
							return d.Owner == o && d.Schema == sc && d.Kind == st.Grant.ObjKind && d.Grantee == g.Name && d.GKind == g.Kind
						}
						idx := -1
						for i, d := range sec.DefaultPrivs {
							if match(d) {
								idx = i
							}
						}
						if st.Grant.Revoke {
							if idx < 0 {
								continue
							}
							d := &sec.DefaultPrivs[idx]
							if st.Grant.GrantOption {
								d.Grantable = false
								continue
							}
							for _, p := range privs {
								d.Privileges = removeStr(d.Privileges, p)
							}
							if len(d.Privileges) == 0 {
								sec.DefaultPrivs = append(sec.DefaultPrivs[:idx], sec.DefaultPrivs[idx+1:]...)
							}
							continue
						}
						if idx < 0 {
							sec.DefaultPrivs = append(sec.DefaultPrivs, catalog.DefaultPriv{Owner: o, Schema: sc, Kind: st.Grant.ObjKind,
								Grantee: g.Name, GKind: g.Kind})
							idx = len(sec.DefaultPrivs) - 1
						}
						d := &sec.DefaultPrivs[idx]
						for _, p := range privs {
							if !containsStr(d.Privileges, p) {
								d.Privileges = append(d.Privileges, p)
							}
						}
						if st.Grant.GrantOption {
							d.Grantable = true
						}
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		return msg("ALTER DEFAULT PRIVILEGES"), nil
	})
}

// applyDefaultPrivs grants the default privileges of a new object (kind
// table, function or procedure; key its catalog name) created by owner.
func (tx *txState) applyDefaultPrivs(kind, key, schema, owner string) error {
	sec := tx.sec
	if sec == nil {
		sec = tx.snap.Cat.Security
	}
	if kind == "function" {
		// like Redshift, new functions are executable by PUBLIC
		if err := tx.secMutate(func(sec *catalog.Security) error {
			addGrant(sec, catalog.Grant{Kind: "function", Object: key, Privilege: "EXECUTE", GKind: catalog.GranteePublic, Grantor: owner})
			return nil
		}); err != nil {
			return err
		}
	}
	if sec == nil || len(sec.DefaultPrivs) == 0 {
		return nil
	}
	var apply []catalog.DefaultPriv
	for _, d := range sec.DefaultPrivs {
		if d.Kind == kind && (d.Owner == "" || d.Owner == owner) && (d.Schema == "" || d.Schema == schema) {
			apply = append(apply, d)
		}
	}
	if len(apply) == 0 {
		return nil
	}
	return tx.secMutate(func(sec *catalog.Security) error {
		for _, d := range apply {
			for _, p := range d.Privileges {
				addGrant(sec, catalog.Grant{Kind: kind, Object: key, Privilege: p, Grantee: d.Grantee, GKind: d.GKind,
					Grantable: d.Grantable, Grantor: owner})
			}
		}
		return nil
	})
}

// ---- ALTER ... OWNER TO ----

func (s *Session) alterOwner(ctx context.Context, st *sql.AlterOwner) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		v := tx.view()
		v.s = s
		owner := st.Owner
		switch owner {
		case "current_user", "session_user":
			owner = s.User()
		}
		id := v.userID(owner)
		if id == 0 {
			return nil, fmt.Errorf("user %q does not exist", owner)
		}
		switch st.Kind {
		case "table":
			t, err := tx.table(ctx, st.Name)
			if err != nil {
				return nil, err
			}
			nm := t.m.Clone()
			nm.OwnerID = id
			if id == catalog.BootstrapID {
				nm.OwnerID = 0
			}
			if err := tx.set(t, nm); err != nil {
				return nil, err
			}
			if t.change != nil {
				t.change.Structural = true
			}
			return msg("ALTER TABLE"), nil
		case "schema", "database":
			if st.Kind == "schema" && st.Name != "public" && !v.hasSchemaNamed(st.Name) {
				return nil, fmt.Errorf("schema %q does not exist", st.Name)
			}
			if st.Kind == "database" && st.Name != expr.CurrentDatabase {
				return nil, fmt.Errorf("database %q does not exist", st.Name)
			}
			return msg("ALTER %s", strings.ToUpper(st.Kind)), tx.secMutate(func(sec *catalog.Security) error {
				sec.Owners[catalog.ObjectKey(st.Kind, st.Name)] = id
				return nil
			})
		case "function", "procedure":
			key := st.Name
			if st.Kind == "procedure" {
				key = "proc:" + key
			}
			f := v.funcByKey(key)
			if f == nil {
				return nil, fmt.Errorf("%s %s does not exist", st.Kind, displayName(st.Name))
			}
			nf := *f
			nf.OwnerID = id
			if tx.funcs == nil {
				tx.funcs = map[string]*catalog.FuncDef{}
			}
			tx.funcs[key] = &nf
			tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
				if c.Functions[key] == nil {
					return fmt.Errorf("%s %s does not exist", st.Kind, displayName(st.Name))
				}
				c.Functions[key] = &nf
				return nil
			})
			return msg("ALTER %s", strings.ToUpper(st.Kind)), nil
		}
		return msg("ALTER OWNER"), nil
	})
}

// ---- SET SESSION AUTHORIZATION ----

func (s *Session) sessionAuth(ctx context.Context, st *sql.SessionAuth) (*types.Result, error) {
	if st.User == "" || strings.EqualFold(st.User, "default") {
		s.user = s.login
		return msg("RESET"), nil
	}
	v, err := s.resolver(ctx)
	if err != nil {
		return nil, err
	}
	name := st.User
	if name != BootstrapUser && name != s.login && v.security().Users[name] == nil {
		return nil, fmt.Errorf("user %q does not exist", name)
	}
	s.user = name
	if s.tx != nil {
		s.tx.user = name
	}
	return msg("SET"), nil
}
