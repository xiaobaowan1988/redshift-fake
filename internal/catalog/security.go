package catalog

import (
	"sort"
	"strings"
)

// Security is the namespace's access control state: users, groups, roles,
// the owner of every object and the privileges granted on it.
type Security struct {
	Users  map[string]*User  `json:"users,omitempty"`
	Groups map[string]*Group `json:"groups,omitempty"`
	Roles  map[string]*Role  `json:"roles,omitempty"`
	// Owners maps an object key (ObjectKey) of a schema or database to
	// its owner's usesysid (tables and functions keep theirs). Objects
	// without an entry are owned by the bootstrap superuser.
	Owners map[string]int64 `json:"owners,omitempty"`
	Grants []Grant          `json:"grants,omitempty"`
	// DefaultPrivs are ALTER DEFAULT PRIVILEGES entries.
	DefaultPrivs []DefaultPriv `json:"default_privs,omitempty"`
	NextID       int64         `json:"next_id,omitempty"`
}

// User is a database user (CREATE USER).
type User struct {
	Name      string `json:"name"`
	ID        int64  `json:"id"`
	Superuser bool   `json:"superuser,omitempty"`
	CreateDB  bool   `json:"createdb,omitempty"`
	CreateUsr bool   `json:"createuser,omitempty"`
	// PasswordMD5 is "md5" + hex(md5(password + user name)); SCRAM is the
	// PostgreSQL SCRAM-SHA-256 verifier. Both are empty for PASSWORD
	// DISABLE.
	PasswordMD5   string `json:"password_md5,omitempty"`
	SCRAM         string `json:"scram,omitempty"`
	ValidUntil    string `json:"valid_until,omitempty"`
	ConnLimit     int64  `json:"conn_limit,omitempty"` // 0 = unlimited
	SyslogAccess  string `json:"syslog_access,omitempty"`
	SessionTimout int64  `json:"session_timeout,omitempty"`
	// Config holds ALTER USER ... SET parameter = value.
	Config map[string]string `json:"config,omitempty"`
}

// Group is a user group (CREATE GROUP).
type Group struct {
	Name    string   `json:"name"`
	ID      int64    `json:"id"`
	Members []string `json:"members,omitempty"`
}

// Role is an RBAC role (CREATE ROLE); it is granted to users and roles.
type Role struct {
	Name  string `json:"name"`
	ID    int64  `json:"id"`
	Owner string `json:"owner"`
	// Users and Roles that were granted this role.
	Users []string `json:"users,omitempty"`
	Roles []string `json:"roles,omitempty"`
	// System privileges granted to the role (CREATE USER, ...).
	SysPrivs []string `json:"sys_privs,omitempty"`
}

// Grantee kinds.
const (
	GranteeUser   = "user"
	GranteeGroup  = "group"
	GranteeRole   = "role"
	GranteePublic = "public"
)

// Grant is one privilege on one object.
type Grant struct {
	// Kind is table, schema, database, function, procedure, language or
	// datashare; Object its name (functions: "name/arity" key); Column
	// is set for column privileges.
	Kind      string `json:"kind"`
	Object    string `json:"object"`
	Column    string `json:"column,omitempty"`
	Privilege string `json:"privilege"` // upper case: SELECT, USAGE, ...
	Grantee   string `json:"grantee,omitempty"`
	GKind     string `json:"grantee_kind"`
	Grantable bool   `json:"grantable,omitempty"`
	Grantor   string `json:"grantor,omitempty"`
}

// DefaultPriv is an ALTER DEFAULT PRIVILEGES entry: objects of Kind
// (tables, functions, procedures) created by Owner (any user when empty)
// in Schema (any schema when empty) get Privileges for the grantee.
type DefaultPriv struct {
	Owner      string   `json:"owner,omitempty"`
	Schema     string   `json:"schema,omitempty"`
	Kind       string   `json:"kind"`
	Privileges []string `json:"privileges"`
	Grantee    string   `json:"grantee,omitempty"`
	GKind      string   `json:"grantee_kind"`
	Grantable  bool     `json:"grantable,omitempty"`
}

// ObjectKey is the Owners key of an object.
func ObjectKey(kind, name string) string { return kind + ":" + name }

// Clone returns a deep copy for modification.
func (s *Security) Clone() *Security {
	c := &Security{Users: map[string]*User{}, Groups: map[string]*Group{}, Roles: map[string]*Role{},
		Owners: map[string]int64{}, NextID: BootstrapID}
	if s == nil {
		return c
	}
	c.NextID = s.NextID
	for k, u := range s.Users {
		x := *u
		if u.Config != nil {
			x.Config = map[string]string{}
			for a, b := range u.Config {
				x.Config[a] = b
			}
		}
		c.Users[k] = &x
	}
	for k, g := range s.Groups {
		x := *g
		x.Members = append([]string(nil), g.Members...)
		c.Groups[k] = &x
	}
	for k, r := range s.Roles {
		x := *r
		x.Users = append([]string(nil), r.Users...)
		x.Roles = append([]string(nil), r.Roles...)
		x.SysPrivs = append([]string(nil), r.SysPrivs...)
		c.Roles[k] = &x
	}
	for k, v := range s.Owners {
		c.Owners[k] = v
	}
	c.Grants = append([]Grant(nil), s.Grants...)
	for _, d := range s.DefaultPrivs {
		d.Privileges = append([]string(nil), d.Privileges...)
		c.DefaultPrivs = append(c.DefaultPrivs, d)
	}
	return c
}

// BootstrapID is the usesysid of the bootstrap superuser.
const BootstrapID = 100

// NewID allocates a user / group / role id.
func (s *Security) NewID() int64 {
	if s.NextID < BootstrapID {
		s.NextID = BootstrapID
	}
	s.NextID++
	return s.NextID
}

// OwnerID returns the owner of a schema or database.
func (s *Security) OwnerID(kind, name string) int64 {
	if s == nil {
		return BootstrapID
	}
	if id, ok := s.Owners[ObjectKey(kind, name)]; ok {
		return id
	}
	return BootstrapID
}

// UserByID returns the user with usesysid id.
func (s *Security) UserByID(id int64) *User {
	if s == nil {
		return nil
	}
	for _, u := range s.Users {
		if u.ID == id {
			return u
		}
	}
	return nil
}

// RolesOf returns the roles a user holds, directly or through other roles.
func (s *Security) RolesOf(user string) []string {
	if s == nil {
		return nil
	}
	held := map[string]bool{}
	var add func(name string)
	add = func(name string) {
		if held[name] {
			return
		}
		held[name] = true
		for rn, r := range s.Roles {
			for _, sub := range r.Roles {
				if sub == name {
					add(rn)
				}
			}
		}
	}
	for rn, r := range s.Roles {
		for _, u := range r.Users {
			if u == user {
				add(rn)
			}
		}
	}
	out := make([]string, 0, len(held))
	for r := range held {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

// GroupsOf returns the groups a user belongs to.
func (s *Security) GroupsOf(user string) []string {
	if s == nil {
		return nil
	}
	var out []string
	for gn, g := range s.Groups {
		for _, m := range g.Members {
			if m == user {
				out = append(out, gn)
				break
			}
		}
	}
	sort.Strings(out)
	return out
}

// Applies reports whether grant g applies to user (directly, through a
// group, a role or PUBLIC).
func (s *Security) Applies(g Grant, user string) bool {
	switch g.GKind {
	case GranteePublic:
		return true
	case GranteeUser:
		return g.Grantee == user
	case GranteeGroup:
		for _, gn := range s.GroupsOf(user) {
			if gn == g.Grantee {
				return true
			}
		}
	case GranteeRole:
		for _, rn := range s.RolesOf(user) {
			if rn == g.Grantee {
				return true
			}
		}
	}
	return false
}

// HasGrant reports whether user holds privilege priv on the object through
// a grant (ownership and superuser status are not considered). column ""
// asks for the whole object; a column privilege also satisfies a request
// for that column.
func (s *Security) HasGrant(user, kind, object, column, priv string) (ok, grantable bool) {
	if s == nil {
		return false, false
	}
	priv = strings.ToUpper(priv)
	for _, g := range s.Grants {
		if g.Kind != kind || g.Object != object || (g.Privilege != priv && g.Privilege != "ALL") {
			continue
		}
		if g.Column != "" && g.Column != column {
			continue
		}
		if s.Applies(g, user) {
			ok = true
			if g.Grantable {
				grantable = true
			}
		}
	}
	return ok, grantable
}

// HasAnyColumnGrant reports whether user holds priv on some columns of a
// table.
func (s *Security) HasAnyColumnGrant(user, table, priv string) bool {
	if s == nil {
		return false
	}
	for _, g := range s.Grants {
		if g.Kind == "table" && g.Object == table && g.Column != "" && g.Privilege == priv && s.Applies(g, user) {
			return true
		}
	}
	return false
}

// RenameObject moves owners and grants of an object to a new name.
func (s *Security) RenameObject(kind, from, to string) {
	if s == nil {
		return
	}
	if o, ok := s.Owners[ObjectKey(kind, from)]; ok {
		delete(s.Owners, ObjectKey(kind, from))
		s.Owners[ObjectKey(kind, to)] = o
	}
	for i := range s.Grants {
		if s.Grants[i].Kind == kind && s.Grants[i].Object == from {
			s.Grants[i].Object = to
		}
	}
}

// DropObject forgets the owner and grants of a dropped object.
func (s *Security) DropObject(kind, name string) {
	if s == nil {
		return
	}
	delete(s.Owners, ObjectKey(kind, name))
	out := s.Grants[:0]
	for _, g := range s.Grants {
		if !(g.Kind == kind && g.Object == name) {
			out = append(out, g)
		}
	}
	s.Grants = out
}
