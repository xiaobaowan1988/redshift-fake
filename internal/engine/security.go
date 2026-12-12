package engine

import (
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Access control: users, groups, roles, owners and privileges, kept in the
// catalog root (catalog.Security) and enforced before each statement.

// ErrPermission is returned when the current user lacks a privilege.
var ErrPermission = errors.New("permission denied")

func permissionDenied(format string, a ...any) error {
	return fmt.Errorf("%w %s", ErrPermission, fmt.Sprintf(format, a...))
}

// defaultSecurity is the state of a namespace before any security
// statement: PUBLIC may use and create in schema public, create temporary
// tables, and use the SQL and PL/pgSQL languages.
func defaultSecurity() *catalog.Security {
	s := (*catalog.Security)(nil).Clone()
	pub := func(kind, obj, priv string) {
		s.Grants = append(s.Grants, catalog.Grant{Kind: kind, Object: obj, Privilege: priv, GKind: catalog.GranteePublic, Grantor: BootstrapUser})
	}
	pub("schema", "public", "USAGE")
	pub("schema", "public", "CREATE")
	pub("database", expr.CurrentDatabase, "TEMP")
	pub("language", "sql", "USAGE")
	pub("language", "plpgsql", "USAGE")
	return s
}

// security returns the access control state the statement sees.
func (v *txView) security() *catalog.Security {
	if v.tx != nil && v.tx.sec != nil {
		return v.tx.sec
	}
	if v.snap != nil && v.snap.Cat.Security != nil {
		return v.snap.Cat.Security
	}
	return defaultSecurity()
}

// secMutate applies fn to the transaction's security state now and to the
// catalog at commit.
func (tx *txState) secMutate(fn func(*catalog.Security) error) error {
	if tx.sec == nil {
		base := tx.snap.Cat.Security
		if base == nil {
			base = defaultSecurity()
		}
		tx.sec = base.Clone()
	}
	if err := fn(tx.sec); err != nil {
		return err
	}
	tx.meta = append(tx.meta, func(c *catalog.Catalog) error {
		if c.Security == nil {
			c.Security = defaultSecurity()
		} else {
			c.Security = c.Security.Clone()
		}
		return fn(c.Security)
	})
	return nil
}

// secMaybe is secMutate for bookkeeping (renames, drops) that only
// matters once security statements have been used.
func (tx *txState) secMaybe(fn func(*catalog.Security)) {
	if tx.sec == nil && tx.snap.Cat.Security == nil {
		return
	}
	tx.secMutate(func(s *catalog.Security) error { fn(s); return nil })
}

// ---- identities ----

// userID returns a user's usesysid (0 when there is no such user).
func (v *txView) userID(name string) int64 {
	if name == BootstrapUser {
		return catalog.BootstrapID
	}
	if u := v.security().Users[name]; u != nil {
		return u.ID
	}
	if v.s != nil && name == v.s.User() && v.s.bootstrapLogin() {
		return catalog.BootstrapID
	}
	return 0
}

// userName returns the name of usesysid id.
func (v *txView) userName(id int64) string {
	if id == 0 || id == catalog.BootstrapID {
		return BootstrapUser
	}
	if u := v.security().UserByID(id); u != nil {
		return u.Name
	}
	return fmt.Sprintf("unknown (UID = %d)", id)
}

// bootstrapLogin reports whether the session's user is not a catalog
// user: the bootstrap superuser or a superuser configured at startup.
func (s *Session) bootstrapLogin() bool {
	if s.user == "" || s.user == BootstrapUser {
		return true
	}
	return s.loginSuper && s.user == s.login
}

// superuser reports whether user is a superuser.
func (v *txView) superuser(user string) bool {
	if user == BootstrapUser {
		return true
	}
	if u := v.security().Users[user]; u != nil {
		return u.Superuser
	}
	return v.s != nil && user == v.s.User() && v.s.bootstrapLogin()
}

// isSuperuser reports whether the session's current user is a superuser.
func (s *Session) isSuperuser() bool {
	if s.bootstrapLogin() {
		return true
	}
	v, err := s.resolver(context.Background())
	if err != nil {
		return false
	}
	return v.superuser(s.User())
}

// ---- privilege checks ----

// ownerOf returns the usesysid of an object's owner.
func (v *txView) ownerOf(ctx context.Context, kind, name string) int64 {
	switch kind {
	case "table":
		if m, _, err := v.Table(ctx, name); err == nil && m.OwnerID != 0 {
			return m.OwnerID
		}
		return catalog.BootstrapID
	case "function", "procedure":
		key := name
		if kind == "procedure" {
			key = "proc:" + name
		}
		if f := v.funcByKey(key); f != nil && f.OwnerID != 0 {
			return f.OwnerID
		}
		return catalog.BootstrapID
	}
	return v.security().OwnerID(kind, name)
}

// can reports whether user holds priv on an object (as superuser, owner
// or through a grant). col narrows a table privilege to one column.
func (v *txView) can(ctx context.Context, user, kind, name, col, priv string) bool {
	if v.superuser(user) {
		return true
	}
	if id := v.userID(user); id != 0 && v.ownerOf(ctx, kind, name) == id {
		return true
	}
	ok, _ := v.security().HasGrant(user, kind, name, col, priv)
	return ok
}

// canGrant reports whether user may grant priv on an object.
func (v *txView) canGrant(ctx context.Context, user, kind, name, priv string) bool {
	if v.superuser(user) {
		return true
	}
	if id := v.userID(user); id != 0 && v.ownerOf(ctx, kind, name) == id {
		return true
	}
	_, grantable := v.security().HasGrant(user, kind, name, "", priv)
	return grantable
}

func kindLabel(kind string) string {
	switch kind {
	case "table":
		return "relation"
	}
	return kind
}

func (v *txView) require(ctx context.Context, user, kind, name, priv string) error {
	if v.can(ctx, user, kind, name, "", priv) {
		return nil
	}
	return permissionDenied("for %s %s", kindLabel(kind), displayName(name))
}

func (v *txView) requireOwner(ctx context.Context, user, kind, name string) error {
	if v.superuser(user) {
		return nil
	}
	if id := v.userID(user); id != 0 && v.ownerOf(ctx, kind, name) == id {
		return nil
	}
	return fmt.Errorf("%w: must be owner of %s %s", ErrPermission, kindLabel(kind), displayName(name))
}

// requireOwnerOr accepts the owner or a holder of priv (DROP, ALTER,
// TRUNCATE).
func (v *txView) requireOwnerOr(ctx context.Context, user, kind, name, priv string) error {
	if v.can(ctx, user, kind, name, "", priv) {
		return nil
	}
	return v.requireOwner(ctx, user, kind, name)
}

func displayName(name string) string {
	if i := strings.LastIndexByte(name, '/'); i > 0 {
		return name[:i]
	}
	return name
}

// authorize checks the privileges a statement needs for the session's
// current user.
func (s *Session) authorize(ctx context.Context, st sql.Stmt) error {
	user := s.User()
	if s.bootstrapLogin() {
		return nil
	}
	v, err := s.resolver(ctx)
	if err != nil {
		return err
	}
	if v.superuser(user) {
		return nil
	}
	a := &authorizer{v: v, ctx: ctx}
	return a.stmt(user, st)
}

type authorizer struct {
	v     *txView
	ctx   context.Context
	depth int
}

// table resolves a table name; missing tables are left to the statement
// (it reports them).
func (a *authorizer) table(name string) (*catalog.Manifest, bool) {
	m, _, err := a.v.Table(a.ctx, name)
	if err != nil || m == nil || m.Virtual {
		return nil, false
	}
	return m, true
}

// schemaUsage checks USAGE on the schema of a table.
func (a *authorizer) schemaUsage(user string, m *catalog.Manifest) error {
	sc := nsName(m.Name)
	if m.Temp || strings.HasPrefix(sc, "pg_temp") {
		return nil
	}
	if _, ok := a.v.security().Users[user]; !ok && !a.v.superuser(user) && a.v.userID(user) == 0 {
		return nil
	}
	if a.v.can(a.ctx, user, "schema", sc, "", "USAGE") {
		return nil
	}
	return permissionDenied("for schema %s", sc)
}

// tablePriv checks priv on table name.
func (a *authorizer) tablePriv(user, name, priv string) error {
	m, ok := a.table(name)
	if !ok {
		return nil
	}
	if err := a.schemaUsage(user, m); err != nil {
		return err
	}
	if a.v.can(a.ctx, user, "table", m.Name, "", priv) {
		return nil
	}
	if priv == "SELECT" || priv == "UPDATE" {
		if a.v.security().HasAnyColumnGrant(user, m.Name, priv) {
			return nil // column privileges: checked against the columns read
		}
	}
	return permissionDenied("for relation %s", relName(m.Name))
}

// query checks a query: SELECT on every table and view it reads (a view's
// own tables against the view's owner), and EXECUTE on the UDFs it calls.
func (a *authorizer) query(user string, sel *sql.Select) error {
	if sel == nil {
		return nil
	}
	a.depth++
	defer func() { a.depth-- }()
	if a.depth > 32 {
		return nil
	}
	rec := map[string]bool{}
	for _, r := range sel.Recursive {
		rec[r.Name] = true
		if err := a.query(user, r.Anchor); err != nil {
			return err
		}
		if err := a.query(user, r.Step); err != nil {
			return err
		}
	}
	for _, name := range sel.Tables() {
		if rec[name] {
			continue
		}
		m, ok := a.table(name)
		if !ok {
			continue
		}
		if err := a.tablePriv(user, name, "SELECT"); err != nil {
			return err
		}
		if m.View != nil {
			if err := a.viewBody(m); err != nil {
				return err
			}
		}
	}
	if err := a.columns(user, sel); err != nil {
		return err
	}
	return a.functions(user, sel.Nodes())
}

// viewBody checks a view's tables against its owner.
func (a *authorizer) viewBody(m *catalog.Manifest) error {
	owner := a.v.userName(m.OwnerID)
	if a.v.superuser(owner) {
		return nil
	}
	stmts, err := sql.ParseMulti(m.View.SQL)
	if err != nil || len(stmts) != 1 {
		return nil
	}
	if sel, ok := stmts[0].(*sql.Select); ok {
		if err := a.query(owner, sel); err != nil {
			return fmt.Errorf("%w (view %s is owned by %s)", err, relName(m.Name), owner)
		}
	}
	return nil
}

// columns enforces column privileges: a table read through column grants
// only may use those columns.
func (a *authorizer) columns(user string, sel *sql.Select) error {
	sec := a.v.security()
	for _, name := range sel.Tables() {
		m, ok := a.table(name)
		if !ok || a.v.can(a.ctx, user, "table", m.Name, "", "SELECT") || !sec.HasAnyColumnGrant(user, m.Name, "SELECT") {
			continue
		}
		for _, c := range sel.ColumnsOf(name, relName(name), func(t string) []string {
			mm, ok := a.table(t)
			if !ok {
				return nil
			}
			var cols []string
			for _, c := range mm.Schema.Cols {
				cols = append(cols, c.Name)
			}
			return cols
		}) {
			if !a.v.can(a.ctx, user, "table", m.Name, c, "SELECT") {
				return permissionDenied("for column %s of relation %s", c, relName(m.Name))
			}
		}
	}
	return nil
}

// functions checks EXECUTE on the user-defined functions called.
func (a *authorizer) functions(user string, nodes []*sql.Node) error {
	for _, n := range nodes {
		if n.Kind != sql.NFunc {
			continue
		}
		key := catalog.FuncKey(n.Name, len(n.Args))
		if f := a.v.funcByKey(key); f != nil && !f.Procedure {
			if !a.v.can(a.ctx, user, "function", key, "", "EXECUTE") {
				return permissionDenied("for function %s", n.Name)
			}
		}
	}
	return nil
}

func (a *authorizer) nodes(user string, ns ...*sql.Node) error {
	var all []*sql.Node
	for _, n := range ns {
		if n == nil {
			continue
		}
		n.Walk(func(x *sql.Node) {
			all = append(all, x)
		})
	}
	for _, x := range all {
		if x.Sub != nil {
			if err := a.query(user, x.Sub); err != nil {
				return err
			}
		}
	}
	return a.functions(user, all)
}

func (a *authorizer) fromItems(user string, fs []sql.FromItem) error {
	for _, f := range fs {
		if f.Sub != nil {
			if err := a.query(user, f.Sub); err != nil {
				return err
			}
			continue
		}
		if f.Table != "" {
			if err := a.query(user, &sql.Select{From: []sql.FromItem{{Table: f.Table}}}); err != nil {
				return err
			}
		}
		if err := a.nodes(user, f.On); err != nil {
			return err
		}
	}
	return nil
}

func (a *authorizer) createIn(user, name string, temp bool) error {
	if temp {
		return a.v.require(a.ctx, user, "database", expr.CurrentDatabase, "TEMP")
	}
	sc, _ := schemaOf(name)
	if !strings.Contains(name, ".") && a.v.s != nil {
		if path := a.v.s.searchPath(); len(path) > 0 {
			sc = path[0]
		}
	}
	if !a.v.can(a.ctx, user, "schema", sc, "", "CREATE") {
		return permissionDenied("for schema %s", sc)
	}
	return nil
}

func (a *authorizer) stmt(user string, st sql.Stmt) error {
	v, ctx := a.v, a.ctx
	switch st := st.(type) {
	case *sql.Select:
		return a.query(user, st)
	case *sql.Explain:
		return a.stmt(user, st.Stmt)
	case *sql.Insert:
		if err := a.tablePriv(user, st.Table, "INSERT"); err != nil {
			return err
		}
		if err := a.query(user, st.Query); err != nil {
			return err
		}
		for _, row := range st.Rows {
			if err := a.nodes(user, row...); err != nil {
				return err
			}
		}
	case *sql.Update:
		if err := a.tablePriv(user, st.Table, "UPDATE"); err != nil {
			return err
		}
		if st.Where != nil || len(st.From) > 0 {
			if err := a.tablePriv(user, st.Table, "SELECT"); err != nil {
				return err
			}
		}
		if err := a.fromItems(user, st.From); err != nil {
			return err
		}
		var ns []*sql.Node
		for _, c := range st.Sets {
			ns = append(ns, c.Expr)
		}
		return a.nodes(user, append(ns, st.Where)...)
	case *sql.Delete:
		if err := a.tablePriv(user, st.Table, "DELETE"); err != nil {
			return err
		}
		if st.Where != nil || len(st.Using) > 0 {
			if err := a.tablePriv(user, st.Table, "SELECT"); err != nil {
				return err
			}
		}
		if err := a.fromItems(user, st.Using); err != nil {
			return err
		}
		return a.nodes(user, st.Where)
	case *sql.Merge:
		if err := a.tablePriv(user, st.Table, "SELECT"); err != nil {
			return err
		}
		need := map[string]bool{}
		for _, acts := range [][]sql.MergeAction{st.Matched, st.NotMatched, st.NotMatchedBySource} {
			for _, act := range acts {
				switch {
				case act.Update != nil:
					need["UPDATE"] = true
				case act.Delete:
					need["DELETE"] = true
				case act.Insert:
					need["INSERT"] = true
				}
			}
		}
		if st.RemoveDuplicates {
			need["DELETE"], need["INSERT"] = true, true
		}
		for _, p := range []string{"DELETE", "INSERT", "UPDATE"} {
			if need[p] {
				if err := a.tablePriv(user, st.Table, p); err != nil {
					return err
				}
			}
		}
		return a.fromItems(user, []sql.FromItem{st.Source})
	case *sql.Copy:
		return a.tablePriv(user, st.Table, "INSERT")
	case *sql.Unload:
		return a.query(user, st.Query)
	case *sql.CreateTable:
		if err := a.createIn(user, st.Name, st.Temp || strings.HasPrefix(st.Name, "#")); err != nil {
			return err
		}
		return a.query(user, st.As)
	case *sql.CreateExternalTable:
		return a.createIn(user, st.Name, false)
	case *sql.CreateView:
		if st.Replace {
			if m, ok := a.table(st.Name); ok {
				if err := v.requireOwner(ctx, user, "table", m.Name); err != nil {
					return err
				}
			}
		}
		return a.createIn(user, st.Name, false)
	case *sql.CreateMaterializedView:
		if err := a.createIn(user, st.Name, false); err != nil {
			return err
		}
		return a.query(user, st.Query)
	case *sql.RefreshMaterializedView:
		if m, ok := a.table(st.Name); ok {
			return v.requireOwner(ctx, user, "table", m.Name)
		}
	case *sql.Drop:
		names := st.Names
		if len(names) == 0 {
			names = []string{st.Name}
		}
		for _, n := range names {
			switch st.What {
			case "schema":
				if v.hasSchemaNamed(n) {
					if err := v.requireOwner(ctx, user, "schema", n); err != nil {
						return err
					}
				}
			case "function", "procedure":
				base, _, _ := strings.Cut(n, "/")
				for _, k := range v.funcKeys(funcBase(base), st.What == "procedure") {
					f := v.funcByKey(k)
					if f == nil {
						continue
					}
					key := strings.TrimPrefix(k, "proc:")
					if err := v.requireOwner(ctx, user, st.What, key); err != nil {
						return err
					}
				}
			default:
				if m, ok := a.table(n); ok {
					if err := v.requireOwnerOr(ctx, user, "table", m.Name, "DROP"); err != nil {
						return err
					}
				}
			}
		}
	case *sql.CreateSchema:
		return v.require(ctx, user, "database", expr.CurrentDatabase, "CREATE")
	case *sql.RenameSchema:
		return v.requireOwner(ctx, user, "schema", st.Name)
	case *sql.AlterTable:
		if m, ok := a.table(st.Name); ok {
			return v.requireOwnerOr(ctx, user, "table", m.Name, "ALTER")
		}
	case *sql.Truncate:
		for _, n := range st.Tables {
			if m, ok := a.table(n); ok {
				if err := v.requireOwnerOr(ctx, user, "table", m.Name, "TRUNCATE"); err != nil {
					return err
				}
			}
		}
	case *sql.Comment:
		if m, ok := a.table(st.Table); ok {
			return v.requireOwner(ctx, user, "table", m.Name)
		}
	case *sql.Vacuum:
		if st.Table != "" {
			if m, ok := a.table(st.Table); ok {
				return v.requireOwner(ctx, user, "table", m.Name)
			}
		}
	case *sql.Analyze:
		if st.Table != "" {
			if m, ok := a.table(st.Table); ok {
				return v.requireOwner(ctx, user, "table", m.Name)
			}
		}
	case *sql.AnalyzeCompression:
		if st.Table != "" {
			if m, ok := a.table(st.Table); ok {
				return v.requireOwner(ctx, user, "table", m.Name)
			}
		}
	case *sql.CreateFunction:
		lang := strings.ToLower(st.Language)
		if lang == "" {
			lang = "sql"
		}
		if !v.can(ctx, user, "language", lang, "", "USAGE") {
			return permissionDenied("for language %s", lang)
		}
		key := catalog.FuncKey(st.Name, len(st.ArgTypes))
		kind := "function"
		if st.Procedure {
			kind = "procedure"
			key = catalog.FuncKey(st.Name, countIn(st.ArgModes, len(st.ArgTypes)))
		}
		if st.Replace {
			lookup := key
			if st.Procedure {
				lookup = "proc:" + key
			}
			if v.funcByKey(lookup) != nil {
				return v.requireOwner(ctx, user, kind, key)
			}
		}
	case *sql.Call:
		key := catalog.FuncKey(st.Name, len(st.Args))
		if v.funcByKey("proc:"+key) != nil {
			if err := v.require(ctx, user, "procedure", key, "EXECUTE"); err != nil {
				return err
			}
		}
		return a.nodes(user, st.Args...)
	case *sql.CreateDatashare, *sql.AlterDatashare, *sql.CreateDatabaseFromShare:
		return permissionDenied("to manage datashares: must be superuser")
	case *sql.AlterOwner:
		key := st.Name
		if st.Kind == "table" {
			m, ok := a.table(st.Name)
			if !ok {
				return nil
			}
			key = m.Name
		}
		return v.requireOwner(ctx, user, st.Kind, key)
	case *sql.SessionAuth:
		if a.v.s != nil && !a.v.s.loginIsSuper() {
			return permissionDenied("to set session authorization")
		}
	case *sql.ShowObject:
		if st.Kind == "table" || st.Kind == "view" || st.Kind == "external table" {
			if m, ok := a.table(showName(st.Name)); ok {
				return a.tablePriv(user, m.Name, "SELECT")
			}
		}
	}
	return nil
}

func funcBase(name string) string {
	if i := strings.IndexByte(name, '('); i >= 0 {
		return strings.TrimSpace(name[:i])
	}
	return name
}

// countIn counts IN / INOUT parameters.
func countIn(modes []string, n int) int {
	c := 0
	for i := 0; i < n; i++ {
		if i >= len(modes) || modes[i] != "out" {
			c++
		}
	}
	return c
}

func (v *txView) hasSchemaNamed(name string) bool {
	for _, n := range v.schemaNames() {
		if n == name {
			return true
		}
	}
	return false
}

// ---- passwords ----

// validatePassword applies Redshift's rules to a clear-text password.
func validatePassword(pw string) error {
	if len(pw) < 8 || len(pw) > 64 {
		return errors.New("password must be 8 to 64 characters long")
	}
	var upper, lower, digit bool
	for _, r := range pw {
		switch {
		case r < 33 || r > 126 || r == '\'' || r == '"' || r == '\\' || r == '/' || r == '@':
			return errors.New("password must contain only printable ASCII characters other than ' \" \\ / @ and space")
		case unicode.IsUpper(r):
			upper = true
		case unicode.IsLower(r):
			lower = true
		case unicode.IsDigit(r):
			digit = true
		}
	}
	if !upper || !lower || !digit {
		return errors.New("password must contain at least one uppercase letter, one lowercase letter and one number")
	}
	return nil
}

// MD5Password is Redshift's stored form: "md5" + md5(password + user).
func MD5Password(user, pw string) string {
	h := md5.Sum([]byte(pw + user))
	return "md5" + hex.EncodeToString(h[:])
}

const scramIterations = 4096

// SCRAMVerifier is PostgreSQL's SCRAM-SHA-256 verifier for a password.
func SCRAMVerifier(pw string) string {
	salt := make([]byte, 16)
	rand.Read(salt)
	salted, _ := pbkdf2.Key(sha256.New, pw, salt, scramIterations, sha256.Size)
	ck := hmacSum(salted, "Client Key")
	stored := sha256.Sum256(ck)
	server := hmacSum(salted, "Server Key")
	return fmt.Sprintf("SCRAM-SHA-256$%d:%s$%s:%s", scramIterations, base64.StdEncoding.EncodeToString(salt),
		base64.StdEncoding.EncodeToString(stored[:]), base64.StdEncoding.EncodeToString(server))
}

// setPassword stores a password given to CREATE / ALTER USER: clear text,
// an md5 hash ("md5" + 32 hex digits) or "sha256|text".
func setPassword(u *catalog.User, pw string) error {
	switch {
	case len(pw) == 35 && strings.HasPrefix(pw, "md5") && isHex(pw[3:]):
		u.PasswordMD5, u.SCRAM = strings.ToLower(pw), ""
		return nil
	case strings.HasPrefix(pw, "sha256|"):
		parts := strings.Split(pw, "|")
		if len(parts) == 2 {
			pw = parts[1]
		} else {
			return errors.New("sha256 password digests are not supported; give the password as sha256|text")
		}
	}
	if err := validatePassword(pw); err != nil {
		return err
	}
	u.PasswordMD5, u.SCRAM = MD5Password(u.Name, pw), SCRAMVerifier(pw)
	return nil
}

func isHex(s string) bool {
	_, err := hex.DecodeString(s)
	return err == nil
}

// ---- login ----

// LoginUser describes a catalog user for authentication.
type LoginUser struct {
	Name        string
	ID          int64
	Superuser   bool
	PasswordMD5 string // "" when the password is disabled
	SCRAM       string
	ValidUntil  time.Time // zero: no expiry
	ConnLimit   int64
	Config      map[string]string
}

// LookupUser returns the catalog user name (nil when there is none).
func (e *Engine) LookupUser(ctx context.Context, name string) (*LoginUser, error) {
	sn, err := e.Cat.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	sec := sn.Cat.Security
	if sec == nil || sec.Users[name] == nil {
		return nil, nil
	}
	u := sec.Users[name]
	lu := &LoginUser{Name: u.Name, ID: u.ID, Superuser: u.Superuser, PasswordMD5: u.PasswordMD5, SCRAM: u.SCRAM,
		ConnLimit: u.ConnLimit, Config: u.Config}
	if u.ValidUntil != "" && !strings.EqualFold(u.ValidUntil, "infinity") {
		if us, err := types.ParseTimestamp(u.ValidUntil); err == nil {
			lu.ValidUntil = time.UnixMicro(us).UTC()
		}
	}
	return lu, nil
}

// CheckPassword verifies a clear-text password.
func (u *LoginUser) CheckPassword(pw string) bool {
	if u.PasswordMD5 == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(MD5Password(u.Name, pw)), []byte(u.PasswordMD5)) == 1
}

// Login makes the session run as user. superuser marks a login that is not
// a catalog user (the bootstrap user or one configured at startup).
func (s *Session) Login(user string, superuser bool) {
	s.user, s.login, s.loginSuper = user, user, superuser
}

// LoginCatalogUser makes the session run as a catalog user and applies
// the user's ALTER USER ... SET parameters.
func (s *Session) LoginCatalogUser(u *LoginUser) {
	s.user, s.login, s.loginSuper = u.Name, u.Name, u.Superuser
	for k, v := range u.Config {
		s.set(&sql.Set{Name: k, Value: v})
	}
}

// SessionUser is the user the session logged in as.
func (s *Session) SessionUser() string {
	if s.login == "" {
		return BootstrapUser
	}
	return s.login
}

// loginIsSuper reports whether the session logged in as a superuser (a
// session that never logged in runs as the bootstrap superuser).
func (s *Session) loginIsSuper() bool { return s.login == "" || s.loginSuper }

// ---- helpers ----

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func containsStr(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}

func removeStr(xs []string, x string) []string {
	out := xs[:0]
	for _, y := range xs {
		if y != x {
			out = append(out, y)
		}
	}
	return out
}

func hmacSum(key []byte, msg string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(msg))
	return h.Sum(nil)
}
