package sql

import (
	"strconv"
	"strings"
)

// Security statements, parsed natively (Redshift's syntax differs from
// PostgreSQL's: SYSLOG ACCESS, SESSION TIMEOUT, GRANT ... TO GROUP g |
// ROLE r, system privileges, ...).

// UserStmt is CREATE / ALTER / DROP USER | GROUP | ROLE.
type UserStmt struct {
	Action   string // create, alter, drop
	Kind     string // user, group, role
	Names    []string
	IfExists bool

	Password        *string // PASSWORD 'x' (nil: not given)
	PasswordDisable bool
	Superuser       *bool // CREATEUSER / NOCREATEUSER
	CreateDB        *bool
	ValidUntil      *string
	ConnLimit       *int64 // -1 = UNLIMITED
	SyslogAccess    string
	SessionTimeout  *int64 // 0 = RESET SESSION TIMEOUT
	InGroups        []string
	RenameTo        string
	OwnerTo         string
	SetParam        string
	SetValue        string // "default" resets
	ResetParam      string
	AddUsers        []string // CREATE GROUP ... WITH USER, ALTER GROUP ADD USER
	DropUsers       []string // ALTER GROUP DROP USER
	Force           bool     // DROP ROLE ... FORCE
}

// Grantee is a GRANT / REVOKE target.
type Grantee struct {
	Name string
	Kind string // user, group, role, public
}

// PrivSpec is one privilege, optionally on columns.
type PrivSpec struct {
	Name string // upper case; ALL for ALL [PRIVILEGES]
	Cols []string
}

// GrantStmt is GRANT / REVOKE.
type GrantStmt struct {
	Revoke      bool
	GrantOption bool // WITH GRANT OPTION / REVOKE GRANT OPTION FOR
	Privs       []PrivSpec
	// ObjKind: table, schema, database, function, procedure, language,
	// role (GRANT ROLE r TO ...), system (GRANT CREATE USER ... TO ROLE),
	// or other (datashares, models, ... accepted without effect).
	ObjKind string
	// AllInSchema is ON ALL TABLES | FUNCTIONS | PROCEDURES IN SCHEMA:
	// Objects are then the schemas.
	AllInSchema bool
	Objects     []string // functions: "name/arity" keys
	Grantees    []Grantee
	Cascade     bool
}

// DefaultPrivsStmt is ALTER DEFAULT PRIVILEGES.
type DefaultPrivsStmt struct {
	ForUsers []string
	Schemas  []string
	Grant    *GrantStmt // ObjKind tables, functions or procedures
}

// SessionAuth is SET / RESET SESSION AUTHORIZATION.
type SessionAuth struct {
	User string // "" = reset to the login user
}

// AlterOwner is ALTER TABLE | VIEW | SCHEMA | FUNCTION | PROCEDURE ...
// OWNER TO user.
type AlterOwner struct {
	Kind  string // table, schema, function, procedure, database
	Name  string // functions: "name/arity" key
	Owner string
}

func (*UserStmt) stmt()         {}
func (*GrantStmt) stmt()        {}
func (*DefaultPrivsStmt) stmt() {}
func (*SessionAuth) stmt()      {}
func (*AlterOwner) stmt()       {}

// nativeSecurity reports whether a statement starting with these words is
// parsed by the security parser.
func nativeSecurity(w0, w1, w2 string) bool {
	switch w0 {
	case "grant", "revoke":
		return true
	case "create", "drop":
		return w1 == "user" || w1 == "group" || w1 == "role"
	case "alter":
		if w1 == "user" || w1 == "group" || w1 == "role" {
			return true
		}
		return w1 == "default" && w2 == "privileges"
	}
	return false
}

func (p *parser) word() string {
	t := p.peek()
	if t.kind == tIdent {
		return strings.ToLower(t.text)
	}
	return ""
}

// name parses a user / group / role / object name (reserved words
// allowed: users are often called "user" or "group").
func (p *parser) name() (string, error) {
	t := p.peek()
	switch t.kind {
	case tQuoted:
		p.p++
		return t.text, nil
	case tIdent:
		p.p++
		return strings.ToLower(t.text), nil
	case tString:
		p.p++
		return t.text, nil
	}
	return "", p.errf("expected a name")
}

func (p *parser) nameList() ([]string, error) {
	var out []string
	for {
		n, err := p.name()
		if err != nil {
			return nil, err
		}
		out = append(out, n)
		if !p.acceptSym(",") {
			return out, nil
		}
	}
}

func (p *parser) stringValue() (string, error) {
	t := p.next()
	if t.kind != tString && t.kind != tIdent && t.kind != tNumber && t.kind != tQuoted {
		return "", p.errf("expected a value")
	}
	return t.text, nil
}

func (p *parser) intValue() (int64, error) {
	t := p.next()
	n, err := strconv.ParseInt(t.text, 10, 64)
	if t.kind != tNumber || err != nil {
		return 0, p.errf("expected a number")
	}
	return n, nil
}

func boolp(b bool) *bool { return &b }

func (p *parser) securityStmt() (Stmt, error) {
	w0 := p.word()
	p.next()
	switch w0 {
	case "grant", "revoke":
		return p.grantStmt(w0 == "revoke")
	case "alter":
		if p.acceptKw("default") {
			return p.defaultPrivs()
		}
	}
	u := &UserStmt{Action: w0, Kind: p.word()}
	p.next()
	switch w0 {
	case "drop":
		if p.acceptKw("if") {
			if err := p.expectKw("exists"); err != nil {
				return nil, err
			}
			u.IfExists = true
		}
		names, err := p.nameList()
		if err != nil {
			return nil, err
		}
		u.Names = names
		if p.acceptKw("force") {
			u.Force = true
		}
		p.acceptKw("restrict")
		p.acceptKw("cascade")
		return u, p.end()
	}
	n, err := p.name()
	if err != nil {
		return nil, err
	}
	u.Names = []string{n}
	switch u.Kind {
	case "group":
		if w0 == "create" {
			p.acceptKw("with")
			if p.acceptKw("user") {
				if u.AddUsers, err = p.nameList(); err != nil {
					return nil, err
				}
			}
			return u, p.end()
		}
		switch {
		case p.acceptKw("add"):
			p.acceptKw("user")
			u.AddUsers, err = p.nameList()
		case p.acceptKw("drop"):
			p.acceptKw("user")
			u.DropUsers, err = p.nameList()
		case p.acceptKw("rename"):
			if err = p.expectKw("to"); err == nil {
				u.RenameTo, err = p.name()
			}
		default:
			err = p.errf("expected ADD USER, DROP USER or RENAME TO")
		}
		if err != nil {
			return nil, err
		}
		return u, p.end()
	case "role":
		p.acceptKw("with")
		for p.peek().kind != tEOF && !p.isSym(";") {
			switch {
			case p.acceptKw("rename"):
				if err := p.expectKw("to"); err != nil {
					return nil, err
				}
				if u.RenameTo, err = p.name(); err != nil {
					return nil, err
				}
			case p.acceptKw("owner"):
				if err := p.expectKw("to"); err != nil {
					return nil, err
				}
				if u.OwnerTo, err = p.name(); err != nil {
					return nil, err
				}
			case p.acceptKw("externalid"):
				p.acceptKw("to")
				p.next()
			default:
				return nil, p.errf("unexpected ROLE option")
			}
		}
		return u, p.end()
	}
	// users
	p.acceptKw("with")
	for p.peek().kind != tEOF && !p.isSym(";") {
		p.acceptSym(",")
		switch {
		case p.acceptKw("password"):
			if p.acceptKw("disable") || p.acceptKw("null") {
				u.PasswordDisable = true
				continue
			}
			v, err := p.stringValue()
			if err != nil {
				return nil, err
			}
			u.Password = &v
		case p.acceptKw("createuser"):
			u.Superuser = boolp(true)
		case p.acceptKw("nocreateuser"):
			u.Superuser = boolp(false)
		case p.acceptKw("createdb"):
			u.CreateDB = boolp(true)
		case p.acceptKw("nocreatedb"):
			u.CreateDB = boolp(false)
		case p.acceptKw("syslog"):
			if err := p.expectKw("access"); err != nil {
				return nil, err
			}
			u.SyslogAccess = strings.ToUpper(p.next().text)
		case p.acceptKw("in"):
			if err := p.expectKw("group"); err != nil {
				return nil, err
			}
			if u.InGroups, err = p.nameList(); err != nil {
				return nil, err
			}
		case p.acceptKw("valid"):
			if err := p.expectKw("until"); err != nil {
				return nil, err
			}
			v, err := p.stringValue()
			if err != nil {
				return nil, err
			}
			u.ValidUntil = &v
		case p.acceptKw("connection"):
			if err := p.expectKw("limit"); err != nil {
				return nil, err
			}
			n := int64(-1)
			if !p.acceptKw("unlimited") {
				if n, err = p.intValue(); err != nil {
					return nil, err
				}
			}
			u.ConnLimit = &n
		case p.acceptKw("session"):
			if err := p.expectKw("timeout"); err != nil {
				return nil, err
			}
			n, err := p.intValue()
			if err != nil {
				return nil, err
			}
			u.SessionTimeout = &n
		case p.acceptKw("externalid"):
			p.next()
		case p.acceptKw("rename"):
			if err := p.expectKw("to"); err != nil {
				return nil, err
			}
			if u.RenameTo, err = p.name(); err != nil {
				return nil, err
			}
		case p.acceptKw("reset"):
			if p.acceptKw("session") {
				if err := p.expectKw("timeout"); err != nil {
					return nil, err
				}
				zero := int64(0)
				u.SessionTimeout = &zero
				continue
			}
			if u.ResetParam, err = p.name(); err != nil {
				return nil, err
			}
		case p.acceptKw("set"):
			if u.SetParam, err = p.name(); err != nil {
				return nil, err
			}
			if !p.acceptKw("to") && !p.acceptSym("=") {
				return nil, p.errf("expected TO or =")
			}
			var vals []string
			for {
				v, err := p.stringValue()
				if err != nil {
					return nil, err
				}
				vals = append(vals, v)
				if !p.acceptSym(",") {
					break
				}
			}
			u.SetValue = strings.Join(vals, ", ")
		default:
			return nil, p.errf("unexpected USER option")
		}
	}
	return u, nil
}

func (p *parser) end() error {
	p.acceptSym(";")
	if p.peek().kind != tEOF {
		return p.errf("unexpected text")
	}
	return nil
}

var objectKinds = map[string]string{
	"table": "table", "schema": "schema", "database": "database", "function": "function",
	"procedure": "procedure", "language": "language", "datashare": "datashare", "model": "model",
}

func (p *parser) grantStmt(revoke bool) (*GrantStmt, error) {
	g := &GrantStmt{Revoke: revoke}
	if revoke && p.isKw("grant") && p.peekN(1).kind == tIdent && strings.EqualFold(p.peekN(1).text, "option") {
		p.next()
		p.next()
		if err := p.expectKw("for"); err != nil {
			return nil, err
		}
		g.GrantOption = true
	}
	if revoke && p.isKw("admin") && strings.EqualFold(p.peekN(1).text, "option") {
		p.next()
		p.next()
		p.expectKw("for")
	}
	// GRANT ROLE r, ... TO ...
	if p.acceptKw("role") {
		g.ObjKind = "role"
		var err error
		if g.Objects, err = p.nameList(); err != nil {
			return nil, err
		}
		return g, p.grantees(g)
	}
	// privileges
	for {
		var words []string
		for p.peek().kind == tIdent && !p.isKw("on", "to", "from") {
			words = append(words, strings.ToUpper(p.next().text))
		}
		if len(words) == 0 {
			return nil, p.errf("expected a privilege")
		}
		priv := strings.Join(words, " ")
		switch priv {
		case "ALL PRIVILEGES":
			priv = "ALL"
		case "TEMPORARY":
			priv = "TEMP"
		}
		ps := PrivSpec{Name: priv}
		if p.acceptSym("(") {
			cols, err := p.nameList()
			if err != nil {
				return nil, err
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			ps.Cols = cols
		}
		g.Privs = append(g.Privs, ps)
		if !p.acceptSym(",") {
			break
		}
	}
	if !p.acceptKw("on") {
		// GRANT CREATE USER, ... TO ROLE r: system privileges
		g.ObjKind = "system"
		return g, p.grantees(g)
	}
	if p.acceptKw("all") {
		k := p.word()
		p.next()
		if err := p.expectKw("in", "schema"); err != nil {
			return nil, err
		}
		g.ObjKind = map[string]string{"tables": "table", "functions": "function", "procedures": "procedure"}[k]
		if g.ObjKind == "" {
			return nil, p.errf("expected TABLES, FUNCTIONS or PROCEDURES")
		}
		g.AllInSchema = true
		var err error
		if g.Objects, err = p.nameList(); err != nil {
			return nil, err
		}
		return g, p.grantees(g)
	}
	g.ObjKind = "table"
	if k, ok := objectKinds[p.word()]; ok {
		g.ObjKind = k
		p.next()
	} else if !(p.peek().kind == tIdent || p.peek().kind == tQuoted) || p.isKw("copy", "assumerole") {
		g.ObjKind = "other"
	}
	if g.ObjKind == "other" {
		for p.peek().kind != tEOF && !p.isKw("to", "from") {
			p.next()
		}
		return g, p.grantees(g)
	}
	for {
		parts, err := p.dottedName()
		if err != nil {
			return nil, err
		}
		name := strings.Join(parts, ".")
		if len(parts) == 2 && parts[0] == "public" && g.ObjKind != "schema" {
			name = parts[1]
		}
		if g.ObjKind == "function" || g.ObjKind == "procedure" {
			n := 0
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			depth, any := 1, false
			for depth > 0 && p.peek().kind != tEOF {
				t := p.next()
				switch {
				case t.kind == tSymbol && t.text == "(":
					depth++
				case t.kind == tSymbol && t.text == ")":
					depth--
				case t.kind == tSymbol && t.text == "," && depth == 1:
					n++
				default:
					any = true
				}
			}
			if any {
				n++
			}
			name = name + "/" + strconv.Itoa(n)
		}
		g.Objects = append(g.Objects, name)
		if !p.acceptSym(",") {
			break
		}
	}
	return g, p.grantees(g)
}

func (p *parser) grantees(g *GrantStmt) error {
	if g.Revoke {
		if err := p.expectKw("from"); err != nil {
			return err
		}
	} else if err := p.expectKw("to"); err != nil {
		return err
	}
	for {
		ge := Grantee{Kind: "user"}
		switch {
		case p.acceptKw("group"):
			ge.Kind = "group"
		case p.acceptKw("role"):
			ge.Kind = "role"
		case p.acceptKw("account"), p.acceptKw("namespace"):
			ge.Kind = "other"
		case p.isKw("public"):
			ge.Kind = "public"
		}
		n, err := p.name()
		if err != nil {
			return err
		}
		ge.Name = n
		if ge.Kind == "public" {
			ge.Name = ""
		}
		g.Grantees = append(g.Grantees, ge)
		if !p.acceptSym(",") {
			break
		}
	}
	for p.peek().kind != tEOF && !p.isSym(";") {
		switch {
		case p.acceptKw("with"):
			if p.acceptKw("grant") || p.acceptKw("admin") {
				if err := p.expectKw("option"); err != nil {
					return err
				}
				g.GrantOption = true
			}
		case p.acceptKw("cascade"):
			g.Cascade = true
		case p.acceptKw("restrict"):
		case p.acceptKw("granted"):
			p.acceptKw("by")
			p.next()
		default:
			p.next() // e.g. ALLOW / VIA DATA CATALOG for datashares
		}
	}
	return nil
}

func (p *parser) defaultPrivs() (*DefaultPrivsStmt, error) {
	if err := p.expectKw("privileges"); err != nil {
		return nil, err
	}
	d := &DefaultPrivsStmt{}
	for {
		switch {
		case p.acceptKw("for"):
			if !p.acceptKw("user") {
				p.acceptKw("role")
			}
			names, err := p.nameList()
			if err != nil {
				return nil, err
			}
			d.ForUsers = append(d.ForUsers, names...)
			continue
		case p.acceptKw("in"):
			if err := p.expectKw("schema"); err != nil {
				return nil, err
			}
			names, err := p.nameList()
			if err != nil {
				return nil, err
			}
			d.Schemas = append(d.Schemas, names...)
			continue
		}
		break
	}
	revoke := false
	switch {
	case p.acceptKw("grant"):
	case p.acceptKw("revoke"):
		revoke = true
	default:
		return nil, p.errf("expected GRANT or REVOKE")
	}
	g := &GrantStmt{Revoke: revoke}
	if revoke && p.isKw("grant") {
		p.next()
		if err := p.expectKw("option", "for"); err != nil {
			return nil, err
		}
		g.GrantOption = true
	}
	for {
		var words []string
		for p.peek().kind == tIdent && !p.isKw("on") {
			words = append(words, strings.ToUpper(p.next().text))
		}
		priv := strings.Join(words, " ")
		if priv == "ALL PRIVILEGES" {
			priv = "ALL"
		}
		g.Privs = append(g.Privs, PrivSpec{Name: priv})
		if !p.acceptSym(",") {
			break
		}
	}
	if err := p.expectKw("on"); err != nil {
		return nil, err
	}
	k := p.word()
	p.next()
	g.ObjKind = map[string]string{"tables": "table", "functions": "function", "procedures": "procedure"}[k]
	if g.ObjKind == "" {
		return nil, p.errf("expected TABLES, FUNCTIONS or PROCEDURES")
	}
	d.Grant = g
	return d, p.grantees(g)
}
