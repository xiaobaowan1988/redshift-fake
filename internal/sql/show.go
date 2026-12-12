package sql

import (
	"strconv"
	"strings"
)

// ShowObject is one of Redshift's metadata SHOW commands:
//
//	SHOW TABLES FROM SCHEMA [db.]schema [LIKE 'p'] [LIMIT n]
//	SHOW COLUMNS FROM TABLE [db.]schema.table [LIKE 'p'] [LIMIT n]
//	SHOW SCHEMAS FROM DATABASE db [LIKE 'p'] [LIMIT n]
//	SHOW DATABASES [LIKE 'p'] [LIMIT n]
//	SHOW FUNCTIONS FROM SCHEMA [db.]schema [LIKE 'p'] [LIMIT n]
//	SHOW TABLE | VIEW | EXTERNAL TABLE | MATERIALIZED VIEW name
//	SHOW PROCEDURE name [(argtypes)]
//	SHOW GRANTS [ON {TABLE | SCHEMA | DATABASE | FUNCTION} name] [FOR user]
type ShowObject struct {
	Kind  string   // tables, columns, schemas, databases, functions, table, view, external table, procedure, grants
	Name  []string // the dotted object name
	On    string   // SHOW GRANTS ON <On>
	For   string   // SHOW GRANTS FOR <For>
	Like  string
	Limit int64 // -1 when absent
}

func (*ShowObject) stmt() {}

// nativeShow reports whether SHOW <w1> <w2> is a Redshift metadata command
// handled by the native parser (rather than a PostgreSQL SHOW parameter).
func nativeShow(w1, w2, w3 string) bool {
	switch w1 {
	case "tables", "columns", "schemas", "functions":
		return w2 == "from"
	case "databases", "table", "view", "procedure", "grants":
		return true
	case "external":
		return w2 == "table"
	case "materialized":
		return w2 == "view"
	}
	return false
}

// dottedName parses a.b.c (any number of parts).
func (p *parser) dottedName() ([]string, error) {
	var out []string
	for {
		n, err := p.ident()
		if err != nil {
			return nil, err
		}
		out = append(out, n)
		if !p.acceptSym(".") {
			return out, nil
		}
	}
}

func (p *parser) showStmt() (Stmt, error) {
	sh := &ShowObject{Limit: -1}
	w := strings.ToLower(p.next().text)
	var err error
	switch w {
	case "tables", "columns", "schemas", "functions":
		sh.Kind = w
		if err := p.expectKw("from"); err != nil {
			return nil, err
		}
		p.next() // SCHEMA | TABLE | DATABASE
		if sh.Name, err = p.dottedName(); err != nil {
			return nil, err
		}
	case "databases":
		sh.Kind = w
	case "external", "materialized":
		p.next()
		sh.Kind = map[string]string{"external": "external table", "materialized": "view"}[w]
		if sh.Name, err = p.dottedName(); err != nil {
			return nil, err
		}
	case "table", "view", "procedure":
		sh.Kind = w
		if sh.Name, err = p.dottedName(); err != nil {
			return nil, err
		}
		if p.acceptSym("(") {
			for depth := 1; depth > 0 && p.peek().kind != tEOF; {
				t := p.next()
				if t.kind == tSymbol && t.text == "(" {
					depth++
				} else if t.kind == tSymbol && t.text == ")" {
					depth--
				}
			}
		}
	case "grants":
		sh.Kind = w
		if p.acceptKw("on") {
			sh.On = "table"
			if p.isKw("table", "schema", "database", "function", "procedure", "language", "datashare", "model") {
				sh.On = strings.ToLower(p.next().text)
			}
			if sh.Name, err = p.dottedName(); err != nil {
				return nil, err
			}
			if p.acceptSym("(") {
				for p.peek().kind != tEOF && !p.acceptSym(")") {
					p.next()
				}
			}
		}
		if p.acceptKw("for") {
			if p.isKw("role", "user", "group") {
				p.next()
			}
			if sh.For, err = p.ident(); err != nil {
				return nil, err
			}
		}
	default:
		return nil, p.errf("unsupported SHOW %s", strings.ToUpper(w))
	}
	if p.acceptKw("like") {
		t := p.next()
		if t.kind != tString {
			return nil, p.errf("expected a LIKE pattern")
		}
		sh.Like = t.text
	}
	if p.acceptKw("limit") {
		t := p.next()
		n, err := strconv.ParseInt(t.text, 10, 64)
		if t.kind != tNumber || err != nil {
			return nil, p.errf("expected a LIMIT count")
		}
		sh.Limit = n
	}
	return sh, nil
}
