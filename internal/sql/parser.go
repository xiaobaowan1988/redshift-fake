package sql

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

type tokKind int

const (
	tIdent tokKind = iota
	tQuoted
	tNumber
	tString
	tSymbol
	tEOF
)

type token struct {
	kind tokKind
	text string
	pos  int
}

func lex(src string) ([]token, error) {
	var toks []token
	i := 0
	for i < len(src) {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '-' && i+1 < len(src) && src[i+1] == '-':
			for i < len(src) && src[i] != '\n' {
				i++
			}
		case c == '_' || unicode.IsLetter(rune(c)):
			j := i
			for j < len(src) && (src[j] == '_' || unicode.IsLetter(rune(src[j])) || unicode.IsDigit(rune(src[j]))) {
				j++
			}
			toks = append(toks, token{tIdent, src[i:j], i})
			i = j
		case c == '"':
			j := strings.IndexByte(src[i+1:], '"')
			if j < 0 {
				return nil, fmt.Errorf("unterminated identifier at %d", i)
			}
			toks = append(toks, token{tQuoted, src[i+1 : i+1+j], i})
			i += j + 2
		case unicode.IsDigit(rune(c)) || (c == '.' && i+1 < len(src) && unicode.IsDigit(rune(src[i+1]))):
			j := i
			for j < len(src) && (unicode.IsDigit(rune(src[j])) || src[j] == '.' ||
				src[j] == 'e' || src[j] == 'E' ||
				((src[j] == '-' || src[j] == '+') && j > i && (src[j-1] == 'e' || src[j-1] == 'E'))) {
				j++
			}
			toks = append(toks, token{tNumber, src[i:j], i})
			i = j
		case c == '\'':
			var sb strings.Builder
			j := i + 1
			for {
				if j >= len(src) {
					return nil, fmt.Errorf("unterminated string at %d", i)
				}
				if src[j] == '\'' {
					if j+1 < len(src) && src[j+1] == '\'' {
						sb.WriteByte('\'')
						j += 2
						continue
					}
					break
				}
				sb.WriteByte(src[j])
				j++
			}
			toks = append(toks, token{tString, sb.String(), i})
			i = j + 1
		default:
			if i+1 < len(src) {
				switch two := src[i : i+2]; two {
				case "<=", ">=", "!=", "<>", "||", "::":
					toks = append(toks, token{tSymbol, two, i})
					i += 2
					continue
				}
			}
			if strings.IndexByte("(),*=<>;-+/%.:", c) >= 0 {
				toks = append(toks, token{tSymbol, string(c), i})
				i++
				continue
			}
			return nil, fmt.Errorf("unexpected character %q at %d", c, i)
		}
	}
	return append(toks, token{tEOF, "", len(src)}), nil
}

type parser struct {
	src  string
	toks []token
	p    int
	ctes []cteDef // WITH definitions in scope (innermost last)
}

type cteDef struct {
	name  string
	cols  []string
	text  string
	scope []cteDef
}

// cte instantiates a WITH definition by re-parsing its text, so every
// reference gets an independent AST.
func (p *parser) cte(name string) (*Select, []string, bool, error) {
	for i := len(p.ctes) - 1; i >= 0; i-- {
		d := p.ctes[i]
		if d.name != name {
			continue
		}
		toks, err := lex(d.text)
		if err != nil {
			return nil, nil, true, err
		}
		sub := &parser{src: d.text, toks: toks, ctes: d.scope}
		sel, err := sub.selectStmt()
		if err != nil {
			return nil, nil, true, err
		}
		return sel, d.cols, true, nil
	}
	return nil, nil, false, nil
}

// isSelectStart reports whether the next token starts a query.
func (p *parser) isSelectStart() bool { return p.isKw("select") || p.isKw("with") }

func (p *parser) peek() token { return p.toks[p.p] }
func (p *parser) peekN(n int) token {
	if p.p+n < len(p.toks) {
		return p.toks[p.p+n]
	}
	return p.toks[len(p.toks)-1]
}
func (p *parser) next() token { t := p.toks[p.p]; p.p++; return t }

func (p *parser) isKw(kws ...string) bool {
	t := p.peek()
	if t.kind != tIdent {
		return false
	}
	for _, k := range kws {
		if strings.EqualFold(t.text, k) {
			return true
		}
	}
	return false
}

func (p *parser) acceptKw(kw string) bool {
	if p.isKw(kw) {
		p.p++
		return true
	}
	return false
}

func (p *parser) expectKw(kws ...string) error {
	for _, kw := range kws {
		if !p.acceptKw(kw) {
			return p.errf("expected %s", strings.ToUpper(kw))
		}
	}
	return nil
}

func (p *parser) isSym(s string) bool {
	t := p.peek()
	return t.kind == tSymbol && t.text == s
}

func (p *parser) acceptSym(s string) bool {
	if p.isSym(s) {
		p.p++
		return true
	}
	return false
}

func (p *parser) expectSym(s string) error {
	if !p.acceptSym(s) {
		return p.errf("expected %q", s)
	}
	return nil
}

func (p *parser) errf(format string, args ...any) error {
	t := p.peek()
	near := t.text
	if t.kind == tEOF {
		near = "end of input"
	}
	return fmt.Errorf("syntax error at position %d near %q: %s", t.pos, near, fmt.Sprintf(format, args...))
}

var reserved = map[string]bool{
	"select": true, "from": true, "where": true, "and": true, "or": true, "not": true, "group": true,
	"by": true, "having": true, "order": true, "limit": true, "join": true, "inner": true, "on": true,
	"as": true, "asc": true, "desc": true, "case": true, "when": true, "then": true, "else": true,
	"end": true, "is": true, "null": true, "in": true, "like": true, "between": true, "set": true,
	"values": true, "distinct": true, "true": true, "false": true, "into": true, "left": true,
	"cross": true, "union": true, "right": true, "full": true, "outer": true, "exists": true,
	"with": true,
}

// ident parses an identifier (lower-cased unless quoted).
func (p *parser) ident() (string, error) {
	t := p.peek()
	switch {
	case t.kind == tQuoted:
		p.p++
		return t.text, nil
	case t.kind == tIdent && !reserved[strings.ToLower(t.text)]:
		p.p++
		return strings.ToLower(t.text), nil
	}
	return "", p.errf("expected identifier")
}

// qualifiedName parses name or db.name.
func (p *parser) qualifiedName() (string, error) {
	n, err := p.ident()
	if err != nil {
		return "", err
	}
	if p.isSym(".") && (p.peekN(1).kind == tIdent || p.peekN(1).kind == tQuoted) {
		p.p++
		m, err := p.ident()
		if err != nil {
			return "", err
		}
		return n + "." + m, nil
	}
	return n, nil
}

func (p *parser) statement() (Stmt, error) {
	switch {
	case p.isSelectStart():
		return p.selectStmt()
	case p.acceptKw("explain"):
		an := p.acceptKw("analyze")
		s, err := p.statement()
		if err != nil {
			return nil, err
		}
		return &Explain{Stmt: s, Analyze: an}, nil
	case nativeSecurity(p.word(), strings.ToLower(p.peekN(1).text), strings.ToLower(p.peekN(2).text)):
		return p.securityStmt()
	case p.acceptKw("create"):
		return p.create()
	case p.acceptKw("drop"):
		return p.drop()
	case p.acceptKw("insert"):
		return p.insert()
	case p.acceptKw("copy"):
		return p.copyStmt()
	case p.acceptKw("unload"):
		return p.unloadStmt()
	case p.acceptKw("show"):
		return p.showStmt()
	case p.acceptKw("delete"):
		if err := p.expectKw("from"); err != nil {
			return nil, err
		}
		t, err := p.qualifiedName()
		if err != nil {
			return nil, err
		}
		d := &Delete{Table: t}
		if p.acceptKw("where") {
			if d.Where, err = p.expr(); err != nil {
				return nil, err
			}
		}
		return d, nil
	case p.acceptKw("update"):
		return p.update()
	case p.acceptKw("vacuum"):
		// VACUUM [FULL | SORT ONLY | DELETE ONLY | REINDEX | RECLUSTER]
		//        [table [TO n PERCENT]] [BOOST]
		v := &Vacuum{Mode: "full"}
		switch {
		case p.acceptKw("full"):
		case p.acceptKw("sort"):
			v.Mode = "sort only"
			if err := p.expectKw("only"); err != nil {
				return nil, err
			}
		case p.acceptKw("delete"):
			v.Mode = "delete only"
			if err := p.expectKw("only"); err != nil {
				return nil, err
			}
		case p.acceptKw("reindex"):
			v.Mode = "reindex"
		case p.acceptKw("recluster"):
			v.Mode = "recluster"
		}
		if t := p.peek(); (t.kind == tIdent || t.kind == tQuoted) && !p.isKw("to", "boost") {
			name, err := p.qualifiedName()
			if err != nil {
				return nil, err
			}
			v.Table = name
		}
		if p.acceptKw("to") {
			t := p.next()
			if t.kind != tNumber {
				return nil, p.errf("expected a percentage")
			}
			n, err := strconv.Atoi(t.text)
			if err != nil || n < 0 || n > 100 {
				return nil, p.errf("VACUUM threshold must be between 0 and 100 percent")
			}
			v.Threshold = n
			if n == 0 {
				v.Threshold = -1 // TO 0 PERCENT: skip the phase's check
			}
			if err := p.expectKw("percent"); err != nil {
				return nil, err
			}
		}
		p.acceptKw("boost")
		return v, nil
	case p.isKw("analyze") && strings.EqualFold(p.peekN(1).text, "compression"):
		p.p += 2
		ac := &AnalyzeCompression{}
		if t := p.peek(); t.kind == tIdent || t.kind == tQuoted {
			name, err := p.qualifiedName()
			if err != nil {
				return nil, err
			}
			ac.Table = name
		}
		if p.acceptSym("(") { // column list: all columns are reported
			for !p.acceptSym(")") {
				if p.peek().kind == tEOF {
					return nil, p.errf("expected )")
				}
				p.next()
			}
		}
		if p.acceptKw("comprows") {
			p.next()
		}
		return ac, nil
	case p.peek().kind == tIdent && strings.EqualFold(p.peek().text, "alter") && p.p+1 < len(p.toks) && strings.EqualFold(p.toks[p.p+1].text, "table"):
		p.next()
		return p.alterTableRS()
	case p.acceptKw("analyze"):
		a := &Analyze{}
		if t := p.peek(); t.kind == tIdent || t.kind == tQuoted {
			name, err := p.qualifiedName()
			if err != nil {
				return nil, err
			}
			a.Table = name
		}
		return a, nil
	case p.acceptKw("begin"), p.acceptKw("start"):
		p.acceptKw("transaction")
		return &Begin{}, nil
	case p.acceptKw("commit"), p.acceptKw("end"):
		p.acceptKw("transaction")
		return &Commit{}, nil
	case p.acceptKw("rollback"), p.acceptKw("abort"):
		p.acceptKw("transaction")
		return &Rollback{}, nil
	case p.acceptKw("show"):
		t := p.next()
		if t.kind != tIdent {
			return nil, p.errf("expected what to SHOW")
		}
		return &Show{What: strings.ToLower(t.text)}, nil
	case p.acceptKw("set"):
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		if !p.acceptSym("=") {
			p.acceptKw("to")
		}
		t := p.next()
		if t.kind == tEOF {
			return nil, p.errf("expected value")
		}
		return &Set{Name: name, Value: strings.ToLower(t.text)}, nil
	case p.acceptKw("alter"):
		if err := p.expectKw("datashare"); err != nil {
			return nil, err
		}
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("add", "table"); err != nil {
			return nil, err
		}
		t, err := p.qualifiedName()
		if err != nil {
			return nil, err
		}
		return &AlterDatashare{Name: name, Table: t}, nil
	case p.acceptKw("refresh"):
		if err := p.expectKw("materialized", "view"); err != nil {
			return nil, err
		}
		n, err := p.qualifiedName()
		if err != nil {
			return nil, err
		}
		return &RefreshMaterializedView{Name: n}, nil
	}
	return nil, p.errf("unknown statement")
}

func (p *parser) colDefs() ([]ColDef, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	var cols []ColDef
	for {
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		cs, err := p.colType(name)
		if err != nil {
			return nil, err
		}
		if p.acceptKw("not") {
			if err := p.expectKw("null"); err != nil {
				return nil, err
			}
		}
		cols = append(cols, cs...)
		if !p.acceptSym(",") {
			break
		}
	}
	return cols, p.expectSym(")")
}

// colType parses a column type. STRUCT<f type, ...> (Spectrum also writes
// f:type) is flattened into one column per leaf field, named by its dotted
// path, e.g. addr.city.
func (p *parser) colType(name string) ([]ColDef, error) {
	tt := p.next()
	if tt.kind != tIdent {
		return nil, p.errf("expected type")
	}
	switch strings.ToLower(tt.text) {
	case "struct":
		if err := p.expectSym("<"); err != nil {
			return nil, err
		}
		var cols []ColDef
		for {
			f, err := p.ident()
			if err != nil {
				return nil, err
			}
			p.acceptSym(":")
			cs, err := p.colType(name + "." + f)
			if err != nil {
				return nil, err
			}
			cols = append(cols, cs...)
			if !p.acceptSym(",") {
				break
			}
		}
		return cols, p.expectSym(">")
	case "array", "map":
		return nil, p.errf("%s columns are not supported", strings.ToUpper(tt.text))
	}
	tname := strings.ToLower(tt.text)
	switch {
	case p.acceptKw("precision"): // DOUBLE PRECISION
		tname += " precision"
	case p.acceptKw("varying"): // CHARACTER VARYING
		tname += " varying"
	}
	if tname == "timestamp" || tname == "time" {
		if p.isKw("with", "without") {
			w := strings.ToLower(p.next().text)
			if !p.acceptKw("time") || !p.acceptKw("zone") {
				return nil, p.errf("expected TIME ZONE")
			}
			tname += " " + w + " time zone"
		}
	}
	var mods []int
	if p.acceptSym("(") { // varchar(20), decimal(10,2), varchar(max)
		for !p.acceptSym(")") {
			t := p.next()
			switch {
			case t.kind == tEOF:
				return nil, p.errf("unterminated type")
			case t.kind == tNumber:
				n, err := strconv.Atoi(t.text)
				if err != nil {
					return nil, p.errf("invalid type modifier %s", t.text)
				}
				mods = append(mods, n)
			case strings.EqualFold(t.text, "max"):
				if strings.HasPrefix(tname, "varb") {
					mods = append(mods, types.MaxVarbyteLen)
				} else {
					mods = append(mods, types.MaxVarchar)
				}
			}
		}
	}
	t, decl, err := types.DeclType(tname, mods)
	if err != nil {
		return nil, err
	}
	return []ColDef{{Name: name, Type: t, Decl: decl}}, nil
}

// alterTableRS parses the Redshift-only ALTER TABLE forms.
func (p *parser) alterTableRS() (Stmt, error) {
	if err := p.expectKw("table"); err != nil {
		return nil, err
	}
	name, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}
	at := &AlterTable{Name: strings.TrimPrefix(name, "public.")}
	switch {
	case p.acceptKw("append"):
		if err := p.expectKw("from"); err != nil {
			return nil, err
		}
		src, err := p.qualifiedName()
		if err != nil {
			return nil, err
		}
		op := AlterOp{Kind: AlterAppend, From: strings.TrimPrefix(src, "public.")}
		for p.isKw("ignoreextra", "filltarget") {
			op.Name = strings.ToLower(p.next().text)
		}
		at.Ops = append(at.Ops, op)
	case p.acceptKw("alter"):
		switch {
		case p.acceptKw("diststyle"):
			op := AlterOp{Kind: AlterDist, DistStyle: strings.ToUpper(p.next().text)}
			if op.DistStyle == "KEY" {
				if err := p.expectKw("distkey"); err != nil {
					return nil, err
				}
				if op.DistKey, err = p.ident(); err != nil {
					return nil, err
				}
			}
			at.Ops = append(at.Ops, op)
		case p.acceptKw("distkey"):
			op := AlterOp{Kind: AlterDist, DistStyle: "KEY"}
			if op.DistKey, err = p.ident(); err != nil {
				return nil, err
			}
			at.Ops = append(at.Ops, op)
		case p.isKw("sortkey", "compound", "interleaved"):
			if !p.acceptKw("compound") {
				p.acceptKw("interleaved")
			}
			if err := p.expectKw("sortkey"); err != nil {
				return nil, err
			}
			op := AlterOp{Kind: AlterSortKey}
			switch {
			case p.acceptKw("auto"), p.acceptKw("none"):
			default:
				if err := p.expectSym("("); err != nil {
					return nil, err
				}
				for {
					c, err := p.ident()
					if err != nil {
						return nil, err
					}
					op.SortKey = append(op.SortKey, c)
					if !p.acceptSym(",") {
						break
					}
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
			}
			at.Ops = append(at.Ops, op)
		case p.acceptKw("encode"):
			p.next()
			at.Ops = append(at.Ops, AlterOp{Kind: AlterNoop})
		case p.acceptKw("column"):
			// ALTER COLUMN c ENCODE e [, ALTER COLUMN c ENCODE e ...]:
			// column encodings do not apply to this storage format.
			for p.peek().kind != tEOF && !p.isSym(";") {
				p.next()
			}
			at.Ops = append(at.Ops, AlterOp{Kind: AlterNoop})
		default:
			return nil, p.errf("unsupported ALTER TABLE ... ALTER form")
		}
	default:
		return nil, p.errf("unsupported ALTER TABLE form")
	}
	return at, nil
}

func (p *parser) create() (Stmt, error) {
	switch {
	case p.acceptKw("table"):
		ct := &CreateTable{}
		if p.acceptKw("if") {
			if err := p.expectKw("not", "exists"); err != nil {
				return nil, err
			}
			ct.IfNotExists = true
		}
		var err error
		if ct.Name, err = p.qualifiedName(); err != nil {
			return nil, err
		}
		if p.isSym("(") {
			if ct.Cols, err = p.colDefs(); err != nil {
				return nil, err
			}
		}
		for {
			switch {
			case p.acceptKw("diststyle"):
				t := p.next()
				ct.DistStyle = strings.ToUpper(t.text)
				switch ct.DistStyle {
				case "EVEN", "KEY", "ALL", "AUTO":
				default:
					return nil, p.errf("bad DISTSTYLE %s", t.text)
				}
				continue
			case p.acceptKw("distkey"):
				if err := p.expectSym("("); err != nil {
					return nil, err
				}
				if ct.DistKey, err = p.ident(); err != nil {
					return nil, err
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				if ct.DistStyle == "" {
					ct.DistStyle = "KEY"
				}
				continue
			case p.acceptKw("compound"), p.acceptKw("sortkey"):
				if p.toks[p.p-1].text != "sortkey" && !strings.EqualFold(p.toks[p.p-1].text, "sortkey") {
					if err := p.expectKw("sortkey"); err != nil {
						return nil, err
					}
				}
				if err := p.expectSym("("); err != nil {
					return nil, err
				}
				for {
					c, err := p.ident()
					if err != nil {
						return nil, err
					}
					ct.SortKey = append(ct.SortKey, c)
					if !p.acceptSym(",") {
						break
					}
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				continue
			case p.acceptKw("as"):
				if ct.As, err = p.selectStmt(); err != nil {
					return nil, err
				}
				continue
			}
			break
		}
		if ct.Cols == nil && ct.As == nil {
			return nil, p.errf("expected column list or AS SELECT")
		}
		return ct, nil
	case p.acceptKw("external"):
		if p.acceptKw("schema") {
			// CREATE EXTERNAL SCHEMA [IF NOT EXISTS] s FROM DATA CATALOG |
			// HIVE METASTORE | POSTGRES | MYSQL | KINESIS | KAFKA |
			// REDSHIFT ... DATABASE 'db' ...: the schema is created (external
			// tables are then created in it with CREATE EXTERNAL TABLE).
			cs := &CreateSchema{}
			if p.acceptKw("if") {
				if err := p.expectKw("not", "exists"); err != nil {
					return nil, err
				}
				cs.IfNotExists = true
			}
			n, err := p.ident()
			if err != nil {
				return nil, err
			}
			cs.Name, cs.External = n, "data catalog"
			for p.peek().kind != tEOF && !p.isSym(";") {
				switch {
				case p.acceptKw("from"):
					var src []string
					for p.peek().kind == tIdent && !p.isKw("database", "iam_role", "uri", "schema", "region") {
						src = append(src, strings.ToLower(p.next().text))
					}
					if len(src) > 0 {
						cs.External = strings.Join(src, " ")
					}
				case p.acceptKw("database"):
					if t := p.next(); t.kind == tString || t.kind == tIdent {
						cs.ExternalDB = t.text
					}
				default:
					p.next()
				}
			}
			return cs, nil
		}
		if err := p.expectKw("table"); err != nil {
			return nil, err
		}
		et := &CreateExternalTable{Format: "parquet"}
		var err error
		if et.Name, err = p.qualifiedName(); err != nil {
			return nil, err
		}
		if et.Cols, err = p.colDefs(); err != nil {
			return nil, err
		}
		for {
			switch {
			case p.acceptKw("stored"):
				if err := p.expectKw("as"); err != nil {
					return nil, err
				}
				t := p.next()
				et.Format = strings.ToLower(t.text)
				continue
			case p.acceptKw("location"):
				t := p.next()
				if t.kind != tString {
					return nil, p.errf("expected location string")
				}
				et.Location = t.text
				continue
			case p.acceptKw("with"):
				if err := p.expectKw("header"); err != nil {
					return nil, err
				}
				et.Header = true
				continue
			}
			break
		}
		if et.Location == "" {
			return nil, p.errf("LOCATION is required")
		}
		switch et.Format {
		case "parquet", "csv", "iceberg", "col", "orc", "avro":
		default:
			return nil, fmt.Errorf("unsupported external format %q", et.Format)
		}
		return et, nil
	case p.acceptKw("materialized"):
		if err := p.expectKw("view"); err != nil {
			return nil, err
		}
		name, err := p.qualifiedName()
		if err != nil {
			return nil, err
		}
		// BACKUP YES|NO, DISTSTYLE x, DISTKEY(c), [COMPOUND|INTERLEAVED]
		// SORTKEY(c, ...), AUTO REFRESH YES|NO: accepted.
		for !p.isKw("as") && p.peek().kind != tEOF {
			if p.acceptSym("(") {
				for !p.acceptSym(")") && p.peek().kind != tEOF {
					p.next()
				}
				continue
			}
			p.next()
		}
		if err := p.expectKw("as"); err != nil {
			return nil, err
		}
		q, err := p.selectStmt()
		if err != nil {
			return nil, err
		}
		return &CreateMaterializedView{Name: name, Query: q}, nil
	case p.acceptKw("datashare"):
		n, err := p.ident()
		if err != nil {
			return nil, err
		}
		return &CreateDatashare{Name: n}, nil
	case p.acceptKw("database"):
		db, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("from", "datashare"); err != nil {
			return nil, err
		}
		share, err := p.ident()
		if err != nil {
			return nil, err
		}
		c := &CreateDatabaseFromShare{Database: db, Share: share}
		if p.acceptKw("of") {
			p.acceptKw("namespace")
			t := p.next()
			c.Producer = strings.Trim(t.text, "'")
		}
		return c, nil
	}
	return nil, p.errf("unsupported CREATE")
}

func (p *parser) drop() (Stmt, error) {
	d := &Drop{}
	switch {
	case p.acceptKw("table"):
		d.What = "table"
	case p.acceptKw("materialized"):
		if err := p.expectKw("view"); err != nil {
			return nil, err
		}
		d.What = "view"
	default:
		return nil, p.errf("expected TABLE or MATERIALIZED VIEW")
	}
	if p.acceptKw("if") {
		if err := p.expectKw("exists"); err != nil {
			return nil, err
		}
		d.IfExists = true
	}
	var err error
	d.Name, err = p.qualifiedName()
	return d, err
}

func (p *parser) insert() (Stmt, error) {
	if err := p.expectKw("into"); err != nil {
		return nil, err
	}
	t, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}
	ins := &Insert{Table: t}
	if p.isSym("(") && !(p.peekN(1).kind == tIdent && (strings.EqualFold(p.peekN(1).text, "select") || strings.EqualFold(p.peekN(1).text, "with"))) {
		p.p++
		for {
			c, err := p.ident()
			if err != nil {
				return nil, err
			}
			ins.Cols = append(ins.Cols, c)
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("values") {
		for {
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			var row []*Node
			for {
				e, err := p.expr()
				if err != nil {
					return nil, err
				}
				row = append(row, e)
				if !p.acceptSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			ins.Rows = append(ins.Rows, row)
			if !p.acceptSym(",") {
				break
			}
		}
		return ins, nil
	}
	paren := p.acceptSym("(")
	if ins.Query, err = p.selectStmt(); err != nil {
		return nil, err
	}
	if paren {
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	return ins, nil
}

// unloadStmt parses UNLOAD ('query') TO 'path' [options]. Options other
// than FORMAT, HEADER and DELIMITER (IAM_ROLE, ALLOWOVERWRITE, PARALLEL,
// ...) are accepted and ignored.
func (p *parser) unloadStmt() (Stmt, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	q := p.next()
	if q.kind != tString {
		return nil, p.errf("expected query string")
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	if err := p.expectKw("to"); err != nil {
		return nil, err
	}
	path := p.next()
	if path.kind != tString {
		return nil, p.errf("expected path string")
	}
	sel, err := ParseSelect(q.text)
	if err != nil {
		return nil, fmt.Errorf("UNLOAD query: %w", err)
	}
	u := &Unload{Query: sel, Path: path.text, Format: "text", Delimiter: "|"}
	delimSet := false
	for p.peek().kind != tEOF && !p.isSym(";") {
		switch {
		case p.acceptKw("format"):
			p.acceptKw("as")
			u.Format = strings.ToLower(p.next().text)
		case p.acceptKw("csv"):
			u.Format = "csv"
		case p.acceptKw("parquet"):
			u.Format = "parquet"
		case p.acceptKw("json"):
			u.Format = "json"
		case p.acceptKw("fixedwidth"):
			p.acceptKw("as")
			t := p.next()
			if t.kind != tString {
				return nil, p.errf("FIXEDWIDTH expects 'label:width,...'")
			}
			u.Format, u.FixedWidth = "fixedwidth", t.text
		case p.acceptKw("header"):
			u.Header = true
		case p.acceptKw("delimiter"):
			p.acceptKw("as")
			u.Delimiter, delimSet = p.next().text, true
		case p.acceptKw("null"):
			p.acceptKw("as")
			u.NullAs = p.next().text
		case p.acceptKw("partition"):
			if err := p.expectKw("by"); err != nil {
				return nil, err
			}
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			for {
				c, err := p.ident()
				if err != nil {
					return nil, err
				}
				u.PartitionBy = append(u.PartitionBy, strings.ToLower(c))
				if !p.acceptSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			p.acceptKw("include")
		case p.acceptKw("gzip"), p.acceptKw("bzip2"), p.acceptKw("zstd"):
			u.Compression = strings.ToLower(p.toks[p.p-1].text)
		case p.acceptKw("parallel"):
			if p.isKw("off", "false") {
				u.Single = true
			}
			p.next()
		case p.acceptKw("maxfilesize"):
			p.acceptKw("as")
			p.next()
			if p.isKw("mb", "gb") {
				p.next()
			}
		case p.acceptKw("addquotes"):
			u.AddQuotes = true
		case p.acceptKw("escape"):
			u.Escape = true
		case p.acceptKw("allowoverwrite"), p.acceptKw("cleanpath"), p.acceptKw("manifest"), p.acceptKw("encrypted"),
			p.acceptKw("iam_role"), p.acceptKw("credentials"), p.acceptKw("region"), p.acceptKw("kms_key_id"),
			p.acceptKw("extension"), p.acceptKw("rowgroupsize"), p.acceptKw("verbose"):
			p.acceptKw("as")
			if t := p.peek(); t.kind == tString || t.kind == tNumber || p.isKw("default", "auto") {
				p.next()
			}
			if p.isKw("mb", "gb") {
				p.next()
			}
		default:
			return nil, p.errf("unsupported UNLOAD option %s", p.peek().text)
		}
	}
	if !delimSet && u.Format == "csv" {
		u.Delimiter = ","
	}
	switch u.Format {
	case "csv", "parquet", "json", "text":
	case "fixedwidth":
		if u.Header || delimSet {
			return nil, fmt.Errorf("UNLOAD: FIXEDWIDTH cannot be used with HEADER or DELIMITER")
		}
		if u.FixedWidth == "" {
			return nil, fmt.Errorf("UNLOAD: FORMAT FIXEDWIDTH needs a FIXEDWIDTH 'label:width,...' specification")
		}
	default:
		return nil, fmt.Errorf("UNLOAD: unsupported format %s", u.Format)
	}
	return u, nil
}

func (p *parser) copyStmt() (Stmt, error) {
	t, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}
	c := &Copy{Table: t, Format: "text", Delimiter: "|"}
	if p.acceptSym("(") {
		for {
			n, err := p.ident()
			if err != nil {
				return nil, err
			}
			c.Cols = append(c.Cols, strings.ToLower(n))
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	if err := p.expectKw("from"); err != nil {
		return nil, err
	}
	path := p.next()
	if path.kind != tString {
		return nil, p.errf("expected path string")
	}
	c.Path = path.text
	delimSet := false
	str := func() string {
		p.acceptKw("as")
		return p.next().text
	}
	for p.peek().kind != tEOF && !p.isSym(";") {
		switch {
		case p.acceptKw("format"):
			p.acceptKw("as")
			c.Format = strings.ToLower(p.next().text)
			switch c.Format {
			case "json", "avro":
				if p.peek().kind == tString {
					c.JSONPaths = p.next().text
				}
			case "fixedwidth":
				if p.peek().kind == tString {
					c.FixedWidth = p.next().text
				}
			}
		case p.acceptKw("csv"):
			c.Format = "csv"
			if p.acceptKw("quote") {
				c.Quote = str()
			}
		case p.acceptKw("json"), p.acceptKw("avro"):
			c.Format = strings.ToLower(p.toks[p.p-1].text)
			if p.peek().kind == tString {
				c.JSONPaths = p.next().text
			}
		case p.acceptKw("parquet"), p.acceptKw("orc"):
			c.Format = strings.ToLower(p.toks[p.p-1].text)
		case p.acceptKw("fixedwidth"):
			p.acceptKw("as")
			t := p.next()
			if t.kind != tString {
				return nil, p.errf("FIXEDWIDTH expects 'label:width,...'")
			}
			c.Format, c.FixedWidth = "fixedwidth", t.text
		case p.acceptKw("shapefile"):
			return nil, p.errf("COPY format %s is not supported", p.toks[p.p-1].text)
		case p.acceptKw("ignoreheader"):
			c.Header = str() != "0"
		case p.acceptKw("header"):
			c.Header = true
		case p.acceptKw("maxerror"):
			n, err := strconv.Atoi(str())
			if err != nil {
				return nil, p.errf("MAXERROR expects a number")
			}
			c.MaxError = n
		case p.acceptKw("delimiter"):
			c.Delimiter, delimSet = str(), true
		case p.acceptKw("quote"):
			c.Quote = str()
		case p.acceptKw("null"):
			p.acceptKw("as")
			c.NullAs, c.NullSet = p.next().text, true
		case p.acceptKw("gzip"), p.acceptKw("bzip2"), p.acceptKw("lzop"), p.acceptKw("zstd"):
			c.Compression = strings.ToLower(p.toks[p.p-1].text)
		case p.acceptKw("emptyasnull"):
			c.EmptyAsNull = true
		case p.acceptKw("blanksasnull"):
			c.BlanksAsNull = true
		case p.acceptKw("trimblanks"):
			c.TrimBlanks = true
		case p.acceptKw("removequotes"):
			c.RemoveQuotes = true
		case p.acceptKw("escape"):
			c.Escape = true
		case p.acceptKw("truncatecolumns"):
			c.TruncateColumns = true
		case p.acceptKw("dateformat"), p.acceptKw("timeformat"), p.acceptKw("encoding"), p.acceptKw("acceptinvchars"),
			p.acceptKw("iam_role"), p.acceptKw("credentials"), p.acceptKw("region"), p.acceptKw("manifest"),
			p.acceptKw("compupdate"), p.acceptKw("statupdate"), p.acceptKw("access_key_id"), p.acceptKw("secret_access_key"),
			p.acceptKw("session_token"), p.acceptKw("master_symmetric_key"), p.acceptKw("encrypted"), p.acceptKw("comprows"),
			p.acceptKw("roundec"), p.acceptKw("explicit_ids"), p.acceptKw("fillrecord"), p.acceptKw("ignoreblanklines"),
			p.acceptKw("ignoreallerrors"), p.acceptKw("noload"), p.acceptKw("serializetojson"), p.acceptKw("acceptanydate"),
			p.acceptKw("ssh"), p.acceptKw("readratio"), p.acceptKw("with"), p.acceptKw("partition"):
			kw := strings.ToLower(p.toks[p.p-1].text)
			if kw == "explicit_ids" {
				c.ExplicitIDs = true
			}
			if kw == "fillrecord" {
				c.FillRecord = true
			}
			if kw == "ignoreblanklines" {
				c.IgnoreBlankLines = true
			}
			p.acceptKw("as")
			if t := p.peek(); t.kind == tString || t.kind == tNumber || p.isKw("on", "off", "true", "false", "default", "auto", "preset") {
				p.next()
			}
		default:
			return nil, p.errf("unsupported COPY option %s", p.peek().text)
		}
	}
	c.CSV = c.Format == "csv"
	if !delimSet && c.CSV {
		c.Delimiter = ","
	}
	switch c.Format {
	case "text", "csv", "json", "avro", "parquet", "orc", "col":
	case "fixedwidth":
		if c.FixedWidth == "" {
			return nil, fmt.Errorf("COPY: FORMAT FIXEDWIDTH needs a FIXEDWIDTH 'label:width,...' specification")
		}
		if delimSet || c.CSV {
			return nil, fmt.Errorf("COPY: FIXEDWIDTH cannot be used with DELIMITER or CSV")
		}
	default:
		return nil, fmt.Errorf("COPY: unsupported format %s", strings.ToUpper(c.Format))
	}
	return c, nil
}

func (p *parser) update() (Stmt, error) {
	t, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}
	u := &Update{Table: t}
	if err := p.expectKw("set"); err != nil {
		return nil, err
	}
	for {
		c, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym("="); err != nil {
			return nil, err
		}
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		u.Sets = append(u.Sets, SetClause{Col: c, Expr: e})
		if !p.acceptSym(",") {
			break
		}
	}
	if p.acceptKw("where") {
		if u.Where, err = p.expr(); err != nil {
			return nil, err
		}
	}
	return u, nil
}

func (p *parser) selectStmt() (*Select, error) {
	startTok := p.peek().pos
	if p.acceptKw("with") {
		saved := p.ctes
		defer func() { p.ctes = saved }()
		for {
			name, err := p.ident()
			if err != nil {
				return nil, err
			}
			var cols []string
			if p.acceptSym("(") {
				for {
					c, err := p.ident()
					if err != nil {
						return nil, err
					}
					cols = append(cols, c)
					if !p.acceptSym(",") {
						break
					}
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
			}
			if err := p.expectKw("as"); err != nil {
				return nil, err
			}
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			bodyStart := p.peek().pos
			if _, err := p.selectStmt(); err != nil {
				return nil, err
			}
			bodyEnd := p.peek().pos
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			scope := append([]cteDef(nil), p.ctes...)
			p.ctes = append(p.ctes, cteDef{name: name, cols: cols, text: p.src[bodyStart:bodyEnd], scope: scope})
			if !p.acceptSym(",") {
				break
			}
		}
	}
	if err := p.expectKw("select"); err != nil {
		return nil, err
	}
	s := &Select{Limit: -1}
	s.Distinct = p.acceptKw("distinct")
	for {
		item, err := p.selectItem()
		if err != nil {
			return nil, err
		}
		s.Items = append(s.Items, item)
		if !p.acceptSym(",") {
			break
		}
	}
	if p.acceptKw("from") {
		if err := p.fromClause(s); err != nil {
			return nil, err
		}
	}
	var err error
	if p.acceptKw("where") {
		if s.Where, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("group") {
		if err := p.expectKw("by"); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			s.GroupBy = append(s.GroupBy, e)
			if !p.acceptSym(",") {
				break
			}
		}
	}
	if p.acceptKw("having") {
		if s.Having, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("order") {
		if err := p.expectKw("by"); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			oi := OrderItem{Expr: e}
			if p.acceptKw("desc") {
				oi.Desc = true
			} else {
				p.acceptKw("asc")
			}
			s.OrderBy = append(s.OrderBy, oi)
			if !p.acceptSym(",") {
				break
			}
		}
	}
	if p.acceptKw("limit") {
		t := p.next()
		n, err := strconv.Atoi(t.text)
		if t.kind != tNumber || err != nil || n < 0 {
			p.p--
			return nil, p.errf("expected non-negative integer")
		}
		s.Limit = n
	}
	s.Text = strings.TrimSpace(p.src[startTok:p.peek().pos])
	return s, nil
}

func (p *parser) selectItem() (SelectItem, error) {
	if p.acceptSym("*") {
		return SelectItem{Star: true}, nil
	}
	if (p.peek().kind == tIdent || p.peek().kind == tQuoted) && p.peekN(1).text == "." && p.peekN(2).text == "*" {
		t, _ := p.ident()
		p.p += 2
		return SelectItem{Star: true, StarTable: t}, nil
	}
	e, err := p.expr()
	if err != nil {
		return SelectItem{}, err
	}
	item := SelectItem{Expr: e}
	if p.acceptKw("as") {
		if item.Alias, err = p.ident(); err != nil {
			return item, err
		}
	} else if t := p.peek(); (t.kind == tIdent && !reserved[strings.ToLower(t.text)]) || t.kind == tQuoted {
		item.Alias, _ = p.ident()
	}
	return item, nil
}

func (p *parser) tableRef() (FromItem, error) {
	var fi FromItem
	if p.acceptSym("(") {
		if !p.isSelectStart() {
			return fi, p.errf("expected subquery")
		}
		sub, err := p.selectStmt()
		if err != nil {
			return fi, err
		}
		if err := p.expectSym(")"); err != nil {
			return fi, err
		}
		fi.Sub = sub
	} else {
		name, err := p.qualifiedName()
		if err != nil {
			return FromItem{}, err
		}
		fi.Table = name
		if !strings.Contains(name, ".") {
			sub, cols, ok, err := p.cte(name)
			if err != nil {
				return fi, err
			}
			if ok {
				fi.Sub, fi.Cols, fi.Alias = sub, cols, name
			}
		}
	}
	var err error
	if p.acceptKw("as") {
		if fi.Alias, err = p.ident(); err != nil {
			return fi, err
		}
	} else if t := p.peek(); (t.kind == tIdent && !reserved[strings.ToLower(t.text)]) || t.kind == tQuoted {
		fi.Alias, _ = p.ident()
	}
	if fi.Sub != nil && p.acceptSym("(") {
		fi.Cols = nil
		for {
			c, err := p.ident()
			if err != nil {
				return fi, err
			}
			fi.Cols = append(fi.Cols, c)
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return fi, err
		}
	}
	if fi.Sub != nil && fi.Alias == "" {
		return fi, p.errf("subquery in FROM must have an alias")
	}
	return fi, nil
}

func (p *parser) fromClause(s *Select) error {
	fi, err := p.tableRef()
	if err != nil {
		return err
	}
	s.From = append(s.From, fi)
	for {
		var kind string
		switch {
		case p.acceptSym(","):
			kind = ""
		case p.acceptKw("cross"):
			kind = "cross"
		case p.acceptKw("inner"):
			kind = "inner"
		case p.isKw("join"):
			kind = "inner"
		case p.acceptKw("left"):
			kind = "left"
		case p.acceptKw("right"):
			kind = "right"
		case p.acceptKw("full"):
			kind = "full"
		default:
			return nil
		}
		if kind != "" {
			if kind == "left" || kind == "right" || kind == "full" {
				p.acceptKw("outer")
			}
			if err := p.expectKw("join"); err != nil {
				return err
			}
		}
		fi, err := p.tableRef()
		if err != nil {
			return err
		}
		fi.Join = kind
		if kind != "" && kind != "cross" {
			if err := p.expectKw("on"); err != nil {
				return err
			}
			if fi.On, err = p.expr(); err != nil {
				return err
			}
		}
		s.From = append(s.From, fi)
	}
}

// ---- expressions ----

func (p *parser) expr() (*Node, error) { return p.orExpr() }

func bin(op string, l, r *Node) *Node { return &Node{Kind: NBin, Op: op, Args: []*Node{l, r}} }

func (p *parser) orExpr() (*Node, error) {
	l, err := p.andExpr()
	if err != nil {
		return nil, err
	}
	for p.acceptKw("or") {
		r, err := p.andExpr()
		if err != nil {
			return nil, err
		}
		l = bin("OR", l, r)
	}
	return l, nil
}

func (p *parser) andExpr() (*Node, error) {
	l, err := p.notExpr()
	if err != nil {
		return nil, err
	}
	for p.acceptKw("and") {
		r, err := p.notExpr()
		if err != nil {
			return nil, err
		}
		l = bin("AND", l, r)
	}
	return l, nil
}

func (p *parser) notExpr() (*Node, error) {
	if p.acceptKw("not") {
		e, err := p.notExpr()
		if err != nil {
			return nil, err
		}
		return &Node{Kind: NUnary, Op: "NOT", Args: []*Node{e}}, nil
	}
	return p.cmpExpr()
}

var cmpOps = map[string]string{"=": "=", "!=": "<>", "<>": "<>", "<": "<", "<=": "<=", ">": ">", ">=": ">="}

func (p *parser) cmpExpr() (*Node, error) {
	l, err := p.addExpr()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		if op, ok := cmpOps[t.text]; ok && t.kind == tSymbol {
			p.p++
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			l = bin(op, l, r)
			continue
		}
		if p.acceptKw("is") {
			not := p.acceptKw("not")
			if err := p.expectKw("null"); err != nil {
				return nil, err
			}
			op := "IS NULL"
			if not {
				op = "IS NOT NULL"
			}
			l = &Node{Kind: NUnary, Op: op, Args: []*Node{l}}
			continue
		}
		neg := false
		if p.isKw("not") && (strings.EqualFold(p.peekN(1).text, "in") || strings.EqualFold(p.peekN(1).text, "like") || strings.EqualFold(p.peekN(1).text, "between")) {
			p.p++
			neg = true
		}
		switch {
		case p.acceptKw("in"):
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			n := &Node{Kind: NIn, Neg: neg, Args: []*Node{l}}
			if p.isSelectStart() {
				sub, err := p.selectStmt()
				if err != nil {
					return nil, err
				}
				n.Sub = sub
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				l = n
				continue
			}
			for {
				e, err := p.expr()
				if err != nil {
					return nil, err
				}
				n.Args = append(n.Args, e)
				if !p.acceptSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			l = n
			continue
		case p.acceptKw("like"):
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			l = &Node{Kind: NLike, Neg: neg, Args: []*Node{l, r}}
			continue
		case p.acceptKw("between"):
			lo, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("and"); err != nil {
				return nil, err
			}
			hi, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			b := bin("AND", bin(">=", l, lo), bin("<=", l, hi))
			if neg {
				b = &Node{Kind: NUnary, Op: "NOT", Args: []*Node{b}}
			}
			l = b
			continue
		}
		if neg {
			return nil, p.errf("expected IN, LIKE or BETWEEN")
		}
		return l, nil
	}
}

func (p *parser) addExpr() (*Node, error) {
	l, err := p.mulExpr()
	if err != nil {
		return nil, err
	}
	for {
		switch {
		case p.acceptSym("+"):
			r, err := p.mulExpr()
			if err != nil {
				return nil, err
			}
			l = bin("+", l, r)
		case p.acceptSym("-"):
			r, err := p.mulExpr()
			if err != nil {
				return nil, err
			}
			l = bin("-", l, r)
		case p.acceptSym("||"):
			r, err := p.mulExpr()
			if err != nil {
				return nil, err
			}
			l = &Node{Kind: NFunc, Name: "concat", Args: []*Node{l, r}}
		default:
			return l, nil
		}
	}
}

func (p *parser) mulExpr() (*Node, error) {
	l, err := p.unary()
	if err != nil {
		return nil, err
	}
	for {
		var op string
		switch {
		case p.acceptSym("*"):
			op = "*"
		case p.acceptSym("/"):
			op = "/"
		case p.acceptSym("%"):
			op = "%"
		default:
			return l, nil
		}
		r, err := p.unary()
		if err != nil {
			return nil, err
		}
		l = bin(op, l, r)
	}
}

func (p *parser) unary() (*Node, error) {
	if p.acceptSym("-") {
		e, err := p.unary()
		if err != nil {
			return nil, err
		}
		if e.Kind == NLit && !e.Val.Null {
			switch e.Val.Type {
			case types.Int64:
				e.Val.I = -e.Val.I
				return e, nil
			case types.Float64:
				e.Val.F = -e.Val.F
				return e, nil
			}
		}
		return &Node{Kind: NUnary, Op: "-", Args: []*Node{e}}, nil
	}
	p.acceptSym("+")
	e, err := p.primary()
	if err != nil {
		return nil, err
	}
	for p.acceptSym("::") {
		tn := p.next()
		if _, err := types.ParseType(tn.text); err != nil {
			return nil, err
		}
		e = &Node{Kind: NCast, TypeName: strings.ToLower(tn.text), Args: []*Node{e}}
	}
	return e, nil
}

func (p *parser) primary() (*Node, error) {
	t := p.peek()
	switch t.kind {
	case tNumber:
		p.p++
		if i, err := strconv.ParseInt(t.text, 10, 64); err == nil {
			return &Node{Kind: NLit, Val: types.IntValue(i)}, nil
		}
		v, err := types.NumberLiteral(t.text)
		if err != nil {
			p.p--
			return nil, p.errf("bad number")
		}
		return &Node{Kind: NLit, Val: v}, nil
	case tString:
		p.p++
		return &Node{Kind: NLit, Val: types.StringValue(t.text)}, nil
	case tSymbol:
		if p.acceptSym("(") {
			if p.isSelectStart() {
				sub, err := p.selectStmt()
				if err != nil {
					return nil, err
				}
				return &Node{Kind: NSubquery, Sub: sub}, p.expectSym(")")
			}
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			return e, p.expectSym(")")
		}
		return nil, p.errf("expected expression")
	case tQuoted:
		return p.columnRef()
	case tIdent:
		lw := strings.ToLower(t.text)
		switch lw {
		case "null":
			p.p++
			return &Node{Kind: NLit, Val: types.NullValue(types.Unknown)}, nil
		case "true", "false":
			p.p++
			return &Node{Kind: NLit, Val: types.BoolValue(lw == "true")}, nil
		case "case":
			return p.caseExpr()
		case "exists":
			p.p++
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			sub, err := p.selectStmt()
			if err != nil {
				return nil, err
			}
			return &Node{Kind: NExists, Sub: sub}, p.expectSym(")")
		case "cast":
			p.p++
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("as"); err != nil {
				return nil, err
			}
			tn := p.next()
			if _, err := types.ParseType(tn.text); err != nil {
				return nil, err
			}
			if p.acceptSym("(") {
				for !p.acceptSym(")") {
					if p.next().kind == tEOF {
						return nil, p.errf("unterminated type")
					}
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			return &Node{Kind: NCast, TypeName: strings.ToLower(tn.text), Args: []*Node{e}}, nil
		}
		if p.peekN(1).kind == tSymbol && p.peekN(1).text == "(" && !reserved[lw] {
			p.p += 2
			n := &Node{Kind: NFunc, Name: lw}
			if p.acceptSym("*") {
				n.Star = true
			} else {
				n.Distinct = p.acceptKw("distinct")
				if !p.isSym(")") {
					for {
						e, err := p.expr()
						if err != nil {
							return nil, err
						}
						n.Args = append(n.Args, e)
						if !p.acceptSym(",") {
							break
						}
					}
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			if p.isKw("over") && p.peekN(1).text == "(" {
				p.p += 2
				w, err := p.window()
				if err != nil {
					return nil, err
				}
				n.Over = w
			}
			return n, nil
		}
		return p.columnRef()
	}
	return nil, p.errf("expected expression")
}

func (p *parser) columnRef() (*Node, error) {
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	if p.isSym(".") && (p.peekN(1).kind == tIdent || p.peekN(1).kind == tQuoted) {
		p.p++
		col, err := p.ident()
		if err != nil {
			return nil, err
		}
		// t.a.b: nested field a.b of t (a.b alone may also name field b of
		// struct column a; resolution decides)
		for p.isSym(".") && (p.peekN(1).kind == tIdent || p.peekN(1).kind == tQuoted) {
			p.p++
			f, err := p.ident()
			if err != nil {
				return nil, err
			}
			col += "." + f
		}
		return &Node{Kind: NCol, Table: name, Name: col}, nil
	}
	return &Node{Kind: NCol, Name: name}, nil
}

func (p *parser) caseExpr() (*Node, error) {
	p.p++ // CASE
	n := &Node{Kind: NCase}
	if !p.isKw("when") {
		op, err := p.expr()
		if err != nil {
			return nil, err
		}
		n.HasOperand = true
		n.Args = append(n.Args, op)
	}
	for p.acceptKw("when") {
		c, err := p.expr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("then"); err != nil {
			return nil, err
		}
		v, err := p.expr()
		if err != nil {
			return nil, err
		}
		n.Args = append(n.Args, c, v)
	}
	if p.acceptKw("else") {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		n.Args = append(n.Args, e)
		n.HasElse = true
	}
	if err := p.expectKw("end"); err != nil {
		return nil, err
	}
	if len(n.Args) < 2 {
		return nil, p.errf("CASE needs WHEN")
	}
	return n, nil
}

// window parses the inside of OVER ( ... ) including the closing paren.
func (p *parser) window() (*Window, error) {
	w := &Window{}
	if p.acceptKw("partition") {
		if err := p.expectKw("by"); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			w.PartitionBy = append(w.PartitionBy, e)
			if !p.acceptSym(",") {
				break
			}
		}
	}
	if p.acceptKw("order") {
		if err := p.expectKw("by"); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			oi := OrderItem{Expr: e}
			if p.acceptKw("desc") {
				oi.Desc = true
			} else {
				p.acceptKw("asc")
			}
			w.OrderBy = append(w.OrderBy, oi)
			if !p.acceptSym(",") {
				break
			}
		}
	}
	if p.isKw("rows") || p.isKw("range") {
		f := &Frame{Rows: strings.EqualFold(p.next().text, "rows")}
		var err error
		if p.acceptKw("between") {
			if f.Start, err = p.bound(); err != nil {
				return nil, err
			}
			if err := p.expectKw("and"); err != nil {
				return nil, err
			}
			if f.End, err = p.bound(); err != nil {
				return nil, err
			}
		} else {
			if f.Start, err = p.bound(); err != nil {
				return nil, err
			}
			f.End = Bound{Kind: CurrentRow}
		}
		w.Frame = f
	}
	return w, p.expectSym(")")
}

func (p *parser) bound() (Bound, error) {
	switch {
	case p.acceptKw("unbounded"):
		if p.acceptKw("preceding") {
			return Bound{Kind: UnboundedPreceding}, nil
		}
		if err := p.expectKw("following"); err != nil {
			return Bound{}, err
		}
		return Bound{Kind: UnboundedFollowing}, nil
	case p.acceptKw("current"):
		return Bound{Kind: CurrentRow}, p.expectKw("row")
	}
	t := p.next()
	n, err := strconv.ParseInt(t.text, 10, 64)
	if t.kind != tNumber || err != nil || n < 0 {
		p.p--
		return Bound{}, p.errf("expected frame bound")
	}
	if p.acceptKw("preceding") {
		return Bound{Kind: Preceding, N: n}, nil
	}
	if err := p.expectKw("following"); err != nil {
		return Bound{}, err
	}
	return Bound{Kind: Following, N: n}, nil
}
