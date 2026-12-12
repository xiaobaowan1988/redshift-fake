// Package sqlparse parses the SQL subset understood by the engine:
//
//	SELECT * | item[, item...] FROM table
//	  [WHERE col op literal [AND ...]]
//	  [GROUP BY col[, col...]]
//	  [LIMIT n]
//
// where item is a column or SUM/COUNT/MIN/MAX/AVG(col), COUNT(*), and op is
// one of = != <> < <= > >=.
package sqlparse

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
		c := rune(src[i])
		switch {
		case unicode.IsSpace(c):
			i++
		case c == '_' || unicode.IsLetter(c):
			j := i
			for j < len(src) && (src[j] == '_' || unicode.IsLetter(rune(src[j])) || unicode.IsDigit(rune(src[j]))) {
				j++
			}
			toks = append(toks, token{tIdent, src[i:j], i})
			i = j
		case unicode.IsDigit(c) || (c == '.' && i+1 < len(src) && unicode.IsDigit(rune(src[i+1]))):
			j := i
			for j < len(src) && (unicode.IsDigit(rune(src[j])) || src[j] == '.' || src[j] == 'e' || src[j] == 'E' ||
				((src[j] == '-' || src[j] == '+') && (src[j-1] == 'e' || src[j-1] == 'E'))) {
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
			two := ""
			if i+1 < len(src) {
				two = src[i : i+2]
			}
			switch two {
			case "<=", ">=", "!=", "<>":
				toks = append(toks, token{tSymbol, two, i})
				i += 2
				continue
			}
			if strings.ContainsRune("(),*=<>;-", c) {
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
	toks []token
	p    int
}

func (p *parser) peek() token { return p.toks[p.p] }
func (p *parser) next() token { t := p.toks[p.p]; p.p++; return t }

func (p *parser) isKw(kw string) bool {
	t := p.peek()
	return t.kind == tIdent && strings.EqualFold(t.text, kw)
}

func (p *parser) expectKw(kw string) error {
	if !p.isKw(kw) {
		return p.errf("expected %s", kw)
	}
	p.p++
	return nil
}

func (p *parser) isSym(s string) bool {
	t := p.peek()
	return t.kind == tSymbol && t.text == s
}

func (p *parser) expectSym(s string) error {
	if !p.isSym(s) {
		return p.errf("expected %q", s)
	}
	p.p++
	return nil
}

func (p *parser) errf(format string, args ...any) error {
	t := p.peek()
	near := t.text
	if t.kind == tEOF {
		near = "end of input"
	}
	return fmt.Errorf("syntax error at %d near %q: %s", t.pos, near, fmt.Sprintf(format, args...))
}

var keywords = map[string]bool{"select": true, "from": true, "where": true, "and": true, "group": true, "by": true, "limit": true}

func (p *parser) ident() (string, error) {
	t := p.peek()
	if t.kind != tIdent || keywords[strings.ToLower(t.text)] {
		return "", p.errf("expected identifier")
	}
	p.p++
	return t.text, nil
}

var aggFuncs = map[string]types.AggFunc{
	"sum": types.Sum, "count": types.Count, "min": types.Min, "max": types.Max, "avg": types.Avg,
}

// Parse parses a single statement.
func Parse(sql string) (*types.Query, error) {
	toks, err := lex(sql)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	q := &types.Query{Limit: -1}

	if err := p.expectKw("select"); err != nil {
		return nil, err
	}
	if p.isSym("*") {
		p.p++
		q.Star = true
	} else {
		for {
			item, err := p.selectItem()
			if err != nil {
				return nil, err
			}
			q.Select = append(q.Select, item)
			if !p.isSym(",") {
				break
			}
			p.p++
		}
	}
	if err := p.expectKw("from"); err != nil {
		return nil, err
	}
	if q.Table, err = p.ident(); err != nil {
		return nil, err
	}
	if p.isKw("where") {
		p.p++
		for {
			pred, err := p.predicate()
			if err != nil {
				return nil, err
			}
			q.Where = append(q.Where, pred)
			if !p.isKw("and") {
				break
			}
			p.p++
		}
	}
	if p.isKw("group") {
		p.p++
		if err := p.expectKw("by"); err != nil {
			return nil, err
		}
		for {
			c, err := p.ident()
			if err != nil {
				return nil, err
			}
			q.GroupBy = append(q.GroupBy, c)
			if !p.isSym(",") {
				break
			}
			p.p++
		}
	}
	if p.isKw("limit") {
		p.p++
		t := p.next()
		n, err := strconv.Atoi(t.text)
		if t.kind != tNumber || err != nil || n < 0 {
			p.p--
			return nil, p.errf("expected non-negative integer")
		}
		q.Limit = n
	}
	if p.isSym(";") {
		p.p++
	}
	if p.peek().kind != tEOF {
		return nil, p.errf("unexpected trailing input")
	}
	return q, nil
}

func (p *parser) selectItem() (types.SelectItem, error) {
	t := p.peek()
	if t.kind == tIdent && p.toks[p.p+1].kind == tSymbol && p.toks[p.p+1].text == "(" {
		fn, ok := aggFuncs[strings.ToLower(t.text)]
		if !ok {
			return types.SelectItem{}, p.errf("unknown function %s", t.text)
		}
		p.p += 2
		var col string
		if p.isSym("*") {
			p.p++
			col = "*"
		} else {
			c, err := p.ident()
			if err != nil {
				return types.SelectItem{}, err
			}
			col = c
		}
		if err := p.expectSym(")"); err != nil {
			return types.SelectItem{}, err
		}
		return types.SelectItem{Agg: &types.AggExpr{Func: fn, Col: col}}, nil
	}
	c, err := p.ident()
	if err != nil {
		return types.SelectItem{}, err
	}
	return types.SelectItem{Col: c}, nil
}

var ops = map[string]types.CmpOp{
	"=": types.EQ, "!=": types.NE, "<>": types.NE, "<": types.LT, "<=": types.LE, ">": types.GT, ">=": types.GE,
}

func (p *parser) predicate() (types.Predicate, error) {
	col, err := p.ident()
	if err != nil {
		return types.Predicate{}, err
	}
	t := p.next()
	op, ok := ops[t.text]
	if t.kind != tSymbol || !ok {
		p.p--
		return types.Predicate{}, p.errf("expected comparison operator")
	}
	v, err := p.literal()
	if err != nil {
		return types.Predicate{}, err
	}
	return types.Predicate{Col: col, Op: op, Val: v}, nil
}

func (p *parser) literal() (types.Value, error) {
	neg := false
	if p.isSym("-") {
		p.p++
		neg = true
	}
	t := p.next()
	switch t.kind {
	case tNumber:
		if i, err := strconv.ParseInt(t.text, 10, 64); err == nil {
			if neg {
				i = -i
			}
			return types.IntValue(i), nil
		}
		f, err := strconv.ParseFloat(t.text, 64)
		if err != nil {
			p.p--
			return types.Value{}, p.errf("bad number")
		}
		if neg {
			f = -f
		}
		return types.FloatValue(f), nil
	case tString:
		if !neg {
			return types.StringValue(t.text), nil
		}
	}
	p.p--
	return types.Value{}, p.errf("expected literal")
}
