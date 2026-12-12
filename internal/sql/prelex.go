package sql

import (
	"fmt"
	"strconv"
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"
)

// Layer 2 of the front end: a pre-lexer over PostgreSQL's own scanner that
// removes the Redshift-only parts of a statement before it reaches the
// PostgreSQL grammar, and records what they said.
//
//   - CREATE TABLE storage attributes: DISTSTYLE, DISTKEY(c), [COMPOUND |
//     INTERLEAVED] SORTKEY(c, ...), SORTKEY AUTO, BACKUP YES|NO, ENCODE AUTO,
//     and the column attributes ENCODE x, DISTKEY, SORTKEY, IDENTITY(s, i).
//   - APPROXIMATE COUNT(DISTINCT x) becomes a marker function the translator
//     maps to the engine's distinct count.
//   - SELECT TOP n becomes a LIMIT of the outermost query.
//   - MINUS becomes EXCEPT.
//   - CONVERT(type, expr) becomes CAST(expr AS type).

// rsMeta is what the pre-lexer took out of a statement.
type rsMeta struct {
	distStyle  string
	distKey    string
	sortKey    []string
	interleave bool
	identity   []string // IDENTITY columns
	top        int      // SELECT TOP n (-1 = none)
}

const approxCountMarker = "rsf_approximate_count"

const listaggDistinctMarker = "rsf_listagg_distinct"

type ptok struct {
	start, end int
	tok        pg.Token
	text       string // source text
	lower      string
}

func scanTokens(src string) ([]ptok, error) {
	res, err := pg.Scan(src)
	if err != nil {
		return nil, err
	}
	var out []ptok
	for _, t := range res.Tokens {
		if t.Token == pg.Token_SQL_COMMENT || t.Token == pg.Token_C_COMMENT {
			continue
		}
		s := src[t.Start:t.End]
		out = append(out, ptok{start: int(t.Start), end: int(t.End), tok: t.Token, text: s, lower: strings.ToLower(s)})
	}
	return out, nil
}

// firstWords returns the leading words of a statement (lower case).
func firstWords(src string, n int) []string {
	toks, err := scanTokens(src)
	if err != nil {
		return nil
	}
	var out []string
	for _, t := range toks {
		if len(out) == n {
			break
		}
		out = append(out, t.lower)
	}
	return out
}

// prelex rewrites src into PostgreSQL syntax.
func prelex(src string) (string, *rsMeta, error) {
	toks, err := scanTokens(src)
	if err != nil {
		return "", nil, err
	}
	m := &rsMeta{top: -1}
	drop := make([]bool, len(toks)) // tokens removed
	repl := make(map[int]string)    // token replaced by text
	isCreateTable := false
	i := 0
	if len(toks) > 0 && toks[0].lower == "create" {
		i = 1
		for i < len(toks) && (toks[i].lower == "temp" || toks[i].lower == "temporary" || toks[i].lower == "local" || toks[i].lower == "global") {
			i++
		}
		isCreateTable = i < len(toks) && toks[i].lower == "table"
	}
	sym := func(k int, s string) bool { return k < len(toks) && toks[k].text == s }
	// matching returns the index of the ')' closing the '(' at k.
	matching := func(k int) int {
		d := 0
		for j := k; j < len(toks); j++ {
			switch toks[j].text {
			case "(":
				d++
			case ")":
				d--
				if d == 0 {
					return j
				}
			}
		}
		return len(toks) - 1
	}
	identList := func(from, to int) []string {
		var out []string
		for j := from + 1; j < to; j++ {
			if toks[j].text != "," {
				out = append(out, identName(toks[j].text))
			}
		}
		return out
	}
	if isCreateTable {
		// Column list: the '(' right after the (qualified) table name.
		colStart, colEnd := -1, -1
		j := i + 1
		if j+2 < len(toks) && toks[j].lower == "if" && toks[j+1].lower == "not" && toks[j+2].lower == "exists" {
			j += 3
		}
		j++ // name
		for j+1 < len(toks) && toks[j].text == "." {
			j += 2
		}
		if sym(j, "(") {
			colStart, colEnd = j, matching(j)
		}
		if colStart >= 0 {
			depth, col := 0, ""
			for j := colStart; j <= colEnd; j++ {
				t := toks[j]
				switch t.text {
				case "(":
					depth++
					if depth == 1 && j+1 < len(toks) {
						col = identName(toks[j+1].text)
					}
					continue
				case ")":
					depth--
					continue
				case ",":
					if depth == 1 && j+1 < len(toks) {
						col = identName(toks[j+1].text)
					}
					continue
				}
				if depth != 1 {
					continue
				}
				switch t.lower {
				case "encode":
					if j+1 < colEnd && toks[j+1].tok != pg.Token_ASCII_44 && toks[j+1].text != ")" {
						drop[j], drop[j+1] = true, true
					}
				case "distkey":
					if !sym(j+1, "(") {
						drop[j] = true
						m.distKey = col
						if m.distStyle == "" {
							m.distStyle = "KEY"
						}
					}
				case "sortkey":
					if !sym(j+1, "(") {
						drop[j] = true
						m.sortKey = append(m.sortKey, col)
					}
				case "identity":
					if sym(j+1, "(") {
						e := matching(j + 1)
						for k := j; k <= e; k++ {
							drop[k] = true
						}
						m.identity = append(m.identity, col)
					}
				}
			}
		}
		// Table attributes after the column list (or before AS).
		from := i
		if colEnd >= 0 {
			from = colEnd + 1
		}
		for j := from; j < len(toks); j++ {
			t := toks[j]
			if t.lower == "as" {
				break
			}
			switch t.lower {
			case "diststyle":
				if j+1 >= len(toks) {
					return "", nil, fmt.Errorf("syntax error: DISTSTYLE needs a style")
				}
				m.distStyle = strings.ToUpper(toks[j+1].lower)
				switch m.distStyle {
				case "EVEN", "KEY", "ALL", "AUTO":
				default:
					return "", nil, fmt.Errorf("bad DISTSTYLE %s", toks[j+1].text)
				}
				drop[j], drop[j+1] = true, true
				j++
			case "distkey":
				if sym(j+1, "(") {
					e := matching(j + 1)
					if ks := identList(j+1, e); len(ks) == 1 {
						m.distKey = ks[0]
					} else {
						return "", nil, fmt.Errorf("DISTKEY takes one column")
					}
					for k := j; k <= e; k++ {
						drop[k] = true
					}
					if m.distStyle == "" {
						m.distStyle = "KEY"
					}
					j = e
				}
			case "compound", "interleaved":
				if j+1 < len(toks) && toks[j+1].lower == "sortkey" {
					m.interleave = t.lower == "interleaved"
					drop[j] = true
				}
			case "sortkey":
				drop[j] = true
				switch {
				case sym(j+1, "("):
					e := matching(j + 1)
					m.sortKey = identList(j+1, e)
					for k := j; k <= e; k++ {
						drop[k] = true
					}
					j = e
				case j+1 < len(toks) && toks[j+1].lower == "auto":
					drop[j+1] = true
					j++
				}
			case "backup":
				if j+1 < len(toks) {
					drop[j], drop[j+1] = true, true
					j++
				}
			case "encode":
				if j+1 < len(toks) && toks[j+1].lower == "auto" {
					drop[j], drop[j+1] = true, true
					j++
				}
			}
		}
	}
	depth := 0
	for j := 0; j < len(toks); j++ {
		t := toks[j]
		switch t.text {
		case "(":
			depth++
		case ")":
			depth--
		}
		switch {
		case t.lower == "notnull" && j > 0 && (toks[j-1].text == "," || toks[j-1].text == "." || toks[j-1].lower == "select" || toks[j-1].text == "("):
			// PG_TABLE_DEF.notnull: a column name, not the NOTNULL operator
			repl[j] = `"notnull"`
		case t.lower == "listagg" && sym(j+1, "(") && j+2 < len(toks) && toks[j+2].lower == "distinct":
			// PostgreSQL rejects DISTINCT with WITHIN GROUP; Redshift allows it
			repl[j] = listaggDistinctMarker
			drop[j+2] = true
		case t.lower == "approximate" && j+1 < len(toks) && toks[j+1].lower == "count":
			drop[j] = true
			repl[j+1] = approxCountMarker
		case t.lower == "minus" && t.tok == pg.Token_IDENT && j > 0 && j+1 < len(toks) &&
			(toks[j+1].lower == "select" || toks[j+1].text == "(" || toks[j+1].lower == "all"):
			repl[j] = "EXCEPT"
		case t.lower == "select" && j+2 < len(toks) && toks[j+1].lower == "top" && toks[j+2].tok == pg.Token_ICONST && depth == 0 && m.top < 0:
			n, err := strconv.Atoi(toks[j+2].text)
			if err != nil {
				return "", nil, err
			}
			m.top = n
			drop[j+1], drop[j+2] = true, true
		case t.lower == "convert" && sym(j+1, "("):
			e := matching(j + 1)
			comma := -1
			d := 0
			for k := j + 1; k < e; k++ {
				switch toks[k].text {
				case "(":
					d++
				case ")":
					d--
				case ",":
					if d == 1 && comma < 0 {
						comma = k
					}
				}
			}
			if comma < 0 {
				continue
			}
			typ := src[toks[j+2].start:toks[comma-1].end]
			inner, _, err := prelex(src[toks[comma+1].start:toks[e-1].end])
			if err != nil {
				return "", nil, err
			}
			repl[j] = "CAST(" + inner + " AS " + typ + ")"
			for k := j + 1; k <= e; k++ {
				drop[k] = true
			}
			j = e
			continue
		}
	}
	// Rebuild the text, keeping the original spacing between kept tokens.
	var sb strings.Builder
	prev := 0
	for j, t := range toks {
		if drop[j] {
			sb.WriteString(src[prev:t.start])
			sb.WriteByte(' ')
			prev = t.end
			continue
		}
		sb.WriteString(src[prev:t.start])
		if r, ok := repl[j]; ok {
			sb.WriteString(r)
		} else {
			sb.WriteString(t.text)
		}
		prev = t.end
	}
	sb.WriteString(src[prev:])
	return sb.String(), m, nil
}

// identName normalizes an identifier token: quoted names keep their case.
func identName(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return strings.ToLower(s)
}
