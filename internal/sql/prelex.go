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
	pivots     []pivotText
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
	// CREATE PROCEDURE ... NONATOMIC: Redshift's non-atomic mode (each
	// statement commits) is accepted; the engine runs procedures the same
	// way in both modes, committing at COMMIT and at the end.
	if len(toks) > 3 && toks[0].lower == "create" {
		isProc := false
		for _, tk := range toks[1:min(len(toks), 5)] {
			isProc = isProc || tk.lower == "procedure"
		}
		for k, tk := range toks {
			if isProc && tk.lower == "nonatomic" {
				drop[k] = true
			}
		}
	}
	// MERGE ... REMOVE DUPLICATES (Redshift's simplified MERGE): replace
	// matched target rows by the source rows and insert the others.
	if n := len(toks); n > 2 && toks[0].lower == "merge" {
		e := n
		if toks[e-1].text == ";" {
			e--
		}
		if e >= 2 && toks[e-2].lower == "remove" && toks[e-1].lower == "duplicates" {
			repl[e-2] = "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (__rsf_remove_duplicates)"
			drop[e-1] = true
		}
	}
	// PartiQL FROM t, t.arr AS x AT i: the element index is kept in the
	// alias (x__rsf_at__i), which the binder's unnest rewrite splits.
	for k := 2; k+1 < len(toks); k++ {
		if toks[k].lower != "at" || !isWord(toks[k-1].text) || !isWord(toks[k+1].text) || toks[k+1].lower == "time" {
			continue
		}
		if toks[k-2].lower != "as" && !isWord(toks[k-2].text) {
			continue
		}
		if k+2 < len(toks) && (toks[k+2].lower == "zone" || toks[k+2].text == "(" || toks[k+2].text == ".") {
			continue
		}
		repl[k-1] = toks[k-1].lower + AtIndexSep + toks[k+1].lower
		drop[k], drop[k+1] = true, true
		k++
	}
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
				case "generated":
					// GENERATED BY DEFAULT AS IDENTITY(s, i): keep IDENTITY(...)
					if j+3 < colEnd && toks[j+1].lower == "by" && toks[j+2].lower == "default" && toks[j+3].lower == "as" {
						drop[j], drop[j+1], drop[j+2], drop[j+3] = true, true, true, true
					} else if j+2 < colEnd && toks[j+1].lower == "always" && toks[j+2].lower == "as" {
						drop[j], drop[j+1], drop[j+2] = true, true, true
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
		case t.lower == "max" && j >= 2 && toks[j-1].text == "(" && sym(j+1, ")") &&
			(toks[j-2].lower == "varchar" || toks[j-2].lower == "char" || toks[j-2].lower == "nvarchar" || toks[j-2].lower == "varying" ||
				toks[j-2].lower == "character" || toks[j-2].lower == "varbyte" || toks[j-2].lower == "varbinary" || toks[j-2].lower == "bpchar"):
			repl[j] = "65535"
			if l := toks[j-2].lower; l == "varbyte" || l == "varbinary" {
				repl[j] = "1024000"
			}
		case t.lower == "array" && sym(j+1, "(") && j+2 < len(toks) && toks[j+2].lower != "select" && toks[j+2].lower != "with" && toks[j+2].lower != "values":
			// Redshift's ARRAY(a, b, ...) constructor (PostgreSQL reads
			// ARRAY(...) as an array subquery)
			repl[j] = "rsf_array"
		case t.lower == "approximate" && j+1 < len(toks) && (toks[j+1].lower == "percentile_disc"):
			drop[j] = true
		case t.lower == "with" && j+3 < len(toks) && toks[j+1].lower == "no" && toks[j+2].lower == "schema" && toks[j+3].lower == "binding" && depth == 0:
			// late-binding views: CREATE VIEW ... WITH NO SCHEMA BINDING
			drop[j], drop[j+1], drop[j+2], drop[j+3] = true, true, true, true
			j += 3
		case t.lower == "auto" && j+2 < len(toks) && toks[j+1].lower == "refresh" && (toks[j+2].lower == "yes" || toks[j+2].lower == "no") && depth == 0:
			// CREATE MATERIALIZED VIEW ... AUTO REFRESH YES|NO
			drop[j], drop[j+1], drop[j+2] = true, true, true
			j += 2
		case t.lower == "backup" && j+1 < len(toks) && (toks[j+1].lower == "yes" || toks[j+1].lower == "no") && depth == 0 && !isCreateTable:
			drop[j], drop[j+1] = true, true
			j++
		case (t.lower == "predicate" || t.lower == "all") && j+1 < len(toks) && toks[j+1].lower == "columns" && len(toks) > 0 && toks[0].lower == "analyze":
			drop[j], drop[j+1] = true, true
			j++
		case t.lower == "notnull" && j > 0 && (toks[j-1].text == "," || toks[j-1].text == "." || toks[j-1].lower == "select" || toks[j-1].text == "("):
			// PG_TABLE_DEF.notnull: a column name, not the NOTNULL operator
			repl[j] = `"notnull"`
		case (t.lower == "ignore" || t.lower == "respect") && j+1 < len(toks) && toks[j+1].lower == "nulls" && j > 0:
			// IGNORE | RESPECT NULLS, inside the call (FIRST_VALUE(x IGNORE
			// NULLS)) or after it (LAG(x) IGNORE NULLS OVER ...): the
			// function name gets a marker prefix.
			drop[j], drop[j+1] = true, true
			if t.lower == "ignore" {
				if f := windowCallName(toks, j); f >= 0 {
					if r, ok := repl[f]; ok {
						repl[f] = ignoreNullsPrefix + r
					} else {
						repl[f] = ignoreNullsPrefix + toks[f].text
					}
				}
			}
			j++
		case t.lower == "from" && j+1 < len(toks) && (toks[j+1].lower == "first" || toks[j+1].lower == "last") && j > 0 && toks[j-1].text == ")":
			// NTH_VALUE(x, n) FROM FIRST | FROM LAST
			if f := windowCallName(toks, j); f >= 0 && toks[f].lower == "nth_value" {
				drop[j], drop[j+1] = true, true
				if toks[j+1].lower == "last" {
					if r, ok := repl[f]; ok {
						repl[f] = fromLastPrefix + r
					} else {
						repl[f] = fromLastPrefix + toks[f].text
					}
				}
				j++
			}
		case t.text == "(" && sym(j+1, "+") && sym(j+2, ")") && j > 0 && (toks[j-1].tok == pg.Token_IDENT || toks[j-1].text[0] == '"'):
			// Oracle-style outer join marker: col(+) -> __rsf_outer(col)
			k := j - 1
			for k >= 2 && toks[k-1].text == "." {
				k -= 2
			}
			repl[k] = "__rsf_outer(" + toks[k].text
			drop[j], drop[j+1] = true, true
			j += 2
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
	if err := prelexMore(src, toks, drop, repl); err != nil {
		return "", nil, err
	}
	// ALTER TABLE ... ADD [COLUMN] c type ENCODE x
	if len(toks) > 1 && toks[0].lower == "alter" && toks[1].lower == "table" {
		for j := 2; j+1 < len(toks); j++ {
			if toks[j].lower == "encode" && toks[j+1].tok != pg.Token_ASCII_44 {
				drop[j], drop[j+1] = true, true
			}
		}
	}
	// DELETE t WHERE ... (FROM is optional in Redshift)
	if len(toks) > 1 && toks[0].lower == "delete" && toks[1].lower != "from" && !drop[1] {
		if _, ok := repl[1]; !ok {
			repl[1] = "FROM " + toks[1].text
		}
	}
	// Rebuild the text, keeping the original spacing between kept tokens.
	if err := prelexPivot(src, toks, drop, repl, m); err != nil {
		return "", nil, err
	}
	// QUALIFY cond becomes WINDOW __rsf_qualify AS (PARTITION BY (cond)),
	// which sits in the same place of a query; the translator turns it
	// into a filter over the windowed query.
	suffix := ""
	for j, t := range toks {
		if t.lower != "qualify" || t.text[0] == '"' {
			continue
		}
		depth, e := 0, len(toks)
	scan:
		for k := j + 1; k < len(toks); k++ {
			switch toks[k].text {
			case "(":
				depth++
			case ")":
				if depth == 0 {
					e = k
					break scan
				}
				depth--
			case ";":
				e = k
				break scan
			}
			if depth == 0 {
				switch toks[k].lower {
				case "order", "limit", "offset", "union", "intersect", "except", "minus", "fetch":
					e = k
					break scan
				}
			}
		}
		repl[j] = "WINDOW __rsf_qualify AS (PARTITION BY ("
		if e == len(toks) {
			suffix += "))"
		} else if r, ok := repl[e]; ok {
			repl[e] = ")) " + r
		} else {
			repl[e] = ")) " + toks[e].text
		}
	}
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
	sb.WriteString(suffix)
	return sb.String(), m, nil
}

// identName normalizes an identifier token: quoted names keep their case.
func identName(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return strings.ToLower(s)
}

const (
	ignoreNullsPrefix = "rsf_ignulls_"
	fromLastPrefix    = "rsf_fromlast_"
)

// windowCallName finds the function name token of the call that a clause
// at token j belongs to: the call whose parentheses enclose j, or the
// call that ends right before j.
func windowCallName(toks []ptok, j int) int {
	k := j - 1
	if k >= 2 && (toks[k].lower == "first" || toks[k].lower == "last") && toks[k-1].lower == "from" {
		k -= 2 // NTH_VALUE(...) FROM LAST IGNORE NULLS
	}
	if k < 0 {
		return -1
	}
	if toks[k].text != ")" {
		// inside the parentheses: find the unmatched '('
		d := 0
		for ; k >= 0; k-- {
			switch toks[k].text {
			case ")":
				d++
			case "(":
				if d == 0 {
					if k > 0 {
						return k - 1
					}
					return -1
				}
				d--
			}
		}
		return -1
	}
	d := 0
	for ; k >= 0; k-- {
		switch toks[k].text {
		case ")":
			d++
		case "(":
			d--
			if d == 0 {
				if k > 0 {
					return k - 1
				}
				return -1
			}
		}
	}
	return -1
}

// AtIndexSep joins an unnest alias and its AT index name.
const AtIndexSep = "__rsf_at__"

func isWord(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || i > 0 && r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}
