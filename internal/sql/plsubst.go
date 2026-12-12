package sql

import (
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"
)

// SubstituteVars replaces the references to PL/pgSQL variables in q by
// SQL text: lookup("", name) for a variable, lookup(rec, field) for a
// record field (rec.field). Identifiers after '.' or AS, and names
// followed by '(' (function calls), are left alone.
func SubstituteVars(q string, lookup func(qual, name string) (string, bool)) (string, error) {
	res, err := pg.Scan(q)
	if err != nil {
		return "", err
	}
	toks := res.Tokens
	isName := func(t *pg.ScanToken) bool {
		return t.Token == pg.Token_IDENT || t.KeywordKind == pg.KeywordKind_UNRESERVED_KEYWORD
	}
	text := func(t *pg.ScanToken) string { return q[t.Start:t.End] }
	name := func(t *pg.ScanToken) string {
		s := text(t)
		if len(s) >= 2 && s[0] == '"' {
			return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
		}
		return strings.ToLower(s)
	}
	var sb strings.Builder
	last := 0
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		if !isName(t) {
			continue
		}
		if i > 0 && (text(toks[i-1]) == "." || strings.EqualFold(text(toks[i-1]), "as")) {
			continue
		}
		if i+1 < len(toks) && text(toks[i+1]) == "(" {
			continue
		}
		if i+2 < len(toks) && text(toks[i+1]) == "." && isName(toks[i+2]) {
			if r, ok := lookup(name(t), name(toks[i+2])); ok {
				sb.WriteString(q[last:t.Start])
				sb.WriteString(r)
				last = int(toks[i+2].End)
				i += 2
				continue
			}
			continue // qualified column
		}
		if r, ok := lookup("", name(t)); ok {
			sb.WriteString(q[last:t.Start])
			sb.WriteString(r)
			last = int(t.End)
		}
	}
	sb.WriteString(q[last:])
	return sb.String(), nil
}

// FirstWord returns the lower-case first word of a statement.
func FirstWord(q string) string {
	w := firstWords(q, 1)
	if len(w) == 0 {
		return ""
	}
	return w[0]
}
