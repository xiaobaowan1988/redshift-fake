package sql

import (
	"fmt"
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"
)

// Stored procedures (PL/pgSQL).
//
// The procedure is parsed by libpg_query's PL/pgSQL parser, which also
// checks the SQL statements in the body against PostgreSQL's grammar. So
// that the body may use Redshift syntax, whole SQL statements (DDL and DML)
// are first wrapped as EXECUTE $rsfsql$ statement $rsfsql$; the
// interpreter recognizes the tag and runs the original text, with the
// procedure's variables substituted, through the engine's own parser.

// SQLTag marks a statement wrapped by ProcedureText.
const SQLTag = "$rsfsql$"

var wrapFirst = map[string]bool{
	"create": true, "alter": true, "drop": true, "truncate": true, "unload": true, "copy": true,
	"vacuum": true, "analyze": true, "grant": true, "revoke": true, "comment": true, "lock": true,
	"insert": true, "update": true, "delete": true, "merge": true,
}

// wrapBody wraps the SQL statements of a PL/pgSQL body.
func wrapBody(body string) (string, error) {
	toks, err := scanTokens(body)
	if err != nil {
		return "", err
	}
	type span struct{ from, to int } // byte offsets
	var spans []span
	start := 0 // first token of the current statement
	for k := 0; k <= len(toks); k++ {
		if k < len(toks) && toks[k].text != ";" {
			continue
		}
		// statement toks[start:k]
		for x := start; x < k; x++ {
			if !wrapFirst[toks[x].lower] {
				continue
			}
			prev := ""
			if x > start {
				prev = toks[x-1].lower
			}
			if x == start || prev == "begin" || prev == "then" || prev == "else" || prev == "loop" || prev == ">>" {
				spans = append(spans, span{toks[x].start, toks[k-1].end})
			}
			break
		}
		start = k + 1
	}
	var sb strings.Builder
	last := 0
	for _, sp := range spans {
		text := body[sp.from:sp.to]
		if strings.Contains(text, SQLTag) {
			return "", fmt.Errorf("procedure body may not contain %s", SQLTag)
		}
		sb.WriteString(body[last:sp.from])
		sb.WriteString("EXECUTE " + SQLTag + text + SQLTag)
		last = sp.to
	}
	sb.WriteString(body[last:])
	return sb.String(), nil
}

// ProcedureText returns the CREATE PROCEDURE text the interpreter parses
// (with ParseProcedure), checking that it parses.
func ProcedureText(cf *CreateFunction) (string, error) {
	body, err := wrapBody(cf.Body)
	if err != nil {
		return "", err
	}
	if strings.Contains(body, "$rsfproc$") {
		return "", fmt.Errorf("procedure body may not contain $rsfproc$")
	}
	var params []string
	for i, t := range cf.ArgTypes {
		p := ""
		if cf.ArgModes[i] != "in" {
			p = cf.ArgModes[i] + " "
		}
		if cf.ArgNames[i] != "" {
			p += `"` + strings.ReplaceAll(cf.ArgNames[i], `"`, `""`) + `" `
		}
		params = append(params, p+pgTypeName(t))
	}
	text := "CREATE PROCEDURE " + `"` + strings.ReplaceAll(cf.Name, `"`, `""`) + `"(` + strings.Join(params, ", ") +
		") AS $rsfproc$" + body + "$rsfproc$ LANGUAGE plpgsql"
	if _, err := ParseProcedure(text); err != nil {
		return "", err
	}
	return text, nil
}

// pgTypeName maps an engine type name to one PostgreSQL knows.
func pgTypeName(t string) string {
	switch strings.ToLower(t) {
	case "double":
		return "double precision"
	case "super":
		return "text"
	case "varbyte", "varbinary", "geometry", "hllsketch":
		return "text"
	}
	return t
}

// ParseProcedure parses a procedure text into the JSON tree of its body.
func ParseProcedure(text string) (string, error) {
	j, err := pg.ParsePlPgSqlToJSON(text)
	if err != nil {
		return "", fmt.Errorf("syntax error in procedure: %v", err)
	}
	return j, nil
}
