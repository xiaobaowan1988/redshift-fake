package sql

import (
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"
)

// More Redshift-only forms rewritten by the pre-lexer:
//
//   - #name temporary tables become the quoted identifier "#name" (the
//     engine creates a table named #name as a temporary table).
//   - BINARY VARYING becomes VARBINARY.
//   - CREATE SCHEMA ... QUOTA n MB|GB|TB | QUOTA UNLIMITED: the quota is
//     dropped.
//   - GRANT / REVOKE ROLE r, ... TO ROLE r: the ROLE keyword is dropped.
//   - ALTER USER ... PASSWORD DISABLE becomes PASSWORD NULL.
//   - CREATE MATERIALIZED VIEW name BACKUP .. DISTSTYLE .. SORTKEY(..) AS:
//     the storage attributes are dropped.
//   - GROUP BY ALL becomes GROUP BY __rsf_group_all (expanded by the
//     translator to the select list's non-aggregate expressions).
//   - SELECT * EXCLUDE c1, c2 becomes SELECT *, __rsf_exclude(c1, c2).
//   - OBJECT_TRANSFORM(x KEEP 'p', ... SET 'p', v, ...) becomes
//     OBJECT_TRANSFORM(x, '__keep', 'p', ..., '__set', 'p', v, ...).

const (
	groupAllMarker = "__rsf_group_all"
	excludeMarker  = "__rsf_exclude"
)

func prelexMore(src string, toks []ptok, drop []bool, repl map[int]string) error {
	if len(toks) == 0 {
		return nil
	}
	first := toks[0].lower
	isKw := func(k int, w ...string) bool {
		if k < 0 || k >= len(toks) {
			return false
		}
		for _, x := range w {
			if toks[k].lower == x {
				return true
			}
		}
		return false
	}
	// #temp tables
	for k := 0; k+1 < len(toks); k++ {
		if toks[k].text != "#" || toks[k].end != toks[k+1].start || toks[k+1].tok == pg.Token_ICONST {
			continue
		}
		if k > 0 && !isKw(k-1, "table", "from", "into", "join", "update", "exists", "using", "truncate", "lock", ",", "on", "analyze", "vacuum", "append") &&
			toks[k-1].text != "," && toks[k-1].text != "(" {
			continue
		}
		repl[k] = `"#` + strings.ReplaceAll(toks[k+1].lower, `"`, ``) + `"`
		drop[k+1] = true
		k++
	}
	for k := 0; k+1 < len(toks); k++ {
		if toks[k].lower == "binary" && toks[k+1].lower == "varying" {
			repl[k] = "varbinary"
			drop[k+1] = true
		}
	}
	// CREATE SCHEMA ... QUOTA
	if first == "create" && isKw(1, "schema") {
		for k := 2; k < len(toks); k++ {
			if toks[k].lower == "quota" {
				drop[k] = true
				for j := k + 1; j < len(toks) && j <= k+2; j++ {
					if toks[j].tok == pg.Token_ICONST || toks[j].tok == pg.Token_FCONST || isKw(j, "mb", "gb", "tb", "unlimited") {
						drop[j] = true
					}
				}
			}
		}
	}
	// GRANT / REVOKE ROLE
	if first == "grant" || first == "revoke" {
		for k := 1; k+1 < len(toks); k++ {
			if toks[k].lower == "role" && (k == 1 || isKw(k-1, "to", "from", ",")) {
				drop[k] = true
			}
		}
	}
	if first == "alter" && isKw(1, "user") {
		for k := 2; k+1 < len(toks); k++ {
			if toks[k].lower == "password" && toks[k+1].lower == "disable" {
				repl[k+1] = "NULL"
			}
		}
	}
	// CREATE [OR REPLACE] MATERIALIZED VIEW name <attributes> AS
	if first == "create" {
		k := 1
		if isKw(1, "or") && isKw(2, "replace") {
			k = 3
		}
		if isKw(k, "materialized") && isKw(k+1, "view") {
			k += 2
			for k < len(toks) && (toks[k].tok == pg.Token_IDENT || toks[k].text[0] == '"' || toks[k].text == "." || isKw(k, "if", "not", "exists")) {
				k++
			}
			depth := 0
			for ; k < len(toks); k++ {
				switch toks[k].text {
				case "(":
					depth++
				case ")":
					depth--
				}
				if depth == 0 && toks[k].lower == "as" {
					break
				}
				drop[k] = true
			}
		}
	}
	depthAt := make([]int, len(toks))
	d := 0
	for k, t := range toks {
		if t.text == ")" {
			d--
		}
		depthAt[k] = d
		if t.text == "(" {
			d++
		}
	}
	for k := 0; k < len(toks); k++ {
		t := toks[k]
		switch {
		case t.lower == "group" && isKw(k+1, "by") && isKw(k+2, "all") &&
			(k+3 == len(toks) || isKw(k+3, "having", "order", "limit", "offset", "qualify", "union", "intersect", "except", "minus", ";", ")") || toks[k+3].text == ")" || toks[k+3].text == ";"):
			repl[k+2] = groupAllMarker
		case t.text == "*" && isKw(k+1, "exclude") && k > 0 && (isKw(k-1, "select", "distinct", ",") || toks[k-1].text == "," || toks[k-1].text == "."):
			// SELECT * EXCLUDE c [, c ...] | EXCLUDE (c, ...)
			j := k + 2
			var cols []string
			if j < len(toks) && toks[j].text == "(" {
				e := j
				for e < len(toks) && toks[e].text != ")" {
					e++
				}
				for x := j + 1; x < e; x++ {
					if toks[x].text != "," {
						cols = append(cols, toks[x].text)
					}
					drop[x] = true
				}
				drop[j] = true
				if e < len(toks) {
					drop[e] = true
				}
				j = e + 1
			} else {
				for j < len(toks) && depthAt[j] == depthAt[k] {
					if isKw(j, "from", "into", "where", "group", "order", "limit", "union", ";") || toks[j].text == ";" || toks[j].text == ")" {
						break
					}
					if toks[j].text != "," {
						cols = append(cols, toks[j].text)
					}
					drop[j] = true
					j++
				}
			}
			repl[k+1] = ", " + excludeMarker + "(" + strings.Join(cols, ", ") + ")"
		case t.lower == "object_transform" && k+1 < len(toks) && toks[k+1].text == "(":
			for j := k + 2; j < len(toks) && depthAt[j] > depthAt[k]; j++ {
				if depthAt[j] != depthAt[k]+1 {
					continue
				}
				switch toks[j].lower {
				case "keep":
					repl[j] = ", '__keep',"
				case "set":
					repl[j] = ", '__set',"
				}
			}
		}
	}
	_ = src
	return nil
}
