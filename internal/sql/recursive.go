package sql

import (
	pg "github.com/pganalyze/pg_query_go/v6"
)

// recursiveCTE translates a CTE of WITH RECURSIVE that refers to itself.
// It reports false for a CTE that does not (an ordinary CTE).
func (t *translator) recursiveCTE(cte *pg.CommonTableExpr) (RecursiveCTE, bool, error) {
	s := cte.Ctequery.GetSelectStmt()
	if s == nil || s.Op != pg.SetOperation_SETOP_UNION || !refersTo(s.Rarg, cte.Ctename) {
		return RecursiveCTE{}, false, nil
	}
	if refersTo(s.Larg, cte.Ctename) {
		return RecursiveCTE{}, true, errUnsupported("a recursive reference in the non-recursive part of WITH RECURSIVE")
	}
	anchor, err := t.subSelect(&pg.Node{Node: &pg.Node_SelectStmt{SelectStmt: s.Larg}})
	if err != nil {
		return RecursiveCTE{}, true, err
	}
	step, err := t.subSelect(&pg.Node{Node: &pg.Node_SelectStmt{SelectStmt: s.Rarg}})
	if err != nil {
		return RecursiveCTE{}, true, err
	}
	return RecursiveCTE{Name: cte.Ctename, Cols: strList(cte.Aliascolnames), Anchor: anchor, Step: step, All: s.All}, true, nil
}

// refersTo reports whether a query names table name (a token check of its
// SQL text).
func refersTo(s *pg.SelectStmt, name string) bool {
	if s == nil {
		return false
	}
	text := deparse(&pg.Node{Node: &pg.Node_SelectStmt{SelectStmt: s}})
	toks, err := scanTokens(text)
	if err != nil {
		return false
	}
	for _, tk := range toks {
		if identName(tk.text) == name || tk.lower == name {
			return true
		}
	}
	return false
}
