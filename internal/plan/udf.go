package plan

import (
	"fmt"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
)

// FuncResolver is implemented by resolvers that know SQL user-defined
// functions (CREATE FUNCTION ... LANGUAGE sql).
type FuncResolver interface {
	Function(name string, nargs int) *catalog.FuncDef
}

const maxUDFDepth = 32

// expandUDF returns the body of a SQL UDF call with its arguments
// substituted, cast to the function's return type, or nil when n is not a
// call of a user-defined function. Like a SQL function inlined by
// PostgreSQL, each $i becomes CAST((arg i) AS argtype).
func (b *builder) expandUDF(n *sql.Node) (*sql.Node, error) {
	if n.Kind != sql.NFunc || n.Over != nil || n.Star || expr.HasFunc(n.Name) || sql.AggFuncs[n.Name] {
		return nil, nil
	}
	if _, ok := expr.FuncAlias[n.Name]; ok {
		return nil, nil
	}
	fr, ok := b.res.(FuncResolver)
	if !ok || b.res == nil {
		return nil, nil
	}
	def := fr.Function(n.Name, len(n.Args))
	if def == nil {
		return nil, nil
	}
	if b.udfDepth >= maxUDFDepth {
		return nil, fmt.Errorf("function %s: too many nested SQL function calls", n.Name)
	}
	body := def.Body
	refs := sql.ScanParams(body)
	lits := make([]string, len(n.Args))
	for i, a := range n.Args {
		lits[i] = "CAST((" + a.String() + ") AS " + def.ArgTypes[i] + ")"
	}
	q, err := sql.SubstituteParams(body, refs, lits)
	if err != nil {
		return nil, fmt.Errorf("function %s: %w", n.Name, err)
	}
	sel, err := sql.ParseSelect(q)
	if err == nil && len(sel.Items) == 1 {
		sel, err = sql.ParseSelect("SELECT CAST((" + sel.Items[0].Expr.String() + ") AS " + def.Ret + ")")
	}
	if err != nil {
		return nil, fmt.Errorf("function %s: %w", n.Name, err)
	}
	return sel.Items[0].Expr, nil
}
