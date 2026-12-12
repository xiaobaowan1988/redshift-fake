package plan

import (
	"encoding/json"
	"fmt"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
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
	if def.Language == "plpythonu" {
		return pythonCall(def, n), nil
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

// pythonCall turns a call of a Python UDF into rsf_pyudf(name, arg names,
// arg types, body, return type, CAST(arg AS type)...).
func pythonCall(def *catalog.FuncDef, n *sql.Node) *sql.Node {
	str := func(s string) *sql.Node { return &sql.Node{Kind: sql.NLit, Val: types.StringValue(s)} }
	names, _ := json.Marshal(def.ArgNames)
	ts, _ := json.Marshal(def.ArgTypes)
	args := []*sql.Node{str(def.Name), str(string(names)), str(string(ts)), str(def.Body), str(def.Ret)}
	for i, a := range n.Args {
		args = append(args, &sql.Node{Kind: sql.NCast, Args: []*sql.Node{a}, TypeName: def.ArgTypes[i]})
	}
	return &sql.Node{Kind: sql.NFunc, Name: "rsf_pyudf", Args: args}
}
