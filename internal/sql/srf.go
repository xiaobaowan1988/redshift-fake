package sql

import (
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Set-returning functions: GENERATE_SERIES, PG_GET_COLS and
// PG_GET_LATE_BINDING_VIEW_COLS, in FROM or alone in a SELECT list.

var srfNames = map[string]bool{"generate_series": true, "pg_get_cols": true, "pg_get_late_binding_view_cols": true}

func col(t, n string) *Node { return &Node{Kind: NCol, Table: t, Name: n} }
func binop(op string, l, r *Node) *Node {
	return &Node{Kind: NBin, Op: op, Args: []*Node{l, r}}
}

// tableFunction returns the query a function in FROM stands for and its
// default column names.
func tableFunction(name string, args []*Node) (*Select, []string, error) {
	switch name {
	case "generate_series":
		if len(args) < 2 || len(args) > 3 {
			return nil, nil, fmt.Errorf("generate_series expects 2 or 3 arguments")
		}
		a, b := args[0], args[1]
		step := lit(types.IntValue(1))
		if len(args) == 3 {
			step = args[2]
		}
		// size: greatest(floor((b - a) / step) + 1, 0)
		n := fn("greatest", binop("+", &Node{Kind: NCast, Args: []*Node{fn("floor", binop("/",
			&Node{Kind: NCast, Args: []*Node{binop("-", b, a)}, TypeName: "float8"}, step))}, TypeName: "bigint"}, lit(types.IntValue(1))),
			lit(types.IntValue(0)))
		size := &Select{Limit: -1, Items: []SelectItem{{Expr: n}}}
		v := binop("+", a, binop("*", col("__rsf_gs", "__rsf_i"), step))
		return &Select{Limit: -1, Items: []SelectItem{{Expr: v, Alias: "generate_series"}},
			From: []FromItem{{Table: "__rsf_series", Alias: "__rsf_gs", Sub: size}}}, []string{"generate_series"}, nil
	case "pg_get_cols", "pg_get_late_binding_view_cols":
		cols := []string{"view_schema", "view_name", "col_name", "col_type", "col_num"}
		sel := &Select{Limit: -1, Items: []SelectItem{
			{Expr: col("c", "table_schema"), Alias: cols[0]}, {Expr: col("c", "table_name"), Alias: cols[1]},
			{Expr: col("c", "column_name"), Alias: cols[2]}, {Expr: col("c", "data_type"), Alias: cols[3]},
			{Expr: col("c", "ordinal_position"), Alias: cols[4]}},
			From:    []FromItem{{Table: "svv_columns", Alias: "c"}},
			OrderBy: []OrderItem{{Expr: col("c", "table_schema")}, {Expr: col("c", "table_name")}, {Expr: col("c", "ordinal_position")}}}
		if name == "pg_get_cols" {
			if len(args) != 1 || args[0].Kind != NLit {
				return nil, nil, fmt.Errorf("pg_get_cols expects a relation name")
			}
			sc, rel := "public", strings.ToLower(args[0].Val.String())
			if a, b, ok := strings.Cut(rel, "."); ok {
				sc, rel = a, b
			}
			sel.Where = binop("AND", binop("=", col("c", "table_schema"), lit(types.StringValue(sc))),
				binop("=", col("c", "table_name"), lit(types.StringValue(rel))))
		} else {
			sel.From = append(sel.From, FromItem{Table: "svv_tables", Alias: "t", Join: "inner",
				On: binop("AND", binop("=", col("t", "table_schema"), col("c", "table_schema")),
					binop("AND", binop("=", col("t", "table_name"), col("c", "table_name")),
						binop("=", col("t", "table_type"), lit(types.StringValue("VIEW")))))})
		}
		return sel, cols, nil
	}
	return nil, nil, errUnsupported("function " + name + " in FROM")
}

// selectListSRF turns SELECT srf(...) [, other items] (no FROM) into a
// query over the function: generate_series yields its values,
// PG_GET_COLS a record text per row.
func selectListSRF(sel *Select) error {
	idx := -1
	for i, it := range sel.Items {
		if it.Expr != nil && it.Expr.Kind == NFunc && srfNames[it.Expr.Name] && it.Expr.Over == nil {
			if idx >= 0 {
				return errUnsupported("several set-returning functions in a SELECT list")
			}
			idx = i
		}
	}
	if idx < 0 {
		return nil
	}
	call := sel.Items[idx].Expr
	sub, cols, err := tableFunction(call.Name, call.Args)
	if err != nil {
		return err
	}
	sel.From = []FromItem{{Sub: sub, Alias: "__rsf_srf", Cols: cols}}
	var v *Node
	if len(cols) == 1 {
		v = col("__rsf_srf", cols[0])
	} else {
		// a record: (v1,v2,...)
		parts := []*Node{lit(types.StringValue("("))}
		for i, c := range cols {
			if i > 0 {
				parts = append(parts, lit(types.StringValue(",")))
			}
			parts = append(parts, fn("coalesce", &Node{Kind: NCast, Args: []*Node{col("__rsf_srf", c)}, TypeName: "varchar"}, lit(types.StringValue(""))))
		}
		parts = append(parts, lit(types.StringValue(")")))
		v = fn("concat", parts...)
	}
	if sel.Items[idx].Alias == "" {
		sel.Items[idx].Alias = call.Name
	}
	sel.Items[idx].Expr = v
	return nil
}
