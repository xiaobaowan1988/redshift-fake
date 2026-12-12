package rowstore

import (
	"context"
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Table is an in-memory row-store table.
type Table struct {
	Schema types.Schema
	Rows   [][]types.Value
}

type aggSpec struct {
	fn       string
	star     bool
	distinct bool
	arg      *expr.Expr
	t        types.Type
	coll     *plan.AggCall // collecting aggregate (LISTAGG, MEDIAN, ...)
}

// aggregateRows groups rows and computes every aggregate referenced by the
// query. It returns one row per group ([group values..., agg values...])
// and a rewrite function mapping post-aggregation ASTs onto that schema.
func aggregateRows(ctx context.Context, sel *sql.Select, rows [][]types.Value, m *catalog.Manifest,
	qualify func(*sql.Node) (*sql.Node, error), bindOn func(*catalog.Manifest, *sql.Node) (*expr.Expr, error)) (
	[][]types.Value, *catalog.Manifest, func(*sql.Node) (*sql.Node, error), error) {
	var groups []*expr.Expr
	var schema []types.Column
	for i, g := range sel.GroupBy {
		if g.Kind == sql.NLit && g.Val.Type == types.Int64 && g.Val.I >= 1 && int(g.Val.I) <= len(sel.Items) && !sel.Items[g.Val.I-1].Star {
			g = sel.Items[g.Val.I-1].Expr
		} else if g.Kind == sql.NCol && g.Table == "" {
			if _, err := qualify(g); err != nil {
				for _, it := range sel.Items {
					if it.Alias == g.Name {
						g = it.Expr
					}
				}
			}
		}
		q, err := qualify(g)
		if err != nil {
			return nil, nil, nil, err
		}
		e, err := bindOn(m, q)
		if err != nil {
			return nil, nil, nil, err
		}
		groups = append(groups, e)
		schema = append(schema, types.Column{Name: fmt.Sprintf("#g%d", i), Type: e.T})
	}
	var aggs []aggSpec
	aggIdx := map[string]int{}
	var rewrite func(n *sql.Node) (*sql.Node, error)
	rewrite = func(n *sql.Node) (*sql.Node, error) {
		if n == nil {
			return nil, nil
		}
		if n.Kind == sql.NCol && strings.HasPrefix(n.Name, "#") {
			return n, nil
		}
		if n.Over != nil {
			for _, p := range n.Over.PartitionBy {
				if _, err := rewrite(p); err != nil {
					return nil, err
				}
			}
			for _, o := range n.Over.OrderBy {
				if _, err := rewrite(o.Expr); err != nil {
					return nil, err
				}
			}
		}
		if !n.HasAgg() {
			if q, err := qualify(n); err == nil {
				if e, err := bindOn(m, q); err == nil {
					for i, g := range groups {
						if g.String() == e.String() {
							return &sql.Node{Kind: sql.NCol, Name: fmt.Sprintf("#g%d", i)}, nil
						}
					}
					if e.Kind == expr.KConst {
						return n, nil
					}
				}
			}
		}
		if n.IsAgg() && plan.CollectFuncs[n.Name] {
			call := &plan.AggCall{}
			err := plan.BindCollect(n, call, func(x *sql.Node) (*expr.Expr, error) {
				q, err := qualify(x)
				if err != nil {
					return nil, err
				}
				return bindOn(m, q)
			})
			if err != nil {
				return nil, err
			}
			key := fmt.Sprintf("collect:%s:%s:%q:%g:%v", n.Name, call.Arg, call.Delim, call.Frac, call.Dedup)
			for _, k := range call.Order {
				key += fmt.Sprintf(":%s %v %v", k.Expr, k.Desc, k.NullsFirst)
			}
			i, ok := aggIdx[key]
			if !ok {
				i = len(aggs)
				aggIdx[key] = i
				aggs = append(aggs, aggSpec{fn: n.Name, arg: call.Arg, t: call.T, coll: call})
			}
			return &sql.Node{Kind: sql.NCol, Name: fmt.Sprintf("#a%d", i)}, nil
		}
		if n.IsAgg() {
			spec := aggSpec{fn: n.Name, star: n.Star, distinct: n.Distinct && !n.Star}
			if !n.Star {
				q, err := qualify(n.Args[0])
				if err != nil {
					return nil, err
				}
				if spec.arg, err = bindOn(m, q); err != nil {
					return nil, err
				}
			}
			switch {
			case n.Name == "count":
				spec.t = types.Int64
			case n.Name == "avg" && spec.arg.T == types.Int64:
				spec.t = types.Int64
			case n.Name == "avg":
				spec.t = types.Float64
			default:
				spec.t = spec.arg.T
			}
			key := spec.fn + ":*"
			if spec.arg != nil {
				key = spec.fn + ":" + spec.arg.String()
			}
			if spec.distinct {
				key += ":distinct"
			}
			i, ok := aggIdx[key]
			if !ok {
				i = len(aggs)
				aggIdx[key] = i
				aggs = append(aggs, spec)
			}
			return &sql.Node{Kind: sql.NCol, Name: fmt.Sprintf("#a%d", i)}, nil
		}
		if n.Kind == sql.NCol {
			return nil, fmt.Errorf("column %q must appear in the GROUP BY clause or be used in an aggregate function", n.String())
		}
		c := *n
		c.Args = make([]*sql.Node, len(n.Args))
		for i, a := range n.Args {
			var err error
			if c.Args[i], err = rewrite(a); err != nil {
				return nil, err
			}
		}
		return &c, nil
	}
	// Discover aggregates (the select list, HAVING and ORDER BY are bound
	// again later through rewrite; aggregate discovery is idempotent).
	for _, it := range sel.Items {
		if !it.Star {
			if _, err := rewrite(it.Expr); err != nil {
				return nil, nil, nil, err
			}
		}
	}
	if sel.Having != nil {
		if _, err := rewrite(sel.Having); err != nil {
			return nil, nil, nil, err
		}
	}
	for _, o := range sel.OrderBy {
		if o.Expr.Kind == sql.NLit {
			continue
		}
		if _, err := rewrite(o.Expr); err != nil && !isAlias(sel, o.Expr) {
			return nil, nil, nil, err
		}
	}
	for i, a := range aggs {
		schema = append(schema, types.Column{Name: fmt.Sprintf("#a%d", i), Type: a.t})
	}

	type state struct {
		key   []types.Value
		cnt   []int64
		sumI  []int64
		sumF  []float64
		ext   []types.Value
		items [][][]types.Value
		sets  []map[string]bool
		order int
	}
	byKey := map[string]*state{}
	var order []*state
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		var kb []byte
		key := make([]types.Value, len(groups))
		for i, g := range groups {
			key[i] = g.Eval(row)
			kb = types.AppendKey(kb, key[i])
		}
		st, ok := byKey[string(kb)]
		if !ok {
			st = &state{key: key, cnt: make([]int64, len(aggs)), sumI: make([]int64, len(aggs)), sumF: make([]float64, len(aggs)),
				ext: make([]types.Value, len(aggs)), order: len(order)}
			byKey[string(kb)] = st
			order = append(order, st)
		}
		for i, a := range aggs {
			if a.star {
				st.cnt[i]++
				continue
			}
			v := a.arg.Eval(row)
			if v.Null {
				continue
			}
			if a.coll != nil {
				if st.items == nil {
					st.items = make([][][]types.Value, len(aggs))
				}
				item := []types.Value{v}
				for _, k := range a.coll.Order {
					item = append(item, k.Expr.Eval(row))
				}
				st.items[i] = append(st.items[i], item)
				continue
			}
			if a.distinct {
				if st.sets == nil {
					st.sets = make([]map[string]bool, len(aggs))
				}
				if st.sets[i] == nil {
					st.sets[i] = map[string]bool{}
				}
				k := string(types.AppendKey(nil, v))
				if st.sets[i][k] {
					continue
				}
				st.sets[i][k] = true
			}
			st.cnt[i]++
			switch a.fn {
			case "sum", "avg":
				if v.Type == types.Int64 {
					st.sumI[i] += v.I
				}
				st.sumF[i] += v.AsFloat()
			case "min":
				if st.cnt[i] == 1 || types.Compare(v, st.ext[i]) < 0 {
					st.ext[i] = v
				}
			case "max":
				if st.cnt[i] == 1 || types.Compare(v, st.ext[i]) > 0 {
					st.ext[i] = v
				}
			}
		}
	}
	if len(groups) == 0 && len(order) == 0 {
		order = append(order, &state{cnt: make([]int64, len(aggs)), sumI: make([]int64, len(aggs)), sumF: make([]float64, len(aggs)), ext: make([]types.Value, len(aggs))})
	}
	var out [][]types.Value
	for _, st := range order {
		row := append([]types.Value(nil), st.key...)
		for i, a := range aggs {
			var v types.Value
			switch {
			case a.coll != nil:
				var items [][]types.Value
				if st.items != nil {
					items = st.items[i]
				}
				v = a.coll.CollectValue(items)
			case a.fn == "count":
				v = types.IntValue(st.cnt[i])
			case st.cnt[i] == 0:
				v = types.NullValue(a.t)
			case a.fn == "sum" && a.t == types.Int64:
				v = types.IntValue(st.sumI[i])
			case a.fn == "sum":
				v = types.FloatValue(st.sumF[i])
			case a.fn == "avg" && a.t == types.Int64:
				v = types.IntValue(st.sumI[i] / st.cnt[i])
			case a.fn == "avg":
				v = types.FloatValue(st.sumF[i] / float64(st.cnt[i]))
			default:
				v = st.ext[i]
			}
			row = append(row, v)
		}
		out = append(out, row)
	}
	return out, &catalog.Manifest{Schema: types.Schema{Cols: schema}}, rewrite, nil
}

func isAlias(sel *sql.Select, n *sql.Node) bool {
	if n.Kind != sql.NCol || n.Table != "" {
		return false
	}
	for _, it := range sel.Items {
		if it.Alias == n.Name {
			return true
		}
	}
	return false
}
