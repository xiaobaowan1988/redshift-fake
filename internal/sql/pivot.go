package sql

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// PIVOT and UNPIVOT.
//
// The prelexer replaces "src PIVOT (spec) [AS alias]" by
// "src CROSS JOIN __rsf_pivot_N [AS alias]" and keeps spec's parts; the
// translator folds the marker and the item before it into one FromItem
// with a Pivot; the binder, which knows the source's columns, expands it
// into a grouped query (PIVOT) or a UNION ALL (UNPIVOT).

type pivotText struct {
	unpivot      bool
	includeNulls bool
	aggs         string // PIVOT: aggregate list; UNPIVOT: value column
	forCol       string // PIVOT: pivot column; UNPIVOT: name column
	in           string // IN list
}

const pivotMarker = "__rsf_pivot_"

// Pivot is a bound-later PIVOT / UNPIVOT.
type Pivot struct {
	Unpivot      bool
	IncludeNulls bool
	Aggs         []SelectItem // PIVOT aggregates (with optional aliases)
	For          string       // PIVOT column / UNPIVOT name column
	Value        string       // UNPIVOT value column
	In           []SelectItem // IN values (PIVOT) or columns (UNPIVOT)
}

func prelexPivot(src string, toks []ptok, drop []bool, repl map[int]string, m *rsMeta) error {
	for j := 1; j < len(toks); j++ {
		t := toks[j]
		if (t.lower != "pivot" && t.lower != "unpivot") || t.text[0] == '"' {
			continue
		}
		pt := pivotText{unpivot: t.lower == "unpivot"}
		k := j + 1
		if pt.unpivot && k+1 < len(toks) && (toks[k].lower == "include" || toks[k].lower == "exclude") && toks[k+1].lower == "nulls" {
			pt.includeNulls = toks[k].lower == "include"
			k += 2
		}
		if k >= len(toks) || toks[k].text != "(" {
			continue
		}
		open := k
		d, close, forAt, inAt := 0, -1, -1, -1
		for x := open; x < len(toks) && close < 0; x++ {
			switch toks[x].text {
			case "(":
				d++
			case ")":
				if d--; d == 0 {
					close = x
				}
			}
			if d == 1 && toks[x].lower == "for" && forAt < 0 {
				forAt = x
			}
			if d == 1 && toks[x].lower == "in" && forAt >= 0 && inAt < 0 {
				inAt = x
			}
		}
		if close < 0 || forAt < 0 || inAt < 0 || inAt+1 >= close || toks[inAt+1].text != "(" || forAt == open+1 {
			return fmt.Errorf("syntax error in %s: expected (... FOR column IN (...))", strings.ToUpper(t.lower))
		}
		pt.aggs = src[toks[open+1].start:toks[forAt-1].end]
		pt.forCol = src[toks[forAt+1].start:toks[inAt-1].end]
		pt.in = src[toks[inAt+2].start:toks[close-2].end]
		if toks[close-1].text != ")" || inAt+2 > close-2 {
			return fmt.Errorf("syntax error in %s: empty IN list", strings.ToUpper(t.lower))
		}
		n := len(m.pivots)
		m.pivots = append(m.pivots, pt)
		repl[j] = "CROSS JOIN " + pivotMarker + strconv.Itoa(n)
		if toks[j-1].text == ")" { // an unaliased subquery
			repl[j] = "AS __rsf_pivot_src " + repl[j]
		}
		for x := j + 1; x <= close; x++ {
			drop[x] = true
		}
		j = close
	}
	return nil
}

func idName(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return strings.ToLower(s)
}

// applyPivots folds "src CROSS JOIN __rsf_pivot_N alias" FROM items.
func (t *translator) applyPivots(sel *Select) error {
	for i := 0; i < len(sel.From); i++ {
		f := sel.From[i]
		num, ok := strings.CutPrefix(f.Table, pivotMarker)
		if !ok || t.meta == nil {
			continue
		}
		n, err := strconv.Atoi(num)
		if err != nil || n >= len(t.meta.pivots) || i == 0 {
			return fmt.Errorf("PIVOT needs a table or subquery before it")
		}
		pt := t.meta.pivots[n]
		pv := &Pivot{Unpivot: pt.unpivot, IncludeNulls: pt.includeNulls}
		in, err := ParseSelect("SELECT " + pt.in)
		if err != nil {
			return fmt.Errorf("PIVOT IN list: %w", err)
		}
		pv.In = in.Items
		if pt.unpivot {
			pv.Value, pv.For = idName(pt.aggs), idName(pt.forCol)
		} else {
			aggs, err := ParseSelect("SELECT " + pt.aggs)
			if err != nil {
				return fmt.Errorf("PIVOT aggregates: %w", err)
			}
			pv.Aggs, pv.For = aggs.Items, idName(pt.forCol)
		}
		src := sel.From[i-1]
		if src.Join != "" && i-1 > 0 {
			return fmt.Errorf("PIVOT over a join is not supported; use a subquery")
		}
		sub := src.Sub
		if sub == nil {
			sub = &Select{Limit: -1, Items: []SelectItem{{Star: true}}, From: []FromItem{{Table: src.Table, Alias: src.Alias}}}
		} else if len(src.Cols) > 0 {
			sub = &Select{Limit: -1, Items: []SelectItem{{Star: true}}, From: []FromItem{src}}
		}
		alias := f.Alias
		if alias == "" {
			alias = "__rsf_pivot"
		}
		sel.From[i-1] = FromItem{Sub: sub, Alias: alias, Pivot: pv, Join: src.Join, On: src.On}
		sel.From = append(sel.From[:i], sel.From[i+1:]...)
		i--
	}
	return nil
}

// PivotColumnName is the output name of a PIVOT column for IN value v
// (item in) and aggregate agg, one of nAggs.
func PivotColumnName(in SelectItem, agg SelectItem, nAggs int) string {
	name := in.Alias
	if name == "" {
		if in.Expr.Kind == NLit {
			if in.Expr.Val.Null {
				name = "null"
			} else {
				name = in.Expr.Val.String()
				if in.Expr.Val.Type == types.Bool {
					name = strings.ToLower(name)
				}
			}
		} else {
			name = DefaultName(in.Expr)
		}
	}
	if nAggs > 1 {
		a := agg.Alias
		if a == "" {
			a = DefaultName(agg.Expr)
		}
		name += "_" + a
	}
	return name
}

// ExpandPivot builds the query a PIVOT / UNPIVOT over src stands for,
// given src's column names.
func ExpandPivot(p *Pivot, src *Select, cols []string) (*Select, error) {
	from := []FromItem{{Sub: src, Alias: "__rsf_src"}}
	has := map[string]bool{}
	for _, c := range cols {
		has[c] = true
	}
	if p.Unpivot {
		inCols := map[string]bool{}
		for _, it := range p.In {
			if it.Expr == nil || it.Expr.Kind != NCol || !has[it.Expr.Name] {
				return nil, fmt.Errorf("UNPIVOT IN list must name columns of the source")
			}
			inCols[it.Expr.Name] = true
		}
		var out *Select
		for _, it := range p.In {
			label := it.Alias
			if label == "" {
				label = it.Expr.Name
			}
			b := &Select{Limit: -1, From: from}
			for _, c := range cols {
				if !inCols[c] {
					b.Items = append(b.Items, SelectItem{Expr: &Node{Kind: NCol, Name: c}, Alias: c})
				}
			}
			b.Items = append(b.Items,
				SelectItem{Expr: &Node{Kind: NLit, Val: types.StringValue(label)}, Alias: p.For},
				SelectItem{Expr: &Node{Kind: NCol, Name: it.Expr.Name}, Alias: p.Value})
			if !p.IncludeNulls {
				b.Where = &Node{Kind: NUnary, Op: "IS NOT NULL", Args: []*Node{{Kind: NCol, Name: it.Expr.Name}}}
			}
			if out == nil {
				out = b
			} else {
				out = &Select{Limit: -1, SetOp: &SetOp{Op: "union", All: true, Left: out, Right: b}}
			}
		}
		return out, nil
	}
	if !has[p.For] {
		return nil, fmt.Errorf("PIVOT column %q does not exist in the source", p.For)
	}
	used := map[string]bool{p.For: true}
	for _, a := range p.Aggs {
		if a.Star || a.Expr == nil || a.Expr.Kind != NFunc || !AggFuncs[a.Expr.Name] {
			return nil, fmt.Errorf("PIVOT expects aggregate functions")
		}
		a.Expr.Walk(func(x *Node) {
			if x.Kind == NCol {
				used[x.Name] = true
			}
		})
	}
	sel := &Select{Limit: -1, From: from}
	for _, c := range cols {
		if !used[c] {
			col := &Node{Kind: NCol, Name: c}
			sel.Items = append(sel.Items, SelectItem{Expr: col, Alias: c})
			sel.GroupBy = append(sel.GroupBy, col)
		}
	}
	for _, in := range p.In {
		for _, a := range p.Aggs {
			match := &Node{Kind: NBin, Op: "=", Args: []*Node{{Kind: NCol, Name: p.For}, in.Expr}}
			if in.Expr.Kind == NLit && in.Expr.Val.Null {
				match = &Node{Kind: NUnary, Op: "IS NULL", Args: []*Node{{Kind: NCol, Name: p.For}}}
			}
			call := *a.Expr
			var arg *Node
			switch {
			case call.Star:
				arg = &Node{Kind: NLit, Val: types.IntValue(1)}
				call.Star = false
			case len(call.Args) == 1:
				arg = call.Args[0]
			default:
				return nil, fmt.Errorf("PIVOT aggregates take one argument")
			}
			call.Args = []*Node{{Kind: NCase, HasElse: false, Args: []*Node{match, arg}}}
			sel.Items = append(sel.Items, SelectItem{Expr: &call, Alias: PivotColumnName(in, a, len(p.Aggs))})
		}
	}
	return sel, nil
}
