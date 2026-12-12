package plan

import (
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// PartiQL unnesting: FROM t, t.doc.items AS it ranges it over the
// elements of the SUPER array t.doc.items of each row of t. The source
// item becomes a derived table that joins t with an index series and
// adds the element as a column named after the alias:
//
//	(SELECT t.*, t.doc.items[i] AS it FROM t, series i
//	 WHERE i < get_array_length(t.doc.items)) AS t

const seriesTable = "__rsf_series"
const seriesCol = "__rsf_i"

func itemName(f sql.FromItem) string {
	if f.Alias != "" {
		return strings.ToLower(f.Alias)
	}
	n := strings.ToLower(f.Table)
	if i := strings.LastIndex(n, "."); i >= 0 {
		n = n[i+1:]
	}
	return n
}

// rewriteUnnest applies the rewrite to sel.From.
func (b *builder) rewriteUnnest(sel *sql.Select) {
	owner := map[string]int{} // FROM alias or element name -> item index
	elem := map[string]bool{}
	for i := 0; i < len(sel.From); i++ {
		f := sel.From[i]
		if f.Sub == nil && strings.Contains(f.Table, ".") && (f.Join == "" || f.Join == "cross" || f.Join == "inner" && f.On == nil) {
			head, rest, _ := strings.Cut(strings.ToLower(f.Table), ".")
			if j, ok := owner[head]; ok {
				if _, _, err := b.res.Table(b.ctx, f.Table); err != nil {
					src := sel.From[j]
					alias := itemName(src)
					path := &sql.Node{Kind: sql.NCol, Table: alias, Name: rest}
					if elem[head] {
						path = &sql.Node{Kind: sql.NCol, Table: alias, Name: head + "." + rest}
					}
					name := strings.ToLower(f.Alias)
					if name == "" {
						name = rest[strings.LastIndex(rest, ".")+1:]
					}
					name, at, _ := strings.Cut(name, sql.AtIndexSep)
					sel.From[j] = unnestItem(src, alias, path, name, at)
					sel.From = append(sel.From[:i], sel.From[i+1:]...)
					owner[name], elem[name] = j, true
					i--
					continue
				}
			}
		}
		owner[itemName(f)] = i
	}
}

func unnestItem(src sql.FromItem, alias string, path *sql.Node, name, at string) sql.FromItem {
	inner := src
	inner.Join, inner.On, inner.Using = "", nil, nil
	length := &sql.Node{Kind: sql.NFunc, Name: "get_array_length", Args: []*sql.Node{path}}
	maxLen := &sql.Select{Limit: -1, From: []sql.FromItem{inner},
		Items: []sql.SelectItem{{Expr: &sql.Node{Kind: sql.NFunc, Name: "max", Args: []*sql.Node{length}}}}}
	idx := &sql.Node{Kind: sql.NCol, Table: "__rsf_s", Name: seriesCol}
	sub := &sql.Select{Limit: -1,
		Items: []sql.SelectItem{{Star: true, StarTable: alias},
			{Expr: &sql.Node{Kind: sql.NFunc, Name: "rsf_nav", Args: []*sql.Node{path, idx}}, Alias: name}},
		// The series item carries the query of its size (the largest
		// array length) as Sub.
		From:  []sql.FromItem{inner, {Table: seriesTable, Alias: "__rsf_s", Sub: maxLen}},
		Where: &sql.Node{Kind: sql.NBin, Op: "<", Args: []*sql.Node{idx, length}}}
	if at != "" {
		sub.Items = append(sub.Items, sql.SelectItem{Expr: idx, Alias: at})
	}
	return sql.FromItem{Sub: sub, Alias: alias, Join: src.Join, On: src.On, Using: src.Using}
}

// seriesManifest is the index series 0..n-1 as a virtual table.
func seriesManifest(n int64) *catalog.Manifest {
	rows := make([][]types.Value, n)
	for i := range rows {
		rows[i] = []types.Value{types.IntValue(int64(i))}
	}
	return &catalog.Manifest{Name: seriesTable, Schema: types.Schema{Cols: []types.Column{{Name: seriesCol, Type: types.Int64}}}, Virtual: true, Rows: rows}
}
