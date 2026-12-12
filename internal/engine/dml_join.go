package engine

import (
	"context"
	"fmt"

	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// UPDATE ... FROM, DELETE ... USING and DML whose WHERE or SET has
// subqueries.
//
// The rows to change are found by a query over the target joined with the
// other tables: SELECT target.*, new values FROM target, others WHERE ....
// Target rows are then matched by their whole content. Rows that are equal
// in every column cannot be told apart by any predicate, so matching by
// content changes exactly the rows the join selected.

func setsHaveSubquery(sets []sql.SetClause) bool {
	for _, sc := range sets {
		if sc.Expr.HasSubquery() {
			return true
		}
	}
	return false
}

func rowKey(vecs []*vector.Vector, i int, buf []byte) []byte {
	buf = buf[:0]
	for _, v := range vecs {
		buf = v.AppendKey(buf, i)
		buf = append(buf, 0xff)
	}
	return buf
}

// markJoined marks the target rows the join selects. With sets, the rows'
// new versions are returned.
func (s *Session) markJoined(ctx context.Context, tx *txState, t *txTable, alias string, from []sql.FromItem, where *sql.Node, sets []sql.SetClause) (int64, []*vector.Batch, error) {
	cols := t.m.Schema.Cols
	ref := alias
	if ref == "" {
		ref = t.name
		if _, rel := schemaOf(t.name); rel != "" {
			ref = rel
		}
	}
	sel := &sql.Select{Limit: -1}
	for _, c := range cols {
		sel.Items = append(sel.Items, sql.SelectItem{Expr: &sql.Node{Kind: sql.NCol, Table: ref, Name: c.Name}})
	}
	setIdx := map[int]int{}
	for _, sc := range sets {
		i := t.m.Schema.Index(sc.Col)
		if i < 0 {
			return 0, nil, fmt.Errorf("column %q does not exist", sc.Col)
		}
		setIdx[i] = len(sel.Items)
		sel.Items = append(sel.Items, sql.SelectItem{Expr: castNode(sc.Expr, cols[i].Type)})
	}
	sel.From = append([]sql.FromItem{{Table: t.name, Alias: alias}}, from...)
	sel.Where = where
	batches, _, err := s.runSelectBatches(ctx, sel)
	if err != nil {
		return 0, nil, err
	}
	// key of the old row -> new row values (or just presence).
	match := map[string][]types.Value{}
	var buf []byte
	for _, b := range batches {
		b = b.Compact()
		for i := 0; i < b.N; i++ {
			buf = rowKey(b.Vecs[:len(cols)], i, buf)
			k := string(buf)
			if _, dup := match[k]; dup {
				continue // several joined rows: the first one wins
			}
			var nv []types.Value
			if sets != nil {
				nv = make([]types.Value, len(cols))
				for c := range cols {
					if j, ok := setIdx[c]; ok {
						nv[c] = b.Vecs[j].Value(i)
					} else {
						nv[c] = b.Vecs[c].Value(i)
					}
				}
			}
			match[k] = nv
		}
	}
	if len(match) == 0 {
		return 0, nil, nil
	}
	filter := func(b *vector.Batch) *vector.Batch {
		var keep []int32
		var kb []byte
		for k := 0; k < b.Count(); k++ {
			r := b.Row(k)
			kb = rowKey(b.Vecs, r, kb)
			if _, ok := match[string(kb)]; ok {
				keep = append(keep, int32(r))
			}
		}
		return &vector.Batch{Vecs: b.Vecs, N: b.N, Sel: keepOrEmpty(keep)}
	}
	var collect func(*vector.Batch) (*vector.Batch, error)
	if sets != nil {
		ts := make([]types.Type, len(cols))
		for i, c := range cols {
			ts[i] = c.Type
		}
		collect = func(b *vector.Batch) (*vector.Batch, error) {
			rows := make([][]types.Value, 0, b.Count())
			var kb []byte
			for k := 0; k < b.Count(); k++ {
				kb = rowKey(b.Vecs, b.Row(k), kb)
				rows = append(rows, match[string(kb)])
			}
			return vector.FromRows(ts, rows), nil
		}
	}
	return s.markRowsFn(ctx, tx, t, nil, filter, collect)
}

func keepOrEmpty(k []int32) []int32 {
	if k == nil {
		return []int32{}
	}
	return k
}

func castNode(n *sql.Node, t types.Type) *sql.Node {
	return &sql.Node{Kind: sql.NCast, Args: []*sql.Node{n}, TypeName: t.SQLName()}
}
