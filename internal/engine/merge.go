package engine

import (
	"context"

	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// merge runs MERGE as its three parts in one transaction: the rows to
// insert are found first (source rows with no match), then matched target
// rows are updated or deleted, then the new rows are inserted.
func (s *Session) merge(ctx context.Context, st *sql.Merge) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, st.Table)
		if err != nil {
			return nil, err
		}
		if err := writable(t.m); err != nil {
			return nil, err
		}
		var rows [][]*sql.Node
		var insCols []string
		if st.Insert || st.RemoveDuplicates {
			sel := &sql.Select{Limit: -1, From: []sql.FromItem{st.Source}}
			if st.RemoveDuplicates {
				sel.Items = []sql.SelectItem{{Star: true}}
			} else {
				insCols = st.InsertCols
				for _, v := range st.InsertVals {
					sel.Items = append(sel.Items, sql.SelectItem{Expr: v})
				}
				inner := &sql.Select{Limit: -1, Items: []sql.SelectItem{{Expr: &sql.Node{Kind: sql.NLit, Val: types.IntValue(1)}}},
					From: []sql.FromItem{{Table: t.name, Alias: st.Alias}}, Where: st.On}
				sel.Where = &sql.Node{Kind: sql.NUnary, Op: "NOT", Args: []*sql.Node{{Kind: sql.NExists, Sub: inner}}}
			}
			batches, _, err := s.runSelectBatches(ctx, sel)
			if err != nil {
				return nil, err
			}
			for _, b := range batches {
				for _, r := range b.Rows() {
					row := make([]*sql.Node, len(r))
					for i, v := range r {
						row[i] = &sql.Node{Kind: sql.NLit, Val: v}
					}
					rows = append(rows, row)
				}
			}
		}
		var n int64
		switch {
		case len(st.Update) > 0:
			m, newRows, err := s.markJoined(ctx, tx, t, st.Alias, []sql.FromItem{st.Source}, st.On, st.Update)
			if err != nil {
				return nil, err
			}
			if m > 0 {
				files, err := s.e.Cat.WriteFiles(t.m, newRows, s.e.writeOpts())
				if err != nil {
					return nil, err
				}
				if err := tx.addFiles(t, files); err != nil {
					return nil, err
				}
			}
			n += m
		case st.Delete || st.RemoveDuplicates:
			m, _, err := s.markJoined(ctx, tx, t, st.Alias, []sql.FromItem{st.Source}, st.On, nil)
			if err != nil {
				return nil, err
			}
			if !st.RemoveDuplicates {
				n += m
			}
		}
		if len(rows) > 0 {
			if _, err := s.insert(ctx, &sql.Insert{Table: t.name, Cols: insCols, Rows: rows}); err != nil {
				return nil, err
			}
			n += int64(len(rows))
		}
		return msg("MERGE %d", n), nil
	})
}
