package engine

import (
	"context"
	"fmt"

	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// merge runs MERGE in one transaction. Everything MERGE does is decided by
// queries run before the table changes:
//
//   - the rows to insert: source rows with no match, each taking the first
//     WHEN NOT MATCHED clause whose condition holds;
//   - the target rows to change: matched rows (first WHEN MATCHED clause
//     that holds) and, with WHEN NOT MATCHED BY SOURCE, unmatched target
//     rows.
//
// Target rows are then rewritten in one pass and the new rows inserted.
func (s *Session) merge(ctx context.Context, st *sql.Merge) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, st.Table)
		if err != nil {
			return nil, err
		}
		if err := writable(t.m); err != nil {
			return nil, err
		}
		matched, notMatched := st.Matched, st.NotMatched
		if st.RemoveDuplicates {
			matched = []sql.MergeAction{{Delete: true}}
			notMatched = nil
		}
		// rows to insert, grouped by clause (clauses list different columns)
		type insGroup struct {
			cols []string
			rows [][]*sql.Node
		}
		var groups []insGroup
		if st.RemoveDuplicates {
			sel := &sql.Select{Limit: -1, From: []sql.FromItem{st.Source}, Items: []sql.SelectItem{{Star: true}}}
			rows, err := s.literalRows(ctx, sel)
			if err != nil {
				return nil, err
			}
			groups = append(groups, insGroup{rows: rows})
		} else if hasInsert(notMatched) {
			sel := &sql.Select{Limit: -1, From: []sql.FromItem{st.Source}}
			flagAt := make([]int, len(notMatched))
			valAt := make([]int, len(notMatched))
			for i, a := range notMatched {
				flagAt[i] = len(sel.Items)
				sel.Items = append(sel.Items, sql.SelectItem{Expr: condFlag(a.Cond)})
				valAt[i] = len(sel.Items)
				for _, v := range a.InsertVals {
					sel.Items = append(sel.Items, sql.SelectItem{Expr: v})
				}
			}
			inner := &sql.Select{Limit: -1, Items: []sql.SelectItem{{Expr: &sql.Node{Kind: sql.NLit, Val: types.IntValue(1)}}},
				From: []sql.FromItem{{Table: t.name, Alias: st.Alias}}, Where: st.On}
			sel.Where = &sql.Node{Kind: sql.NUnary, Op: "NOT", Args: []*sql.Node{{Kind: sql.NExists, Sub: inner}}}
			rows, err := s.literalRows(ctx, sel)
			if err != nil {
				return nil, err
			}
			groups = make([]insGroup, len(notMatched))
			for _, r := range rows {
				for i, a := range notMatched {
					if !isTrue(r[flagAt[i]]) {
						continue
					}
					if a.Insert {
						groups[i].cols = a.InsertCols
						groups[i].rows = append(groups[i].rows, r[valAt[i]:valAt[i]+len(a.InsertVals)])
					}
					break
				}
			}
		}
		// target rows to change
		changes := map[string][]types.Value{} // row key -> new row (nil: delete)
		var n int64
		ref := targetRef(t, st.Alias)
		if hasChange(matched) {
			sel := &sql.Select{Limit: -1, From: []sql.FromItem{{Table: t.name, Alias: st.Alias}, st.Source}, Where: st.On}
			c, err := s.mergeDecide(ctx, t, ref, sel, matched, !st.RemoveDuplicates)
			if err != nil {
				return nil, err
			}
			for k, v := range c {
				changes[k] = v
			}
		}
		if hasChange(st.NotMatchedBySource) {
			inner := &sql.Select{Limit: -1, Items: []sql.SelectItem{{Expr: &sql.Node{Kind: sql.NLit, Val: types.IntValue(1)}}},
				From: []sql.FromItem{st.Source}, Where: st.On}
			sel := &sql.Select{Limit: -1, From: []sql.FromItem{{Table: t.name, Alias: st.Alias}},
				Where: &sql.Node{Kind: sql.NUnary, Op: "NOT", Args: []*sql.Node{{Kind: sql.NExists, Sub: inner}}}}
			c, err := s.mergeDecide(ctx, t, ref, sel, st.NotMatchedBySource, false)
			if err != nil {
				return nil, err
			}
			for k, v := range c {
				changes[k] = v
			}
		}
		if len(changes) > 0 {
			m, err := s.applyChanges(ctx, tx, t, changes)
			if err != nil {
				return nil, err
			}
			if !st.RemoveDuplicates {
				n += m
			}
		}
		for _, g := range groups {
			if len(g.rows) == 0 {
				continue
			}
			if _, err := s.insert(ctx, &sql.Insert{Table: t.name, Cols: g.cols, Rows: g.rows}); err != nil {
				return nil, err
			}
			n += int64(len(g.rows))
		}
		return msg("MERGE %d", n), nil
	})
}

func hasInsert(acts []sql.MergeAction) bool {
	for _, a := range acts {
		if a.Insert {
			return true
		}
	}
	return false
}

func hasChange(acts []sql.MergeAction) bool {
	for _, a := range acts {
		if a.Delete || len(a.Update) > 0 {
			return true
		}
	}
	return false
}

// condFlag is COALESCE(cond, false), or true without a condition.
func condFlag(c *sql.Node) *sql.Node {
	f := &sql.Node{Kind: sql.NLit, Val: types.BoolValue(false)}
	if c == nil {
		return &sql.Node{Kind: sql.NLit, Val: types.BoolValue(true)}
	}
	return &sql.Node{Kind: sql.NFunc, Name: "coalesce", Args: []*sql.Node{c, f}}
}

func isTrue(n *sql.Node) bool { return !n.Val.Null && n.Val.I != 0 }

func targetRef(t *txTable, alias string) string {
	if alias != "" {
		return alias
	}
	if _, rel := schemaOf(t.name); rel != "" {
		return rel
	}
	return t.name
}

func (s *Session) literalRows(ctx context.Context, sel *sql.Select) ([][]*sql.Node, error) {
	batches, _, err := s.runSelectBatches(ctx, sel)
	if err != nil {
		return nil, err
	}
	var rows [][]*sql.Node
	for _, b := range batches {
		for _, r := range b.Rows() {
			row := make([]*sql.Node, len(r))
			for i, v := range r {
				row[i] = &sql.Node{Kind: sql.NLit, Val: v}
			}
			rows = append(rows, row)
		}
	}
	return rows, nil
}

// mergeDecide runs sel (whose FROM and WHERE pick target rows) with the
// target's columns, each clause's condition and new values, and returns
// the rows the first applicable clause updates (key -> new row) or
// deletes (key -> nil). A row the first matching clause leaves alone (DO
// NOTHING) is not returned. With unique, a target row joined with more
// than one source row is an error, as in Redshift.
func (s *Session) mergeDecide(ctx context.Context, t *txTable, ref string, sel *sql.Select, acts []sql.MergeAction, unique bool) (map[string][]types.Value, error) {
	cols := t.m.Schema.Cols
	for _, c := range cols {
		sel.Items = append(sel.Items, sql.SelectItem{Expr: &sql.Node{Kind: sql.NCol, Table: ref, Name: c.Name}})
	}
	flagAt := make([]int, len(acts))
	setAt := make([]map[int]int, len(acts))
	for i, a := range acts {
		flagAt[i] = len(sel.Items)
		sel.Items = append(sel.Items, sql.SelectItem{Expr: condFlag(a.Cond)})
		setAt[i] = map[int]int{}
		for _, sc := range a.Update {
			c := t.m.Schema.Index(sc.Col)
			if c < 0 {
				return nil, fmt.Errorf("column %q does not exist", sc.Col)
			}
			setAt[i][c] = len(sel.Items)
			sel.Items = append(sel.Items, sql.SelectItem{Expr: castNode(sc.Expr, cols[c].Type)})
		}
	}
	batches, _, err := s.runSelectBatches(ctx, sel)
	if err != nil {
		return nil, err
	}
	out := map[string][]types.Value{}
	seen := map[string]int{}
	multi := false
	var buf []byte
	for _, b := range batches {
		b = b.Compact()
		for r := 0; r < b.N; r++ {
			buf = rowKey(b.Vecs[:len(cols)], r, buf)
			k := string(buf)
			seen[k]++
			if seen[k] > 1 {
				multi = true
				continue
			}
			for i, a := range acts {
				fv := b.Vecs[flagAt[i]].Value(r)
				if fv.Null || fv.I == 0 {
					continue
				}
				switch {
				case a.Delete:
					out[k] = nil
				case len(a.Update) > 0:
					nv := make([]types.Value, len(cols))
					for c := range cols {
						if j, ok := setAt[i][c]; ok {
							nv[c] = b.Vecs[j].Value(r)
						} else {
							nv[c] = b.Vecs[c].Value(r)
						}
					}
					out[k] = nv
				}
				break
			}
		}
	}
	if unique && multi {
		// Rows are matched by content: k joined rows for one content are
		// fine when the target holds k equal rows.
		copies, err := s.rowCopies(ctx, t, ref, seen)
		if err != nil {
			return nil, err
		}
		for k, n := range seen {
			if n > 1 && n > copies[k] {
				return nil, fmt.Errorf("Found multiple matches to update the same tuple.")
			}
		}
	}
	return out, nil
}

// rowCopies counts the target rows with each content in keys that occur
// more than once.
func (s *Session) rowCopies(ctx context.Context, t *txTable, ref string, keys map[string]int) (map[string]int, error) {
	sel := &sql.Select{Limit: -1, From: []sql.FromItem{{Table: t.name, Alias: ref}}}
	for _, c := range t.m.Schema.Cols {
		sel.Items = append(sel.Items, sql.SelectItem{Expr: &sql.Node{Kind: sql.NCol, Table: ref, Name: c.Name}})
	}
	batches, _, err := s.runSelectBatches(ctx, sel)
	if err != nil {
		return nil, err
	}
	out := map[string]int{}
	var buf []byte
	for _, b := range batches {
		b = b.Compact()
		for r := 0; r < b.N; r++ {
			buf = rowKey(b.Vecs, r, buf)
			if keys[string(buf)] > 1 {
				out[string(buf)]++
			}
		}
	}
	return out, nil
}

// applyChanges rewrites the target rows named in changes: deleted (nil) or
// replaced by their new version.
func (s *Session) applyChanges(ctx context.Context, tx *txState, t *txTable, changes map[string][]types.Value) (int64, error) {
	cols := t.m.Schema.Cols
	ts := make([]types.Type, len(cols))
	for i, c := range cols {
		ts[i] = c.Type
	}
	filter := func(b *vector.Batch) *vector.Batch {
		var keep []int32
		var kb []byte
		for k := 0; k < b.Count(); k++ {
			r := b.Row(k)
			kb = rowKey(b.Vecs, r, kb)
			if _, ok := changes[string(kb)]; ok {
				keep = append(keep, int32(r))
			}
		}
		return &vector.Batch{Vecs: b.Vecs, N: b.N, Sel: keepOrEmpty(keep)}
	}
	collect := func(b *vector.Batch) (*vector.Batch, error) {
		var rows [][]types.Value
		var kb []byte
		for k := 0; k < b.Count(); k++ {
			kb = rowKey(b.Vecs, b.Row(k), kb)
			if nv := changes[string(kb)]; nv != nil {
				rows = append(rows, nv)
			}
		}
		return vector.FromRows(ts, rows), nil
	}
	m, newRows, err := s.markRowsFn(ctx, tx, t, nil, filter, collect)
	if err != nil || m == 0 {
		return m, err
	}
	var nonEmpty []*vector.Batch
	for _, b := range newRows {
		if b != nil && b.Count() > 0 {
			nonEmpty = append(nonEmpty, b)
		}
	}
	if len(nonEmpty) > 0 {
		files, err := s.e.Cat.WriteFiles(t.m, nonEmpty, s.e.writeOpts())
		if err != nil {
			return 0, err
		}
		if err := tx.addFiles(t, files); err != nil {
			return 0, err
		}
	}
	return m, nil
}
