package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// WITH RECURSIVE is computed before the query, by iteration: the anchor's
// rows are the first working table; each step reads the previous working
// table under the CTE's name and produces the next one, until a step
// returns no (new) rows. The query then reads all the rows by that name.

const (
	maxRecursion     = 10000
	maxRecursiveRows = 10_000_000
)

func (s *Session) materializeRecursive(ctx context.Context, ctes []sql.RecursiveCTE) error {
	s.cteTabs = map[string]*catalog.Manifest{}
	for _, rc := range ctes {
		name := strings.ToLower(rc.Name)
		ar, _, err := s.query(ctx, rc.Anchor, false)
		if err != nil {
			return fmt.Errorf("WITH RECURSIVE %s: %w", name, err)
		}
		if len(rc.Cols) > 0 && len(rc.Cols) != len(ar.Columns) {
			return fmt.Errorf("WITH RECURSIVE %s has %d columns but %d names", name, len(ar.Columns), len(rc.Cols))
		}
		cols := make([]types.Column, len(ar.Columns))
		for i, c := range ar.Columns {
			cols[i] = c
			if cols[i].Type == types.Unknown {
				cols[i].Type = types.String
			}
			if len(rc.Cols) > 0 {
				cols[i].Name = rc.Cols[i]
			}
		}
		seen := map[string]bool{}
		var all [][]types.Value
		add := func(rows [][]types.Value) ([][]types.Value, error) {
			var fresh [][]types.Value
			for _, r := range rows {
				if len(r) != len(cols) {
					return nil, fmt.Errorf("WITH RECURSIVE %s: each part must return %d columns", name, len(cols))
				}
				out := make([]types.Value, len(r))
				for i, v := range r {
					if v.Null {
						out[i] = types.NullValue(cols[i].Type)
					} else if v.Type != cols[i].Type {
						c, err := types.Cast(v, cols[i].Type)
						if err != nil {
							return nil, fmt.Errorf("WITH RECURSIVE %s: column %s: %w", name, cols[i].Name, err)
						}
						out[i] = c
					} else {
						out[i] = v
					}
				}
				if !rc.All {
					k := rowText(out)
					if seen[k] {
						continue
					}
					seen[k] = true
				}
				fresh = append(fresh, out)
			}
			all = append(all, fresh...)
			if len(all) > maxRecursiveRows {
				return nil, fmt.Errorf("WITH RECURSIVE %s: more than %d rows", name, maxRecursiveRows)
			}
			return fresh, nil
		}
		work, err := add(ar.Rows)
		if err != nil {
			return err
		}
		for iter := 0; len(work) > 0; iter++ {
			if iter >= maxRecursion {
				return fmt.Errorf("WITH RECURSIVE %s: more than %d iterations", name, maxRecursion)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			s.cteTabs[name] = &catalog.Manifest{Name: name, Schema: types.Schema{Cols: cols}, Virtual: true, Rows: work}
			r, _, err := s.query(ctx, rc.Step, false)
			if err != nil {
				return fmt.Errorf("WITH RECURSIVE %s: %w", name, err)
			}
			if work, err = add(r.Rows); err != nil {
				return err
			}
		}
		s.cteTabs[name] = &catalog.Manifest{Name: name, Schema: types.Schema{Cols: cols}, Virtual: true, Rows: all}
	}
	return nil
}

func rowText(r []types.Value) string {
	var sb strings.Builder
	for _, v := range r {
		if v.Null {
			sb.WriteString("\x00N")
		} else {
			sb.WriteString(v.String())
		}
		sb.WriteByte(0xff)
	}
	return sb.String()
}
