package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/format"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

func manifestFromDDL(st *sql.CreateTable, cols []types.Column) (*catalog.Manifest, error) {
	m := &catalog.Manifest{Name: st.Name, Schema: types.Schema{Cols: cols}, DistStyle: strings.ToUpper(st.DistStyle), DistKey: st.DistKey, SortKey: st.SortKey}
	seen := map[string]bool{}
	for _, c := range cols {
		if seen[c.Name] {
			return nil, fmt.Errorf("column %q specified more than once", c.Name)
		}
		seen[c.Name] = true
	}
	if m.DistKey != "" {
		if m.DistStyle == "" {
			m.DistStyle = catalog.DistKey
		}
		if m.DistStyle != catalog.DistKey {
			return nil, errors.New("DISTKEY requires DISTSTYLE KEY")
		}
		if !seen[m.DistKey] {
			return nil, fmt.Errorf("DISTKEY column %q does not exist", m.DistKey)
		}
	}
	switch m.DistStyle {
	case "", "AUTO":
		m.DistStyle = catalog.DistEven
	case catalog.DistEven, catalog.DistAll:
	case catalog.DistKey:
		if m.DistKey == "" {
			return nil, errors.New("DISTSTYLE KEY requires DISTKEY")
		}
	default:
		return nil, fmt.Errorf("unknown DISTSTYLE %s", st.DistStyle)
	}
	for _, k := range m.SortKey {
		if !seen[k] {
			return nil, fmt.Errorf("SORTKEY column %q does not exist", k)
		}
	}
	c, err := constraintsFromDDL(st, cols)
	if err != nil {
		return nil, err
	}
	m.Constraints, m.Temp = c, st.Temp
	return m, nil
}

func (s *Session) createTable(ctx context.Context, st *sql.CreateTable) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		name, err := s.qualifyNew(tx, st.Name)
		if err != nil {
			return nil, err
		}
		st.Name = name
		if st.Like != "" {
			if err := s.createTableLike(ctx, tx, st); err != nil {
				return nil, err
			}
		}
		cols := make([]types.Column, len(st.Cols))
		for i, c := range st.Cols {
			cols[i] = types.Column{Name: c.Name, Type: c.Type, Decl: c.Decl}
		}
		if st.As != nil {
			if _, _, err := tx.view().Table(ctx, st.Name); err == nil {
				if st.IfNotExists {
					return msg("CREATE TABLE (exists)"), nil
				}
				return nil, fmt.Errorf("%w: %s", catalog.ErrExists, st.Name)
			}
			batches, rcols, err := s.runSelectBatches(ctx, st.As)
			if err != nil {
				return nil, err
			}
			cols = make([]types.Column, len(rcols))
			for i, c := range rcols {
				t := c.Type
				if t == types.Unknown {
					t = types.String
				}
				cols[i] = types.Column{Name: c.Name, Type: t, Decl: c.Decl}
				if t != c.Type {
					cols[i].Decl = ""
				}
			}
			m, err := manifestFromDDL(st, cols)
			if err != nil {
				return nil, err
			}
			if err := tx.createNew(ctx, m); err != nil {
				return nil, err
			}
			files, err := s.e.Cat.WriteFiles(m, batches, s.e.writeOpts())
			if err != nil {
				return nil, err
			}
			if err := tx.addFiles(tx.tables[st.Name], files); err != nil {
				return nil, err
			}
			var n int64
			for _, f := range files {
				n += f.Rows
			}
			return msg("SELECT %d", n), nil
		}
		m, err := manifestFromDDL(st, cols)
		if err != nil {
			return nil, err
		}
		tx.own(m)
		created, err := tx.create(ctx, m, st.IfNotExists)
		if err != nil {
			return nil, err
		}
		if created {
			if err := tx.applyDefaultPrivs("table", m.Name, nsName(m.Name), tx.user); err != nil {
				return nil, err
			}
		}
		if !created {
			return msg("CREATE TABLE (exists)"), nil
		}
		return msg("CREATE TABLE"), nil
	})
}

func (e *Engine) writeOpts() catalog.WriteOptions {
	return catalog.WriteOptions{RowGroupSize: e.Config.RowGroupSize, TempDir: e.Config.TempDir}
}

func (s *Session) createExternal(ctx context.Context, st *sql.CreateExternalTable) (*types.Result, error) {
	cols := make([]types.Column, len(st.Cols))
	for i, c := range st.Cols {
		cols[i] = types.Column{Name: c.Name, Type: c.Type, Decl: c.Decl}
	}
	fm := strings.ToLower(st.Format)
	schema := &types.Schema{Cols: cols}
	files, err := format.ListLakeFiles(s.e.Cat.Objects, st.Location, fm, schema)
	if err != nil {
		return nil, err
	}
	// Validate the first file against the declared schema.
	if len(files) > 0 {
		r, err := format.Open(s.e.Cat.Objects, files[0].Key, files[0].Format, schema, format.Options{Header: st.Header, FieldIDs: files[0].FieldIDs})
		if err != nil {
			return nil, err
		}
		r.Close()
	}
	m := &catalog.Manifest{Name: st.Name, Schema: types.Schema{Cols: cols}, DistStyle: catalog.DistEven,
		External: &catalog.External{Format: fm, Location: st.Location, Header: st.Header}}
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		if err := tx.createNew(ctx, m); err != nil {
			return nil, err
		}
		return msg("CREATE EXTERNAL TABLE (%d files at %s)", len(files), st.Location), nil
	})
}

func (s *Session) drop(ctx context.Context, st *sql.Drop) (*types.Result, error) {
	names := st.Names
	if len(names) == 0 {
		names = []string{st.Name}
	}
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		var r *types.Result
		for _, n := range names {
			one := *st
			one.Name = n
			var err error
			if r, err = dropOne(ctx, tx, &one); err != nil {
				return nil, err
			}
		}
		return r, nil
	})
}

func dropOne(ctx context.Context, tx *txState, st *sql.Drop) (*types.Result, error) {
	{
		t, err := tx.table(ctx, st.Name)
		if err != nil {
			if st.IfExists && errors.Is(err, catalog.ErrNoTable) {
				return msg("DROP (does not exist)"), nil
			}
			return nil, err
		}
		isMV := t.m.MV != nil
		isView := t.m.View != nil
		if st.What == "view" && !isMV {
			return nil, fmt.Errorf("%s is not a materialized view", st.Name)
		}
		if st.What == "plainview" && !isView {
			return nil, fmt.Errorf("%s is not a view", st.Name)
		}
		if st.What == "table" && (isMV || isView) {
			return nil, fmt.Errorf("%s is a view; use DROP VIEW or DROP MATERIALIZED VIEW", st.Name)
		}
		tx.drop(t)
		dropped := t.name
		tx.secMaybe(func(sec *catalog.Security) { sec.DropObject("table", dropped) })
		if isView {
			return msg("DROP VIEW"), nil
		}
		if isMV {
			return msg("DROP MATERIALIZED VIEW"), nil
		}
		return msg("DROP TABLE"), nil
	}
}
