package engine

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/format"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// ---- views ----

// createView stores a view's query in the catalog; the planner expands
// references to it into a derived table. The schema is computed from the
// plan so the catalog views can describe its columns.
func (s *Session) createView(ctx context.Context, st *sql.CreateView) (*types.Result, error) {
	if strings.Contains(st.Name, ".") {
		return nil, fmt.Errorf("cannot create views in another database")
	}
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		if t, err := tx.table(ctx, st.Name); err == nil {
			if !st.Replace || t.m.View == nil {
				return nil, fmt.Errorf("%w: %s", catalog.ErrExists, st.Name)
			}
			tx.drop(t)
		}
		root, _, err := plan.BuildSelect(ctx, tx.view(), st.Query, plan.Options{Workers: 1})
		if err != nil {
			return nil, err
		}
		if len(st.Cols) > len(root.Out) {
			return nil, fmt.Errorf("CREATE VIEW specifies more column names than columns")
		}
		cols := make([]types.Column, len(root.Out))
		for i, c := range root.Out {
			cols[i] = types.Column{Name: c.Name, Type: c.Type}
			if i < len(st.Cols) {
				cols[i].Name = st.Cols[i]
			}
			if cols[i].Type == types.Unknown {
				cols[i].Type = types.String
			}
		}
		m := &catalog.Manifest{Name: st.Name, Schema: types.Schema{Cols: uniqueNames(cols)}, DistStyle: catalog.DistEven,
			View: &catalog.ViewDef{SQL: st.Query.Text, Cols: st.Cols}}
		if _, err := tx.create(ctx, m, false); err != nil {
			return nil, err
		}
		return msg("CREATE VIEW"), nil
	})
}

// constraintsFromDDL records the declared constraints of CREATE TABLE.
func constraintsFromDDL(st *sql.CreateTable, cols []types.Column) (*catalog.Constraints, error) {
	has := func(c string) bool {
		for _, col := range cols {
			if col.Name == c {
				return true
			}
		}
		return false
	}
	check := func(what string, names ...string) error {
		for _, n := range names {
			if !has(n) {
				return fmt.Errorf("column %q named in %s does not exist", n, what)
			}
		}
		return nil
	}
	c := &catalog.Constraints{NotNull: st.NotNull, PrimaryKey: st.PrimaryKey, Unique: st.Unique, Identity: st.Identity}
	if err := check("NOT NULL", st.NotNull...); err != nil {
		return nil, err
	}
	if err := check("PRIMARY KEY", st.PrimaryKey...); err != nil {
		return nil, err
	}
	for _, u := range st.Unique {
		if err := check("UNIQUE", u...); err != nil {
			return nil, err
		}
	}
	for _, fk := range st.ForeignKeys {
		if err := check("FOREIGN KEY", fk.Cols...); err != nil {
			return nil, err
		}
		c.ForeignKeys = append(c.ForeignKeys, catalog.ForeignKey{Cols: fk.Cols, RefTable: fk.RefTable, RefCols: fk.RefCols})
	}
	for _, id := range st.Identity {
		if err := check("IDENTITY", id); err != nil {
			return nil, err
		}
		for _, col := range cols {
			if col.Name == id && col.Type != types.Int64 {
				return nil, fmt.Errorf("IDENTITY column %q must be an integer", id)
			}
		}
	}
	for name, d := range st.Defaults {
		if err := check("DEFAULT", name); err != nil {
			return nil, err
		}
		if c.Defaults == nil {
			c.Defaults = map[string]string{}
		}
		c.Defaults[name] = d.String()
	}
	if len(c.NotNull)+len(c.PrimaryKey)+len(c.Unique)+len(c.ForeignKeys)+len(c.Identity)+len(c.Defaults) == 0 {
		return nil, nil
	}
	return c, nil
}

// identities hands out IDENTITY values. Like Redshift, values are unique
// and increasing but not necessarily consecutive; the counter starts past
// the column's current maximum.
type identities struct {
	mu   sync.Mutex
	next map[string]int64
}

func (s *Session) identityValues(ctx context.Context, table, col string, n int) (int64, error) {
	id := &s.e.ident
	key := table + "." + col
	id.mu.Lock()
	_, ok := id.next[key]
	id.mu.Unlock()
	if !ok {
		saved := s.Settings.ResultCache
		s.Settings.ResultCache = false
		r, _, err := s.query(ctx, &sql.Select{
			Items: []sql.SelectItem{{Expr: &sql.Node{Kind: sql.NFunc, Name: "max", Args: []*sql.Node{{Kind: sql.NCol, Name: col}}}}},
			From:  []sql.FromItem{{Table: table}}, Limit: -1, Text: fmt.Sprintf("SELECT max(%s) FROM %s", col, table)}, false)
		s.Settings.ResultCache = saved
		if err != nil {
			return 0, err
		}
		start := int64(1)
		if v := r.Rows[0][0]; !v.Null {
			start = v.I + 1
		}
		id.mu.Lock()
		if id.next == nil {
			id.next = map[string]int64{}
		}
		if cur, ok := id.next[key]; !ok || cur < start {
			id.next[key] = start
		}
		id.mu.Unlock()
	}
	id.mu.Lock()
	defer id.mu.Unlock()
	first := id.next[key]
	id.next[key] = first + int64(n)
	return first, nil
}

// fillDefaults extends an INSERT's target columns with the table's
// DEFAULT and IDENTITY columns that were not listed.
func (s *Session) fillDefaults(ctx context.Context, m *catalog.Manifest, pos []int, rows [][]types.Value) ([]int, [][]types.Value, error) {
	c := m.Constraints
	if c == nil || len(rows) == 0 {
		return pos, rows, nil
	}
	listed := map[int]bool{}
	for _, p := range pos {
		listed[p] = true
	}
	for i, col := range m.Schema.Cols {
		if listed[i] {
			continue
		}
		var vals []types.Value
		isIdent := false
		for _, id := range c.Identity {
			isIdent = isIdent || id == col.Name
		}
		if isIdent {
			first, err := s.identityValues(ctx, m.Name, col.Name, len(rows))
			if err != nil {
				return nil, nil, err
			}
			for r := range rows {
				vals = append(vals, types.IntValue(first+int64(r)))
			}
		} else if d, ok := c.Defaults[col.Name]; ok {
			sel, err := sql.ParseSelect("SELECT " + d)
			if err != nil {
				return nil, nil, fmt.Errorf("DEFAULT for %s: %w", col.Name, err)
			}
			for range rows {
				e, err := plan.BindScalar(ctx, nil, "", sel.Items[0].Expr)
				if err != nil {
					return nil, nil, fmt.Errorf("DEFAULT for %s: %w", col.Name, err)
				}
				v, err := e.EvalSafe(nil)
				if err != nil {
					return nil, nil, err
				}
				vals = append(vals, v)
			}
		} else {
			continue
		}
		pos = append(pos, i)
		for r := range rows {
			rows[r] = append(rows[r], vals[r])
		}
	}
	return pos, rows, nil
}

// ---- UNLOAD ----

// unload runs a query and writes its result to a local path or an object
// store prefix as one file (data_000.csv / data_000.parquet). A path that
// ends in "/" or names a directory is used as a prefix.
func (s *Session) unload(ctx context.Context, st *sql.Unload) (*types.Result, error) {
	saved := s.Settings.ResultCache
	s.Settings.ResultCache = false
	r, _, err := s.query(ctx, st.Query, false)
	s.Settings.ResultCache = saved
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	ext := "csv"
	switch st.Format {
	case "parquet":
		ext = "parquet"
		cols := make([]types.Column, len(r.Columns))
		for i, c := range r.Columns {
			cols[i] = c
			if c.Type == types.Unknown {
				cols[i].Type = types.String
			}
		}
		if err := format.WriteParquet(&buf, &types.Schema{Cols: uniqueNames(cols)}, r.Rows, 1<<16); err != nil {
			return nil, err
		}
	default:
		w := csv.NewWriter(&buf)
		if st.Delimiter != "" {
			w.Comma = []rune(st.Delimiter)[0]
		}
		if st.Header {
			h := make([]string, len(r.Columns))
			for i, c := range r.Columns {
				h[i] = c.Name
			}
			_ = w.Write(h)
		}
		rec := make([]string, len(r.Columns))
		for _, row := range r.Rows {
			for i, v := range row {
				rec[i] = ""
				if !v.Null {
					rec[i] = v.String()
				}
			}
			_ = w.Write(rec)
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return nil, err
		}
	}
	name := "data_000." + ext
	if strings.HasPrefix(st.Path, "s3://") {
		key := strings.TrimPrefix(strings.TrimPrefix(st.Path, "s3://"), "/")
		if key == "" || strings.HasSuffix(key, "/") {
			key += name
		} else {
			key += "_000." + ext
		}
		if err := storage.PutBytes(s.e.Cat.Objects, key, buf.Bytes()); err != nil {
			return nil, err
		}
	} else {
		p := strings.TrimPrefix(st.Path, "file://")
		if fi, err := os.Stat(p); (err == nil && fi.IsDir()) || strings.HasSuffix(p, "/") {
			p = filepath.Join(p, name)
		} else {
			p += "_000." + ext
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(p, buf.Bytes(), 0o644); err != nil {
			return nil, err
		}
	}
	return msg("UNLOAD %d", len(r.Rows)), nil
}
