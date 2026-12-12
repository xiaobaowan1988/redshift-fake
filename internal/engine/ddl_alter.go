package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// ALTER TABLE, TRUNCATE, COMMENT ON and ANALYZE COMPRESSION.
//
// Changes that only touch metadata (rename, defaults, constraints,
// comments) write a new manifest that keeps the data files. Changes to the
// column set, a column's type or the table's distribution or sort order
// rewrite the table inside the transaction: the rows are read with a
// SELECT and written again under the new manifest, like Redshift's deep
// copy.

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// quoteTable quotes a catalog name, keeping its schema qualification.
func quoteTable(name string) string {
	if sc, rel, ok := strings.Cut(name, "."); ok {
		return quoteIdent(sc) + "." + quoteIdent(rel)
	}
	return quoteIdent(name)
}

// rewrite replaces table t with manifest nm, filling it with the rows of
// SELECT items FROM t.
func (s *Session) rewrite(ctx context.Context, tx *txState, t *txTable, nm *catalog.Manifest, items []string) error {
	q := "SELECT " + strings.Join(items, ", ") + " FROM " + quoteTable(t.name)
	st, err := sql.Parse(q)
	if err != nil {
		return fmt.Errorf("rewrite %s: %w", t.name, err)
	}
	batches, _, err := s.runSelectBatches(ctx, st.(*sql.Select))
	if err != nil {
		return err
	}
	name := t.name
	tx.drop(t)
	nm.Name, nm.Files, nm.Stats = name, nil, nil
	if _, err := tx.create(ctx, nm, false); err != nil {
		return err
	}
	files, err := s.e.Cat.WriteFiles(nm, batches, s.e.writeOpts())
	if err != nil {
		return err
	}
	return tx.addFiles(tx.tables[name], files)
}

// castItem selects column c of the old table as type t.
func castItem(c types.Column, t types.Type, as string) string {
	e := quoteIdent(c.Name)
	if c.Type != t {
		e = "CAST(" + e + " AS " + t.SQLName() + ")"
	}
	return e + " AS " + quoteIdent(as)
}

func copyConstraints(c *catalog.Constraints) *catalog.Constraints {
	if c == nil {
		return &catalog.Constraints{}
	}
	out := *c
	out.NotNull = slices.Clone(c.NotNull)
	out.PrimaryKey = slices.Clone(c.PrimaryKey)
	out.Identity = slices.Clone(c.Identity)
	out.Unique = slices.Clone(c.Unique)
	out.ForeignKeys = slices.Clone(c.ForeignKeys)
	if c.Defaults != nil {
		out.Defaults = map[string]string{}
		for k, v := range c.Defaults {
			out.Defaults[k] = v
		}
	}
	return &out
}

func removeName(xs []string, name string) []string {
	return slices.DeleteFunc(slices.Clone(xs), func(x string) bool { return x == name })
}

func renameIn(xs []string, from, to string) []string {
	out := slices.Clone(xs)
	for i, x := range out {
		if x == from {
			out[i] = to
		}
	}
	return out
}

func (s *Session) alterTable(ctx context.Context, st *sql.AlterTable) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		name := tx.resolve(st.Name)
		for _, op := range st.Ops {
			t, err := tx.table(ctx, name)
			if err != nil {
				if st.IfExists && errors.Is(err, catalog.ErrNoTable) {
					return msg("ALTER TABLE"), nil
				}
				return nil, err
			}
			if t.m.External != nil && op.Kind != sql.AlterRenameTable && op.Kind != sql.AlterNoop {
				return nil, fmt.Errorf("ALTER TABLE %s is not supported for external tables", op.Kind)
			}
			if (t.m.View != nil || t.m.MV != nil) && op.Kind != sql.AlterRenameTable && op.Kind != sql.AlterNoop {
				return nil, fmt.Errorf("%s is a view", name)
			}
			if name, err = s.alterOne(ctx, tx, t, op); err != nil {
				return nil, err
			}
		}
		return msg("ALTER TABLE"), nil
	})
}

// alterOne applies one action and returns the table's (new) name.
func (s *Session) alterOne(ctx context.Context, tx *txState, t *txTable, op sql.AlterOp) (string, error) {
	m := t.m
	cols := m.Schema.Cols
	idx := m.Schema.Index(op.Name)
	needCol := func() error {
		if idx < 0 {
			return fmt.Errorf("column %q of relation %q does not exist", op.Name, t.name)
		}
		return nil
	}
	switch op.Kind {
	case sql.AlterNoop, sql.AlterDropConstr:
		return t.name, nil

	case sql.AlterRenameTable:
		newName := strings.ToLower(op.NewName)
		if rel, ok := strings.CutPrefix(newName, "public."); ok {
			newName = rel // ALTER TABLE ... SET SCHEMA public
		} else if sc, _ := schemaOf(t.name); sc != "public" && !strings.Contains(newName, ".") {
			newName = sc + "." + newName
		}
		if newName == t.name {
			return t.name, nil
		}
		if sc, _ := schemaOf(newName); sc != "public" && !tx.hasSchema(sc) {
			return "", fmt.Errorf("schema %q does not exist", sc)
		}
		if tx.exists(newName) {
			return "", fmt.Errorf("%w: %s", catalog.ErrExists, newName)
		}
		nm := m.Clone()
		nm.Name = newName
		old := t.name
		tx.drop(t)
		if _, err := tx.create(ctx, nm, false); err != nil {
			return "", err
		}
		tx.secMaybe(func(sec *catalog.Security) { sec.RenameObject("table", old, newName) })
		return newName, nil

	case sql.AlterAddColumn:
		if m.Schema.Index(op.Col.Name) >= 0 {
			if op.IfExists {
				return t.name, nil
			}
			return "", fmt.Errorf("column %q of relation %q already exists", op.Col.Name, t.name)
		}
		nm := m.Clone()
		nm.Schema.Cols = append(nm.Schema.Cols, types.Column{Name: op.Col.Name, Type: op.Col.Type, Decl: op.Col.Decl})
		c := copyConstraints(m.Constraints)
		def := "NULL"
		if op.Default != nil {
			def = op.Default.String()
			if c.Defaults == nil {
				c.Defaults = map[string]string{}
			}
			c.Defaults[op.Col.Name] = def
		}
		if op.NotNull {
			if op.Default == nil && m.LiveRows() > 0 {
				return "", fmt.Errorf("column %q contains null values: a NOT NULL column added to a non-empty table needs a DEFAULT", op.Col.Name)
			}
			c.NotNull = append(c.NotNull, op.Col.Name)
		}
		nm.Constraints = c
		var items []string
		for _, cl := range cols {
			items = append(items, castItem(cl, cl.Type, cl.Name))
		}
		items = append(items, "CAST("+def+" AS "+op.Col.Type.SQLName()+") AS "+quoteIdent(op.Col.Name))
		return t.name, s.rewrite(ctx, tx, t, nm, items)

	case sql.AlterDropColumn:
		if idx < 0 {
			if op.IfExists {
				return t.name, nil
			}
			return "", needCol()
		}
		if len(cols) == 1 {
			return "", errors.New("cannot drop the only column of a table")
		}
		if m.DistStyle == catalog.DistKey && m.DistKey == op.Name {
			return "", fmt.Errorf("cannot drop column %q: it is the table's DISTKEY", op.Name)
		}
		nm := m.Clone()
		nm.Schema.Cols = slices.Delete(nm.Schema.Cols, idx, idx+1)
		nm.SortKey = removeName(m.SortKey, op.Name)
		c := copyConstraints(m.Constraints)
		c.NotNull, c.Identity = removeName(c.NotNull, op.Name), removeName(c.Identity, op.Name)
		if slices.Contains(c.PrimaryKey, op.Name) {
			c.PrimaryKey = nil
		}
		delete(c.Defaults, op.Name)
		nm.Constraints = c
		var items []string
		for _, cl := range nm.Schema.Cols {
			items = append(items, castItem(cl, cl.Type, cl.Name))
		}
		return t.name, s.rewrite(ctx, tx, t, nm, items)

	case sql.AlterRenameColumn:
		if err := needCol(); err != nil {
			return "", err
		}
		if m.Schema.Index(op.NewName) >= 0 {
			return "", fmt.Errorf("column %q of relation %q already exists", op.NewName, t.name)
		}
		nm := m.Clone()
		nm.Schema.Cols[idx].Name = op.NewName
		if nm.DistKey == op.Name {
			nm.DistKey = op.NewName
		}
		nm.SortKey = renameIn(m.SortKey, op.Name, op.NewName)
		c := copyConstraints(m.Constraints)
		c.NotNull, c.Identity = renameIn(c.NotNull, op.Name, op.NewName), renameIn(c.Identity, op.Name, op.NewName)
		c.PrimaryKey = renameIn(c.PrimaryKey, op.Name, op.NewName)
		if d, ok := c.Defaults[op.Name]; ok {
			delete(c.Defaults, op.Name)
			c.Defaults[op.NewName] = d
		}
		nm.Constraints = c
		if nm.ColComments != nil {
			nm.ColComments = map[string]string{}
			for k, v := range m.ColComments {
				nm.ColComments[renameIn([]string{k}, op.Name, op.NewName)[0]] = v
			}
		}
		var items []string
		for i, cl := range cols {
			items = append(items, castItem(cl, cl.Type, nm.Schema.Cols[i].Name))
		}
		return t.name, s.rewrite(ctx, tx, t, nm, items)

	case sql.AlterColumnType:
		if err := needCol(); err != nil {
			return "", err
		}
		from, to := types.ParseDecl(cols[idx].SQLType()), types.ParseDecl(op.Col.Decl)
		if cols[idx].Type != types.String || op.Col.Type != types.String || to.Kind != "varchar" ||
			(from.Kind != "varchar" && cols[idx].Decl != "") {
			return "", errors.New("ALTER COLUMN TYPE only changes the length of a VARCHAR column")
		}
		nm := m.Clone()
		nm.Schema.Cols[idx].Decl = op.Col.Decl
		if cols[idx].Decl == "" || to.Len >= from.Len {
			return t.name, tx.set(t, nm)
		}
		// a shorter length: the data must fit
		var items []string
		for _, cl := range cols {
			items = append(items, castItem(cl, cl.Type, cl.Name))
		}
		if err := s.rewrite(ctx, tx, t, nm, items); err != nil {
			return "", fmt.Errorf("target column size should be greater or equal to current maximum column size: %w", err)
		}
		return t.name, nil

	case sql.AlterColumnDefault, sql.AlterNotNull:
		if err := needCol(); err != nil {
			return "", err
		}
		nm := m.Clone()
		c := copyConstraints(m.Constraints)
		if op.Kind == sql.AlterColumnDefault {
			if op.Default == nil {
				delete(c.Defaults, op.Name)
			} else {
				if c.Defaults == nil {
					c.Defaults = map[string]string{}
				}
				c.Defaults[op.Name] = op.Default.String()
			}
		} else {
			c.NotNull = removeName(c.NotNull, op.Name)
			if op.NotNull {
				c.NotNull = append(c.NotNull, op.Name)
			}
		}
		nm.Constraints = c
		return t.name, tx.set(t, nm)

	case sql.AlterConstraint:
		nm := m.Clone()
		c := copyConstraints(m.Constraints)
		k := op.Constraint
		for _, col := range append(append(slices.Clone(k.PrimaryKey), slices.Concat(k.Unique...)...), fkCols(k)...) {
			if m.Schema.Index(col) < 0 {
				return "", fmt.Errorf("column %q of relation %q does not exist", col, t.name)
			}
		}
		if len(k.PrimaryKey) > 0 {
			c.PrimaryKey = k.PrimaryKey
			c.NotNull = append(c.NotNull, k.PrimaryKey...)
		}
		c.Unique = append(c.Unique, k.Unique...)
		for _, fk := range k.ForeignKeys {
			c.ForeignKeys = append(c.ForeignKeys, catalog.ForeignKey{Cols: fk.Cols, RefTable: fk.RefTable, RefCols: fk.RefCols})
		}
		nm.Constraints = c
		return t.name, tx.set(t, nm)

	case sql.AlterDist, sql.AlterSortKey:
		nm := m.Clone()
		if op.Kind == sql.AlterDist {
			switch op.DistStyle {
			case "AUTO", "EVEN":
				nm.DistStyle, nm.DistKey = catalog.DistEven, ""
			case "ALL":
				nm.DistStyle, nm.DistKey = catalog.DistAll, ""
			case "KEY":
				if m.Schema.Index(op.DistKey) < 0 {
					return "", fmt.Errorf("DISTKEY column %q does not exist", op.DistKey)
				}
				nm.DistStyle, nm.DistKey = catalog.DistKey, op.DistKey
			default:
				return "", fmt.Errorf("unknown DISTSTYLE %s", op.DistStyle)
			}
		} else {
			for _, k := range op.SortKey {
				if m.Schema.Index(k) < 0 {
					return "", fmt.Errorf("SORTKEY column %q does not exist", k)
				}
			}
			nm.SortKey = op.SortKey
		}
		var items []string
		for _, cl := range cols {
			items = append(items, castItem(cl, cl.Type, cl.Name))
		}
		return t.name, s.rewrite(ctx, tx, t, nm, items)

	case sql.AlterAppend:
		src, err := tx.table(ctx, op.From)
		if err != nil {
			return "", err
		}
		var names []string
		for _, cl := range cols {
			if src.m.Schema.Index(cl.Name) >= 0 {
				names = append(names, quoteIdent(cl.Name))
			} else if op.Name != "filltarget" {
				return "", fmt.Errorf("column %q of %s is missing in %s (use FILLTARGET)", cl.Name, t.name, op.From)
			}
		}
		for _, cl := range src.m.Schema.Cols {
			if m.Schema.Index(cl.Name) < 0 && op.Name != "ignoreextra" {
				return "", fmt.Errorf("column %q of %s is not in %s (use IGNOREEXTRA)", cl.Name, op.From, t.name)
			}
		}
		list := strings.Join(names, ", ")
		ins, err := sql.Parse("INSERT INTO " + quoteTable(t.name) + " (" + list + ") SELECT " + list + " FROM " + quoteTable(src.name))
		if err != nil {
			return "", err
		}
		if _, err := s.insert(ctx, ins.(*sql.Insert)); err != nil {
			return "", err
		}
		src, err = tx.table(ctx, op.From)
		if err != nil {
			return "", err
		}
		empty := src.m.Clone()
		empty.Files = nil
		return t.name, tx.set(src, empty)
	}
	return "", fmt.Errorf("unsupported ALTER TABLE action %s", op.Kind)
}

func fkCols(k *sql.CreateTable) []string {
	var out []string
	for _, fk := range k.ForeignKeys {
		out = append(out, fk.Cols...)
	}
	return out
}

func (s *Session) truncate(ctx context.Context, st *sql.Truncate) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		for _, name := range st.Tables {
			t, err := tx.table(ctx, name)
			if err != nil {
				return nil, err
			}
			if t.m.View != nil || t.m.MV != nil || t.m.External != nil {
				return nil, fmt.Errorf("%s is not a table", name)
			}
			m := t.m.Clone()
			m.Files, m.Stats = nil, nil
			t.change.Structural = true
			if err := tx.set(t, m); err != nil {
				return nil, err
			}
		}
		return msg("TRUNCATE TABLE"), nil
	})
}

func (s *Session) comment(ctx context.Context, st *sql.Comment) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, st.Table)
		if err != nil {
			return nil, err
		}
		m := t.m.Clone()
		if st.Column == "" {
			m.Comment = st.Text
		} else {
			if m.Schema.Index(st.Column) < 0 {
				return nil, fmt.Errorf("column %q of relation %q does not exist", st.Column, st.Table)
			}
			cc := map[string]string{}
			for k, v := range t.m.ColComments {
				cc[k] = v
			}
			if st.Null {
				delete(cc, st.Column)
			} else {
				cc[st.Column] = st.Text
			}
			m.ColComments = cc
		}
		return msg("COMMENT"), tx.set(t, m)
	})
}

// analyzeCompression reports a suggested encoding per column, like
// Redshift's ANALYZE COMPRESSION (the engine's own encodings are chosen per
// file at write time).
func (s *Session) analyzeCompression(ctx context.Context, st *sql.AnalyzeCompression) (*types.Result, error) {
	res, err := s.resolver(ctx)
	if err != nil {
		return nil, err
	}
	names := []string{st.Table}
	if st.Table == "" {
		names = res.names()
	}
	r := &types.Result{Columns: []types.Column{{Name: "Table", Type: types.String}, {Name: "Column", Type: types.String},
		{Name: "Encoding", Type: types.String}, {Name: "Est_reduction_pct", Type: types.Float64}}}
	for _, n := range names {
		m, _, err := res.Table(ctx, n)
		if err != nil {
			return nil, err
		}
		if m.View != nil || m.MV != nil || m.External != nil {
			continue
		}
		for _, c := range m.Schema.Cols {
			enc, pct := "az64", 40.0
			switch {
			case slices.Contains(m.SortKey, c.Name) && len(m.SortKey) > 0 && m.SortKey[0] == c.Name:
				enc, pct = "raw", 0
			case c.Type == types.String || c.Type == types.Super:
				enc, pct = "zstd", 60
			case c.Type == types.Bool:
				enc, pct = "raw", 0
			}
			r.Rows = append(r.Rows, []types.Value{types.StringValue(m.Name), types.StringValue(c.Name), types.StringValue(enc), types.FloatValue(pct)})
		}
	}
	return r, nil
}

// createTableLike fills a CREATE TABLE ... (LIKE src) statement from src:
// columns, NOT NULL, distribution and sort keys (and defaults when
// INCLUDING DEFAULTS).
func (s *Session) createTableLike(ctx context.Context, tx *txState, st *sql.CreateTable) error {
	src, _, err := tx.view().Table(ctx, st.Like)
	if err != nil {
		return err
	}
	cols := make([]sql.ColDef, 0, len(src.Schema.Cols)+len(st.Cols))
	for _, c := range src.Schema.Cols {
		cols = append(cols, sql.ColDef{Name: c.Name, Type: c.Type, Decl: c.Decl})
	}
	st.Cols = append(cols, st.Cols...)
	if st.DistStyle == "" {
		st.DistStyle, st.DistKey = src.DistStyle, src.DistKey
	}
	if len(st.SortKey) == 0 {
		st.SortKey = slices.Clone(src.SortKey)
	}
	if src.Constraints != nil {
		st.NotNull = append(st.NotNull, src.Constraints.NotNull...)
		st.Identity = append(st.Identity, src.Constraints.Identity...)
		if st.LikeDefaults {
			for k, v := range src.Constraints.Defaults {
				sel, err := sql.ParseSelect("SELECT " + v)
				if err != nil {
					return err
				}
				n := sel.Items[0].Expr
				if st.Defaults == nil {
					st.Defaults = map[string]*sql.Node{}
				}
				st.Defaults[k] = n
			}
		}
	}
	st.Like = ""
	return nil
}
