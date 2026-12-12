package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// txState is an open transaction: a catalog snapshot plus an overlay of
// the tables it has modified. Overlay manifests are written to the object
// store eagerly (they are immutable and unreferenced until commit), so
// queries inside the transaction see their own writes on every worker.
// The commit is a single CAS of the catalog pointer (snapshot isolation,
// first committer wins; non-conflicting appends/deletes are rebased).
type txState struct {
	e      *Engine
	snap   *catalog.Snapshot
	tables map[string]*txTable
	order  []string
	failed bool
	// path is the session's search_path (user schemas only).
	path []string
	// schemas and funcs overlay the snapshot's (false / nil: dropped);
	// meta holds the catalog-root mutations applied at commit.
	schemas map[string]bool
	funcs   map[string]*catalog.FuncDef
	meta    []func(*catalog.Catalog) error
	// explicit is set for a BEGIN ... COMMIT block; localSaved holds the
	// values set_config(..., true) replaced, restored when it ends.
	explicit   bool
	localSaved map[string]*string
	// user is the session user that runs the transaction (owner of the
	// objects it creates); sec overlays the catalog's security state.
	user string
	sec  *catalog.Security
}

type txTable struct {
	name    string
	m       *catalog.Manifest // current overlay version (nil = dropped)
	key     string            // object key of m
	change  *catalog.Change
	baseDVs map[string]string // file key -> DV at snapshot (base files)
}

func (e *Engine) beginTx(ctx context.Context) (*txState, error) {
	sn, err := e.Cat.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	return &txState{e: e, snap: sn, tables: map[string]*txTable{}}, nil
}

func (tx *txState) view() *txView { return &txView{snap: tx.snap, tx: tx} }

// table returns the current version of a table for modification.
func (tx *txState) table(ctx context.Context, name string) (*txTable, error) {
	name = tx.resolve(name)
	if t, ok := tx.tables[name]; ok {
		if t.m == nil {
			return nil, fmt.Errorf("%w: %s", catalog.ErrNoTable, name)
		}
		return t, nil
	}
	m, key, err := tx.snap.Table(ctx, name)
	if err != nil {
		return nil, err
	}
	if m.ReadOnly {
		return nil, fmt.Errorf("%w: %s", catalog.ErrReadOnly, name)
	}
	t := &txTable{name: name, m: m, key: key, change: &catalog.Change{Name: name, Base: key, DVs: map[string]catalog.DataFile{}, BaseDVs: map[string]string{}},
		baseDVs: map[string]string{}}
	for _, f := range m.Files {
		t.baseDVs[f.Key] = f.DV
	}
	tx.tables[name] = t
	tx.order = append(tx.order, name)
	return t, nil
}

// create registers a new table (or a replacement after DROP in this tx).
func (tx *txState) create(ctx context.Context, m *catalog.Manifest, ifNotExists bool) (bool, error) {
	if _, _, err := tx.view().Table(ctx, m.Name); err == nil {
		if ifNotExists {
			return false, nil
		}
		return false, fmt.Errorf("%w: %s", catalog.ErrExists, m.Name)
	}
	base := tx.snap.ManifestKey(m.Name)
	t, ok := tx.tables[m.Name]
	if !ok {
		t = &txTable{name: m.Name, baseDVs: map[string]string{}}
		tx.tables[m.Name] = t
		tx.order = append(tx.order, m.Name)
	}
	t.change = &catalog.Change{Name: m.Name, Base: base, Structural: true}
	return true, tx.set(t, m)
}

// set installs a new overlay version of t.
func (tx *txState) set(t *txTable, m *catalog.Manifest) error {
	m.Name = t.name
	m.Seq++
	key, err := tx.e.Cat.WriteManifest(m)
	if err != nil {
		return err
	}
	t.m, t.key = m, key
	t.change.New = m
	return nil
}

// drop removes t.
func (tx *txState) drop(t *txTable) {
	t.m, t.key = nil, ""
	t.change.New = nil
	t.change.Structural = true
}

// addFiles appends new data files to t.
func (tx *txState) addFiles(t *txTable, files []catalog.DataFile) error {
	if len(files) == 0 {
		return nil
	}
	m := t.m.Clone()
	m.Files = append(m.Files, files...)
	t.change.Added = append(t.change.Added, files...)
	t.change.StatsOnly = false
	return tx.set(t, m)
}

// replaceFile records a new version of a file (new deletion vector).
func (tx *txState) replaceFile(t *txTable, m *catalog.Manifest, f catalog.DataFile) {
	t.change.StatsOnly = false
	for i := range m.Files {
		if m.Files[i].Key == f.Key {
			m.Files[i] = f
		}
	}
	for i := range t.change.Added {
		if t.change.Added[i].Key == f.Key {
			t.change.Added[i] = f // a file added in this tx: not a base DV
			return
		}
	}
	t.change.DVs[f.Key] = f
	t.change.BaseDVs[f.Key] = t.baseDVs[f.Key]
}

// removeFiles removes files from m (VACUUM).
func (tx *txState) removeFiles(t *txTable, m *catalog.Manifest, keys map[string]bool) {
	t.change.StatsOnly = false
	kept := m.Files[:0:0]
	for _, f := range m.Files {
		if !keys[f.Key] {
			kept = append(kept, f)
		}
	}
	m.Files = kept
	added := t.change.Added[:0:0]
	for _, f := range t.change.Added {
		if !keys[f.Key] {
			added = append(added, f)
		}
	}
	t.change.Added = added
	for k := range keys {
		if _, base := t.baseDVs[k]; base {
			t.change.Removed = append(t.change.Removed, k)
			t.change.BaseDVs[k] = t.baseDVs[k]
			delete(t.change.DVs, k)
		}
	}
}

func (tx *txState) commit(ctx context.Context) error {
	var changes []*catalog.Change
	for _, name := range tx.order {
		t := tx.tables[name]
		if t.change.New == nil && !t.change.Structural {
			continue // read-only access
		}
		if t.change.Base == "" && t.change.New == nil {
			continue // created and dropped in the same tx
		}
		changes = append(changes, t.change)
	}
	if len(changes) == 0 && len(tx.meta) == 0 {
		return nil
	}
	var mutate func(*catalog.Catalog) error
	if len(tx.meta) > 0 {
		mutate = func(c *catalog.Catalog) error {
			for _, f := range tx.meta {
				if err := f(c); err != nil {
					return err
				}
			}
			return nil
		}
	}
	_, err := tx.e.Cat.CommitMeta(ctx, changes, mutate)
	return err
}

// txView resolves tables for planning: the transaction overlay, then the
// snapshot.
type txView struct {
	snap *catalog.Snapshot
	tx   *txState
	s    *Session    // set for query planning: enables system tables
	sys  *sysContext // system tables computed for this statement
}

func (v *txView) Table(ctx context.Context, name string) (*catalog.Manifest, string, error) {
	if v.s != nil && v.s.cteTabs != nil {
		if m, ok := v.s.cteTabs[name]; ok {
			return m, "", nil
		}
	}
	if m, ok, err := v.systemTable(ctx, name); ok {
		return m, "", err
	}
	name = v.resolve(name)
	if v.tx != nil {
		if t, ok := v.tx.tables[name]; ok {
			if t.m == nil {
				return nil, "", fmt.Errorf("%w: %s", catalog.ErrNoTable, name)
			}
			return t.m, t.key, nil
		}
	}
	return v.snap.Table(ctx, name)
}

func (v *txView) names() []string {
	set := map[string]bool{}
	for _, n := range v.snap.TableNames() {
		set[n] = true
	}
	if v.tx != nil {
		for n, t := range v.tx.tables {
			set[n] = t.m != nil
		}
	}
	var out []string
	for n, ok := range set {
		if ok {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// ---- statements ----

func (s *Session) begin(ctx context.Context) (*types.Result, error) {
	if s.tx != nil {
		return nil, errors.New("there is already a transaction in progress")
	}
	tx, err := s.e.beginTx(ctx)
	if err != nil {
		return nil, err
	}
	tx.path = s.searchPath()
	tx.user = s.User()
	tx.explicit = true
	s.tx = tx
	return msg("BEGIN"), nil
}

func (s *Session) commit(ctx context.Context) (*types.Result, error) {
	if s.tx == nil {
		return msg("COMMIT (no transaction in progress)"), nil
	}
	tx := s.tx
	s.tx = nil
	s.restoreLocal(tx)
	if tx.failed {
		return msg("ROLLBACK"), nil
	}
	if err := tx.commit(ctx); err != nil {
		return nil, err
	}
	return msg("COMMIT"), nil
}

func (s *Session) rollback() (*types.Result, error) {
	if s.tx != nil {
		s.restoreLocal(s.tx)
	}
	s.tx = nil // overlay objects are unreferenced and will be GC'd
	return msg("ROLLBACK"), nil
}

// withTx runs fn in the session's transaction, or in a new transaction
// committed immediately (autocommit). Autocommit statements are retried on
// serialization conflicts.
func (s *Session) withTx(ctx context.Context, fn func(tx *txState) (*types.Result, error)) (*types.Result, error) {
	if s.tx != nil {
		return fn(s.tx)
	}
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		tx, err := s.e.beginTx(ctx)
		if err != nil {
			return nil, err
		}
		tx.path = s.searchPath()
		tx.user = s.User()
		s.tx = tx
		r, err := fn(tx)
		s.tx = nil
		if err != nil {
			return nil, err
		}
		if err = tx.commit(ctx); err == nil {
			return r, nil
		}
		lastErr = err
		if !errors.Is(err, catalog.ErrConflict) {
			return nil, err
		}
	}
	return nil, lastErr
}

// own makes the transaction's user the owner of a new object.
func (tx *txState) own(m *catalog.Manifest) {
	if m.OwnerID != 0 || tx.user == "" || tx.user == BootstrapUser {
		return
	}
	sec := tx.sec
	if sec == nil {
		sec = tx.snap.Cat.Security
	}
	if sec != nil && sec.Users[tx.user] != nil {
		m.OwnerID = sec.Users[tx.user].ID
	}
}

// createNew creates a table, view or materialized view owned by the
// transaction's user, with the matching default privileges.
func (tx *txState) createNew(ctx context.Context, m *catalog.Manifest) error {
	tx.own(m)
	if _, err := tx.create(ctx, m, false); err != nil {
		return err
	}
	return tx.applyDefaultPrivs("table", m.Name, nsName(m.Name), tx.user)
}
