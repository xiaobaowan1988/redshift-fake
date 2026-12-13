// Package catalog implements step 4's metadata model:
//
//   - Table data lives in immutable `.col` objects with unique names.
//   - Each table version is an immutable TableManifest object listing its
//     files (and their deletion vectors, step 7).
//   - The metastore holds one small key per namespace, /<ns>/catalog, that
//     maps table names to manifest object keys. Every commit replaces it with
//     Compare-And-Swap, so its revision is a global snapshot version and a
//     multi-table transaction commits atomically.
//
// Readers take a Snapshot (catalog revision + manifest keys) and never see
// concurrent commits; writers upload new objects first and only then CAS
// the pointer, so a failed load leaves no trace.
package catalog

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/meta"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Buckets is the number of distribution buckets of every table. A row's
// bucket is hash(DISTKEY) % Buckets and bucket b is served by worker
// b % N, so tables with the same DISTKEY are co-located.
const Buckets = 16

// Distribution styles.
const (
	DistEven = "EVEN"
	DistKey  = "KEY"
	DistAll  = "ALL"
)

// DataFile is one immutable data object of a table.
type DataFile struct {
	Key     string `json:"key"`
	Bucket  int    `json:"bucket"`
	Rows    int64  `json:"rows"`
	Bytes   int64  `json:"bytes"`
	DV      string `json:"dv,omitempty"`      // deletion vector object
	Deleted int64  `json:"deleted,omitempty"` // rows marked deleted
	Format  string `json:"format,omitempty"`  // "" = col

	// External (data lake) files only, resolved when listed: deleted row
	// positions and the field ids columns are matched by (Iceberg).
	LakeDeletes []int64 `json:"-"`
	FieldIDs    []int   `json:"-"`
}

// DVFromPositions builds a deletion vector for a file of n rows.
func DVFromPositions(n int, pos []int64) *DeletionVector {
	if len(pos) == 0 {
		return nil
	}
	dv := NewDV(n)
	for _, p := range pos {
		if p >= 0 && p < int64(n) {
			dv.Set(int(p))
		}
	}
	return dv
}

// Live returns the number of non-deleted rows.
func (f DataFile) Live() int64 { return f.Rows - f.Deleted }

// External describes a Spectrum-style external table.
type External struct {
	Format   string `json:"format"`
	Location string `json:"location"`
	Header   bool   `json:"header,omitempty"`
}

// ViewDef is a (non-materialized) view: its query, expanded at plan time.
type ViewDef struct {
	SQL  string   `json:"sql"`
	Cols []string `json:"cols,omitempty"` // column aliases
}

// Constraints holds a table's declared constraints.
type Constraints struct {
	NotNull     []string          `json:"not_null,omitempty"`
	PrimaryKey  []string          `json:"primary_key,omitempty"`
	Unique      [][]string        `json:"unique,omitempty"`
	ForeignKeys []ForeignKey      `json:"foreign_keys,omitempty"`
	Defaults    map[string]string `json:"defaults,omitempty"` // column -> SQL expression
	Identity    []string          `json:"identity,omitempty"`
}

type ForeignKey struct {
	Cols     []string `json:"cols"`
	RefTable string   `json:"ref_table"`
	RefCols  []string `json:"ref_cols,omitempty"`
}

// IsNotNull reports whether column c is declared NOT NULL (primary key
// columns are implicitly NOT NULL).
func (c *Constraints) IsNotNull(col string) bool {
	if c == nil {
		return false
	}
	for _, n := range c.NotNull {
		if n == col {
			return true
		}
	}
	for _, n := range c.PrimaryKey {
		if n == col {
			return true
		}
	}
	return false
}

// MVDef describes a materialized view.
type MVDef struct {
	SQL string `json:"sql"`
	// Bases records the manifest key of each base table at refresh time;
	// the view is fresh while they are unchanged.
	Bases map[string]string `json:"bases"`
}

// ColStats are per-column statistics gathered by ANALYZE.
type ColStats struct {
	NDV      float64       `json:"ndv"`
	NullFrac float64       `json:"null_frac"`
	Min      types.Value   `json:"min"`
	Max      types.Value   `json:"max"`
	Hist     []types.Value `json:"hist,omitempty"` // equi-depth bucket bounds
	AvgWidth float64       `json:"avg_width"`
	// MCV are the column's most common values, most frequent first, and
	// MCVFreq the fraction of all rows (nulls included) holding each.
	// Values not listed share what is left evenly.
	MCV     []types.Value `json:"mcv,omitempty"`
	MCVFreq []float64     `json:"mcv_freq,omitempty"`
}

// TableStats are table statistics gathered by ANALYZE.
type TableStats struct {
	Rows     int64                `json:"rows"`
	Cols     map[string]*ColStats `json:"cols"`
	Analyzed time.Time            `json:"analyzed"`
}

// Manifest is one immutable version of a table.
type Manifest struct {
	Name      string       `json:"name"`
	Schema    types.Schema `json:"schema"`
	DistStyle string       `json:"dist_style"`
	DistKey   string       `json:"dist_key,omitempty"`
	SortKey   []string     `json:"sort_key,omitempty"`
	Files     []DataFile   `json:"files"`
	External  *External    `json:"external,omitempty"`
	MV        *MVDef       `json:"mv,omitempty"`
	View      *ViewDef     `json:"view,omitempty"`
	// Constraints are recorded for the optimizer and the catalog views;
	// like Redshift, only NOT NULL is enforced.
	Constraints *Constraints `json:"constraints,omitempty"`
	Temp        bool         `json:"temp,omitempty"`
	// OwnerID is the usesysid of the owner (0: the bootstrap superuser).
	OwnerID int64 `json:"owner_id,omitempty"`
	// Comment and ColComments are set by COMMENT ON.
	Comment     string            `json:"comment,omitempty"`
	ColComments map[string]string `json:"col_comments,omitempty"`
	Stats       *TableStats       `json:"stats,omitempty"`
	Seq         int64             `json:"seq"`
	// ReadOnly is set on manifests resolved through a datashare.
	ReadOnly bool `json:"-"`
	// Virtual manifests are system tables and catalog views computed at
	// query time; Rows holds their content.
	Virtual bool            `json:"-"`
	Rows    [][]types.Value `json:"-"`
}

// Clone returns a deep-enough copy for modification.
func (m *Manifest) Clone() *Manifest {
	c := *m
	c.Files = append([]DataFile(nil), m.Files...)
	c.SortKey = append([]string(nil), m.SortKey...)
	c.Schema.Cols = append([]types.Column(nil), m.Schema.Cols...)
	c.ReadOnly = false
	return &c
}

// LiveRows returns the number of live rows.
func (m *Manifest) LiveRows() int64 {
	var n int64
	for _, f := range m.Files {
		n += f.Live()
	}
	return n
}

// DistKeyIndex returns the DISTKEY column index or -1.
func (m *Manifest) DistKeyIndex() int {
	if m.DistStyle != DistKey {
		return -1
	}
	return m.Schema.Index(m.DistKey)
}

// SortKeyIndexes returns SORTKEY column indexes.
func (m *Manifest) SortKeyIndexes() []int {
	var out []int
	for _, k := range m.SortKey {
		out = append(out, m.Schema.Index(k))
	}
	return out
}

// Mount maps a consumer database to a producer's datashare.
type Mount struct {
	Share string `json:"share"`
}

// Datashare is a producer's published set of tables (global key).
type Datashare struct {
	Namespace string   `json:"namespace"`
	Tables    []string `json:"tables"`
}

// Catalog is the value of the /<ns>/catalog key.
type Catalog struct {
	Tables    map[string]string `json:"tables"`
	Databases map[string]Mount  `json:"databases,omitempty"`
	// Schemas are user schemas besides public; their tables are stored as
	// "schema.table".
	Schemas map[string]bool `json:"schemas,omitempty"`
	// ExternalSchemas records CREATE EXTERNAL SCHEMA: schema -> source
	// and database.
	ExternalSchemas map[string]ExternalSchema `json:"external_schemas,omitempty"`
	// Functions are scalar SQL UDFs, keyed by "name/arity".
	Functions map[string]*FuncDef `json:"functions,omitempty"`
	// Security: users, groups, roles, object owners and privileges.
	Security *Security `json:"security,omitempty"`
	Seq      int64     `json:"seq"`
}

// ExternalSchema is the source of an external schema.
type ExternalSchema struct {
	Source   string `json:"source"`
	Database string `json:"database,omitempty"`
}

// FuncDef is a scalar SQL user-defined function.
type FuncDef struct {
	Name     string   `json:"name"`
	ArgTypes []string `json:"args"`
	Ret      string   `json:"ret"`
	Body     string   `json:"body"` // SELECT expr, parameters as $1..$n
	Volatile string   `json:"volatile,omitempty"`
	// Language is "" (sql), plpgsql (procedures) or plpythonu.
	Language  string   `json:"language,omitempty"`
	Procedure bool     `json:"procedure,omitempty"`
	ArgNames  []string `json:"arg_names,omitempty"`
	ArgModes  []string `json:"arg_modes,omitempty"`
	// OwnerID is the owner's usesysid (0: the bootstrap superuser);
	// SecurityDefiner runs a procedure with its owner's privileges.
	OwnerID         int64 `json:"owner_id,omitempty"`
	SecurityDefiner bool  `json:"security_definer,omitempty"`
}

// ProcKey is the Functions key of a procedure with n IN / INOUT
// parameters (procedures and functions have separate name spaces).
func ProcKey(name string, n int) string { return "proc:" + FuncKey(name, n) }

// InArgs counts the parameters a call passes (IN and INOUT).
func (f *FuncDef) InArgs() int {
	n := 0
	for i := range f.ArgTypes {
		if i >= len(f.ArgModes) || f.ArgModes[i] != "out" {
			n++
		}
	}
	return n
}

// FuncKey is the Functions key of a function with n arguments.
func FuncKey(name string, n int) string { return fmt.Sprintf("%s/%d", name, n) }

// HasSchema reports whether the snapshot has user schema name.
func (sn *Snapshot) HasSchema(name string) bool { return sn.Cat.Schemas[name] }

// Function returns a SQL UDF of the snapshot.
func (sn *Snapshot) Function(name string, n int) *FuncDef { return sn.Cat.Functions[FuncKey(name, n)] }

// Errors.
var (
	ErrNoTable  = errors.New("table does not exist")
	ErrExists   = errors.New("table already exists")
	ErrConflict = errors.New("serialization conflict: concurrent transaction modified the same data; retry")
	ErrReadOnly = errors.New("table is read-only (datashare)")
)

// Service gives access to one namespace's catalog.
type Service struct {
	NS      string
	Meta    meta.Store
	Objects storage.ObjectStore

	cache sync.Map // manifest key -> *Manifest (immutable)
}

// New returns a catalog service for namespace ns.
func New(ns string, m meta.Store, o storage.ObjectStore) *Service {
	return &Service{NS: ns, Meta: m, Objects: o}
}

func (s *Service) catalogKey() string        { return "/" + s.NS + "/catalog" }
func catalogKeyOf(ns string) string          { return "/" + ns + "/catalog" }
func datashareKey(name string) string        { return "/datashares/" + name }
func (s *Service) prefix(kind string) string { return s.NS + "/" + kind + "/" }

// NewID returns a random hex id for object names.
func NewID() string {
	var b [12]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// DataKey returns a fresh object key for a data file of table.
func (s *Service) DataKey(table string, bucket int) string {
	return fmt.Sprintf("%sdata/%s/b%02d-%s.col", s.NS+"/", table, bucket, NewID())
}

// DVKey returns a fresh object key for a deletion vector.
func (s *Service) DVKey(table string) string {
	return fmt.Sprintf("%sdv/%s/%s.dv", s.NS+"/", table, NewID())
}

// LoadManifest reads (and caches) an immutable manifest.
func (s *Service) LoadManifest(key string) (*Manifest, error) {
	if m, ok := s.cache.Load(key); ok {
		return m.(*Manifest), nil
	}
	b, err := storage.Get(s.Objects, key)
	if err != nil {
		return nil, fmt.Errorf("load manifest %s: %w", key, err)
	}
	var m Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("decode manifest %s: %w", key, err)
	}
	s.cache.Store(key, &m)
	return &m, nil
}

// WriteManifest uploads m as a new immutable object and returns its key.
func (s *Service) WriteManifest(m *Manifest) (string, error) {
	m.Seq++
	b, err := json.MarshalIndent(m, "", " ")
	if err != nil {
		return "", err
	}
	key := fmt.Sprintf("%smanifests/%s/%08d-%s.json", s.NS+"/", m.Name, m.Seq, NewID())
	if err := storage.PutBytes(s.Objects, key, b); err != nil {
		return "", err
	}
	c := *m
	s.cache.Store(key, &c)
	return key, nil
}

// Snapshot is a frozen view of the catalog.
type Snapshot struct {
	svc *Service
	Rev int64
	Cat Catalog
}

// Snapshot reads the current catalog.
func (s *Service) Snapshot(ctx context.Context) (*Snapshot, error) {
	kv, err := s.Meta.Get(ctx, s.catalogKey())
	if err != nil {
		return nil, err
	}
	sn := &Snapshot{svc: s, Cat: Catalog{Tables: map[string]string{}}}
	if kv != nil {
		sn.Rev = kv.ModRev
		if err := json.Unmarshal(kv.Value, &sn.Cat); err != nil {
			return nil, err
		}
		if sn.Cat.Tables == nil {
			sn.Cat.Tables = map[string]string{}
		}
	}
	return sn, nil
}

// Service returns the snapshot's catalog service.
func (sn *Snapshot) Service() *Service { return sn.svc }

// TableNames lists local tables.
func (sn *Snapshot) TableNames() []string {
	var out []string
	for n := range sn.Cat.Tables {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// ManifestKey returns the manifest key for a local table ("" if absent).
func (sn *Snapshot) ManifestKey(name string) string { return sn.Cat.Tables[name] }

// Table resolves a table name (schema.table, or db.table for datashare
// mounts).
func (sn *Snapshot) Table(ctx context.Context, name string) (*Manifest, string, error) {
	if db, t, ok := strings.Cut(name, "."); ok && !sn.Cat.Schemas[db] {
		mount, ok := sn.Cat.Databases[db]
		if !ok {
			return nil, "", fmt.Errorf("%w: %s (unknown database %s)", ErrNoTable, name, db)
		}
		return sn.svc.resolveShared(ctx, mount.Share, t)
	}
	key, ok := sn.Cat.Tables[name]
	if !ok {
		return nil, "", fmt.Errorf("%w: %s", ErrNoTable, name)
	}
	m, err := sn.svc.LoadManifest(key)
	return m, key, err
}

func (s *Service) resolveShared(ctx context.Context, share, table string) (*Manifest, string, error) {
	kv, err := s.Meta.Get(ctx, datashareKey(share))
	if err != nil {
		return nil, "", err
	}
	if kv == nil {
		return nil, "", fmt.Errorf("datashare %s does not exist", share)
	}
	var ds Datashare
	if err := json.Unmarshal(kv.Value, &ds); err != nil {
		return nil, "", err
	}
	found := false
	for _, t := range ds.Tables {
		found = found || t == table
	}
	if !found {
		return nil, "", fmt.Errorf("%w: %s is not in datashare %s", ErrNoTable, table, share)
	}
	producer := &Service{NS: ds.Namespace, Meta: s.Meta, Objects: s.Objects}
	sn, err := producer.Snapshot(ctx)
	if err != nil {
		return nil, "", err
	}
	m, key, err := sn.Table(ctx, table)
	if err != nil {
		return nil, "", err
	}
	c := *m
	c.ReadOnly = true
	return &c, key, nil
}

// ---- commits ----

// Change describes one table's modification within a transaction. New is
// the desired manifest (nil to drop). The remaining fields let a commit be
// rebased onto concurrent commits that touched the same table.
type Change struct {
	Name string
	Base string // manifest key the change was computed from ("" = new table)
	New  *Manifest

	Structural bool // DDL: conflicts with any concurrent change
	StatsOnly  bool // ANALYZE: only Stats are applied on rebase
	Added      []DataFile
	Removed    []string            // file keys removed (VACUUM, DROP of files)
	DVs        map[string]DataFile // file key -> file with its new DV
	BaseDVs    map[string]string   // file key -> DV the change was computed from
}

// Commit applies changes atomically, rebasing onto concurrent commits when
// they do not conflict (first committer wins). It returns the new revision.
func (s *Service) Commit(ctx context.Context, changes []*Change) (int64, error) {
	return s.CommitWith(ctx, changes, nil)
}

// CommitWith also applies mount/unmount of databases (datashare consumers).
func (s *Service) CommitWith(ctx context.Context, changes []*Change, mounts map[string]*Mount) (int64, error) {
	if len(mounts) == 0 {
		return s.CommitMeta(ctx, changes, nil)
	}
	return s.CommitMeta(ctx, changes, func(cat *Catalog) error {
		for db, m := range mounts {
			if cat.Databases == nil {
				cat.Databases = map[string]Mount{}
			}
			if m == nil {
				delete(cat.Databases, db)
			} else {
				cat.Databases[db] = *m
			}
		}
		return nil
	})
}

// CommitMeta applies table changes and, in the same atomic catalog update,
// mutate (schemas, functions, mounts). mutate may run several times.
func (s *Service) CommitMeta(ctx context.Context, changes []*Change, mutate func(*Catalog) error) (int64, error) {
	written := map[*Change]string{}
	for attempt := 0; attempt < 50; attempt++ {
		kv, err := s.Meta.Get(ctx, s.catalogKey())
		if err != nil {
			return 0, err
		}
		cat := Catalog{Tables: map[string]string{}}
		var modRev int64
		if kv != nil {
			modRev = kv.ModRev
			if err := json.Unmarshal(kv.Value, &cat); err != nil {
				return 0, err
			}
			if cat.Tables == nil {
				cat.Tables = map[string]string{}
			}
		}
		for _, ch := range changes {
			cur, exists := cat.Tables[ch.Name]
			if cur == ch.Base && (exists || ch.Base == "") {
				if ch.New == nil {
					delete(cat.Tables, ch.Name)
					continue
				}
				key, ok := written[ch]
				if !ok {
					if key, err = s.WriteManifest(ch.New); err != nil {
						return 0, err
					}
					written[ch] = key
				}
				cat.Tables[ch.Name] = key
				continue
			}
			// The table moved on since the change was computed: rebase.
			if ch.Structural || ch.New == nil || ch.Base == "" || !exists {
				if ch.Base == "" && exists {
					return 0, fmt.Errorf("%w: %s", ErrExists, ch.Name)
				}
				return 0, fmt.Errorf("%w (table %s)", ErrConflict, ch.Name)
			}
			curM, err := s.LoadManifest(cur)
			if err != nil {
				return 0, err
			}
			reb, err := rebase(curM, ch)
			if err != nil {
				return 0, err
			}
			key, err := s.WriteManifest(reb)
			if err != nil {
				return 0, err
			}
			cat.Tables[ch.Name] = key
			delete(written, ch) // a retry must rebase again
		}
		if mutate != nil {
			if err := mutate(&cat); err != nil {
				return 0, err
			}
		}
		cat.Seq++
		b, _ := json.Marshal(&cat)
		ok, rev, err := s.Meta.CAS(ctx, s.catalogKey(), modRev, b)
		if err != nil {
			return 0, err
		}
		if ok {
			return rev, nil
		}
		time.Sleep(time.Duration(attempt+1) * time.Millisecond)
	}
	return 0, fmt.Errorf("%w: too much contention", ErrConflict)
}

func rebase(cur *Manifest, ch *Change) (*Manifest, error) {
	m := cur.Clone()
	if ch.StatsOnly {
		m.Stats = ch.New.Stats
		return m, nil
	}
	idx := map[string]int{}
	for i, f := range m.Files {
		idx[f.Key] = i
	}
	for key, f := range ch.DVs {
		i, ok := idx[key]
		if !ok || m.Files[i].DV != ch.BaseDVs[key] {
			return nil, fmt.Errorf("%w (table %s)", ErrConflict, ch.Name)
		}
		m.Files[i] = f
	}
	if len(ch.Removed) > 0 {
		rm := map[string]bool{}
		for _, k := range ch.Removed {
			i, ok := idx[k]
			if !ok || m.Files[i].DV != ch.BaseDVs[k] {
				return nil, fmt.Errorf("%w (table %s)", ErrConflict, ch.Name)
			}
			rm[k] = true
		}
		kept := m.Files[:0]
		for _, f := range m.Files {
			if !rm[f.Key] {
				kept = append(kept, f)
			}
		}
		m.Files = kept
	}
	m.Files = append(m.Files, ch.Added...)
	if ch.New != nil && ch.New.Stats != nil {
		m.Stats = ch.New.Stats
	}
	return m, nil
}

// ---- datashares ----

// CreateDatashare publishes an (initially empty) datashare of this namespace.
func (s *Service) CreateDatashare(ctx context.Context, name string) error {
	b, _ := json.Marshal(Datashare{Namespace: s.NS})
	ok, _, err := s.Meta.CAS(ctx, datashareKey(name), 0, b)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("datashare %s already exists", name)
	}
	return nil
}

// AddToDatashare adds a local table to a datashare owned by this namespace.
func (s *Service) AddToDatashare(ctx context.Context, name, table string) error {
	for {
		kv, err := s.Meta.Get(ctx, datashareKey(name))
		if err != nil {
			return err
		}
		if kv == nil {
			return fmt.Errorf("datashare %s does not exist", name)
		}
		var ds Datashare
		json.Unmarshal(kv.Value, &ds)
		if ds.Namespace != s.NS {
			return fmt.Errorf("datashare %s belongs to namespace %s", name, ds.Namespace)
		}
		for _, t := range ds.Tables {
			if t == table {
				return nil
			}
		}
		ds.Tables = append(ds.Tables, table)
		b, _ := json.Marshal(ds)
		ok, _, err := s.Meta.CAS(ctx, datashareKey(name), kv.ModRev, b)
		if err != nil || ok {
			return err
		}
	}
}

// ---- garbage collection ----

// GC deletes data, deletion-vector and manifest objects that the current
// catalog no longer references and that are older than grace (so snapshots
// taken by in-flight queries stay readable). It returns objects deleted.
func (s *Service) GC(ctx context.Context, grace time.Duration) (int, error) {
	sn, err := s.Snapshot(ctx)
	if err != nil {
		return 0, err
	}
	live := map[string]bool{}
	for _, key := range sn.Cat.Tables {
		live[key] = true
		m, err := s.LoadManifest(key)
		if err != nil {
			return 0, err
		}
		for _, f := range m.Files {
			live[f.Key] = true
			if f.DV != "" {
				live[f.DV] = true
			}
		}
	}
	cutoff := time.Now().Add(-grace)
	n := 0
	for _, kind := range []string{"data", "dv", "manifests"} {
		objs, err := s.Objects.List(s.prefix(kind))
		if err != nil {
			return n, err
		}
		for _, o := range objs {
			if live[o.Key] || o.ModTime.After(cutoff) {
				continue
			}
			if err := s.Objects.Delete(o.Key); err != nil {
				return n, err
			}
			s.cache.Delete(o.Key)
			n++
		}
	}
	return n, nil
}
