package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/exec"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/format"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

func writable(m *catalog.Manifest) error {
	if m.External != nil {
		return fmt.Errorf("cannot modify external table %s", m.Name)
	}
	if m.MV != nil {
		return fmt.Errorf("cannot modify materialized view %s directly", m.Name)
	}
	if m.View != nil {
		return fmt.Errorf("cannot modify view %s", m.Name)
	}
	return nil
}

// targetCols maps INSERT column names to table positions.
func targetCols(m *catalog.Manifest, cols []string) ([]int, error) {
	if len(cols) == 0 {
		out := make([]int, len(m.Schema.Cols))
		for i := range out {
			out[i] = i
		}
		return out, nil
	}
	out := make([]int, len(cols))
	for i, c := range cols {
		if out[i] = m.Schema.Index(c); out[i] < 0 {
			return nil, fmt.Errorf("column %q of table %s does not exist", c, m.Name)
		}
	}
	return out, nil
}

// checkNotNull enforces NOT NULL (and primary key) columns on a full row.
func checkNotNull(m *catalog.Manifest, row []types.Value) error {
	if m.Constraints == nil {
		return nil
	}
	for i, c := range m.Schema.Cols {
		if row[i].Null && m.Constraints.IsNotNull(c.Name) {
			return fmt.Errorf("null value in column %q of relation %q violates not-null constraint", c.Name, m.Name)
		}
	}
	return nil
}

// buildRows converts value rows in target-column order into a full-width
// batch of the table's schema.
func buildRows(m *catalog.Manifest, pos []int, rows [][]types.Value) (*vector.Batch, error) {
	ts := make([]types.Type, len(m.Schema.Cols))
	for i, c := range m.Schema.Cols {
		ts[i] = c.Type
	}
	full := make([][]types.Value, len(rows))
	for r, row := range rows {
		if len(row) != len(pos) {
			return nil, fmt.Errorf("INSERT has %d expressions but %d target columns", len(row), len(pos))
		}
		fr := make([]types.Value, len(ts))
		for i, t := range ts {
			fr[i] = types.NullValue(t)
		}
		for i, p := range pos {
			v, err := types.Cast(row[i], ts[p])
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", m.Schema.Cols[p].Name, err)
			}
			fr[p] = v
		}
		if err := checkNotNull(m, fr); err != nil {
			return nil, err
		}
		full[r] = fr
	}
	return vector.FromRows(ts, full), nil
}

func (s *Session) insert(ctx context.Context, st *sql.Insert) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, st.Table)
		if err != nil {
			return nil, err
		}
		if err := writable(t.m); err != nil {
			return nil, err
		}
		pos, err := targetCols(t.m, st.Cols)
		if err != nil {
			return nil, err
		}
		var rows [][]types.Value
		if st.DefaultValues {
			pos, rows = []int{}, [][]types.Value{{}}
		} else if st.Query != nil {
			r, _, err := s.query(ctx, st.Query, false)
			if err != nil {
				return nil, err
			}
			rows = r.Rows
		} else {
			for _, nr := range st.Rows {
				row := make([]types.Value, len(nr))
				for i, n := range nr {
					if n.Kind == sql.NFunc && n.Name == sql.DefaultMarker {
						if i >= len(pos) {
							return nil, fmt.Errorf("INSERT has more expressions than target columns")
						}
						if row[i], err = s.columnDefault(ctx, t.m, pos[i]); err != nil {
							return nil, err
						}
						continue
					}
					e, err := plan.BindScalar(ctx, nil, "", n)
					if err != nil {
						return nil, err
					}
					if row[i], err = e.EvalSafe(nil); err != nil {
						return nil, err
					}
				}
				rows = append(rows, row)
			}
		}
		if pos, rows, err = s.fillDefaults(ctx, t.m, pos, rows); err != nil {
			return nil, err
		}
		b, err := buildRows(t.m, pos, rows)
		if err != nil {
			return nil, err
		}
		files, err := s.e.Cat.WriteFiles(t.m, vector.Split(b, 1<<16), s.e.writeOpts())
		if err != nil {
			return nil, err
		}
		if err := tx.addFiles(t, files); err != nil {
			return nil, err
		}
		return msg("INSERT 0 %d", len(rows)), nil
	})
}

// ---- COPY ----

// copySources lists the input files: a local file or directory, or an
// object store prefix.
func (e *Engine) copySources(path string) ([]func() (io.ReadCloser, error), []string, error) {
	var opens []func() (io.ReadCloser, error)
	var names []string
	local := strings.TrimPrefix(path, "file://")
	if fi, err := os.Stat(local); err == nil {
		paths := []string{local}
		if fi.IsDir() {
			ents, err := os.ReadDir(local)
			if err != nil {
				return nil, nil, err
			}
			paths = nil
			for _, en := range ents {
				if !en.IsDir() && !strings.HasPrefix(en.Name(), ".") {
					paths = append(paths, filepath.Join(local, en.Name()))
				}
			}
		}
		for _, p := range paths {
			p := p
			opens = append(opens, func() (io.ReadCloser, error) { return os.Open(p) })
			names = append(names, p)
		}
		return opens, names, nil
	}
	if !strings.HasPrefix(path, "s3://") {
		// a local key prefix, as COPY treats S3 paths: every file in the
		// directory whose name starts with the last path element
		d, base := filepath.Split(local)
		if base != "" && d != "" {
			if ents, err := os.ReadDir(d); err == nil {
				for _, en := range ents {
					if !en.IsDir() && strings.HasPrefix(en.Name(), base) {
						p := filepath.Join(d, en.Name())
						opens = append(opens, func() (io.ReadCloser, error) { return os.Open(p) })
						names = append(names, p)
					}
				}
				if len(opens) > 0 {
					return opens, names, nil
				}
			}
		}
	}
	prefix := format.ObjectKey(path)
	objs, err := e.Cat.Objects.List(prefix)
	if err != nil {
		return nil, nil, err
	}
	for _, o := range objs {
		key := o.Key
		opens = append(opens, func() (io.ReadCloser, error) {
			obj, err := e.Cat.Objects.Open(key)
			if err != nil {
				return nil, err
			}
			return objReadCloser{io.NewSectionReader(obj, 0, obj.Size()), obj}, nil
		})
		names = append(names, key)
	}
	if len(opens) == 0 {
		return nil, nil, fmt.Errorf("COPY: no input files at %s", path)
	}
	return opens, names, nil
}

type objReadCloser struct {
	io.Reader
	obj storage.Object
}

func (o objReadCloser) Close() error { return o.obj.Close() }

// copyFormat loads a columnar file (parquet, col, ...) through the format
// registry. Local files are staged into the object store first.
func (e *Engine) copyFormat(name, fm string, schema *types.Schema, add func(*vector.Batch) error) error {
	key := name
	if _, err := os.Stat(name); err == nil {
		key = fmt.Sprintf("%s/staging/%s-%s", e.Cat.NS, catalog.NewID(), filepath.Base(name))
		if err := storage.PutFile(e.Cat.Objects, key, name); err != nil {
			return err
		}
		defer e.Cat.Objects.Delete(key)
	}
	r, err := format.Open(e.Cat.Objects, key, fm, schema, format.Options{})
	if err != nil {
		return err
	}
	defer r.Close()
	for rg := 0; rg < r.NumRowGroups(); rg++ {
		b := &vector.Batch{N: r.RowGroupRows(rg), Vecs: make([]*vector.Vector, len(schema.Cols))}
		for c := range schema.Cols {
			if b.Vecs[c], err = r.ReadColumn(rg, c); err != nil {
				return err
			}
		}
		if err := add(b); err != nil {
			return err
		}
	}
	return nil
}

// ---- DELETE / UPDATE (step 7: deletion vectors) ----

// forEachFile runs fn over files with bounded parallelism.
func forEachFile(files []catalog.DataFile, fn func(i int, f catalog.DataFile) error) error {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	sem := make(chan struct{}, 8)
	for i, f := range files {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, f catalog.DataFile) {
			defer wg.Done()
			defer func() { <-sem }()
			err := func() (err error) {
				defer func() {
					// an expression's runtime error (overflow, division
					// by zero) fails the statement
					if r := recover(); r != nil {
						re, ok := r.(expr.RuntimeError)
						if !ok {
							panic(r)
						}
						err = re
					}
				}()
				return fn(i, f)
			}()
			if err != nil {
				mu.Lock()
				if first == nil {
					first = err
				}
				mu.Unlock()
			}
		}(i, f)
	}
	wg.Wait()
	return first
}

// markRows finds rows matching where in every file and writes new deletion
// vectors. With collect, the matched rows (all columns) are returned too.
func (s *Session) markRows(ctx context.Context, tx *txState, t *txTable, where *sql.Node, collect func(*vector.Batch) (*vector.Batch, error)) (int64, []*vector.Batch, error) {
	var pred *expr.Expr
	if where != nil {
		var err error
		if pred, err = plan.BindScalar(ctx, t.m, t.name, where); err != nil {
			return 0, nil, err
		}
		if pred.T != types.Bool && pred.T != types.Unknown {
			return 0, nil, errors.New("WHERE clause must be boolean")
		}
	}
	return s.markRowsFn(ctx, tx, t, pred, nil, collect)
}

// markRowsFn is markRows with a bound predicate and an optional filter
// that narrows each scanned batch further.
func (s *Session) markRowsFn(ctx context.Context, tx *txState, t *txTable, pred *expr.Expr, filter func(*vector.Batch) *vector.Batch, collect func(*vector.Batch) (*vector.Batch, error)) (int64, []*vector.Batch, error) {
	m := t.m.Clone()
	var (
		mu      sync.Mutex
		total   int64
		out     []*vector.Batch
		changed []catalog.DataFile
	)
	err := forEachFile(m.Files, func(_ int, f catalog.DataFile) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		dv, err := s.e.Cat.LoadDV(f)
		if err != nil {
			return err
		}
		if dv == nil {
			dv = catalog.NewDV(int(f.Rows))
		}
		var n int64
		var mine []*vector.Batch
		err = exec.ScanFile(s.e.Cat, s.e.Cat.Objects, m, f, pred, func(off int, b *vector.Batch) error {
			if filter != nil {
				if b = filter(b); b.Count() == 0 {
					return nil
				}
			}
			for k := 0; k < b.Count(); k++ {
				dv.Set(off + b.Row(k))
			}
			n += int64(b.Count())
			if collect != nil {
				nb, err := collect(b)
				if err != nil {
					return err
				}
				mine = append(mine, nb)
			}
			return nil
		})
		if err != nil || n == 0 {
			return err
		}
		nf, err := s.e.Cat.WriteDV(t.name, f, dv)
		if err != nil {
			return err
		}
		mu.Lock()
		total += n
		out = append(out, mine...)
		changed = append(changed, nf)
		mu.Unlock()
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	if total == 0 {
		return 0, nil, nil
	}
	for _, f := range changed {
		tx.replaceFile(t, m, f)
	}
	// Files whose rows are all deleted are dropped from the manifest.
	dead := map[string]bool{}
	for _, f := range m.Files {
		if f.Deleted >= f.Rows {
			dead[f.Key] = true
		}
	}
	if len(dead) > 0 {
		tx.removeFiles(t, m, dead)
	}
	return total, out, tx.set(t, m)
}

func (s *Session) delete(ctx context.Context, st *sql.Delete) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, st.Table)
		if err != nil {
			return nil, err
		}
		if err := writable(t.m); err != nil {
			return nil, err
		}
		if len(st.Using) > 0 || (st.Where != nil && st.Where.HasSubquery()) {
			n, _, err := s.markJoined(ctx, tx, t, st.Alias, st.Using, st.Where, nil)
			if err != nil {
				return nil, err
			}
			return msg("DELETE %d", n), nil
		}
		n, _, err := s.markRows(ctx, tx, t, st.Where, nil)
		if err != nil {
			return nil, err
		}
		return msg("DELETE %d", n), nil
	})
}

func (s *Session) update(ctx context.Context, st *sql.Update) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, st.Table)
		if err != nil {
			return nil, err
		}
		for i, sc := range st.Sets {
			if sc.Expr.Kind == sql.NFunc && sc.Expr.Name == sql.DefaultMarker {
				d := "NULL"
				if c := t.m.Constraints; c != nil {
					if v, ok := c.Defaults[strings.ToLower(sc.Col)]; ok {
						d = v
					}
				}
				sel, err := sql.ParseSelect("SELECT " + d)
				if err != nil {
					return nil, err
				}
				st.Sets[i].Expr = sel.Items[0].Expr
			}
		}
		if err := writable(t.m); err != nil {
			return nil, err
		}
		if len(st.From) > 0 || (st.Where != nil && st.Where.HasSubquery()) || setsHaveSubquery(st.Sets) {
			n, newRows, err := s.markJoined(ctx, tx, t, st.Alias, st.From, st.Where, st.Sets)
			if err != nil {
				return nil, err
			}
			if n > 0 {
				files, err := s.e.Cat.WriteFiles(t.m, newRows, s.e.writeOpts())
				if err != nil {
					return nil, err
				}
				if err := tx.addFiles(t, files); err != nil {
					return nil, err
				}
			}
			return msg("UPDATE %d", n), nil
		}
		sets := make([]*expr.Expr, len(t.m.Schema.Cols))
		for _, sc := range st.Sets {
			i := t.m.Schema.Index(sc.Col)
			if i < 0 {
				return nil, fmt.Errorf("column %q does not exist", sc.Col)
			}
			e, err := plan.BindScalar(ctx, t.m, t.name, sc.Expr)
			if err != nil {
				return nil, err
			}
			if e.T != t.m.Schema.Cols[i].Type {
				e = expr.Cast(e, t.m.Schema.Cols[i].Type)
			}
			sets[i] = e
		}
		// UPDATE = mark old versions deleted + append new versions.
		n, newRows, err := s.markRows(ctx, tx, t, st.Where, func(b *vector.Batch) (*vector.Batch, error) {
			nb := &vector.Batch{N: b.Count(), Vecs: make([]*vector.Vector, len(b.Vecs))}
			for i, v := range b.Vecs {
				if sets[i] != nil {
					nb.Vecs[i] = expr.EvalVec(sets[i], b)
				} else if b.Sel != nil {
					nb.Vecs[i] = v.Gather(b.Sel)
				} else {
					nb.Vecs[i] = v
				}
			}
			return nb, nil
		})
		if err != nil {
			return nil, err
		}
		if n > 0 {
			files, err := s.e.Cat.WriteFiles(t.m, newRows, s.e.writeOpts())
			if err != nil {
				return nil, err
			}
			if err := tx.addFiles(t, files); err != nil {
				return nil, err
			}
		}
		return msg("UPDATE %d", n), nil
	})
}

// ---- VACUUM ----

// DefaultVacuumThreshold is the VACUUM threshold when TO n PERCENT is not
// given: a bucket at least this percent sorted, and with at least this
// percent of its rows live, is left alone.
const DefaultVacuumThreshold = 95

// planBucket decides what VACUUM does to the files of one bucket.
//
// The largest file of a bucket is its sorted region: each write sorts its
// own rows by the SORTKEY, and later appends land in further files. Rows
// outside it are unsorted. A bucket is rewritten when it is less sorted
// than the threshold (sort phase) or has fewer live rows than the
// threshold (delete phase); DELETE ONLY and SORT ONLY run one phase, and a
// DELETE ONLY rewrite takes only the files that have deleted rows. (DELETE
// itself drops files whose rows are all deleted.) It returns the files to
// rewrite.
func planBucket(fs []catalog.DataFile, mode string, threshold int) []catalog.DataFile {
	var total, deleted, largest int64
	for _, f := range fs {
		total += f.Rows
		deleted += f.Deleted
		largest = max(largest, f.Rows-f.Deleted)
	}
	live := total - deleted
	thr := float64(threshold) / 100
	needDelete := total > 0 && float64(live)/float64(total) < thr
	needSort := len(fs) > 1 && live > 0 && float64(largest)/float64(live) < thr
	switch mode {
	case "delete only":
		if needDelete {
			var dirty []catalog.DataFile
			for _, f := range fs {
				if f.Deleted > 0 {
					dirty = append(dirty, f)
				}
			}
			return dirty
		}
	case "sort only", "recluster":
		if needSort {
			return fs
		}
	default: // full, reindex
		if needDelete || needSort {
			return fs
		}
	}
	return nil
}

// vacuumTable reclaims deleted rows and re-sorts appended rows by the
// SORTKEY, bucket by bucket, for the buckets past the threshold. It
// returns how many files it removed and wrote.
func (s *Session) vacuumTable(ctx context.Context, tx *txState, name, mode string, threshold int) (int, int, error) {
	t, err := tx.table(ctx, name)
	if err != nil {
		return 0, 0, err
	}
	if t.m.External != nil {
		return 0, 0, nil
	}
	byBucket := map[int][]catalog.DataFile{}
	for _, f := range t.m.Files {
		byBucket[f.Bucket] = append(byBucket[f.Bucket], f)
	}
	var victims []catalog.DataFile
	for _, fs := range byBucket {
		victims = append(victims, planBucket(fs, mode, threshold)...)
	}
	if len(victims) == 0 {
		return 0, 0, nil
	}
	m := t.m.Clone()
	var mu sync.Mutex
	var live []*vector.Batch
	err = forEachFile(victims, func(_ int, f catalog.DataFile) error {
		return exec.ScanFile(s.e.Cat, s.e.Cat.Objects, m, f, nil, func(_ int, b *vector.Batch) error {
			c := b.Compact()
			mu.Lock()
			live = append(live, c)
			mu.Unlock()
			return nil
		})
	})
	if err != nil {
		return 0, 0, err
	}
	files, err := s.e.Cat.WriteFiles(m, live, s.e.writeOpts())
	if err != nil {
		return 0, 0, err
	}
	rm := map[string]bool{}
	for _, f := range victims {
		rm[f.Key] = true
	}
	tx.removeFiles(t, m, rm)
	m.Files = append(m.Files, files...)
	t.change.Added = append(t.change.Added, files...)
	return len(rm), len(files), tx.set(t, m)
}

func (s *Session) vacuum(ctx context.Context, st *sql.Vacuum) (*types.Result, error) {
	var removed, added int
	mode, threshold := st.Mode, st.Threshold
	switch threshold {
	case 0:
		threshold = DefaultVacuumThreshold
	case -1: // TO 0 PERCENT
		threshold = 0
	}
	r, err := s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		names := []string{st.Table}
		if st.Table == "" {
			names = nil
			for _, n := range tx.view().names() {
				if t, err := tx.table(ctx, n); err == nil && writable(t.m) == nil {
					names = append(names, n)
				}
			}
		}
		for _, n := range names {
			r, a, err := s.vacuumTable(ctx, tx, n, mode, threshold)
			if err != nil {
				return nil, err
			}
			removed += r
			added += a
		}
		return nil, nil
	})
	_ = r
	if err != nil {
		return nil, err
	}
	gc := 0
	if s.tx == nil {
		gc, err = s.e.Cat.GC(ctx, s.e.Config.GCGrace)
		if err != nil {
			return nil, err
		}
	}
	return msg("VACUUM: rewrote %d files into %d, garbage-collected %d objects", removed, added, gc), nil
}

func (e *Engine) autoVacuum(every time.Duration) {
	defer close(e.bgDone)
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-e.stopBG:
			return
		case <-tick.C:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		sn, err := e.Cat.Snapshot(ctx)
		if err == nil {
			for _, name := range sn.TableNames() {
				m, _, err := sn.Table(ctx, name)
				if err != nil || m.External != nil || m.MV != nil {
					continue
				}
				var del int64
				for _, f := range m.Files {
					del += f.Deleted
				}
				if len(m.Files) > 4*catalog.Buckets || (m.LiveRows() > 0 && del*5 > m.LiveRows()) {
					s := e.NewSession()
					s.vacuum(ctx, &sql.Vacuum{Table: name})
				}
			}
		}
		cancel()
	}
}

// ---- ANALYZE ----

// hll is a HyperLogLog sketch (2^12 registers, ~1.6% error).
type hll struct{ reg [1 << 12]uint8 }

func (h *hll) add(x uint64) {
	i := x >> 52
	w := x<<12 | 1<<11
	r := uint8(bits.LeadingZeros64(w)) + 1
	if r > h.reg[i] {
		h.reg[i] = r
	}
}

func (h *hll) estimate() float64 {
	const m = float64(1 << 12)
	sum, zeros := 0.0, 0
	for _, r := range h.reg {
		sum += math.Ldexp(1, -int(r))
		if r == 0 {
			zeros++
		}
	}
	e := 0.7213 / (1 + 1.079/m) * m * m / sum
	if e <= 2.5*m && zeros > 0 {
		e = m * math.Log(m/float64(zeros))
	}
	return e
}

type colAcc struct {
	h      hll
	nulls  int64
	n      int64
	min    types.Value
	max    types.Value
	width  int64
	sample []types.Value
	wts    []float64 // rows each merged sample value stands for
	seen   int64
	rng    *rand.Rand
}

const sampleSize = 20000

func (a *colAcc) add(v *vector.Vector, sel []int32, cnt int) {
	h := make([]uint64, v.Len)
	v.Hash(h, true)
	for k := 0; k < cnt; k++ {
		i := k
		if sel != nil {
			i = int(sel[k])
		}
		a.n++
		if v.IsNull(i) {
			a.nulls++
			continue
		}
		a.h.add(h[i])
		val := v.Value(i)
		if a.min.Type == types.Unknown || types.Compare(val, a.min) < 0 {
			a.min = val
		}
		if a.max.Type == types.Unknown || types.Compare(val, a.max) > 0 {
			a.max = val
		}
		if v.Type == types.String {
			a.width += int64(len(v.StrBytes(i)))
		} else {
			a.width += 8
		}
		a.seen++
		if len(a.sample) < sampleSize {
			a.sample = append(a.sample, val)
		} else if j := a.rng.Int63n(a.seen); j < sampleSize {
			a.sample[j] = val
		}
	}
}

// weighted sorts sample values together with their weights.
type weighted struct {
	v []types.Value
	w []float64
}

func (s weighted) Len() int           { return len(s.v) }
func (s weighted) Less(i, j int) bool { return types.Compare(s.v[i], s.v[j]) < 0 }
func (s weighted) Swap(i, j int) {
	s.v[i], s.v[j] = s.v[j], s.v[i]
	s.w[i], s.w[j] = s.w[j], s.w[i]
}

// maxMCV is how many most common values ANALYZE keeps per column.
const maxMCV = 10

// mostCommon picks the values of a sorted, weighted sample that are
// clearly more frequent than average: seen at least twice, and at least
// 1.25 times as often as one value would be if all ndv were equally
// common. A column with few distinct values keeps them all. Frequencies
// are fractions of all rows.
func mostCommon(sorted []types.Value, wts []float64, ndv, rows float64) ([]types.Value, []float64) {
	if rows <= 0 || len(sorted) == 0 {
		return nil, nil
	}
	var total float64
	for _, w := range wts {
		total += w
	}
	type run struct {
		v types.Value
		n int
		w float64
	}
	var runs []run
	for i, v := range sorted {
		if len(runs) > 0 && types.Compare(runs[len(runs)-1].v, v) == 0 {
			runs[len(runs)-1].n++
			runs[len(runs)-1].w += wts[i]
			continue
		}
		runs = append(runs, run{v: v, n: 1, w: wts[i]})
	}
	all := ndv <= maxMCV && len(runs) <= maxMCV
	avg := total / math.Max(ndv, 1)
	var keep []run
	for _, r := range runs {
		if all || (r.n >= 2 && r.w >= 1.25*avg) {
			keep = append(keep, r)
		}
	}
	sort.SliceStable(keep, func(i, j int) bool { return keep[i].w > keep[j].w })
	if len(keep) > maxMCV {
		keep = keep[:maxMCV]
	}
	var vals []types.Value
	var freqs []float64
	for _, r := range keep {
		vals = append(vals, r.v)
		freqs = append(freqs, r.w/rows)
	}
	return vals, freqs
}

func (s *Session) analyze(ctx context.Context, st *sql.Analyze) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		names := []string{st.Table}
		if st.Table == "" {
			names = tx.view().names()
		}
		for _, name := range names {
			if err := s.analyzeTable(ctx, tx, name); err != nil {
				return nil, err
			}
		}
		return msg("ANALYZE"), nil
	})
}

func (s *Session) analyzeTable(ctx context.Context, tx *txState, name string) error {
	t, err := tx.table(ctx, name)
	if err != nil {
		return err
	}
	m := t.m
	files := m.Files
	if m.External != nil {
		objs, err := format.ListLakeFiles(s.e.Cat.Objects, m.External.Location, m.External.Format, &m.Schema)
		if err != nil {
			return err
		}
		files = nil
		for _, o := range objs {
			files = append(files, catalog.DataFile{Key: o.Key, Format: o.Format, LakeDeletes: o.Deleted, FieldIDs: o.FieldIDs})
		}
	}
	accs := make([]*colAcc, len(m.Schema.Cols))
	for i := range accs {
		accs[i] = &colAcc{rng: rand.New(rand.NewSource(int64(i) + 1))}
	}
	var mu sync.Mutex
	var rows int64
	err = forEachFile(files, func(_ int, f catalog.DataFile) error {
		local := make([]*colAcc, len(accs))
		for i := range local {
			local[i] = &colAcc{rng: rand.New(rand.NewSource(int64(i) + 7))}
		}
		var n int64
		err := exec.ScanFile(s.e.Cat, s.e.Cat.Objects, m, f, nil, func(_ int, b *vector.Batch) error {
			for c, v := range b.Vecs {
				local[c].add(v, b.Sel, b.Count())
			}
			n += int64(b.Count())
			return nil
		})
		if err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		rows += n
		for c, l := range local {
			a := accs[c]
			for i, r := range l.h.reg {
				a.h.reg[i] = max(a.h.reg[i], r)
			}
			a.nulls += l.nulls
			a.n += l.n
			a.width += l.width
			a.seen += l.seen
			if l.min.Type != types.Unknown && (a.min.Type == types.Unknown || types.Compare(l.min, a.min) < 0) {
				a.min = l.min
			}
			if l.max.Type != types.Unknown && (a.max.Type == types.Unknown || types.Compare(l.max, a.max) > 0) {
				a.max = l.max
			}
			// Each file's reservoir stands for that file's rows: weigh
			// its values so a small file does not count as much as a
			// large one.
			if len(l.sample) > 0 {
				w := float64(l.seen) / float64(len(l.sample))
				for range l.sample {
					a.wts = append(a.wts, w)
				}
			}
			a.sample = append(a.sample, l.sample...)
		}
		return nil
	})
	if err != nil {
		return err
	}
	stats := &catalog.TableStats{Rows: rows, Cols: map[string]*catalog.ColStats{}, Analyzed: time.Now().UTC()}
	for c, a := range accs {
		col := m.Schema.Cols[c]
		cs := &catalog.ColStats{Min: a.min, Max: a.max}
		if a.min.Type == types.Unknown {
			cs.Min, cs.Max = types.NullValue(col.Type), types.NullValue(col.Type)
		}
		if a.n > 0 {
			cs.NullFrac = float64(a.nulls) / float64(a.n)
		}
		if a.seen > 0 {
			cs.NDV = math.Min(math.Max(1, math.Round(a.h.estimate())), float64(a.seen))
			cs.AvgWidth = float64(a.width) / float64(a.seen)
		}
		if len(a.sample) > 0 {
			sort.Sort(weighted{a.sample, a.wts})
			cs.MCV, cs.MCVFreq = mostCommon(a.sample, a.wts, cs.NDV, float64(a.n))
			const nb = 32
			for k := 0; k <= nb; k++ {
				i := min(len(a.sample)-1, k*(len(a.sample)-1)/nb)
				cs.Hist = append(cs.Hist, a.sample[i])
			}
		}
		stats.Cols[col.Name] = cs
	}
	nm := m.Clone()
	nm.Stats = stats
	if t.change.New == nil && !t.change.Structural {
		t.change.StatsOnly = true
	} else {
		t.change.StatsOnly = false
	}
	return tx.set(t, nm)
}
