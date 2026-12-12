package engine

import (
	"context"
	"encoding/csv"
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
	prefix := strings.TrimPrefix(strings.TrimPrefix(path, "s3://"), "/")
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

const copyChunkRows = 1 << 20

func (s *Session) copyFrom(ctx context.Context, st *sql.Copy) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, st.Table)
		if err != nil {
			return nil, err
		}
		if err := writable(t.m); err != nil {
			return nil, err
		}
		fm := strings.ToLower(st.Format)
		if fm == "" {
			fm = "csv"
		}
		opens, names, err := s.e.copySources(st.Path)
		if err != nil {
			return nil, err
		}
		errs := &loadErrorSink{e: s.e, table: st.Table, max: st.MaxError}
		var total int64
		var pending []*vector.Batch
		pendingRows := 0
		flush := func() error {
			if pendingRows == 0 {
				return nil
			}
			files, err := s.e.Cat.WriteFiles(t.m, pending, s.e.writeOpts())
			if err != nil {
				return err
			}
			pending, pendingRows = nil, 0
			return tx.addFiles(t, files)
		}
		add := func(b *vector.Batch) error {
			if b.Count() == 0 {
				return nil
			}
			pending = append(pending, b)
			pendingRows += b.Count()
			total += int64(b.Count())
			if pendingRows >= copyChunkRows {
				return flush()
			}
			return nil
		}
		for i, open := range opens {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if fm == "csv" {
				err = copyCSV(open, names[i], t.m, st, errs, add)
			} else {
				err = s.e.copyFormat(names[i], fm, &t.m.Schema, add)
			}
			if err != nil {
				return nil, fmt.Errorf("COPY %s: %w", names[i], err)
			}
		}
		if err := flush(); err != nil {
			return nil, err
		}
		return msg("COPY %d", total), nil
	})
}

func copyCSV(open func() (io.ReadCloser, error), name string, m *catalog.Manifest, st *sql.Copy, errs *loadErrorSink, add func(*vector.Batch) error) error {
	ts := make([]types.Type, len(m.Schema.Cols))
	for i, c := range m.Schema.Cols {
		ts[i] = c.Type
	}
	rc, err := open()
	if err != nil {
		return err
	}
	defer rc.Close()
	r := csv.NewReader(rc)
	r.ReuseRecord = true
	r.FieldsPerRecord = -1
	if st.Delimiter != "" {
		r.Comma = []rune(st.Delimiter)[0]
	}
	line := 0
	if st.Header {
		line++
		if _, err := r.Read(); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
	builders := make([]*vector.Builder, len(ts))
	reset := func() {
		for i, t := range ts {
			builders[i] = vector.NewBuilder(t, 1<<16)
		}
	}
	emit := func() error {
		if builders[0].Len() == 0 {
			return nil
		}
		b := &vector.Batch{Vecs: make([]*vector.Vector, len(ts))}
		for i, bl := range builders {
			b.Vecs[i] = bl.Build()
		}
		b.N = b.Vecs[0].Len
		reset()
		return add(b)
	}
	reset()
	row := make([]types.Value, len(ts))
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		line++
		if err != nil {
			if lerr := errs.add(LoadError{File: name, Line: line, Code: 1200, Reason: err.Error()}); lerr != nil {
				return lerr
			}
			continue
		}
		bad := func(col int, field string, reason string, code int) error {
			le := LoadError{File: name, Line: line, Code: code, Reason: reason, RawLine: strings.Join(rec, string(r.Comma)), RawField: field}
			if col >= 0 {
				le.Column, le.Type, le.Position = m.Schema.Cols[col].Name, ts[col].SQLName(), col+1
			}
			return errs.add(le)
		}
		if len(rec) != len(ts) {
			if err := bad(-1, "", fmt.Sprintf("Delimiter not found: expected %d columns, found %d", len(ts), len(rec)), 1214); err != nil {
				return err
			}
			continue
		}
		ok := true
		for i, f := range rec {
			if f == `\N` || (f == "" && ts[i] != types.String) {
				row[i] = types.NullValue(ts[i])
				continue
			}
			v, err := types.ParseValue(ts[i], f)
			if err != nil {
				if err := bad(i, f, "Invalid digit, Value '"+f+"', Pos 0, Type: "+ts[i].SQLName(), 1207); err != nil {
					return err
				}
				ok = false
				break
			}
			row[i] = v
		}
		if ok {
			if err := checkNotNull(m, row); err != nil {
				if err := bad(-1, "", err.Error(), 1213); err != nil {
					return err
				}
				ok = false
			}
		}
		if !ok {
			continue
		}
		for i, v := range row {
			builders[i].Append(v)
		}
		if builders[0].Len() >= 1<<16 {
			if err := emit(); err != nil {
				return err
			}
		}
	}
	return emit()
}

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
			if err := fn(i, f); err != nil {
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

// vacuumTable rewrites files with deleted rows, and merges buckets made of
// many small files (appends), re-sorting by the SORTKEY.
func (s *Session) vacuumTable(ctx context.Context, tx *txState, name string) (int, int, error) {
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
		dirty := len(fs) > 1
		for _, f := range fs {
			dirty = dirty || f.Deleted > 0
		}
		if dirty {
			victims = append(victims, fs...)
		}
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
	return len(victims), len(files), tx.set(t, m)
}

func (s *Session) vacuum(ctx context.Context, st *sql.Vacuum) (*types.Result, error) {
	var removed, added int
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
			r, a, err := s.vacuumTable(ctx, tx, n)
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
			sort.Slice(a.sample, func(i, j int) bool { return types.Compare(a.sample[i], a.sample[j]) < 0 })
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
