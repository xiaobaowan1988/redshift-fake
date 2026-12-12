package exec

import (
	"fmt"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/format"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// scanFile is one data file to scan on this worker.
type scanFile struct {
	key     string
	format  string
	dv      string
	rows    int64
	deleted []int64 // lake files: deleted row positions
	bucket  int     // slice that stores the file (SLICE_NUM())
	ids     []int   // lake files: field ids of the table columns
}

// AssignFiles returns the files of a table this worker must scan.
// DISTKEY/EVEN data is served by bucket (bucket b -> worker b % N, which
// keeps co-located joins local); replicated scans read every file; other
// files are spread round-robin.
func AssignFiles(m *catalog.Manifest, files []scanFile, worker, workers int, replicated bool) []scanFile {
	if workers <= 1 || worker < 0 || replicated {
		return files
	}
	var out []scanFile
	for i, f := range files {
		b := i
		if m != nil && m.External == nil && m.DistStyle != catalog.DistAll && i < len(m.Files) {
			b = m.Files[i].Bucket
		}
		if b%workers == worker {
			out = append(out, f)
		}
	}
	return out
}

// TableFiles lists a table's data files (external tables are listed from
// their location).
func TableFiles(env *Env, m *catalog.Manifest) ([]scanFile, error) {
	if m.External != nil {
		fs, err := format.ListLakeFiles(env.Objects, m.External.Location, m.External.Format, &m.Schema)
		if err != nil {
			return nil, err
		}
		out := make([]scanFile, len(fs))
		for i, f := range fs {
			out[i] = scanFile{key: f.Key, format: f.Format, deleted: f.Deleted, ids: f.FieldIDs}
		}
		return out, nil
	}
	out := make([]scanFile, len(m.Files))
	for i, f := range m.Files {
		out[i] = scanFile{key: f.Key, format: f.Format, dv: f.DV, rows: f.Rows, bucket: f.Bucket}
	}
	return out, nil
}

type scanSource struct {
	env    *Env
	n      *plan.Node
	opened []*openFile
	kernel Kernel       // set for a compiled (codegen) pipeline
	joins  []*joinBuild // hash tables the kernel probes
	jt     []JoinTable  // their kernel view (built on first use)
	jtOnce sync.Once
}

func newScanSource(env *Env, n *plan.Node) *scanSource { return &scanSource{env: env, n: n} }

type openFile struct {
	r      format.FileReader
	dv     *catalog.DeletionVector
	rgs    []int // row offset of each rowgroup within the file
	bucket int
}

func (s *scanSource) morsels(env *Env) ([]morsel, error) {
	m, err := env.Catalog.LoadManifest(s.n.ManifestKey)
	if err != nil {
		return nil, err
	}
	all, err := TableFiles(env, m)
	if err != nil {
		return nil, err
	}
	files := AssignFiles(m, all, env.Worker, env.Workers, s.n.Replicated)
	schema := &m.Schema
	opts := format.Options{Delimiter: ','}
	if m.External != nil {
		opts.Header = m.External.Header
	}

	// Open footers in parallel: they are tiny and every morsel needs them.
	opened := make([]*openFile, len(files))
	errs := make([]error, len(files))
	var wg sync.WaitGroup
	for i, f := range files {
		wg.Add(1)
		go func(i int, f scanFile) {
			defer wg.Done()
			fo := opts
			fo.FieldIDs = f.ids
			r, err := format.Open(env.Objects, f.key, f.format, schema, fo)
			if err != nil {
				errs[i] = err
				return
			}
			of := &openFile{r: r, bucket: f.bucket}
			if f.dv != "" {
				if of.dv, err = env.Catalog.LoadDV(catalog.DataFile{DV: f.dv}); err != nil {
					errs[i] = err
					r.Close()
					return
				}
			}
			off := 0
			for rg := 0; rg < r.NumRowGroups(); rg++ {
				of.rgs = append(of.rgs, off)
				off += r.RowGroupRows(rg)
			}
			if of.dv == nil {
				of.dv = catalog.DVFromPositions(off, f.deleted)
			}
			opened[i] = of
		}(i, f)
	}
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			for _, of := range opened {
				if of != nil {
					of.r.Close()
				}
			}
			return nil, e
		}
	}
	env.Stats.FilesScanned.Add(int64(len(files)))

	var simple []simplePred
	for _, c := range expr.Conjuncts(s.n.Filter) {
		if col, op, val, ok := expr.SimpleCompare(c); ok && s.n.ScanCols[col] != plan.SliceCol {
			simple = append(simple, simplePred{col: s.n.ScanCols[col], op: op, val: val})
		}
	}
	s.opened = opened
	var ms []morsel
	for _, of := range opened {
		for rg := 0; rg < of.r.NumRowGroups(); rg++ {
			env.Stats.RowGroups.Add(1)
			if !zoneMapMayMatch(of.r, rg, simple) {
				env.Stats.ZoneMapPruned.Add(1)
				continue
			}
			of, rg := of, rg
			ms = append(ms, func(emit func(*vector.Batch) error) error {
				if s.kernel != nil {
					return s.runKernel(env, of, rg, emit)
				}
				return s.scanRowGroup(env, of, rg, emit)
			})
		}
	}
	return ms, nil
}

// cleanup closes the readers once the pipeline is done with them.
func (s *scanSource) cleanup() {
	for _, of := range s.opened {
		if of != nil {
			s.env.Stats.BytesScanned.Add(of.r.BytesRead())
			of.r.Close()
		}
	}
	s.opened = nil
}

type simplePred struct {
	col int // table column
	op  expr.Op
	val types.Value
}

// zoneMapMayMatch is the RowGroup skip test: false means no row can
// satisfy all simple predicates, judging only by the footer's min/max.
func zoneMapMayMatch(r format.FileReader, rg int, preds []simplePred) bool {
	for _, p := range preds {
		lo, hi, nulls, ok := r.ColumnStats(rg, p.col)
		if !ok {
			if nulls >= int64(r.RowGroupRows(rg)) && nulls > 0 {
				return false // all NULL: no comparison holds
			}
			continue
		}
		if lo.Type != p.val.Type && !(lo.Type.IsNumeric() && p.val.Type.IsNumeric()) {
			continue
		}
		cl, ch := types.Compare(lo, p.val), types.Compare(hi, p.val)
		var may bool
		switch p.op {
		case expr.Eq:
			may = cl <= 0 && ch >= 0
		case expr.Ne:
			may = !(cl == 0 && ch == 0)
		case expr.Lt:
			may = cl < 0
		case expr.Le:
			may = cl <= 0
		case expr.Gt:
			may = ch > 0
		case expr.Ge:
			may = ch >= 0
		default:
			may = true
		}
		if !may {
			return false
		}
	}
	return true
}

// scanRowGroup reads the filter columns, evaluates the filter batch by
// batch into selection vectors, and only if any row survives reads the
// remaining output columns (late materialization).
func (s *scanSource) scanRowGroup(env *Env, of *openFile, rg int, emit func(*vector.Batch) error) error {
	n := of.r.RowGroupRows(rg)
	cols := make([]*vector.Vector, len(s.n.ScanCols))
	load := func(pos int) error {
		if cols[pos] != nil {
			return nil
		}
		if s.n.ScanCols[pos] == plan.SliceCol {
			cols[pos] = vector.Const(types.IntValue(int64(of.bucket)), n)
			return nil
		}
		v, err := of.r.ReadColumn(rg, s.n.ScanCols[pos])
		if err != nil {
			return err
		}
		if v.Len != n {
			return fmt.Errorf("column %d has %d rows, rowgroup has %d", s.n.ScanCols[pos], v.Len, n)
		}
		cols[pos] = v
		return nil
	}
	var filterCols []int
	if s.n.Filter != nil {
		filterCols = s.n.Filter.Columns()
	}
	for _, c := range filterCols {
		if err := load(c); err != nil {
			return err
		}
	}
	bs := env.batchSize()
	type part struct {
		start, n int
		sel      []int32
		all      bool
	}
	var parts []part
	live := 0
	base := of.rgs[rg]
	for start := 0; start < n; start += bs {
		bn := min(bs, n-start)
		b := &vector.Batch{N: bn, Vecs: make([]*vector.Vector, len(cols))}
		for _, c := range filterCols {
			b.Vecs[c] = cols[c].Window(start, bn)
		}
		if of.dv != nil {
			sel := make([]int32, 0, bn)
			for i := 0; i < bn; i++ {
				if !of.dv.Deleted(base + start + i) {
					sel = append(sel, int32(i))
				}
			}
			if len(sel) < bn {
				b.Sel = sel
			}
		}
		if s.n.Filter != nil {
			expr.Filter(s.n.Filter, b)
		}
		if c := b.Count(); c > 0 {
			parts = append(parts, part{start: start, n: bn, sel: b.Sel, all: b.Sel == nil})
			live += c
		}
	}
	env.Stats.RowsScanned.Add(int64(n))
	if live == 0 {
		env.Stats.LatePruned.Add(1)
		return nil
	}
	for pos := range cols {
		if err := load(pos); err != nil {
			return err
		}
	}
	for _, p := range parts {
		b := &vector.Batch{N: p.n, Vecs: make([]*vector.Vector, len(cols))}
		for i, c := range cols {
			b.Vecs[i] = c.Window(p.start, p.n)
		}
		if !p.all {
			b.Sel = p.sel
		}
		if err := emit(b); err != nil {
			return err
		}
	}
	return nil
}

// runKernel feeds whole column chunks of a RowGroup to a compiled pipeline
// (step 5) that filters and aggregates in one fused loop, and emits its
// partial aggregate state.
func (s *scanSource) runKernel(env *Env, of *openFile, rg int, emit func(*vector.Batch) error) error {
	n := of.r.RowGroupRows(rg)
	cols := make([]*vector.Vector, len(s.n.ScanCols))
	for i, c := range s.n.ScanCols {
		v, err := of.r.ReadColumn(rg, c)
		if err != nil {
			return err
		}
		cols[i] = v
	}
	var deleted []byte
	if of.dv != nil {
		base := of.rgs[rg]
		for i := 0; i < n; i++ {
			if of.dv.Deleted(base + i) {
				if deleted == nil {
					deleted = make([]byte, (n+7)/8)
				}
				deleted[i>>3] |= 1 << (i & 7)
			}
		}
	}
	env.Stats.RowsScanned.Add(int64(n))
	env.Stats.CodegenBatches.Add(1)
	env.Stats.CodegenUsed.Store(true)
	s.jtOnce.Do(func() {
		for _, jb := range s.joins {
			ht := jb.st.ht
			s.jt = append(s.jt, JoinTable{Cols: ht.data.Vecs, Keys: ht.keys, Hashes: ht.hashes, Heads: ht.heads, Next: ht.next, Mask: ht.mask})
		}
	})
	out, err := s.kernel.Run(cols, n, deleted, s.jt)
	if err != nil {
		return err
	}
	return emit(out)
}

// compileCodegenAgg replaces Scan->(Filter|Project|inner Join)*->HashAgg
// with a compiled kernel per RowGroup feeding a state-merging aggregation.
// The build sides of the fused joins are compiled as ordinary pipelines
// into in-memory hash tables the kernel probes. It returns nil when the
// build sides may not fit in memory (the interpreter can spill them).
func compileCodegenAgg(env *Env, n *plan.Node, k Kernel) (*pipeBuilder, error) {
	var joins []*plan.Node
	scan := n.Inputs[0]
	for scan.Kind != plan.KScan {
		if scan.Kind == plan.KJoin {
			joins = append(joins, scan)
		}
		scan = scan.Inputs[0]
	}
	if env.MemBudget > 0 {
		var est float64
		for _, j := range joins {
			b := j.Inputs[1]
			est += b.EstRows * float64(8*len(b.Types())+16)
		}
		if est > float64(env.MemBudget)/2 {
			return nil, nil
		}
	}
	src := newScanSource(env, scan)
	src.kernel = k
	var deps []*pipeline
	// Nearest the scan first, the kernel's numbering.
	for i := len(joins) - 1; i >= 0; i-- {
		j := joins[i]
		build, err := compile(env, j.Inputs[1])
		if err != nil {
			return nil, err
		}
		jb := newJoinBuild(env, j)
		jb.noSpill = true
		deps = append(deps, &pipeline{src: build.src, ops: build.ops, sink: jb, ordered: build.ordered, deps: build.deps})
		src.joins = append(src.joins, jb)
	}
	m := *n
	if n.AggMode == plan.AggPartial {
		m.AggMode = plan.AggMerge
	} else {
		m.AggMode = plan.AggFinal
	}
	// The kernel emits rows of (group keys, states): re-aggregate them
	// with the keys at their positions.
	m.Groups = make([]*expr.Expr, len(n.Groups))
	for i, g := range n.Groups {
		m.Groups[i] = expr.Col(i, g.T, "")
	}
	agg := newAggBreaker(env, &m)
	ap := &pipeline{src: src, sink: agg, deps: deps}
	return &pipeBuilder{src: agg, deps: []*pipeline{ap}}, nil
}
