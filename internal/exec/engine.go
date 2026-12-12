package exec

import (
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/xiaobaowan1988/redshift-fake/internal/colfile"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Options tune execution. The Disable* switches exist to measure what each
// optimization buys.
type Options struct {
	Workers                    int  // default runtime.NumCPU()
	DisableZoneMaps            bool // read every RowGroup
	DisableLateMaterialization bool // load output columns before filtering
}

// Stats describes the work a query did.
type Stats struct {
	RowGroups     int   // RowGroups in the file
	ZoneMapPruned int   // skipped by the footer's min/max alone
	LatePruned    int   // filter columns read, nothing matched, output columns never read
	RowsScanned   int64 // rows whose filter columns were evaluated
	RowsSelected  int64
	BytesRead     int64 // bytes fetched from disk, including trailer and footer
	FileSize      int64
}

// ExecuteFile opens a `.col` file and runs q against it.
func ExecuteFile(path string, q *types.Query, opts Options) (*types.Result, Stats, error) {
	r, err := colfile.Open(path)
	if err != nil {
		return nil, Stats{}, err
	}
	defer r.Close()
	res, st, err := Execute(r, q, opts)
	st.BytesRead = r.BytesRead()
	return res, st, err
}

// Execute runs q as one push-based pipeline:
//
//	Scan(RowGroup) ─► Filter (SelectionVector) ─► HashAgg | Projection
//
// RowGroups surviving the zone-map check are handed to a fixed pool of
// workers. Each worker reads the filter columns, evaluates predicates batch
// by batch into selection vectors, and only if some row survives reads the
// remaining columns (late materialization) and pushes the batches into its
// own sink. HashAgg is the pipeline-breaking operator: partial states are
// merged once all workers finish.
func Execute(r *colfile.Reader, q *types.Query, opts Options) (*types.Result, Stats, error) {
	bq, err := types.Bind(q, r.Schema())
	if err != nil {
		return nil, Stats{}, err
	}
	footer := r.Footer
	st := Stats{RowGroups: len(footer.RowGroups), FileSize: r.Size()}

	// Metadata-only pruning: nothing but the footer is consulted.
	var todo []int
	for rg := range footer.RowGroups {
		if !opts.DisableZoneMaps && !zoneMapMayMatch(&footer.RowGroups[rg], bq.Preds) {
			st.ZoneMapPruned++
			continue
		}
		todo = append(todo, rg)
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.NumCPU()
	}
	workers = max(1, min(workers, len(todo)))

	newSink := func() sink {
		if bq.Aggregate {
			return newHashAgg(bq)
		}
		return &projection{bq: bq}
	}

	tasks := make(chan int, len(todo))
	for _, rg := range todo {
		tasks <- rg
	}
	close(tasks)

	var (
		wg       sync.WaitGroup
		firstErr atomic.Pointer[error]
		ws       = make([]*worker, workers)
	)
	for i := range ws {
		ws[i] = &worker{r: r, bq: bq, opts: opts, out: newSink()}
		wg.Add(1)
		go func(w *worker) {
			defer wg.Done()
			for rg := range tasks {
				if firstErr.Load() != nil {
					return
				}
				if err := w.run(rg); err != nil {
					firstErr.CompareAndSwap(nil, &err)
					return
				}
			}
		}(ws[i])
	}
	wg.Wait()
	if e := firstErr.Load(); e != nil {
		return nil, st, *e
	}

	final := newSink()
	for _, w := range ws {
		final.Merge(w.out)
		st.LatePruned += w.latePruned
		st.RowsScanned += w.scanned
		st.RowsSelected += w.selected
	}
	res := &types.Result{Columns: bq.Names(), Rows: final.Rows()}
	res.Finish(bq.Limit)
	return res, st, nil
}

func zoneMapMayMatch(rg *colfile.RowGroupMeta, preds []types.BoundPred) bool {
	for _, p := range preds {
		if !rg.Chunks[p.Col].MayMatch(p.Op, p.Val) {
			return false
		}
	}
	return true
}

type worker struct {
	r    *colfile.Reader
	bq   *types.BoundQuery
	opts Options
	out  sink

	sels  [][]uint16 // one selection buffer per batch of the current RowGroup
	all   []bool     // batch has no predicates: every row selected
	batch Batch

	latePruned        int
	scanned, selected int64
}

func (w *worker) run(rg int) error {
	n := w.r.Footer.RowGroups[rg].NumRows
	cols := make([]*colfile.ColumnData, len(w.r.Schema().Cols))
	load := func(list []int) error {
		for _, c := range list {
			if cols[c] == nil {
				d, err := w.r.ReadColumn(rg, c)
				if err != nil {
					return err
				}
				cols[c] = d
			}
		}
		return nil
	}

	if err := load(w.bq.FilterCols()); err != nil {
		return err
	}
	if w.opts.DisableLateMaterialization {
		if err := load(w.bq.OutputCols()); err != nil {
			return err
		}
	}

	nb := (n + BatchSize - 1) / BatchSize
	for len(w.sels) < nb {
		w.sels = append(w.sels, make([]uint16, BatchSize))
		w.all = append(w.all, false)
	}

	// Phase 1: filter. Only predicate columns are touched; each batch's
	// survivors are recorded as row positions, nothing is copied.
	var selected int64
	for bi := 0; bi < nb; bi++ {
		start, bn := bi*BatchSize, min(BatchSize, n-bi*BatchSize)
		var sel []uint16
		for _, p := range w.bq.Preds {
			sel = filter(cols[p.Col], start, bn, p, sel, w.sels[bi][:BatchSize])
			if len(sel) == 0 {
				break
			}
		}
		if len(w.bq.Preds) == 0 {
			w.all[bi], w.sels[bi] = true, w.sels[bi][:0]
			selected += int64(bn)
		} else {
			w.all[bi], w.sels[bi] = false, sel
			selected += int64(len(sel))
		}
	}
	w.scanned += int64(n)
	w.selected += selected
	if selected == 0 {
		w.latePruned++
		w.resetSels(nb)
		return nil
	}

	// Phase 2: late materialization. Output columns are read only now.
	if err := load(w.bq.OutputCols()); err != nil {
		return err
	}
	b := &w.batch
	b.Cols = cols
	for bi := 0; bi < nb; bi++ {
		b.Start, b.N = bi*BatchSize, min(BatchSize, n-bi*BatchSize)
		if w.all[bi] {
			b.Sel = nil
		} else if len(w.sels[bi]) == 0 {
			continue
		} else {
			b.Sel = w.sels[bi]
		}
		w.out.Push(b)
	}
	w.resetSels(nb)
	return nil
}

func (w *worker) resetSels(nb int) {
	for i := 0; i < nb; i++ {
		w.sels[i] = w.sels[i][:BatchSize]
	}
}
