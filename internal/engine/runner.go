// Package engine is the coordinator: it parses statements, manages
// sessions and transactions, plans queries, runs them on a set of workers
// through a Runner, and performs DDL/DML against the catalog.
package engine

import (
	"context"
	"errors"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/exec"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
)

// RunOptions are per-query execution settings.
type RunOptions struct {
	MemBudget int64
	Codegen   exec.CodegenRunner
	Threads   int
}

// Runner executes the fragments of a query on a fixed worker set.
type Runner interface {
	// Workers returns the number of workers a plan made now will run on.
	Workers(ctx context.Context) (int, error)
	// Run executes fragments planned for workers; the coordinator fragment
	// output is collected and returned.
	Run(ctx context.Context, queryID string, workers int, frags []*plan.Fragment, opts RunOptions) (*exec.Collector, exec.StatsSnapshot, error)
	// Name identifies the runner (cluster) in EXPLAIN / SHOW output.
	Name() string
}

// ErrWorkerSetChanged is returned when the worker set changed between
// planning and execution; the coordinator re-plans.
var ErrWorkerSetChanged = errors.New("worker set changed")

// LocalRunner runs every worker as goroutines in this process, connected
// by in-memory exchanges. It is the single-binary mode.
type LocalRunner struct {
	N        int
	Catalog  *catalog.Service
	Objects  storage.ObjectStore
	SpillDir string
	Threads  int
	Label    string

	once  sync.Once
	nodes map[int]*exec.Registry
}

func (r *LocalRunner) init() {
	r.once.Do(func() {
		r.nodes = map[int]*exec.Registry{exec.Coordinator: exec.NewRegistry()}
		for w := 0; w < r.N; w++ {
			r.nodes[w] = exec.NewRegistry()
		}
	})
}

func (r *LocalRunner) Name() string {
	if r.Label != "" {
		return r.Label
	}
	return "local"
}

func (r *LocalRunner) Workers(context.Context) (int, error) { return r.N, nil }

func (r *LocalRunner) Run(ctx context.Context, qid string, workers int, frags []*plan.Fragment, opts RunOptions) (*exec.Collector, exec.StatsSnapshot, error) {
	r.init()
	if workers != r.N {
		return nil, exec.StatsSnapshot{}, ErrWorkerSetChanged
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stats := &exec.Stats{}
	threads := opts.Threads
	if threads == 0 {
		threads = r.Threads
	}
	// The workers of a LocalRunner share this process's memory: the
	// query's budget is split between them rather than given to each (a
	// worker of a real cluster has its own memory, and gets it all).
	budget := opts.MemBudget
	if budget > 0 && r.N > 1 {
		budget = max(budget/int64(r.N), 1)
	}
	mkEnv := func(node int) *exec.Env {
		return &exec.Env{
			Ctx: ctx, QueryID: qid, Worker: node, Workers: r.N, Catalog: r.Catalog, Objects: r.Objects,
			Transport: &exec.MemTransport{Nodes: r.nodes, Self: node}, Threads: threads,
			MemBudget: budget, SpillDir: r.SpillDir, Stats: stats, Codegen: opts.Codegen,
		}
	}
	cancelAll := func(err error) {
		for _, reg := range r.nodes {
			reg.Cancel(qid, err)
		}
	}
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)
	var root *plan.Fragment
	for _, f := range frags {
		if f.IsRoot() {
			root = f
			continue
		}
		if f.Coordinator {
			wg.Add(1)
			go func(f *plan.Fragment) {
				defer wg.Done()
				if err := exec.RunWorkerFragment(mkEnv(exec.Coordinator), f); err != nil {
					mu.Lock()
					if first == nil {
						first = err
					}
					mu.Unlock()
					cancelAll(err)
				}
			}(f)
			continue
		}
		for w := 0; w < r.N; w++ {
			wg.Add(1)
			go func(f *plan.Fragment, w int) {
				defer wg.Done()
				if err := exec.RunWorkerFragment(mkEnv(w), f); err != nil {
					mu.Lock()
					if first == nil {
						first = err
					}
					mu.Unlock()
					cancelAll(err)
				}
			}(f, w)
		}
	}
	col := exec.NewCollector()
	err := exec.RunFragment(mkEnv(exec.Coordinator), root, col)
	if err != nil {
		cancelAll(err)
	}
	// Release workers still blocked on full queues (e.g. after LIMIT).
	cancel()
	cancelAll(exec.ErrQueryCanceled)
	wg.Wait()
	for _, reg := range r.nodes {
		reg.Forget(qid)
	}
	if err != nil {
		mu.Lock()
		if first != nil && errors.Is(err, exec.ErrQueryCanceled) {
			err = first
		}
		mu.Unlock()
		return nil, stats.Snapshot(), err
	}
	return col, stats.Snapshot(), nil
}
