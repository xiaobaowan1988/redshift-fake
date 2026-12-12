package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
	"github.com/xiaobaowan1988/redshift-fake/internal/exec"
	"github.com/xiaobaowan1988/redshift-fake/internal/meta"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
)

// RemoteRunner runs queries on the registered workers of a cluster. The
// coordinator runs the root fragment itself and receives the gathered
// result on its own data listener.
type RemoteRunner struct {
	Cluster  string
	Meta     meta.Store
	Catalog  *catalog.Service
	Objects  storage.ObjectStore
	SpillDir string
	Threads  int

	reg  *exec.Registry
	data *DataServer
	pool connPool
	http *http.Client

	mu     sync.Mutex
	failed map[string]time.Time // worker id -> when it failed
	plan   map[int][]Registration
}

// NewRemoteRunner starts the coordinator's data listener.
func NewRemoteRunner(clusterName string, m meta.Store, cat *catalog.Service, objs storage.ObjectStore, spillDir string) (*RemoteRunner, error) {
	if clusterName == "" {
		clusterName = "main"
	}
	r := &RemoteRunner{Cluster: clusterName, Meta: m, Catalog: cat, Objects: objs, SpillDir: spillDir,
		reg: exec.NewRegistry(), failed: map[string]time.Time{}, plan: map[int][]Registration{},
		http: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}}
	var err error
	if r.data, err = ListenData("127.0.0.1:0", r.reg); err != nil {
		return nil, err
	}
	return r, nil
}

// Close stops the data listener.
func (r *RemoteRunner) Close() {
	r.data.Close()
	r.pool.closeAll()
}

func (r *RemoteRunner) Name() string { return "cluster:" + r.Cluster }

// failTTL is how long a worker that failed a query is excluded even if its
// lease has not expired yet.
const failTTL = 30 * time.Second

// live lists healthy registered workers, sorted by id.
func (r *RemoteRunner) live(ctx context.Context) ([]Registration, error) {
	kvs, err := r.Meta.List(ctx, workersPrefix(r.Cluster))
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []Registration
	for _, kv := range kvs {
		var reg Registration
		if json.Unmarshal(kv.Value, &reg) != nil {
			continue
		}
		if t, ok := r.failed[reg.ID]; ok && time.Since(t) < failTTL {
			continue
		}
		out = append(out, reg)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// Workers snapshots the live worker set; Run uses the same snapshot if it
// is still current.
func (r *RemoteRunner) Workers(ctx context.Context) (int, error) {
	ws, err := r.live(ctx)
	if err != nil {
		return 0, err
	}
	r.mu.Lock()
	r.plan[len(ws)] = ws
	r.mu.Unlock()
	return len(ws), nil
}

func (r *RemoteRunner) markFailed(ids ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range ids {
		r.failed[id] = time.Now()
	}
}

func (r *RemoteRunner) post(ctx context.Context, addr, path string, body, out any) error {
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %s", resp.Status)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

// Run executes the fragments on the worker set chosen at planning time.
func (r *RemoteRunner) Run(ctx context.Context, qid string, workers int, frags []*plan.Fragment, opts engine.RunOptions) (*exec.Collector, exec.StatsSnapshot, error) {
	var total exec.StatsSnapshot
	cur, err := r.live(ctx)
	if err != nil {
		return nil, total, err
	}
	r.mu.Lock()
	planned := r.plan[workers]
	r.mu.Unlock()
	if len(cur) != workers || !sameWorkers(cur, planned) {
		return nil, total, engine.ErrWorkerSetChanged
	}
	addrs := map[int]string{exec.Coordinator: r.data.Addr()}
	byData := map[string]string{}
	for i, w := range cur {
		addrs[i] = w.Data
		byData[w.Data] = w.ID
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu       sync.Mutex
		first    error
		failedID []string
		wg       sync.WaitGroup
	)
	stats := &exec.Stats{}
	cancelWorkers := func(msg string) {
		var cw sync.WaitGroup
		for _, w := range cur {
			cw.Add(1)
			go func(addr string) {
				defer cw.Done()
				cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
				defer cc()
				r.post(cctx, addr, "/cancel", cancelRequest{Query: qid, Error: msg}, nil)
			}(w.Control)
		}
		cw.Wait()
	}
	fail := func(err error, ids ...string) {
		mu.Lock()
		if first == nil || (len(ids) > 0 && len(failedID) == 0) {
			first = err
		}
		failedID = append(failedID, ids...)
		mu.Unlock()
		r.reg.Cancel(qid, err)
		cancel()
	}
	env := &exec.Env{Ctx: ctx, QueryID: qid, Worker: exec.Coordinator, Workers: workers, Catalog: r.Catalog, Objects: r.Objects,
		Transport: &TCPTransport{Self: exec.Coordinator, Addrs: addrs, Reg: r.reg, pool: &r.pool},
		Threads:   r.Threads, MemBudget: opts.MemBudget, SpillDir: r.SpillDir, Stats: stats, Codegen: opts.Codegen}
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
				if err := exec.RunWorkerFragment(env, f); err != nil && ctx.Err() == nil {
					var we *WorkerError
					if errors.As(err, &we) {
						if id, ok := byData[we.Addr]; ok {
							fail(err, id)
							return
						}
					}
					fail(err)
				}
			}(f)
			continue
		}
		for i, w := range cur {
			wg.Add(1)
			go func(f *plan.Fragment, i int, w Registration) {
				defer wg.Done()
				req := FragmentRequest{Query: qid, NS: r.Catalog.NS, Worker: i, Workers: workers, Addrs: addrs, Fragment: f,
					MemBudget: opts.MemBudget, Threads: opts.Threads, Codegen: opts.Codegen != nil}
				var resp FragmentResponse
				if err := r.post(ctx, w.Control, "/fragment", req, &resp); err != nil {
					if ctx.Err() != nil {
						return // canceled by us
					}
					fail(&WorkerError{ID: w.ID, Addr: w.Control, Err: err}, w.ID)
					return
				}
				mu.Lock()
				total.Add(resp.Stats)
				mu.Unlock()
				if resp.Error == "" {
					return
				}
				if resp.FailedPeer != "" {
					if id, ok := byData[resp.FailedPeer]; ok {
						fail(&WorkerError{ID: id, Addr: resp.FailedPeer, Err: errors.New(resp.Error)}, id)
						return
					}
				}
				if resp.Canceled {
					fail(exec.ErrQueryCanceled)
					return
				}
				fail(fmt.Errorf("worker %s: %s", w.ID, resp.Error))
			}(f, i, w)
		}
	}
	col := exec.NewCollector()
	rootErr := exec.RunFragment(env, root, col)
	if rootErr != nil {
		fail(rootErr)
	}
	// Done (or failed): stop fragments still running (e.g. after LIMIT).
	cancel()
	cancelWorkers("")
	r.reg.Cancel(qid, exec.ErrQueryCanceled)
	wg.Wait()
	total.Add(stats.Snapshot())
	mu.Lock()
	err, ids := first, failedID
	mu.Unlock()
	if len(ids) > 0 {
		r.markFailed(ids...)
	}
	if rootErr == nil {
		return col, total, nil
	}
	if err == nil || (errors.Is(err, exec.ErrQueryCanceled) && len(ids) == 0) {
		err = rootErr
	}
	var we *WorkerError
	if errors.As(rootErr, &we) && len(ids) == 0 {
		// The coordinator could not reach a worker's data port.
		if id, ok := byData[we.Addr]; ok {
			r.markFailed(id)
		}
		err = rootErr
	}
	return nil, total, err
}

func sameWorkers(a, b []Registration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
