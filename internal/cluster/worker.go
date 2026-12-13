package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/exec"
	"github.com/xiaobaowan1988/redshift-fake/internal/meta"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
)

// Registration is a worker's entry under /clusters/<name>/workers/<id>.
type Registration struct {
	ID      string `json:"id"`
	Control string `json:"control"` // HTTP fragment API
	Data    string `json:"data"`    // TCP exchange listener
	Threads int    `json:"threads"`
}

func workersPrefix(clusterName string) string { return "/clusters/" + clusterName + "/workers/" }

// FragmentRequest asks a worker to run one fragment instance.
type FragmentRequest struct {
	Query     string         `json:"query"`
	NS        string         `json:"ns"`
	Worker    int            `json:"worker"`
	Workers   int            `json:"workers"`
	Addrs     map[int]string `json:"addrs"`
	Fragment  *plan.Fragment `json:"fragment"`
	MemBudget int64          `json:"mem_budget"`
	Threads   int            `json:"threads"`
	Codegen   bool           `json:"codegen"`
}

// FragmentResponse reports a fragment instance's outcome.
type FragmentResponse struct {
	Error    string `json:"error,omitempty"`
	Canceled bool   `json:"canceled,omitempty"`
	// FailedPeer is the data address of a node this fragment could not
	// reach (the coordinator excludes it and retries the query).
	FailedPeer string             `json:"failed_peer,omitempty"`
	Stats      exec.StatsSnapshot `json:"stats"`
}

// WorkerConfig configures a worker node.
type WorkerConfig struct {
	Cluster     string // cluster name (default "main")
	ControlAddr string // default ":0"
	DataAddr    string // default ":0"
	Meta        meta.Store
	Objects     storage.ObjectStore
	SpillDir    string
	Threads     int
	LeaseTTL    time.Duration // default 3s
	Codegen     exec.CodegenRunner
}

// Worker is a compute node.
type Worker struct {
	ID   string
	cfg  WorkerConfig
	reg  *exec.Registry
	data *DataServer
	ln   net.Listener
	srv  *http.Server
	pool connPool

	mu      sync.Mutex
	sess    *meta.Session
	stopReg chan struct{}
	regDone chan struct{}
	cats    map[string]*catalog.Service
}

// StartWorker starts a worker and registers it in the metastore.
func StartWorker(cfg WorkerConfig) (*Worker, error) {
	if cfg.Cluster == "" {
		cfg.Cluster = "main"
	}
	if cfg.ControlAddr == "" {
		cfg.ControlAddr = "127.0.0.1:0"
	}
	if cfg.DataAddr == "" {
		cfg.DataAddr = "127.0.0.1:0"
	}
	if cfg.LeaseTTL == 0 {
		cfg.LeaseTTL = 3 * time.Second
	}
	if cfg.SpillDir == "" {
		cfg.SpillDir = os.TempDir()
	}
	w := &Worker{ID: catalog.NewID()[:12], cfg: cfg, reg: exec.NewRegistry(), cats: map[string]*catalog.Service{},
		stopReg: make(chan struct{}), regDone: make(chan struct{})}
	var err error
	if w.data, err = ListenData(cfg.DataAddr, w.reg); err != nil {
		return nil, err
	}
	if w.ln, err = net.Listen("tcp", cfg.ControlAddr); err != nil {
		w.data.Close()
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/fragment", w.handleFragment)
	mux.HandleFunc("/cancel", w.handleCancel)
	mux.HandleFunc("/health", func(rw http.ResponseWriter, _ *http.Request) { rw.Write([]byte("ok")) })
	w.srv = &http.Server{Handler: mux}
	go w.srv.Serve(w.ln)
	if err := w.register(); err != nil {
		w.shutdown()
		return nil, err
	}
	go w.keepRegistered()
	return w, nil
}

// Registration returns this worker's addresses.
func (w *Worker) Registration() Registration {
	return Registration{ID: w.ID, Control: w.ln.Addr().String(), Data: w.data.Addr(), Threads: w.cfg.Threads}
}

func (w *Worker) register() error {
	sess, err := meta.NewSession(w.cfg.Meta, w.cfg.LeaseTTL)
	if err != nil {
		return err
	}
	b, _ := json.Marshal(w.Registration())
	if _, err := w.cfg.Meta.Put(context.Background(), workersPrefix(w.cfg.Cluster)+w.ID, b, sess.Lease); err != nil {
		sess.Close()
		return err
	}
	w.mu.Lock()
	w.sess = sess
	w.mu.Unlock()
	return nil
}

// keepRegistered re-registers if the lease is lost (e.g. the metastore was
// unreachable for longer than the TTL).
func (w *Worker) keepRegistered() {
	defer close(w.regDone)
	t := time.NewTicker(w.cfg.LeaseTTL / 3)
	defer t.Stop()
	for {
		select {
		case <-w.stopReg:
			return
		case <-t.C:
		}
		w.mu.Lock()
		sess := w.sess
		w.mu.Unlock()
		if sess.Err() != nil {
			sess.Abandon()
			w.register()
		}
	}
}

func (w *Worker) shutdown() {
	w.srv.Close()
	w.data.Close()
	w.pool.closeAll()
}

// Close deregisters and stops the worker gracefully.
func (w *Worker) Close() {
	close(w.stopReg)
	<-w.regDone
	w.mu.Lock()
	if w.sess != nil {
		w.sess.Close()
	}
	w.mu.Unlock()
	w.shutdown()
	// Let kernels still compiling reach the on-disk cache.
	if f, ok := w.cfg.Codegen.(interface{ Flush(time.Duration) bool }); ok {
		f.Flush(10 * time.Second)
	}
}

// Kill stops the worker abruptly: connections drop and the lease is left
// to expire (simulates a crashed node).
func (w *Worker) Kill() {
	close(w.stopReg)
	<-w.regDone
	w.mu.Lock()
	if w.sess != nil {
		w.sess.Abandon()
	}
	w.mu.Unlock()
	w.shutdown()
}

func (w *Worker) catalog(ns string) *catalog.Service {
	w.mu.Lock()
	defer w.mu.Unlock()
	c := w.cats[ns]
	if c == nil {
		c = catalog.New(ns, w.cfg.Meta, w.cfg.Objects)
		w.cats[ns] = c
	}
	return c
}

func (w *Worker) handleFragment(rw http.ResponseWriter, r *http.Request) {
	var req FragmentRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stats := &exec.Stats{}
	threads := req.Threads
	if threads == 0 {
		threads = w.cfg.Threads
	}
	env := &exec.Env{
		Ctx: ctx, QueryID: req.Query, Worker: req.Worker, Workers: req.Workers,
		Catalog: w.catalog(req.NS), Objects: w.cfg.Objects,
		Transport: &TCPTransport{Self: req.Worker, Addrs: req.Addrs, Reg: w.reg, pool: &w.pool},
		Threads:   threads, MemBudget: req.MemBudget, SpillDir: w.cfg.SpillDir, Stats: stats,
	}
	if req.Codegen {
		env.Codegen = w.cfg.Codegen
	}
	err := exec.RunWorkerFragment(env, req.Fragment)
	resp := FragmentResponse{Stats: stats.Snapshot()}
	if err != nil {
		resp.Error = err.Error()
		resp.Canceled = errors.Is(err, exec.ErrQueryCanceled) || errors.Is(err, context.Canceled)
		var we *WorkerError
		if errors.As(err, &we) {
			resp.FailedPeer = we.Addr
		}
		w.reg.Cancel(req.Query, err)
	}
	rw.Header().Set("Content-Type", "application/json")
	json.NewEncoder(rw).Encode(resp)
}

type cancelRequest struct {
	Query string `json:"query"`
	Error string `json:"error,omitempty"`
}

func (w *Worker) handleCancel(rw http.ResponseWriter, r *http.Request) {
	var req cancelRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}
	var err error = exec.ErrQueryCanceled
	if req.Error != "" {
		err = errors.New(req.Error)
	}
	w.reg.Cancel(req.Query, err)
	rw.Write([]byte("ok"))
}
