package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/cluster"
	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
	"github.com/xiaobaowan1988/redshift-fake/internal/meta"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
)

// coordinatorBaseMemory is what the coordinator needs besides its scaling
// clusters: plans, result buffers, client connections.
const coordinatorBaseMemory = 512 << 20

func init() {
	commands["meta"] = cmdMeta
	commands["worker"] = cmdWorker
	commands["coordinator"] = cmdCoordinator
}

func waitSignal() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	<-ch
}

// rsf meta: the metadata service (an etcd stand-in).
func cmdMeta(args []string) error {
	fs := flag.NewFlagSet("meta", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:7000", "listen address")
	data := fs.String("data", "meta.json", "persistence file (empty = memory only)")
	fs.Parse(args)
	m, err := meta.NewMem(*data)
	if err != nil {
		return err
	}
	defer m.Close()
	srv, err := meta.Serve(m, *addr)
	if err != nil {
		return err
	}
	defer srv.Close()
	fmt.Printf("metastore listening on %s\n", srv.Addr())
	waitSignal()
	return nil
}

// objectStore opens the shared object store, optionally behind a local
// block cache (step 9: compute nodes cache hot data on local SSD).
func objectStore(dir, cacheDir string, cacheSize int64) (storage.ObjectStore, error) {
	remote, err := storage.NewLocalStore(dir)
	if err != nil {
		return nil, err
	}
	if cacheDir == "" {
		return remote, nil
	}
	return storage.NewCachedStore(remote, cacheDir, cacheSize)
}

// rsf worker: a compute node.
func cmdWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	metaAddr := fs.String("meta", "127.0.0.1:7000", "metastore address")
	objects := fs.String("objects", "objects", "shared object store directory")
	name := fs.String("cluster", "main", "cluster name")
	ctl := fs.String("addr", "127.0.0.1:0", "control (HTTP) listen address")
	data := fs.String("data", "127.0.0.1:0", "data (TCP) listen address")
	threads := fs.Int("threads", 0, "threads (0 = all CPUs)")
	cacheDir := fs.String("cache", "", "local block cache directory (empty = no cache)")
	cacheSize := fs.Int64("cache-size", 1<<30, "block cache capacity in bytes")
	spill := fs.String("spill", os.TempDir(), "spill directory")
	fs.Parse(args)
	objs, err := objectStore(*objects, *cacheDir, *cacheSize)
	if err != nil {
		return err
	}
	w, err := cluster.StartWorker(cluster.WorkerConfig{Cluster: *name, ControlAddr: *ctl, DataAddr: *data, Meta: meta.Dial(*metaAddr),
		Objects: objs, SpillDir: *spill, Threads: *threads, Codegen: newCodegen(*spill)})
	if err != nil {
		return err
	}
	r := w.Registration()
	fmt.Printf("worker %s: control %s, data %s\n", r.ID, r.Control, r.Data)
	waitSignal()
	w.Close()
	return nil
}

// rsf coordinator: parses, plans and coordinates queries on the cluster.
func cmdCoordinator(args []string) error {
	fs := flag.NewFlagSet("coordinator", flag.ExitOnError)
	metaAddr := fs.String("meta", "127.0.0.1:7000", "metastore address")
	objects := fs.String("objects", "objects", "shared object store directory")
	name := fs.String("cluster", "main", "cluster name")
	ns := fs.String("ns", "dev", "namespace (database)")
	script := fs.String("e", "", "SQL to execute (interactive if empty)")
	tmp := fs.String("tmp", os.TempDir(), "staging / spill directory")
	burst := fs.Int("scaling", 2, "max concurrency-scaling clusters (0 = off)")
	burstWorkers := fs.Int("scaling-workers", 2, "workers per concurrency-scaling cluster")
	burstMem := fs.Int64("scaling-mem", engine.DefaultScalingMemory, "memory (bytes) of all concurrency-scaling clusters together; they run inside this process")
	listen := fs.String("listen", "", "serve PostgreSQL protocol clients on this address instead of a console")
	sf := addServeFlags(fs)
	fs.Parse(args)
	objs, err := objectStore(*objects, "", 0)
	if err != nil {
		return err
	}
	mc := meta.Dial(*metaAddr)
	cat := catalog.New(*ns, mc, objs)
	runner, err := cluster.NewRemoteRunner(*name, mc, cat, objs, *tmp)
	if err != nil {
		return err
	}
	defer runner.Close()
	e := engine.New(cat, runner, engine.Config{TempDir: *tmp})
	e.Codegen = newCodegen(*tmp)
	defer e.Close()
	if *burst > 0 {
		// Transient clusters read the same shared storage, so they can
		// start instantly without moving data.
		e.WLM.EnableScaling(func(context.Context) (engine.Runner, func(), error) {
			return &engine.LocalRunner{N: *burstWorkers, Catalog: cat, Objects: objs, SpillDir: *tmp, Label: "scaling"}, func() {}, nil
		}, *burst, 30*time.Second)
		e.WLM.SetScalingMemory(*burstMem)
		// Scaling clusters run in this process, so their memory is ours.
		// Operator budgets count live data only; a soft heap limit makes
		// the garbage collector keep the rest near it too. GOMEMLIMIT, if
		// set, wins.
		if os.Getenv("GOMEMLIMIT") == "" {
			debug.SetMemoryLimit(*burstMem + coordinatorBaseMemory)
		}
	}
	n, err := runner.Workers(context.Background())
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "coordinator for namespace %s, cluster %s with %d workers\n", *ns, *name, n)
	if *listen != "" {
		return serveWire(e, *listen, sf)
	}
	return runSQL(e.NewSession(), *script, true)
}
