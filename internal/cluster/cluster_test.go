package cluster

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
	"github.com/xiaobaowan1988/redshift-fake/internal/meta"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

type testCluster struct {
	t       *testing.T
	metaSrv *meta.Server
	objs    *storage.LocalStore
	workers []*Worker
	coord   *engine.Engine
	runner  *RemoteRunner
	local   *engine.Engine // same catalog, in-process runner (reference)
}

func startCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	mem, err := meta.NewMem("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mem.Close)
	srv, err := meta.Serve(mem, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	objs, err := storage.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tc := &testCluster{t: t, metaSrv: srv, objs: objs}
	for i := 0; i < n; i++ {
		tc.addWorker()
	}
	client := meta.Dial(srv.Addr())
	cat := catalog.New("dev", client, objs)
	tc.runner, err = NewRemoteRunner("main", client, cat, objs, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tc.runner.Close)
	tc.coord = engine.New(cat, tc.runner, engine.Config{TempDir: t.TempDir(), RowGroupSize: 2000})
	t.Cleanup(tc.coord.Close)
	tc.local = engine.New(cat, &engine.LocalRunner{N: 2, Catalog: cat, Objects: objs, SpillDir: t.TempDir()}, engine.Config{TempDir: t.TempDir()})
	t.Cleanup(tc.local.Close)
	return tc
}

func (tc *testCluster) addWorker() *Worker {
	w, err := StartWorker(WorkerConfig{Meta: meta.Dial(tc.metaSrv.Addr()), Objects: tc.objs, SpillDir: tc.t.TempDir(), Threads: 2, LeaseTTL: 600 * time.Millisecond})
	if err != nil {
		tc.t.Fatal(err)
	}
	tc.workers = append(tc.workers, w)
	tc.t.Cleanup(func() {
		defer func() { recover() }() // already stopped
		w.Close()
	})
	return w
}

func (tc *testCluster) load() {
	ctx := context.Background()
	s := tc.coord.NewSession()
	for _, d := range []string{
		`CREATE TABLE customers (c_id BIGINT, c_region VARCHAR, c_tier INT) DISTKEY(c_id)`,
		`CREATE TABLE orders (o_id BIGINT, o_cust BIGINT, o_amount FLOAT, o_day INT) DISTKEY(o_cust) SORTKEY(o_day)`,
		`CREATE TABLE lines (l_order BIGINT, l_sku INT, l_qty INT) DISTSTYLE EVEN`,
		`CREATE TABLE tiers (t_tier INT, t_name VARCHAR) DISTSTYLE ALL`,
	} {
		if _, err := s.Query(ctx, d); err != nil {
			tc.t.Fatal(err)
		}
	}
	rng := rand.New(rand.NewSource(1))
	var cust, ord, lines, tiers [][]types.Value
	for i := 0; i < 2000; i++ {
		cust = append(cust, []types.Value{types.IntValue(int64(i)), types.StringValue([]string{"n", "s", "e", "w"}[rng.Intn(4)]), types.IntValue(int64(rng.Intn(4)))})
	}
	for i := 0; i < 30000; i++ {
		ord = append(ord, []types.Value{types.IntValue(int64(i)), types.IntValue(int64(rng.Intn(2100))), types.FloatValue(float64(rng.Intn(10000)) / 10), types.IntValue(int64(rng.Intn(365)))})
	}
	for i := 0; i < 60000; i++ {
		lines = append(lines, []types.Value{types.IntValue(int64(rng.Intn(30000))), types.IntValue(int64(rng.Intn(100))), types.IntValue(int64(1 + rng.Intn(5)))})
	}
	for i := 0; i < 4; i++ {
		tiers = append(tiers, []types.Value{types.IntValue(int64(i)), types.StringValue(fmt.Sprintf("tier%d", i))})
	}
	for name, rows := range map[string][][]types.Value{"customers": cust, "orders": ord, "lines": lines, "tiers": tiers} {
		if err := tc.coord.Load(ctx, name, rows); err != nil {
			tc.t.Fatal(err)
		}
	}
}

var clusterQueries = []string{
	`SELECT count(*), sum(o_amount) FROM orders`,
	`SELECT c_region, count(*), sum(o_amount) FROM orders JOIN customers ON o_cust = c_id GROUP BY c_region`,
	`SELECT l_sku, sum(l_qty) FROM lines JOIN orders ON l_order = o_id WHERE o_day < 100 GROUP BY l_sku`,
	`SELECT t_name, count(*) FROM customers JOIN tiers ON c_tier = t_tier GROUP BY t_name`,
	`SELECT c_tier, sum(l_qty) FROM lines, orders, customers WHERE l_order = o_id AND o_cust = c_id GROUP BY c_tier`,
	`SELECT o_day, count(*) FROM orders GROUP BY o_day ORDER BY 2 DESC, 1 LIMIT 5`,
	`SELECT o_id, o_amount FROM orders WHERE o_day = 7 ORDER BY o_amount DESC, o_id`,
	`SELECT l_order FROM lines LIMIT 3`,
	`SELECT c_region, count(o_id) FROM customers LEFT JOIN orders ON o_cust = c_id AND o_day < 50 GROUP BY c_region`,
	`SELECT count(*), count(c_id), count(o_id) FROM customers FULL JOIN orders ON o_cust = c_id`,
	`SELECT count(*) FROM orders WHERE o_cust NOT IN (SELECT c_id FROM customers WHERE c_tier = 1)`,
	`SELECT count(*) FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.o_cust = c.c_id AND o.o_day = 3)`,
	`SELECT c_id, (SELECT o_id FROM orders WHERE o_cust = c_id ORDER BY o_amount DESC, o_id LIMIT 1) FROM customers ORDER BY 1`,
	`SELECT c_id FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.o_cust = c.c_id AND EXISTS (SELECT 1 FROM orders o2 WHERE o2.o_cust = c.c_id AND o2.o_day < o.o_day)) ORDER BY 1`,
	`SELECT o_day % 7, (SELECT count(*) FROM orders o2 WHERE o2.o_day % 7 = o.o_day % 7 AND o2.o_amount > 900) FROM orders o GROUP BY o_day % 7 ORDER BY 1`,
	`SELECT count(*) FROM orders WHERE o_amount > (SELECT avg(o_amount) FROM orders)`,
	`SELECT count(*) FROM orders o JOIN (SELECT max(c_id) m FROM customers) x ON o.o_cust < x.m`,
	`SELECT c_id, (SELECT count(*) FROM orders WHERE o_cust = c_id) n FROM customers ORDER BY n DESC, c_id LIMIT 5`,
	`SELECT o_cust, o_id, row_number() OVER (PARTITION BY o_cust ORDER BY o_amount DESC, o_id) FROM orders WHERE o_cust < 30 ORDER BY 1, 3`,
	`SELECT c_region, count(DISTINCT c_tier), count(DISTINCT c_id) FROM customers GROUP BY c_region`,
	`WITH t AS (SELECT o_cust, sum(o_amount) s FROM orders GROUP BY o_cust) SELECT c_tier, max(s) FROM t JOIN customers ON c_id = o_cust GROUP BY c_tier`,
}

func (tc *testCluster) compare(q string) *engine.QueryInfo {
	tc.t.Helper()
	ctx := context.Background()
	rs := tc.coord.NewSession()
	rs.Settings.ResultCache = false
	got, err := rs.Query(ctx, q)
	if err != nil {
		tc.t.Fatalf("%s: %v", q, err)
	}
	ls := tc.local.NewSession()
	ls.Settings.ResultCache = false
	want, err := ls.Query(ctx, q)
	if err != nil {
		tc.t.Fatal(err)
	}
	if len(got.Rows) != len(want.Rows) {
		tc.t.Fatalf("%s: %d rows vs %d", q, len(got.Rows), len(want.Rows))
	}
	if !containsLimitOnly(q) {
		types.SortRows(got.Rows)
		types.SortRows(want.Rows)
		if err := got.Equal(want, 1e-9); err != nil {
			tc.t.Fatalf("%s: %v", q, err)
		}
	}
	return rs.Last
}

func containsLimitOnly(q string) bool { return q == `SELECT l_order FROM lines LIMIT 3` }

func TestClusterQueries(t *testing.T) {
	tc := startCluster(t, 3)
	tc.load()
	for _, q := range clusterQueries {
		qi := tc.compare(q)
		if qi.Workers != 3 || qi.Cluster != "cluster:main" {
			t.Fatalf("ran on %s with %d workers", qi.Cluster, qi.Workers)
		}
	}
	// a coordinator-computed build side is broadcast to the workers
	if qi := tc.compare(`SELECT count(*) FROM orders o JOIN (SELECT max(c_id) m FROM customers) x ON o.o_cust < x.m`); !strings.Contains(qi.PlanText, "broadcast build from coordinator") {
		t.Fatalf("plan:\n%s", qi.PlanText)
	}
	qi := tc.compare(clusterQueries[2])
	if qi.Stats.ExchangeBytes == 0 || qi.Stats.RowsScanned == 0 {
		t.Fatalf("stats not collected: %+v", qi.Stats)
	}
	// Concurrent queries share the data connections.
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tc.compare(clusterQueries[1+i%4])
		}(i)
	}
	wg.Wait()
}

func TestWorkerFailureRetry(t *testing.T) {
	tc := startCluster(t, 3)
	tc.load()
	tc.compare(clusterQueries[1])
	// Crash a worker: its lease is still valid, so the next query is
	// planned for 3 workers, fails to reach it, and is re-run on 2.
	tc.workers[1].Kill()
	qi := tc.compare(clusterQueries[2])
	if qi.Workers != 2 || qi.Retries == 0 {
		t.Fatalf("expected retry on 2 workers, got workers=%d retries=%d", qi.Workers, qi.Retries)
	}
	// A new worker joins and is used.
	tc.addWorker()
	time.Sleep(50 * time.Millisecond)
	qi = tc.compare(clusterQueries[4])
	if qi.Workers != 3 {
		t.Fatalf("new worker not used: %d", qi.Workers)
	}
	// Graceful leave deregisters immediately.
	tc.workers[0].Close()
	qi = tc.compare(clusterQueries[1])
	if qi.Workers != 2 || qi.Retries != 0 {
		t.Fatalf("after graceful leave: workers=%d retries=%d", qi.Workers, qi.Retries)
	}
}

func TestWorkerCrashMidQuery(t *testing.T) {
	tc := startCluster(t, 4)
	tc.load()
	done := make(chan struct{})
	var once sync.Once
	go func() {
		time.Sleep(15 * time.Millisecond)
		once.Do(func() { tc.workers[2].Kill() })
		close(done)
	}()
	for i := 0; i < 5; i++ {
		tc.compare(clusterQueries[4])
	}
	<-done
	qi := tc.compare(clusterQueries[4])
	if qi.Workers != 3 {
		t.Fatalf("workers=%d", qi.Workers)
	}
}
