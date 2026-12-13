package codegen

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

func TestCodegenMatchesInterpreter(t *testing.T) {
	c := New(t.TempDir())
	if c == nil {
		t.Skip("no C compiler")
	}
	c.Wait = 30 * time.Second
	l, err := engine.NewLocal(engine.LocalOptions{Dir: t.TempDir(), Workers: 3, Threads: 2, Config: engine.Config{RowGroupSize: 3000}})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.Codegen = c
	ctx := context.Background()
	s := l.NewSession()
	s.Settings.ResultCache = false
	if _, err := s.Execute(ctx, `CREATE TABLE f (a BIGINT, b DOUBLE, c INT, d VARCHAR, e BOOLEAN) SORTKEY(c)`); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(3))
	var rows [][]types.Value
	for i := 0; i < 40000; i++ {
		b := types.FloatValue(rng.Float64()*1000 - 100)
		if i%17 == 0 {
			b = types.NullValue(types.Float64)
		}
		rows = append(rows, []types.Value{types.IntValue(int64(rng.Intn(1000) - 200)), b, types.IntValue(int64(i % 365)),
			types.StringValue(fmt.Sprint(i % 7)), types.BoolValue(i%3 == 0)})
	}
	if err := l.Load(ctx, "f", rows); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Execute(ctx, `DELETE FROM f WHERE a = 5`); err != nil {
		t.Fatal(err)
	}
	// Join build sides: a small dimension (broadcast) and one with string keys.
	if _, err := s.Execute(ctx, `CREATE TABLE dim (k INT, name VARCHAR, w DOUBLE)`); err != nil {
		t.Fatal(err)
	}
	var drows [][]types.Value
	for i := 0; i < 400; i++ {
		name := types.StringValue(fmt.Sprintf("n%d", i%37))
		if i%29 == 0 {
			name = types.NullValue(types.String)
		}
		k := types.IntValue(int64(i))
		if i%50 == 7 {
			k = types.NullValue(types.Int64)
		}
		drows = append(drows, []types.Value{k, name, types.FloatValue(float64(i) / 4)})
		if i%5 == 0 { // duplicate keys
			drows = append(drows, []types.Value{k, types.StringValue("dup"), types.FloatValue(1)})
		}
	}
	if err := l.Load(ctx, "dim", drows); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Execute(ctx, `CREATE TABLE sdim (d VARCHAR, label VARCHAR)`); err != nil {
		t.Fatal(err)
	}
	if err := l.Load(ctx, "sdim", [][]types.Value{
		{types.StringValue("1"), types.StringValue("one")}, {types.StringValue("3"), types.StringValue("three")},
		{types.StringValue("3"), types.StringValue("tres")}, {types.StringValue("6"), types.StringValue("six")},
		{types.NullValue(types.String), types.StringValue("none")},
	}); err != nil {
		t.Fatal(err)
	}
	queries := []string{
		`SELECT count(*), sum(a), sum(b), min(a), max(b), avg(a), avg(b), count(b) FROM f`,
		`SELECT sum(a * 2 + c), min(b / 3), max(a % 7) FROM f WHERE c BETWEEN 10 AND 200 AND b > 0`,
		`SELECT count(*), sum(b) FROM f WHERE (a > 100 OR b IS NULL) AND NOT (c = 4) AND e`,
		`SELECT sum(a), count(*) FROM f WHERE a IN (1, 2, 3, 100) OR a / 3 > 1000`,
		`SELECT max(a), min(b) FROM f WHERE c > 1000`,
		`SELECT sum(b * a), avg(c) FROM f WHERE b IS NOT NULL AND -a < 50`,
		// GROUP BY: hash table in the generated code
		`SELECT c, count(*), sum(a), avg(b), min(b), max(a) FROM f GROUP BY c ORDER BY c`,
		`SELECT a % 7, e, count(b), sum(b) FROM f WHERE c < 300 GROUP BY a % 7, e ORDER BY 1, 2`,
		`SELECT CASE WHEN b IS NULL THEN NULL ELSE c % 3 END k, count(*) FROM f GROUP BY 1 ORDER BY 1`,
		`SELECT a, count(*) FROM f WHERE b > 500 GROUP BY a HAVING count(*) > 20 ORDER BY a`,
		// strings: GROUP BY keys, filters, IN, count
		`SELECT d, count(*), sum(a), avg(b) FROM f GROUP BY d ORDER BY d`,
		`SELECT count(*), sum(b) FROM f WHERE d = '3' OR d > '5'`,
		`SELECT d, e, count(d) FROM f WHERE d IN ('1', '2', '4') AND d <> '2' GROUP BY d, e ORDER BY 1, 2`,
		`SELECT CAST(a AS DOUBLE) / 4 k, count(*) FROM f WHERE a < 0 GROUP BY 1 ORDER BY 1`,
		// DISTINCT aggregates
		`SELECT count(DISTINCT d), count(DISTINCT a), sum(DISTINCT c), avg(DISTINCT a), count(*) FROM f`,
		`SELECT c % 10, count(DISTINCT a), sum(DISTINCT b), count(*), max(a) FROM f WHERE b > 100 GROUP BY 1 ORDER BY 1`,
		`SELECT d, count(DISTINCT e), count(DISTINCT c % 13) FROM f GROUP BY d ORDER BY d`,
		// inner joins probed from the generated loop
		`SELECT count(*), sum(dim.w), sum(f.a) FROM f JOIN dim ON f.c = dim.k`,
		`SELECT dim.name, count(*), sum(f.b) FROM f JOIN dim ON f.c = dim.k WHERE f.a > 0 GROUP BY dim.name ORDER BY 1`,
		`SELECT sdim.label, count(*), min(f.a) FROM f JOIN sdim ON f.d = sdim.d GROUP BY sdim.label ORDER BY 1`,
		`SELECT count(*), sum(f.a) FROM f JOIN dim ON f.c = dim.k AND f.d <> dim.name WHERE dim.w > 10`,
		`SELECT sdim.label, dim.name, count(*) FROM f JOIN dim ON f.c = dim.k JOIN sdim ON f.d = sdim.d WHERE dim.k < 100 GROUP BY 1, 2 ORDER BY 1, 2`,
		`SELECT count(*) FROM f JOIN dim ON f.c = dim.k AND f.a = dim.k`,
	}
	for _, q := range queries {
		s.Settings.Codegen = false
		want, err := s.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if s.Last.Stats.CodegenUsed {
			t.Fatal("codegen used while disabled")
		}
		s.Settings.Codegen = true
		got, err := s.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		pruned := s.Last.Stats.ZoneMapPruned == s.Last.Stats.RowGroups
		if !s.Last.Codegen || (!s.Last.Stats.CodegenUsed && !pruned) {
			t.Fatalf("%s: codegen not used (planned=%v)", q, s.Last.Codegen)
		}
		if err := got.Equal(want, 1e-9); err != nil {
			t.Fatalf("%s: %v\ngot %s\nwant %s", q, err, got.Format(), want.Format())
		}
	}
	// GC stress: kernels hold pinned Go memory across the cgo call.
	s.Settings.Codegen = true
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				runtime.GC()
			}
		}
	}()
	for i := 0; i < 40; i++ {
		if _, err := s.Query(ctx, queries[i%len(queries)]); err != nil {
			t.Fatal(err)
		}
	}
	close(done)
	// Not eligible: min/max over strings, outer joins.
	s.Settings.Codegen = true
	if _, err := s.Query(ctx, `SELECT max(d) FROM f`); err != nil || s.Last.Codegen {
		t.Fatalf("max over strings must not use codegen: %v", err)
	}
	if _, err := s.Query(ctx, `SELECT count(dim.w) FROM f LEFT JOIN dim ON f.c = dim.k`); err != nil || s.Last.Codegen {
		t.Fatalf("outer join must not use codegen: %v", err)
	}
	// Compile cache: a second compiler on the same directory compiles nothing.
	c2 := New(c.Dir)
	c2.Wait = 30 * time.Second
	l.Codegen = c2
	if _, err := s.Query(ctx, queries[0]); err != nil {
		t.Fatal(err)
	}
	if c2.Compiles != 0 || !s.Last.Stats.CodegenUsed {
		t.Fatalf("expected a compile-cache hit, compiles=%d", c2.Compiles)
	}
}

// A process that runs one query and exits (rsf sql -e) must still leave
// the kernel it started compiling in the on-disk cache, and partial
// libraries left by crashed processes are cleaned up.
func TestCompileCacheSurvivesShortProcesses(t *testing.T) {
	dir := t.TempDir()
	stale := filepath.Join(dir, "kdeadbeef.so.12345.tmp")
	fresh := filepath.Join(dir, "kcafe.so.12346.tmp")
	for _, f := range []string{stale, fresh} {
		if err := os.WriteFile(f, []byte("partial"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatal(err)
	}
	c := New(dir)
	if c == nil {
		t.Skip("no C compiler")
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("stale partial library not removed: %v", err)
	}
	if _, err := os.Stat(fresh); err != nil {
		t.Fatalf("recent partial library (another process compiling?) removed: %v", err)
	}
	run := func(c *Compiler) bool {
		l, err := engine.NewLocal(engine.LocalOptions{Dir: filepath.Join(dir, "eng"), Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		l.Codegen = c
		ctx := context.Background()
		s := l.NewSession()
		s.Settings.ResultCache = false
		if _, err := s.Execute(ctx, `CREATE TABLE IF NOT EXISTS g (a BIGINT, b DOUBLE)`); err != nil {
			t.Fatal(err)
		}
		if err := l.Load(ctx, "g", [][]types.Value{{types.IntValue(1), types.FloatValue(2)}}); err != nil {
			t.Fatal(err)
		}
		r, err := s.Query(ctx, `EXPLAIN ANALYZE SELECT a, sum(b * 3) FROM g WHERE b > 0 GROUP BY a`)
		if err != nil {
			t.Fatal(err)
		}
		used := strings.Contains(fmt.Sprint(r.Rows), "codegen_used=true")
		l.Close() // the process would exit here
		return used
	}
	if run(c) {
		t.Fatal("first run should interpret while compiling in the background")
	}
	if libs, _ := filepath.Glob(filepath.Join(dir, "k*.so")); len(libs) == 0 {
		t.Fatal("closing the engine did not wait for the compilation in progress")
	}
	// A new process (new compiler) finds the cached library.
	c2 := New(dir) // Wait = 0: nothing to wait for, the library is on disk
	if !run(c2) {
		t.Fatal("second process did not use the cached kernel")
	}
	if c2.Compiles != 0 {
		t.Fatalf("second process recompiled (%d compiles)", c2.Compiles)
	}
}
