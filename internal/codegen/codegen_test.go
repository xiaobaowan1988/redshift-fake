package codegen

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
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
	queries := []string{
		`SELECT count(*), sum(a), sum(b), min(a), max(b), avg(a), avg(b), count(b) FROM f`,
		`SELECT sum(a * 2 + c), min(b / 3), max(a % 7) FROM f WHERE c BETWEEN 10 AND 200 AND b > 0`,
		`SELECT count(*), sum(b) FROM f WHERE (a > 100 OR b IS NULL) AND NOT (c = 4) AND e`,
		`SELECT sum(a), count(*) FROM f WHERE a IN (1, 2, 3, 100) OR a / 0 > 1`,
		`SELECT max(a), min(b) FROM f WHERE c > 1000`,
		`SELECT sum(b * a), avg(c) FROM f WHERE b IS NOT NULL AND -a < 50`,
		// GROUP BY: hash table in the generated code
		`SELECT c, count(*), sum(a), avg(b), min(b), max(a) FROM f GROUP BY c ORDER BY c`,
		`SELECT a % 7, e, count(b), sum(b) FROM f WHERE c < 300 GROUP BY a % 7, e ORDER BY 1, 2`,
		`SELECT CASE WHEN b IS NULL THEN NULL ELSE c % 3 END k, count(*) FROM f GROUP BY 1 ORDER BY 1`,
		`SELECT a, count(*) FROM f WHERE b > 500 GROUP BY a HAVING count(*) > 20 ORDER BY a`,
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
	// Not eligible: GROUP BY and strings.
	s.Settings.Codegen = true
	if _, err := s.Query(ctx, `SELECT d, sum(a) FROM f GROUP BY d`); err != nil || s.Last.Codegen {
		t.Fatalf("GROUP BY must not use codegen: %v", err)
	}
	if _, err := s.Query(ctx, `SELECT count(*) FROM f WHERE d = '3'`); err != nil || s.Last.Codegen {
		t.Fatalf("string filter must not use codegen: %v", err)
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
