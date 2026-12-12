package engine

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/format"
	"github.com/xiaobaowan1988/redshift-fake/internal/rowstore"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

var eventsSchema = types.Schema{Cols: []types.Column{
	{Name: "ev_id", Type: types.Int64}, {Name: "ev_cust", Type: types.Int64},
	{Name: "ev_kind", Type: types.String}, {Name: "ev_value", Type: types.Float64}, {Name: "ev_day", Type: types.Int64},
}}

func eventRows(rng *rand.Rand, start, n, day0 int) [][]types.Value {
	kinds := []string{"click", "view", "buy"}
	var rows [][]types.Value
	for i := 0; i < n; i++ {
		v := types.FloatValue(float64(rng.Intn(10000)) / 100)
		if i%29 == 0 {
			v = types.NullValue(types.Float64)
		}
		rows = append(rows, []types.Value{types.IntValue(int64(start + i)), types.IntValue(int64(rng.Intn(400))),
			types.StringValue(kinds[rng.Intn(3)]), v, types.IntValue(int64(day0 + i*30/n))})
	}
	return rows
}

func csvBytes(rows [][]types.Value, header bool) []byte {
	var b bytes.Buffer
	if header {
		var names []string
		for _, c := range eventsSchema.Cols {
			names = append(names, c.Name)
		}
		b.WriteString(strings.Join(names, ",") + "\n")
	}
	for _, r := range rows {
		for i, v := range r {
			if i > 0 {
				b.WriteByte(',')
			}
			if v.Null {
				b.WriteString(`\N`)
			} else {
				b.WriteString(v.String())
			}
		}
		b.WriteByte('\n')
	}
	return b.Bytes()
}

func TestExternalTables(t *testing.T) {
	f := newFixture(t, 3)
	rng := rand.New(rand.NewSource(9))
	var all [][]types.Value
	// Parquet: one file per month, several row groups each (sorted by day,
	// so row-group statistics prune).
	for m := 0; m < 4; m++ {
		rows := eventRows(rng, m*5000, 5000, m*30)
		all = append(all, rows...)
		var buf bytes.Buffer
		if err := format.WriteParquet(&buf, &eventsSchema, rows, 1000); err != nil {
			t.Fatal(err)
		}
		if err := storage.PutBytes(f.l.Objects, fmt.Sprintf("lake/events/month=%d/part-0.parquet", m), buf.Bytes()); err != nil {
			t.Fatal(err)
		}
	}
	// CSV copy of the same data, with headers.
	for m := 0; m < 2; m++ {
		half := all[m*len(all)/2 : (m+1)*len(all)/2]
		if err := storage.PutBytes(f.l.Objects, fmt.Sprintf("lake/events_csv/p%d.csv", m), csvBytes(half, true)); err != nil {
			t.Fatal(err)
		}
	}
	cols := `(ev_id BIGINT, ev_cust BIGINT, ev_kind VARCHAR, ev_value DOUBLE, ev_day INT)`
	f.exec(`CREATE EXTERNAL TABLE events ` + cols + ` STORED AS PARQUET LOCATION 'lake/events/'`)
	f.exec(`CREATE EXTERNAL TABLE events_csv ` + cols + ` STORED AS CSV LOCATION 'lake/events_csv/' WITH HEADER`)
	f.tables["events"] = &rowstore.Table{Schema: eventsSchema, Rows: all}
	f.tables["events_csv"] = &rowstore.Table{Schema: eventsSchema, Rows: all}
	for _, tb := range []string{"events", "events_csv"} {
		for _, q := range []string{
			`SELECT count(*), count(ev_value), sum(ev_value), min(ev_day), max(ev_id) FROM %s`,
			`SELECT ev_kind, count(*), avg(ev_value) FROM %s WHERE ev_day BETWEEN 40 AND 50 GROUP BY ev_kind`,
			`SELECT c_region, ev_kind, sum(ev_value) FROM %s JOIN customers ON ev_cust = c_id GROUP BY c_region, ev_kind`,
			`SELECT ev_id, ev_value FROM %s WHERE ev_day = 77 ORDER BY ev_value DESC, ev_id LIMIT 10`,
		} {
			f.check(fmt.Sprintf(q, tb))
		}
	}
	// Row-group statistics prune Parquet data.
	f.check(`SELECT count(*) FROM events WHERE ev_day >= 100`)
	st := f.s.Last.Stats
	if st.ZoneMapPruned == 0 || st.ZoneMapPruned >= st.RowGroups {
		t.Fatalf("expected partial pruning: %+v", st)
	}
	// External tables are read-only.
	if _, err := f.s.Query(context.Background(), `DELETE FROM events`); err == nil {
		t.Fatal("DELETE on external table must fail")
	}
	// ANALYZE works on external tables.
	f.exec(`ANALYZE events`)
	// Ingest from the lake: CTAS and COPY (parquet from the object store,
	// CSV from a local file).
	f.exec(`CREATE TABLE ev_local DISTKEY(ev_cust) SORTKEY(ev_day) AS SELECT * FROM events WHERE ev_kind = 'buy'`)
	sel := `SELECT ev_cust, count(*), sum(ev_value) FROM ev_local GROUP BY ev_cust`
	r := f.exec(sel)
	f.exec(`CREATE TABLE ev_copy (ev_id BIGINT, ev_cust BIGINT, ev_kind VARCHAR, ev_value DOUBLE, ev_day INT)`)
	f.exec(`COPY ev_copy FROM 'lake/events/' FORMAT PARQUET`)
	local := filepath.Join(t.TempDir(), "extra.csv")
	extra := eventRows(rng, 100000, 300, 0)
	if err := os.WriteFile(local, csvBytes(extra, false), 0o644); err != nil {
		t.Fatal(err)
	}
	f.exec(`COPY ev_copy FROM '` + local + `' CSV`)
	f.tables["ev_copy"] = &rowstore.Table{Schema: eventsSchema, Rows: append(append([][]types.Value(nil), all...), extra...)}
	f.check(`SELECT ev_kind, count(*), sum(ev_value), max(ev_day) FROM ev_copy GROUP BY ev_kind`)
	f.tables["ev_local"] = &rowstore.Table{Schema: eventsSchema}
	for _, row := range all {
		if row[2].S == "buy" {
			f.tables["ev_local"].Rows = append(f.tables["ev_local"].Rows, row)
		}
	}
	f.check(sel)
	_ = r
}

func TestCachedStore(t *testing.T) {
	dir := t.TempDir()
	remote, err := storage.NewLocalStore(filepath.Join(dir, "remote"))
	if err != nil {
		t.Fatal(err)
	}
	cache, err := storage.NewCachedStore(remote, filepath.Join(dir, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	l, err := NewLocal(LocalOptions{Dir: filepath.Join(dir, "eng"), Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	// Re-point the engine (catalog + runner) at the cached store.
	cat := catalog.New("dev", l.Meta, cache)
	e := New(cat, &LocalRunner{N: 2, Catalog: cat, Objects: cache, SpillDir: dir}, Config{TempDir: dir})
	defer e.Close()
	s := e.NewSession()
	s.Settings.ResultCache = false
	ctx := context.Background()
	if _, err := s.Execute(ctx, `CREATE TABLE t (a BIGINT, b DOUBLE) DISTKEY(a)`); err != nil {
		t.Fatal(err)
	}
	var rows [][]types.Value
	for i := 0; i < 50000; i++ {
		rows = append(rows, []types.Value{types.IntValue(int64(i)), types.FloatValue(float64(i) / 3)})
	}
	if err := e.Load(ctx, "t", rows); err != nil {
		t.Fatal(err)
	}
	q := `SELECT count(*), sum(b) FROM t WHERE a % 3 = 0`
	r1, err := s.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	before := remote.Stats.BytesRead.Load()
	misses := cache.Stats.Misses.Load()
	r2, err := s.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if err := r1.Equal(r2, 0); err != nil {
		t.Fatal(err)
	}
	if remote.Stats.BytesRead.Load() != before || cache.Stats.Misses.Load() != misses || cache.Stats.Hits.Load() == 0 {
		t.Fatalf("second scan should be served from the cache: remote bytes %d -> %d, misses %d -> %d",
			before, remote.Stats.BytesRead.Load(), misses, cache.Stats.Misses.Load())
	}
}
