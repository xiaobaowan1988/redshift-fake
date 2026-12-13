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
	f.exec(`CREATE EXTERNAL TABLE events ` + cols + ` STORED AS PARQUET LOCATION 's3://lake/events/'`)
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

func TestIcebergTables(t *testing.T) {
	f := newFixture(t, 3)
	rng := rand.New(rand.NewSource(11))
	const loc = "s3://warehouse/db/ice"
	var files []format.IcebergDataFile
	var rows [][][]types.Value
	for i := 0; i < 5; i++ {
		r := eventRows(rng, i*3000, 3000, i*20)
		rows = append(rows, r)
		var buf bytes.Buffer
		if err := format.WriteParquet(&buf, &eventsSchema, r, 1000); err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("data/part-%d.parquet", i)
		if err := storage.PutBytes(f.l.Objects, "lake/ice/"+name, buf.Bytes()); err != nil {
			t.Fatal(err)
		}
		files = append(files, format.IcebergDataFile{Path: loc + "/" + name, Rows: int64(len(r)), Bytes: int64(buf.Len())})
	}
	// Snapshot 1 holds files 0-2; snapshot 2 (current) removes file 0 and
	// adds file 3. File 4 is an orphan no snapshot references.
	snaps := []format.IcebergSnapshot{
		{Files: files[0:3]},
		{Files: files[1:4], Deleted: files[0:1]},
	}
	for _, deflate := range []bool{false, true} {
		name := "ice"
		root := "lake/ice"
		if deflate {
			// Same data files, metadata in a second location (deflate Avro).
			name, root = "ice_z", "lake/ice_z"
		}
		if err := format.WriteIcebergTable(f.l.Objects, root, loc, format.IcebergFields(&eventsSchema), snaps, deflate); err != nil {
			t.Fatal(err)
		}
		if deflate {
			// Data paths still point at lake/ice: copy them under ice_z.
			for i := 1; i < 4; i++ {
				b, err := storage.Get(f.l.Objects, fmt.Sprintf("lake/ice/data/part-%d.parquet", i))
				if err != nil {
					t.Fatal(err)
				}
				storage.PutBytes(f.l.Objects, fmt.Sprintf("lake/ice_z/data/part-%d.parquet", i), b)
			}
		}
		f.exec(`CREATE EXTERNAL TABLE ` + name + ` (ev_id BIGINT, ev_cust BIGINT, ev_kind VARCHAR, ev_value DOUBLE, ev_day INT) STORED AS ICEBERG LOCATION '` + root + `/'`)
		var live [][]types.Value
		for i := 1; i < 4; i++ {
			live = append(live, rows[i]...)
		}
		f.tables[name] = &rowstore.Table{Schema: eventsSchema, Rows: live}
		for _, q := range []string{
			`SELECT count(*), sum(ev_value), min(ev_day), max(ev_id) FROM %s`,
			`SELECT ev_kind, count(*), avg(ev_value) FROM %s WHERE ev_day BETWEEN 30 AND 45 GROUP BY ev_kind`,
			`SELECT c_region, count(*) FROM %s JOIN customers ON ev_cust = c_id GROUP BY c_region`,
		} {
			f.check(fmt.Sprintf(q, name))
		}
	}
	f.exec(`ANALYZE ice`)
	f.exec(`CREATE TABLE ice_local AS SELECT * FROM ice WHERE ev_kind = 'view'`)
	loc2 := &rowstore.Table{Schema: eventsSchema}
	for _, r := range f.tables["ice"].Rows {
		if r[2].S == "view" {
			loc2.Rows = append(loc2.Rows, r)
		}
	}
	f.tables["ice_local"] = loc2
	f.check(`SELECT count(*), sum(ev_value) FROM ice_local`)
	if _, err := f.s.Query(context.Background(), `DELETE FROM ice`); err == nil {
		t.Fatal("DELETE on an Iceberg table must fail")
	}
	// A location without metadata is an error.
	if _, err := f.s.Query(context.Background(), `CREATE EXTERNAL TABLE bad (a BIGINT) STORED AS ICEBERG LOCATION 'lake/nothing/'`); err == nil || !strings.Contains(err.Error(), "iceberg") {
		t.Fatalf("expected iceberg metadata error, got %v", err)
	}
}

// TestIcebergDeletesAndEvolution covers Avro data files, position and
// equality delete files (with sequence-number scoping) and a column rename
// resolved through field ids.
func TestIcebergDeletesAndEvolution(t *testing.T) {
	f := newFixture(t, 3)
	rng := rand.New(rand.NewSource(12))
	const loc = "s3://wh/db/evo"
	put := func(name string, b []byte) format.IcebergDataFile {
		if err := storage.PutBytes(f.l.Objects, "lake/evo/"+name, b); err != nil {
			t.Fatal(err)
		}
		return format.IcebergDataFile{Path: loc + "/" + name, Bytes: int64(len(b))}
	}
	ids := []int{1, 2, 3, 4, 5}
	parquetFile := func(name string, schema *types.Schema, fieldIDs []int, rows [][]types.Value) format.IcebergDataFile {
		var buf bytes.Buffer
		if err := format.WriteParquetIDs(&buf, schema, fieldIDs, rows, 700); err != nil {
			t.Fatal(err)
		}
		df := put(name, buf.Bytes())
		df.Rows = int64(len(rows))
		return df
	}
	avroFields := func(s *types.Schema, fieldIDs []int) []format.AvroField {
		var out []format.AvroField
		for i, c := range s.Cols {
			id := 0
			if fieldIDs != nil {
				id = fieldIDs[i]
			}
			out = append(out, format.AvroField{ID: id, Name: c.Name, Type: c.Type})
		}
		return out
	}
	rowsA := eventRows(rng, 0, 3000, 0)
	rowsB := eventRows(rng, 3000, 3000, 30)
	rowsC := eventRows(rng, 6000, 500, 60)
	for _, r := range rowsC[:50] {
		r[1] = types.IntValue(2) // same sequence number as the equality delete: kept
	}
	a := parquetFile("data/a.parquet", &eventsSchema, ids, rowsA)
	bb, err := format.WriteAvroData(avroFields(&eventsSchema, ids), rowsB, true)
	if err != nil {
		t.Fatal(err)
	}
	b := put("data/b.avro", bb)
	b.Format, b.Rows = "AVRO", int64(len(rowsB))
	c := parquetFile("data/c.parquet", &eventsSchema, ids, rowsC)

	// position deletes (Avro): every 7th row of a, every 11th of b
	posSchema := &types.Schema{Cols: []types.Column{{Name: "file_path", Type: types.String}, {Name: "pos", Type: types.Int64}}}
	var posRows [][]types.Value
	gone := map[int64]bool{} // ev_id
	for i := 0; i < len(rowsA); i += 7 {
		posRows = append(posRows, []types.Value{types.StringValue(a.Path), types.IntValue(int64(i))})
		gone[rowsA[i][0].I] = true
	}
	for i := 3; i < len(rowsB); i += 11 {
		posRows = append(posRows, []types.Value{types.StringValue(b.Path), types.IntValue(int64(i))})
		gone[rowsB[i][0].I] = true
	}
	pb, err := format.WriteAvroData(avroFields(posSchema, nil), posRows, false)
	if err != nil {
		t.Fatal(err)
	}
	pos := put("deletes/pos.avro", pb)
	pos.Content, pos.Format, pos.Rows = 1, "AVRO", int64(len(posRows))
	// equality deletes (Parquet) on ev_cust (field 2)
	eqSchema := &types.Schema{Cols: []types.Column{{Name: "ev_cust", Type: types.Int64}}}
	eq := parquetFile("deletes/eq.parquet", eqSchema, []int{2}, [][]types.Value{{types.IntValue(1)}, {types.IntValue(2)}, {types.IntValue(3)}})
	eq.Content, eq.EqualityIDs = 2, []int{2}

	// snapshot 3 renames ev_kind -> kind and ev_value -> amount; file d
	// uses the new names
	renamed := types.Schema{Cols: append([]types.Column(nil), eventsSchema.Cols...)}
	renamed.Cols[2].Name, renamed.Cols[3].Name = "kind", "amount"
	rowsD := eventRows(rng, 7000, 400, 70)
	d := parquetFile("data/d.parquet", &renamed, ids, rowsD)

	a.Seq, b.Seq = 1, 1
	pos.Seq, eq.Seq, c.Seq = 2, 2, 2
	snaps := []format.IcebergSnapshot{
		{Files: []format.IcebergDataFile{a, b}},
		{Files: []format.IcebergDataFile{a, b, c, pos, eq}},
		{Files: []format.IcebergDataFile{a, b, c, pos, eq, d}, Schema: format.IcebergFields(&renamed)},
	}
	if err := format.WriteIcebergTable(f.l.Objects, "lake/evo", loc, format.IcebergFields(&eventsSchema), snaps, true); err != nil {
		t.Fatal(err)
	}
	f.exec(`CREATE EXTERNAL TABLE evo (ev_id BIGINT, ev_cust BIGINT, kind VARCHAR, amount DOUBLE, ev_day INT) STORED AS ICEBERG LOCATION 's3://lake/evo/'`)
	var live [][]types.Value
	for _, r := range append(append([][]types.Value(nil), rowsA...), rowsB...) {
		if !gone[r[0].I] && (r[1].Null || r[1].I < 1 || r[1].I > 3) {
			live = append(live, r)
		}
	}
	live = append(append(live, rowsC...), rowsD...)
	f.tables["evo"] = &rowstore.Table{Schema: renamed, Rows: live}
	for _, q := range []string{
		`SELECT count(*), count(amount), sum(amount), count(DISTINCT kind), max(ev_id) FROM evo`,
		`SELECT ev_cust, count(*), sum(amount) FROM evo WHERE ev_cust < 6 GROUP BY ev_cust`,
		`SELECT kind, min(ev_day), max(ev_day) FROM evo WHERE ev_day >= 40 GROUP BY kind`,
		`SELECT ev_id, amount FROM evo WHERE ev_id % 997 = 3 ORDER BY ev_id`,
	} {
		f.check(q)
	}
	f.exec(`ANALYZE evo`)
	f.check(`SELECT count(*) FROM evo e JOIN customers ON e.ev_cust = c_id`)
}

// TestNestedExternalColumns reads struct fields of Parquet and Avro files
// as flattened dotted columns.
func TestNestedExternalColumns(t *testing.T) {
	f := newFixture(t, 2)
	rng := rand.New(rand.NewSource(5))
	schema := types.Schema{Cols: []types.Column{
		{Name: "id", Type: types.Int64},
		{Name: "addr.city", Type: types.String},
		{Name: "addr.geo.lat", Type: types.Float64},
		{Name: "addr.geo.lon", Type: types.Float64},
		{Name: "cust", Type: types.Int64},
	}}
	cities := []string{"oslo", "lima", "pune", "kyiv"}
	var all [][]types.Value
	for part := 0; part < 3; part++ {
		var rows [][]types.Value
		for i := 0; i < 2000; i++ {
			city := types.StringValue(cities[rng.Intn(len(cities))])
			if i%13 == 0 {
				city = types.NullValue(types.String)
			}
			rows = append(rows, []types.Value{types.IntValue(int64(part*2000 + i)), city,
				types.FloatValue(float64(rng.Intn(18000))/100 - 90), types.FloatValue(float64(rng.Intn(36000))/100 - 180),
				types.IntValue(int64(rng.Intn(500)))})
		}
		all = append(all, rows...)
		key := fmt.Sprintf("lake/nested/p%d.parquet", part)
		var buf bytes.Buffer
		if err := format.WriteParquet(&buf, &schema, rows, 500); err != nil {
			t.Fatal(err)
		}
		if err := storage.PutBytes(f.l.Objects, key, buf.Bytes()); err != nil {
			t.Fatal(err)
		}
	}
	f.exec(`CREATE EXTERNAL TABLE places (id BIGINT, addr STRUCT<city: VARCHAR, geo: STRUCT<lat: DOUBLE, lon DOUBLE>>, cust BIGINT) STORED AS PARQUET LOCATION 'lake/nested/'`)
	f.tables["places"] = &rowstore.Table{Schema: schema, Rows: all}
	for _, q := range []string{
		`SELECT addr.city, count(*), avg(addr.geo.lat) FROM places GROUP BY addr.city`,
		`SELECT p.id, p.addr.city, p.addr.geo.lon FROM places p WHERE p.addr.geo.lat > 85 ORDER BY p.id`,
		`SELECT count(*) FROM places WHERE addr.city IS NULL`,
		`SELECT c_region, count(*) FROM places JOIN customers ON cust = c_id WHERE addr.city = 'lima' GROUP BY c_region`,
		`SELECT * FROM places WHERE id % 500 = 7 ORDER BY id`,
	} {
		f.check(q)
	}
	// Avro data files with nested records (Iceberg-style).
	avroSchema := `{"type":"record","name":"row","fields":[{"name":"id","type":"long"},
		{"name":"addr","type":["null",{"type":"record","name":"addr","fields":[{"name":"city","type":["null","string"]},
		{"name":"geo","type":{"type":"record","name":"geo","fields":[{"name":"lat","type":"double"},{"name":"lon","type":"double"}]}}]}]},
		{"name":"cust","type":"long"}]}`
	var recs []any
	for _, r := range all[:1000] {
		var city any
		if !r[1].Null {
			city = r[1].S
		}
		recs = append(recs, map[string]any{"id": r[0].I, "cust": r[4].I,
			"addr": map[string]any{"city": city, "geo": map[string]any{"lat": r[2].F, "lon": r[3].F}}})
	}
	ab, err := format.WriteAvroFile(avroSchema, recs, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.PutBytes(f.l.Objects, "lake/nested_ice/data/a.avro", ab); err != nil {
		t.Fatal(err)
	}
	if err := format.WriteIcebergTable(f.l.Objects, "lake/nested_ice", "s3://x/nested_ice", []format.IcebergField{{ID: 1, Name: "id", Type: types.Int64}},
		[]format.IcebergSnapshot{{Files: []format.IcebergDataFile{{Path: "s3://x/nested_ice/data/a.avro", Format: "AVRO", Rows: 1000, Bytes: int64(len(ab))}}}}, false); err != nil {
		t.Fatal(err)
	}
	f.exec(`CREATE EXTERNAL TABLE places_ice (id BIGINT, addr STRUCT<city VARCHAR, geo STRUCT<lat DOUBLE, lon DOUBLE>>, cust BIGINT) STORED AS ICEBERG LOCATION 'lake/nested_ice/'`)
	f.tables["places_ice"] = &rowstore.Table{Schema: schema, Rows: all[:1000]}
	f.check(`SELECT addr.city, count(*), sum(addr.geo.lon), max(addr.geo.lat) FROM places_ice GROUP BY addr.city`)
	if _, err := f.s.Query(context.Background(), `CREATE EXTERNAL TABLE bad (a ARRAY<INT>) STORED AS PARQUET LOCATION 'lake/nested/'`); err == nil || !strings.Contains(err.Error(), "ARRAY") {
		t.Fatalf("expected ARRAY error, got %v", err)
	}
}
