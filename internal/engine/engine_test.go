package engine

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/rowstore"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

var schemaDDL = []string{
	`CREATE TABLE customers (c_id BIGINT, c_name VARCHAR, c_region VARCHAR, c_tier INT) DISTKEY(c_id)`,
	`CREATE TABLE orders (o_id BIGINT, o_cust BIGINT, o_amount DOUBLE PRECISION, o_qty INT, o_status VARCHAR, o_day INT) DISTKEY(o_cust) SORTKEY(o_day)`,
	`CREATE TABLE regions (r_name VARCHAR, r_zone VARCHAR) DISTSTYLE ALL`,
	`CREATE TABLE items (i_order BIGINT, i_sku INT, i_price DOUBLE PRECISION) DISTSTYLE EVEN`,
}

// refCache holds reference results for fixtures whose data is never
// modified (the naive reference evaluator is slow on correlated queries).
var (
	refMu    sync.Mutex
	refCache = map[string]*types.Result{}
)

func cloneResult(r *types.Result) *types.Result {
	c := *r
	c.Rows = append([][]types.Value(nil), r.Rows...)
	return &c
}

type fixture struct {
	cacheRef bool
	t        *testing.T
	l        *Local
	s        *Session
	tables   map[string]*rowstore.Table
}

func genData(seed int64) map[string]*rowstore.Table {
	rng := rand.New(rand.NewSource(seed))
	regions := []string{"north", "south", "east", "west", "apac"}
	statuses := []string{"pending", "paid", "shipped", "returned"}
	tb := map[string]*rowstore.Table{}
	cust := &rowstore.Table{Schema: types.Schema{Cols: []types.Column{{Name: "c_id", Type: types.Int64}, {Name: "c_name", Type: types.String}, {Name: "c_region", Type: types.String}, {Name: "c_tier", Type: types.Int64}}}}
	for i := 0; i < 400; i++ {
		reg := types.StringValue(regions[rng.Intn(len(regions))])
		if i%37 == 0 {
			reg = types.NullValue(types.String)
		}
		cust.Rows = append(cust.Rows, []types.Value{types.IntValue(int64(i)), types.StringValue(fmt.Sprintf("cust%03d", i)), reg, types.IntValue(int64(rng.Intn(4)))})
	}
	tb["customers"] = cust
	ord := &rowstore.Table{Schema: types.Schema{Cols: []types.Column{{Name: "o_id", Type: types.Int64}, {Name: "o_cust", Type: types.Int64}, {Name: "o_amount", Type: types.Float64}, {Name: "o_qty", Type: types.Int64}, {Name: "o_status", Type: types.String}, {Name: "o_day", Type: types.Int64}}}}
	for i := 0; i < 12000; i++ {
		amt := types.FloatValue(float64(rng.Intn(100000)) / 100)
		if i%101 == 0 {
			amt = types.NullValue(types.Float64)
		}
		c := int64(rng.Intn(450)) // some orders reference missing customers
		ord.Rows = append(ord.Rows, []types.Value{types.IntValue(int64(i)), types.IntValue(c), amt, types.IntValue(int64(1 + rng.Intn(9))),
			types.StringValue(statuses[rng.Intn(len(statuses))]), types.IntValue(int64(rng.Intn(365)))})
	}
	tb["orders"] = ord
	rg := &rowstore.Table{Schema: types.Schema{Cols: []types.Column{{Name: "r_name", Type: types.String}, {Name: "r_zone", Type: types.String}}}}
	for i, r := range regions {
		rg.Rows = append(rg.Rows, []types.Value{types.StringValue(r), types.StringValue([]string{"z1", "z2"}[i%2])})
	}
	tb["regions"] = rg
	it := &rowstore.Table{Schema: types.Schema{Cols: []types.Column{{Name: "i_order", Type: types.Int64}, {Name: "i_sku", Type: types.Int64}, {Name: "i_price", Type: types.Float64}}}}
	for i := 0; i < 20000; i++ {
		it.Rows = append(it.Rows, []types.Value{types.IntValue(int64(rng.Intn(12000))), types.IntValue(int64(rng.Intn(50))), types.FloatValue(float64(rng.Intn(5000)) / 100)})
	}
	tb["items"] = it
	return tb
}

func newFixture(t *testing.T, workers int) *fixture {
	t.Helper()
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: workers, Threads: 3, Config: Config{RowGroupSize: 1000}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Close)
	f := &fixture{t: t, l: l, s: l.NewSession(), tables: genData(42)}
	ctx := context.Background()
	for _, d := range schemaDDL {
		f.exec(d)
	}
	for name, tb := range f.tables {
		// load in a few commits so tables have several files per bucket
		n := len(tb.Rows)
		for i := 0; i < 3; i++ {
			if err := l.Load(ctx, name, tb.Rows[i*n/3:(i+1)*n/3]); err != nil {
				t.Fatal(err)
			}
		}
	}
	return f
}

func (f *fixture) exec(q string) *types.Result {
	f.t.Helper()
	r, err := f.s.Query(context.Background(), q)
	if err != nil {
		f.t.Fatalf("%s: %v", q, err)
	}
	return r
}

// check runs q on the engine and on the reference evaluator.
func (f *fixture) check(q string) {
	f.t.Helper()
	sel, err := sql.ParseSelect(q)
	if err != nil {
		f.t.Fatalf("%s: %v", q, err)
	}
	var want *types.Result
	if f.cacheRef {
		refMu.Lock()
		want = refCache[q]
		refMu.Unlock()
	}
	if want == nil {
		if want, err = rowstore.Eval(context.Background(), f.tables, sel); err != nil {
			f.t.Fatalf("reference %s: %v", q, err)
		}
		if f.cacheRef {
			refMu.Lock()
			refCache[q] = want
			refMu.Unlock()
		}
	}
	want = cloneResult(want)
	got := f.exec(q)
	ordered := len(sel.OrderBy) > 0
	if !ordered || sel.Limit >= 0 {
		// LIMIT without a total order may pick different rows: compare only
		// when ORDER BY makes it deterministic.
		if !ordered && sel.Limit >= 0 {
			if len(got.Rows) != len(want.Rows) {
				f.t.Fatalf("%s: got %d rows, want %d", q, len(got.Rows), len(want.Rows))
			}
			return
		}
	}
	if !ordered {
		types.SortRows(got.Rows)
		types.SortRows(want.Rows)
	}
	if err := got.Equal(want, 1e-9); err != nil {
		f.t.Fatalf("%s:\n%v\ngot:\n%s\nwant:\n%s", q, err, head(got), head(want))
	}
}

func head(r *types.Result) string {
	c := *r
	if len(c.Rows) > 12 {
		c.Rows = c.Rows[:12]
	}
	return c.Format()
}

var queries = []string{
	`SELECT count(*) FROM orders`,
	`SELECT count(*), count(o_amount), sum(o_amount), min(o_amount), max(o_amount), avg(o_qty) FROM orders`,
	`SELECT o_status, count(*), sum(o_qty) FROM orders GROUP BY o_status`,
	`SELECT o_status, sum(o_amount) AS total FROM orders WHERE o_day BETWEEN 30 AND 60 GROUP BY o_status ORDER BY total DESC`,
	`SELECT * FROM orders WHERE o_day = 17 AND o_amount > 500 ORDER BY o_id`,
	`SELECT o_id, o_amount * o_qty AS v FROM orders WHERE o_amount IS NULL OR o_qty > 8 ORDER BY v DESC, o_id LIMIT 25`,
	`SELECT c_region, count(*), sum(o_amount) FROM orders JOIN customers ON o_cust = c_id GROUP BY c_region`,
	`SELECT c.c_name, sum(o.o_amount) s FROM customers c, orders o WHERE c.c_id = o.o_cust AND c.c_tier = 2 GROUP BY c.c_name ORDER BY s DESC, c_name LIMIT 10`,
	`SELECT r_zone, count(*) FROM customers JOIN regions ON c_region = r_name GROUP BY r_zone`,
	`SELECT r_zone, o_status, sum(o_qty) FROM orders JOIN customers ON o_cust = c_id JOIN regions ON c_region = r_name GROUP BY r_zone, o_status`,
	`SELECT i_sku, count(*), sum(i_price) FROM items JOIN orders ON i_order = o_id WHERE o_status = 'paid' GROUP BY i_sku ORDER BY i_sku`,
	`SELECT c_tier, count(*) FROM items, orders, customers WHERE i_order = o_id AND o_cust = c_id AND i_price < 10 GROUP BY c_tier`,
	`SELECT DISTINCT o_status FROM orders`,
	`SELECT o_status, count(DISTINCT o_cust), sum(DISTINCT o_qty), avg(DISTINCT o_qty), count(*) FROM orders GROUP BY o_status`,
	`SELECT count(DISTINCT i_sku), count(DISTINCT i_order), sum(i_price) FROM items`,
	`SELECT o_day % 5, count(DISTINCT o_status), count(DISTINCT o_amount) FROM orders WHERE o_qty > 2 GROUP BY 1`,
	`SELECT DISTINCT c_region, c_tier FROM customers ORDER BY c_region, c_tier`,
	`SELECT o_cust, count(*) n FROM orders GROUP BY o_cust HAVING count(*) > 35 ORDER BY n DESC, o_cust`,
	`SELECT upper(o_status) || '-' || CAST(o_qty AS VARCHAR) k, count(*) FROM orders WHERE o_status LIKE 'p%' GROUP BY k`,
	`SELECT CASE WHEN o_amount > 500 THEN 'big' WHEN o_amount > 100 THEN 'mid' ELSE 'small' END b, count(*) FROM orders GROUP BY 1`,
	`SELECT o_day % 7, round(avg(o_amount), 2) FROM orders WHERE o_status IN ('paid', 'shipped') GROUP BY o_day % 7`,
	`SELECT c_name FROM customers WHERE c_region IS NULL ORDER BY c_name`,
	`SELECT o_id FROM orders ORDER BY o_amount DESC, o_id LIMIT 7`,
	`SELECT count(*) FROM orders WHERE o_day < 0`,
	`SELECT o_status, max(o_day) FROM orders WHERE o_day > 1000 GROUP BY o_status`,
	`SELECT a.o_id, b.o_id FROM orders a JOIN orders b ON a.o_cust = b.o_cust AND a.o_day = b.o_day WHERE a.o_id < b.o_id ORDER BY 1, 2`,
	`SELECT count(*) FROM customers c JOIN orders o ON c.c_id = o.o_cust AND o.o_amount > c.c_tier * 200`,
	`SELECT c_tier, count(*) FROM customers WHERE NOT (c_tier = 1) GROUP BY c_tier ORDER BY 1`,
	`SELECT sum(o_qty) FROM orders WHERE o_cust IN (1, 2, 3, 5, 8, 13)`,
	`SELECT i_sku, min(i_price), max(i_price) FROM items GROUP BY i_sku HAVING min(i_price) < 1 ORDER BY 1`,
}

func TestQueriesMatchReference(t *testing.T) {
	for _, workers := range []int{1, 3} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			f := newFixture(t, workers)
			for _, q := range queries {
				f.check(q)
			}
			// again without join reordering and without the result cache
			f.exec(`SET join_reorder = off`)
			f.exec(`SET result_cache = off`)
			for _, q := range queries {
				f.check(q)
			}
		})
	}
}

// TestAnalyzeMostCommonValues checks that ANALYZE keeps the most common
// values of skewed columns, so an equality on a rare or a hot value is not
// estimated as one value in NDV.
func TestAnalyzeMostCommonValues(t *testing.T) {
	f := newFixture(t, 3)
	f.exec(`CREATE TABLE skew (id bigint, vip bigint, home varchar(10), code bigint)`)
	// vip: 0.1% ones. home: north is 1 in 300, the rest east/west.
	// code: half the rows are 7, the other half all distinct.
	f.exec(`INSERT INTO skew SELECT g,
		CASE WHEN g % 1000 = 0 THEN 1 ELSE 0 END,
		CASE WHEN g % 300 = 0 THEN 'north' WHEN g % 2 = 0 THEN 'east' ELSE 'west' END,
		CASE WHEN g % 2 = 0 THEN 7 ELSE g END
		FROM generate_series(1, 60000) g`)
	f.exec(`ANALYZE skew`)
	est := func(where string) float64 {
		t.Helper()
		plan := f.exec(`EXPLAIN SELECT id FROM skew WHERE ` + where).Format()
		i := strings.LastIndex(plan, "est rows=")
		if i < 0 {
			t.Fatalf("no estimate:\n%s", plan)
		}
		var n float64
		fmt.Sscanf(plan[i+len("est rows="):], "%g", &n)
		return n
	}
	actual := func(where string) float64 {
		t.Helper()
		return float64(f.exec(`SELECT count(*) FROM skew WHERE ` + where).Rows[0][0].I)
	}
	for _, where := range []string{
		`vip = 1`, `vip = 0`, `vip <> 1`,
		`home = 'north'`, `home = 'east'`, `home IN ('north', 'west')`, `home NOT IN ('north')`,
		`code = 7`, `code = 12345`, `code <> 7`,
	} {
		e, a := est(where), actual(where)
		if a == 0 {
			a = 1
		}
		if r := e / a; r < 0.7 || r > 1.4 {
			t.Errorf("%s: estimated %.0f rows, actual %.0f", where, e, a)
		}
	}
}

// TestVacuumThresholds checks that VACUUM leaves buckets alone that are
// sorted and live enough, and honours TO n PERCENT and its modes.
func TestVacuumThresholds(t *testing.T) {
	f := newFixture(t, 2)
	f.exec(`SET result_cache = off`)
	f.exec(`CREATE TABLE vt (id bigint, v bigint) DISTKEY(id) SORTKEY(id)`)
	f.exec(`INSERT INTO vt SELECT g, g % 97 FROM generate_series(1, 32000) g`)
	vacuum := func(q string) (removed, added int) {
		t.Helper()
		msg := f.exec(q).Message
		if _, err := fmt.Sscanf(msg, "VACUUM: rewrote %d files into %d", &removed, &added); err != nil {
			t.Fatalf("%s: %q", q, msg)
		}
		return
	}
	check := func(want int64) {
		t.Helper()
		r := f.exec(`SELECT count(*) FROM vt`)
		if r.Rows[0][0].I != want {
			t.Fatalf("count %d, want %d", r.Rows[0][0].I, want)
		}
	}
	// 2% deleted: under the default 95 percent, nothing to do.
	f.exec(`DELETE FROM vt WHERE id % 50 = 0`)
	if r, _ := vacuum(`VACUUM vt`); r != 0 {
		t.Fatalf("VACUUM rewrote %d files of a 98%% live table", r)
	}
	if r, _ := vacuum(`VACUUM SORT ONLY vt TO 100 PERCENT`); r != 0 {
		t.Fatalf("SORT ONLY rewrote %d files of a sorted table", r)
	}
	if r, _ := vacuum(`VACUUM DELETE ONLY vt TO 100 PERCENT`); r == 0 {
		t.Fatal("TO 100 PERCENT left deleted rows")
	}
	check(31360)
	if r, _ := vacuum(`VACUUM DELETE ONLY vt TO 100 PERCENT`); r != 0 {
		t.Fatalf("second VACUUM rewrote %d files", r)
	}

	// 10% more deleted (3200 rows): past the default threshold.
	f.exec(`DELETE FROM vt WHERE id % 10 = 1`)
	if r, _ := vacuum(`VACUUM DELETE ONLY vt`); r == 0 {
		t.Fatal("VACUUM DELETE ONLY left 10% deleted rows")
	}
	check(28160)

	// A small append keeps the table over 95% sorted; a large one does not.
	f.exec(`INSERT INTO vt SELECT g, 0 FROM generate_series(40001, 40100) g`)
	if r, _ := vacuum(`VACUUM SORT ONLY vt`); r != 0 {
		t.Fatalf("SORT ONLY rewrote %d files for a 0.4%% append", r)
	}
	f.exec(`INSERT INTO vt SELECT g, 0 FROM generate_series(50001, 55000) g`)
	if r, a := vacuum(`VACUUM SORT ONLY vt`); r == 0 || a == 0 {
		t.Fatalf("SORT ONLY rewrote %d files into %d after a 15%% append", r, a)
	}
	check(28160 + 100 + 5000)

	// Half deleted, unsorted appends: TO 0 PERCENT still does nothing,
	// a plain VACUUM does both phases.
	f.exec(`INSERT INTO vt SELECT g, 0 FROM generate_series(60001, 66000) g`)
	f.exec(`DELETE FROM vt WHERE id % 2 = 0`)
	if r, _ := vacuum(`VACUUM vt TO 0 PERCENT`); r != 0 {
		t.Fatalf("TO 0 PERCENT rewrote %d files", r)
	}
	want := f.exec(`SELECT count(*) FROM vt`).Rows[0][0].I
	if r, _ := vacuum(`VACUUM vt`); r == 0 {
		t.Fatal("VACUUM left a half-deleted table")
	}
	if r, _ := vacuum(`VACUUM vt TO 100 PERCENT`); r != 0 {
		t.Fatalf("VACUUM after a full VACUUM rewrote %d files", r)
	}
	check(want)
	if _, err := f.s.Query(context.Background(), `VACUUM vt TO 101 PERCENT`); err == nil {
		t.Fatal("TO 101 PERCENT accepted")
	}
}

func TestAnalyzeAndQueries(t *testing.T) {
	f := newFixture(t, 4)
	f.exec(`ANALYZE`)
	for _, q := range queries {
		f.check(q)
	}
	r := f.exec(`EXPLAIN SELECT c_region, count(*) FROM orders JOIN customers ON o_cust = c_id GROUP BY c_region`)
	plan := r.Format()
	if !strings.Contains(plan, "HashJoin") {
		t.Fatalf("plan:\n%s", plan)
	}
}

func TestSpill(t *testing.T) {
	f := newFixture(t, 2)
	f.exec(`SET result_cache = off`)
	f.exec(`SET query_memory = 20000`)
	for _, q := range queries {
		f.check(q)
	}
	r := f.exec(`EXPLAIN ANALYZE SELECT i_sku, count(*) FROM items JOIN orders ON i_order = o_id GROUP BY i_sku`)
	if !strings.Contains(r.Format(), "spill_events=") || f.s.Last.Stats.SpillEvents == 0 {
		t.Fatalf("expected spilling:\n%s", r.Format())
	}
}

func (f *fixture) mutateRef(table string, keep func([]types.Value) bool, upd func([]types.Value) []types.Value) {
	tb := f.tables[table]
	var out [][]types.Value
	for _, r := range tb.Rows {
		if keep != nil && !keep(r) {
			continue
		}
		if upd != nil {
			r = upd(append([]types.Value(nil), r...))
		}
		out = append(out, r)
	}
	tb.Rows = out
}

func TestDML(t *testing.T) {
	f := newFixture(t, 3)
	r := f.exec(`DELETE FROM orders WHERE o_amount < 100`)
	f.mutateRef("orders", func(r []types.Value) bool { return r[2].Null || r[2].F >= 100 }, nil)
	if !strings.HasPrefix(r.Message, "DELETE ") {
		t.Fatal(r.Message)
	}
	f.exec(`UPDATE orders SET o_qty = o_qty + 100, o_status = 'audited' WHERE o_status = 'paid' AND o_day < 100`)
	f.mutateRef("orders", nil, func(r []types.Value) []types.Value {
		if r[4].S == "paid" && r[5].I < 100 {
			r[3] = types.IntValue(r[3].I + 100)
			r[4] = types.StringValue("audited")
		}
		return r
	})
	f.exec(`INSERT INTO orders VALUES (100000, 1, 12.5, 3, 'new', 7), (100001, 2, NULL, 1, 'new', 8)`)
	f.mutateRef("orders", nil, nil)
	f.tables["orders"].Rows = append(f.tables["orders"].Rows,
		[]types.Value{types.IntValue(100000), types.IntValue(1), types.FloatValue(12.5), types.IntValue(3), types.StringValue("new"), types.IntValue(7)},
		[]types.Value{types.IntValue(100001), types.IntValue(2), types.NullValue(types.Float64), types.IntValue(1), types.StringValue("new"), types.IntValue(8)})
	for _, q := range queries {
		f.check(q)
	}
	f.check(`SELECT * FROM orders`)
	before := f.exec(`SHOW tables`)
	f.exec(`VACUUM orders`)
	for _, q := range queries {
		f.check(q)
	}
	after := f.exec(`SHOW tables`)
	if before.Format() == after.Format() {
		t.Fatalf("VACUUM changed nothing:\n%s", after.Format())
	}
	// INSERT ... SELECT and CTAS
	f.exec(`CREATE TABLE big_orders DISTKEY(o_cust) AS SELECT o_id, o_cust, o_amount FROM orders WHERE o_amount > 900`)
	sel, _ := sql.ParseSelect(`SELECT o_id, o_cust, o_amount FROM orders WHERE o_amount > 900`)
	ref, _ := rowstore.Eval(context.Background(), f.tables, sel)
	f.tables["big_orders"] = &rowstore.Table{Schema: types.Schema{Cols: ref.Columns}, Rows: ref.Rows}
	f.check(`SELECT count(*), sum(o_amount) FROM big_orders`)
	f.check(`SELECT c_region, count(*) FROM big_orders JOIN customers ON o_cust = c_id GROUP BY c_region`)
	f.exec(`INSERT INTO big_orders (o_id, o_cust) SELECT c_id, c_id FROM customers WHERE c_tier = 3`)
	sel, _ = sql.ParseSelect(`SELECT c_id, c_id FROM customers WHERE c_tier = 3`)
	ref, _ = rowstore.Eval(context.Background(), f.tables, sel)
	for _, r := range ref.Rows {
		f.tables["big_orders"].Rows = append(f.tables["big_orders"].Rows, []types.Value{r[0], r[1], types.NullValue(types.Float64)})
	}
	f.check(`SELECT * FROM big_orders`)
}

func TestTransactions(t *testing.T) {
	f := newFixture(t, 2)
	ctx := context.Background()
	other := f.l.NewSession()
	count := func(s *Session) int64 {
		r, err := s.Query(ctx, `SELECT count(*) FROM regions`)
		if err != nil {
			t.Fatal(err)
		}
		return r.Rows[0][0].I
	}
	f.exec(`BEGIN`)
	f.exec(`INSERT INTO regions VALUES ('mars', 'z9')`)
	f.exec(`DELETE FROM regions WHERE r_name = 'north'`)
	if n := count(f.s); n != 5 {
		t.Fatalf("own writes: %d", n)
	}
	if n := count(other); n != 5 {
		t.Fatalf("isolation: %d", n)
	}
	r := f.exec(`SELECT r_name FROM regions ORDER BY 1`)
	if r.Rows[0][0].S != "apac" || r.Rows[2][0].S != "mars" {
		t.Fatal(r.Format())
	}
	f.exec(`ROLLBACK`)
	if n := count(f.s); n != 5 {
		t.Fatalf("rollback: %d", n)
	}
	f.exec(`BEGIN`)
	f.exec(`INSERT INTO regions VALUES ('mars', 'z9')`)
	f.exec(`CREATE TABLE t2 (a INT)`)
	f.exec(`INSERT INTO t2 VALUES (1), (2)`)
	if _, err := other.Query(ctx, `SELECT * FROM t2`); err == nil {
		t.Fatal("uncommitted table visible")
	}
	f.exec(`COMMIT`)
	if n := count(other); n != 6 {
		t.Fatalf("after commit: %d", n)
	}
	if r, err := other.Query(ctx, `SELECT sum(a) FROM t2`); err != nil || r.Rows[0][0].I != 3 {
		t.Fatal(err, r)
	}

	// Concurrent appends rebase; conflicting deletes: first committer wins.
	f.exec(`BEGIN`)
	other.Query(ctx, `BEGIN`)
	f.exec(`INSERT INTO t2 VALUES (10)`)
	if _, err := other.Query(ctx, `INSERT INTO t2 VALUES (20)`); err != nil {
		t.Fatal(err)
	}
	f.exec(`COMMIT`)
	if _, err := other.Query(ctx, `COMMIT`); err != nil {
		t.Fatalf("appends should rebase: %v", err)
	}
	f.check2(`SELECT sum(a) FROM t2`, "33")

	f.exec(`BEGIN`)
	other.Query(ctx, `BEGIN`)
	f.exec(`DELETE FROM t2 WHERE a = 1`)
	if _, err := other.Query(ctx, `UPDATE t2 SET a = 5 WHERE a = 1`); err != nil {
		t.Fatal(err)
	}
	f.exec(`COMMIT`)
	if _, err := other.Query(ctx, `COMMIT`); err == nil {
		t.Fatal("conflicting delete should fail")
	}
	f.check2(`SELECT sum(a) FROM t2`, "32")

	// Concurrent autocommit inserts from many sessions.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			s := f.l.NewSession()
			if _, err := s.Query(ctx, fmt.Sprintf(`INSERT INTO t2 VALUES (%d)`, 100+i)); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	f.check2(`SELECT count(*) FROM t2`, "11")
}

func (f *fixture) check2(q, want string) {
	f.t.Helper()
	r := f.exec(q)
	if len(r.Rows) != 1 || r.Rows[0][0].String() != want {
		f.t.Fatalf("%s = %s, want %s", q, r.Format(), want)
	}
}

func TestMaterializedViewAndCache(t *testing.T) {
	f := newFixture(t, 2)
	f.exec(`CREATE MATERIALIZED VIEW mv_status AS SELECT o_status, o_day, sum(o_amount), count(*), max(o_qty) FROM orders GROUP BY o_status, o_day`)
	q := `SELECT o_status, sum(o_amount), count(*) FROM orders GROUP BY o_status`
	f.check(q)
	if f.s.Last.MVRewrite != "mv_status" {
		t.Fatalf("expected MV rewrite, got %q", f.s.Last.MVRewrite)
	}
	f.check(`SELECT o_status, max(o_qty) FROM orders WHERE o_day < 50 GROUP BY o_status ORDER BY 1`)
	if f.s.Last.MVRewrite != "mv_status" {
		t.Fatal("expected roll-up rewrite with filter on group column")
	}
	f.check(`SELECT o_status, sum(o_qty) FROM orders GROUP BY o_status`)
	if f.s.Last.MVRewrite != "" {
		t.Fatal("sum(o_qty) is not in the view")
	}
	// result cache
	f.exec(`SET mv_rewrite = off`)
	f.check(q)
	f.check(q)
	if !f.s.Last.CacheHit {
		t.Fatal("expected cache hit")
	}
	f.exec(`INSERT INTO orders VALUES (999999, 1, 1.0, 1, 'paid', 1)`)
	f.tables["orders"].Rows = append(f.tables["orders"].Rows, []types.Value{types.IntValue(999999), types.IntValue(1), types.FloatValue(1), types.IntValue(1), types.StringValue("paid"), types.IntValue(1)})
	f.check(q)
	if f.s.Last.CacheHit {
		t.Fatal("stale cache hit")
	}
	// stale view is not used until refreshed
	f.exec(`SET mv_rewrite = on`)
	f.exec(`SET result_cache = off`)
	f.check(q)
	if f.s.Last.MVRewrite != "" {
		t.Fatal("stale MV used")
	}
	f.exec(`REFRESH MATERIALIZED VIEW mv_status`)
	f.check(q)
	if f.s.Last.MVRewrite != "mv_status" {
		t.Fatal("refreshed MV not used")
	}
}

func TestDatashare(t *testing.T) {
	f := newFixture(t, 2)
	ctx := context.Background()
	f.exec(`CREATE DATASHARE sales`)
	f.exec(`ALTER DATASHARE sales ADD TABLE orders`)
	consumer := New(catalog.New("consumer", f.l.Meta, f.l.Objects), &LocalRunner{N: 2, Catalog: f.l.Cat, Objects: f.l.Objects, SpillDir: t.TempDir()}, Config{TempDir: t.TempDir()})
	defer consumer.Close()
	cs := consumer.NewSession()
	if _, err := cs.Query(ctx, `CREATE DATABASE prod FROM DATASHARE sales`); err != nil {
		t.Fatal(err)
	}
	r, err := cs.Query(ctx, `SELECT o_status, count(*) FROM prod.orders GROUP BY o_status ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	want := f.exec(`SELECT o_status, count(*) FROM orders GROUP BY o_status ORDER BY 1`)
	if err := r.Equal(want, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.Query(ctx, `DELETE FROM prod.orders`); err == nil {
		t.Fatal("datashare must be read-only")
	}
	// live: producer changes are visible
	f.exec(`DELETE FROM orders WHERE o_status = 'paid'`)
	r, _ = cs.Query(ctx, `SELECT count(*) FROM prod.orders WHERE o_status = 'paid'`)
	if r.Rows[0][0].I != 0 {
		t.Fatal("consumer sees stale data")
	}
	if _, err := cs.Query(ctx, `SELECT * FROM prod.customers`); err == nil {
		t.Fatal("unshared table visible")
	}
}

func TestWLMScaling(t *testing.T) {
	f := newFixture(t, 2)
	f.l.WLM.SetQueues([]QueueConfig{{Name: "default", Slots: 1, MemBytes: 1 << 30, Scaling: true}})
	var started int
	var mu sync.Mutex
	f.l.WLM.EnableScaling(func(ctx context.Context) (Runner, func(), error) {
		mu.Lock()
		started++
		mu.Unlock()
		return &LocalRunner{N: 2, Catalog: f.l.Cat, Objects: f.l.Objects, SpillDir: t.TempDir(), Label: "burst"}, func() {}, nil
	}, 2, 0)
	var wg sync.WaitGroup
	errs := make(chan error, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			s := f.l.NewSession()
			s.Settings.ResultCache = false
			_, err := s.Query(context.Background(), fmt.Sprintf(`SELECT i_sku, count(*) FROM items JOIN orders ON i_order = o_id WHERE o_day > %d GROUP BY i_sku`, i))
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	r := f.exec(`SHOW queues`)
	if started == 0 || !strings.Contains(r.Format(), "default") {
		t.Fatalf("no scaling cluster started:\n%s", r.Format())
	}
}

// Queries sent to scaling clusters run outside the queue's slots, so they
// must not get the queue's per-slot memory: they share the scaling
// clusters' own memory, and a session's work_mem cannot raise their share.
func TestWLMScalingMemory(t *testing.T) {
	f := newFixture(t, 2)
	f.l.WLM.SetQueues([]QueueConfig{{Name: "default", Slots: 1, MemBytes: 1 << 30, Scaling: true}})
	f.l.WLM.EnableScaling(func(ctx context.Context) (Runner, func(), error) {
		return &LocalRunner{N: 2, Catalog: f.l.Cat, Objects: f.l.Objects, SpillDir: t.TempDir(), Label: "burst"}, func() {}, nil
	}, 2, time.Minute)
	f.l.WLM.SetScalingMemory(64 << 20) // 2 clusters x 4 queries: 8 MiB each
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			s := f.l.NewSession()
			s.Settings.ResultCache = false
			s.Settings.MemBudget = 4 << 30 // SET work_mem: may not raise a scaled query's share
			if _, err := s.Query(context.Background(), fmt.Sprintf(`SELECT i_sku, count(*) FROM items JOIN orders ON i_order = o_id WHERE o_day > %d GROUP BY i_sku`, i)); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	scaled := 0
	for _, q := range f.l.History() {
		if q.Cluster != "burst" {
			continue
		}
		scaled++
		if q.MemBudget != 8<<20 {
			t.Errorf("scaled query has memory budget %d, want %d", q.MemBudget, 8<<20)
		}
	}
	if scaled == 0 {
		t.Fatal("no query ran on a scaling cluster")
	}
	if info := f.l.WLM.ScalingInfo(); !strings.Contains(info, "8 MiB per query") {
		t.Fatalf("scaling info %q", info)
	}
}
