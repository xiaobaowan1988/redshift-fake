package exec

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaobaowan1988/redshift-fake/internal/datagen"
	"github.com/xiaobaowan1988/redshift-fake/internal/rowstore"
	"github.com/xiaobaowan1988/redshift-fake/internal/sqlparse"
)

// The row store is the oracle: every columnar configuration must return the
// same result for the same query.
func TestMatchesRowStore(t *testing.T) {
	dir := t.TempDir()
	// 5,000-row RowGroups: batches straddle neither RowGroup boundaries nor
	// fill the last batch, exercising partial batches.
	if err := datagen.Generate(dir, datagen.Options{Rows: 23_456, Seed: 7, RowGroupSize: 5000, SortKey: []string{"year", "month"}}); err != nil {
		t.Fatal(err)
	}
	queries := []string{
		"SELECT SUM(amount) FROM orders WHERE year = 2026",
		"SELECT COUNT(*), COUNT(amount), COUNT(status) FROM orders",
		"SELECT COUNT(*) FROM orders WHERE year = 1999",
		"SELECT SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM orders WHERE year = 1999",
		"SELECT region, COUNT(*), SUM(amount), AVG(quantity) FROM orders GROUP BY region",
		"SELECT year, month, SUM(quantity), MIN(region), MAX(region) FROM orders WHERE year >= 2024 GROUP BY year, month",
		"SELECT status, COUNT(*), MIN(amount), MAX(discount) FROM orders GROUP BY status",
		"SELECT region, status, SUM(amount) FROM orders WHERE amount > 500 AND amount <= 900.5 AND region != 'east' GROUP BY region, status",
		"SELECT order_id, year, amount FROM orders WHERE customer_id < 50",
		"SELECT order_id, status FROM orders WHERE status < 'paid' AND month = 3 LIMIT 7",
		"SELECT * FROM orders WHERE order_id = 1234",
		"SELECT SUM(discount), MIN(f02), MAX(f01) FROM orders WHERE year < 2020 AND discount >= 0.1",
		"SELECT year FROM orders WHERE year > 2025 AND year < 2026",
		"SELECT month, COUNT(*) FROM orders WHERE year = 2022 GROUP BY month LIMIT 3",
	}
	variants := map[string]Options{
		"default":     {},
		"1-worker":    {Workers: 1},
		"no-zonemap":  {DisableZoneMaps: true},
		"no-late-mat": {DisableLateMaterialization: true, Workers: 3},
	}
	for _, sql := range queries {
		q, err := sqlparse.Parse(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		want, _, err := rowstore.Execute(filepath.Join(dir, "orders.tbl"), q)
		if err != nil {
			t.Fatalf("row store %s: %v", sql, err)
		}
		for name, opts := range variants {
			got, _, err := ExecuteFile(filepath.Join(dir, "orders.col"), q, opts)
			if err != nil {
				t.Fatalf("%s [%s]: %v", sql, name, err)
			}
			if err := got.Equal(want, 1e-9); err != nil {
				t.Errorf("%s [%s]: %v\nwant:\n%sgot:\n%s", sql, name, err, want.Format(), got.Format())
			}
		}
	}
}

// Random predicates over random columns, cross-checked against the oracle.
func TestRandomQueries(t *testing.T) {
	dir := t.TempDir()
	if err := datagen.Generate(dir, datagen.Options{Rows: 9_000, Seed: 3, RowGroupSize: 2048, SortKey: []string{"region"}}); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(1, 2))
	ops := []string{"=", "!=", "<", "<=", ">", ">="}
	preds := []func() string{
		func() string { return fmt.Sprintf("year %s %d", ops[rng.IntN(6)], 2017+rng.IntN(11)) },
		func() string { return fmt.Sprintf("month %s %d", ops[rng.IntN(6)], rng.IntN(14)) },
		func() string { return fmt.Sprintf("amount %s %.2f", ops[rng.IntN(6)], rng.Float64()*1000) },
		func() string {
			return fmt.Sprintf("region %s '%s'", ops[rng.IntN(6)], []string{"apac", "east", "m", "west", "zz"}[rng.IntN(5)])
		},
		func() string { return fmt.Sprintf("status %s 'paid'", ops[rng.IntN(6)]) },
	}
	selects := []string{
		"SELECT COUNT(*), SUM(amount), MIN(region), MAX(month) FROM orders",
		"SELECT region, COUNT(status), AVG(amount) FROM orders",
		"SELECT status, year, SUM(quantity) FROM orders",
	}
	groups := []string{"", " GROUP BY region", " GROUP BY status, year"}
	for i := 0; i < 150; i++ {
		s := rng.IntN(len(selects))
		var where []string
		for k := rng.IntN(4); k > 0; k-- {
			where = append(where, preds[rng.IntN(len(preds))]())
		}
		sql := selects[s]
		if len(where) > 0 {
			sql += " WHERE " + strings.Join(where, " AND ")
		}
		sql += groups[s]
		q, err := sqlparse.Parse(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		want, _, err := rowstore.Execute(filepath.Join(dir, "orders.tbl"), q)
		if err != nil {
			t.Fatalf("row %s: %v", sql, err)
		}
		got, _, err := ExecuteFile(filepath.Join(dir, "orders.col"), q, Options{Workers: 1 + i%4})
		if err != nil {
			t.Fatalf("col %s: %v", sql, err)
		}
		if err := got.Equal(want, 1e-9); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
}

func TestPruningAndIOSavings(t *testing.T) {
	dir := t.TempDir()
	if err := datagen.Generate(dir, datagen.Options{Rows: 50_000, Seed: 1, RowGroupSize: 4096, SortKey: []string{"year", "month"}}); err != nil {
		t.Fatal(err)
	}
	q, _ := sqlparse.Parse("SELECT SUM(amount) FROM orders WHERE year = 2026")
	_, st, err := ExecuteFile(filepath.Join(dir, "orders.col"), q, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if st.ZoneMapPruned < st.RowGroups*3/4 {
		t.Errorf("expected most rowgroups pruned by SORTKEY zone maps, got %d of %d", st.ZoneMapPruned, st.RowGroups)
	}
	if st.BytesRead*20 > st.FileSize {
		t.Errorf("read %d of %d bytes; expected < 5%%", st.BytesRead, st.FileSize)
	}

	// A predicate the zone maps can't rule out but nothing satisfies: the
	// filter column is read, the output column never is. (Amounts have two decimals, so 123.456 lies
	// inside every zone map yet matches nothing.)
	q, _ = sqlparse.Parse("SELECT SUM(quantity) FROM orders WHERE amount = 123.456")
	_, late, err := ExecuteFile(filepath.Join(dir, "orders.col"), q, Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, eager, err := ExecuteFile(filepath.Join(dir, "orders.col"), q, Options{DisableLateMaterialization: true})
	if err != nil {
		t.Fatal(err)
	}
	if late.LatePruned != late.RowGroups || late.BytesRead >= eager.BytesRead {
		t.Errorf("late materialization should skip the quantity column: late=%+v eager=%+v", late, eager)
	}
}

func TestBindErrors(t *testing.T) {
	dir := t.TempDir()
	if err := datagen.Generate(dir, datagen.Options{Rows: 10, Seed: 1}); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"SELECT nope FROM orders",
		"SELECT SUM(region) FROM orders",
		"SELECT region, SUM(amount) FROM orders",
		"SELECT * FROM orders GROUP BY region",
		"SELECT year FROM orders WHERE year = 'x'",
		"SELECT year FROM orders WHERE year = 1.5",
		"SELECT SUM(*) FROM orders",
	} {
		q, err := sqlparse.Parse(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if _, _, err := ExecuteFile(filepath.Join(dir, "orders.col"), q, Options{}); err == nil {
			t.Errorf("%s: expected bind error", sql)
		}
	}
}
