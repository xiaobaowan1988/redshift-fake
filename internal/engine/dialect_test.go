package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// dialectQueries exercise the pg_query front end and the Redshift dialect
// pre-lexer: set operations, OFFSET, USING, NULLS ordering, TOP, CONVERT,
// MINUS, IS DISTINCT FROM, FILTER, named windows and VALUES lists.
var dialectQueries = []string{
	`SELECT c_region FROM customers UNION SELECT r_name FROM regions`,
	`SELECT c_tier FROM customers UNION ALL SELECT o_qty FROM orders WHERE o_day < 3`,
	`SELECT c_region FROM customers INTERSECT SELECT r_name FROM regions WHERE r_zone = 'z1'`,
	`SELECT c_region FROM customers EXCEPT SELECT r_name FROM regions WHERE r_zone = 'z1'`,
	`SELECT c_region FROM customers MINUS SELECT r_name FROM regions WHERE r_zone = 'z2'`,
	`SELECT o_qty, o_status FROM orders WHERE o_day < 5 UNION SELECT c_tier, c_region FROM customers ORDER BY 1, 2`,
	`SELECT o_amount FROM orders WHERE o_day = 3 UNION ALL SELECT c_tier FROM customers WHERE c_id < 5 ORDER BY 1 DESC LIMIT 7`,
	`SELECT count(*) FROM (SELECT o_cust FROM orders UNION SELECT c_id FROM customers) u`,
	`SELECT o_id FROM orders ORDER BY o_id LIMIT 10 OFFSET 20`,
	`SELECT o_id, o_amount FROM orders ORDER BY o_amount, o_id OFFSET 11990`,
	`SELECT o_id, o_amount FROM orders WHERE o_cust < 30 ORDER BY o_amount NULLS FIRST, o_id`,
	`SELECT o_id, o_amount FROM orders WHERE o_cust < 30 ORDER BY o_amount DESC NULLS LAST, o_id`,
	`SELECT c_id, c_region FROM customers ORDER BY c_region, c_id`,
	`SELECT c_id, c_region FROM customers ORDER BY c_region DESC, c_id`,
	`SELECT TOP 5 o_id FROM orders ORDER BY o_id DESC`,
	`SELECT r_name, c_id FROM regions JOIN (SELECT c_id, c_region AS r_name FROM customers) c USING (r_name) ORDER BY 2`,
	`SELECT * FROM regions JOIN (SELECT c_region AS r_name, c_tier FROM customers WHERE c_id < 20) c USING (r_name) ORDER BY 1, 3`,
	`SELECT CONVERT(varchar, o_qty) || 'x', count(*) FROM orders GROUP BY 1`,
	`SELECT count(*) FROM customers WHERE c_region IS DISTINCT FROM 'north'`,
	`SELECT count(*) FROM customers WHERE c_region IS NOT DISTINCT FROM NULL`,
	`SELECT count(*) FROM orders WHERE o_day BETWEEN SYMMETRIC 50 AND 10`,
	`SELECT count(*) FROM customers WHERE c_name ILIKE 'CUST01%'`,
	`SELECT o_status, count(*) FILTER (WHERE o_qty > 5), sum(o_amount) FILTER (WHERE o_day < 100) FROM orders GROUP BY o_status`,
	`SELECT o_id, sum(o_qty) OVER w, count(*) OVER w FROM orders WHERE o_cust < 10 WINDOW w AS (PARTITION BY o_cust ORDER BY o_id)`,
	`SELECT column1, column2 FROM (VALUES (1, 'a'), (2, 'b'), (3, NULL)) v ORDER BY 1`,
	`SELECT nullif(o_qty, 5), count(*) FROM orders GROUP BY 1`,
	`SELECT o_id FROM orders WHERE o_status != 'paid' AND o_cust = ANY (SELECT c_id FROM customers WHERE c_tier = 1) ORDER BY o_id LIMIT 30`,
}

func TestDialectMatchesReference(t *testing.T) {
	for _, workers := range []int{1, 3} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			f := newFixture(t, workers)
			f.cacheRef = true
			for _, q := range dialectQueries {
				f.check(q)
			}
		})
	}
}

func TestDialectDDLAndUtility(t *testing.T) {
	f := newFixture(t, 2)
	ctx := context.Background()
	// Redshift DDL attributes are accepted (ENCODE, column DISTKEY, BACKUP,
	// IDENTITY, constraints); only NOT NULL is enforced.
	f.exec(`CREATE TABLE IF NOT EXISTS public.ev (
		id BIGINT IDENTITY(1,1) ENCODE az64,
		k INTEGER NOT NULL DISTKEY ENCODE zstd,
		name VARCHAR(32) DEFAULT 'none' ENCODE lzo,
		ref BIGINT REFERENCES customers (c_id),
		PRIMARY KEY (id), UNIQUE (k, name)
	) BACKUP NO COMPOUND SORTKEY (k, id)`)
	f.exec(`INSERT INTO ev (k) VALUES (10), (20)`)
	f.exec(`INSERT INTO ev (k, name) VALUES (30, 'x')`)
	f.checkRows(`SELECT id, k, name FROM ev ORDER BY id`, "1 10 none\n2 20 none\n3 30 x")
	if _, err := f.s.Query(ctx, `INSERT INTO ev (k) VALUES (NULL)`); err == nil || !strings.Contains(err.Error(), "not-null") {
		t.Fatalf("NOT NULL not enforced: %v", err)
	}
	// duplicates are accepted: PRIMARY KEY / UNIQUE are informational
	f.exec(`INSERT INTO ev (id, k) VALUES (1, 10)`)
	f.check2(`SELECT count(*) FROM ev`, "4")

	// CTAS with Redshift table attributes and SELECT INTO
	f.exec(`CREATE TABLE big_orders DISTSTYLE KEY DISTKEY(o_cust) SORTKEY(o_id) AS SELECT * FROM orders WHERE o_amount > 900`)
	f.check(`SELECT count(*) FROM orders WHERE o_amount > 900`)
	f.check2(`SELECT count(*) = (SELECT count(*) FROM orders WHERE o_amount > 900) FROM big_orders`, "true")
	f.exec(`SELECT c_id, c_name INTO tier3 FROM customers WHERE c_tier = 3`)
	f.check2(`SELECT count(*) = (SELECT count(*) FROM customers WHERE c_tier = 3) FROM tier3`, "true")

	// views
	f.exec(`CREATE VIEW paid AS SELECT o_cust, o_amount FROM orders WHERE o_status = 'paid'`)
	f.exec(`CREATE VIEW cust_paid (cid, total) AS SELECT o_cust, sum(o_amount) FROM paid GROUP BY o_cust`)
	f.check2(`SELECT count(*) = (SELECT count(DISTINCT o_cust) FROM orders WHERE o_status = 'paid') FROM cust_paid`, "true")
	f.check2(`SELECT count(*) FROM cust_paid v JOIN customers ON v.cid = c_id WHERE total IS NOT NULL AND c_id = -1`, "0")
	f.exec(`INSERT INTO orders VALUES (99999, 1, 5.0, 1, 'paid', 1)`)
	f.check2(`SELECT count(*) FROM paid WHERE o_amount = 5.0 AND o_cust = 1`, "1")
	if _, err := f.s.Query(ctx, `INSERT INTO paid VALUES (1, 2)`); err == nil {
		t.Fatal("insert into view succeeded")
	}
	if _, err := f.s.Query(ctx, `DROP TABLE paid`); err == nil {
		t.Fatal("DROP TABLE on a view succeeded")
	}
	f.exec(`CREATE OR REPLACE VIEW paid AS SELECT o_cust, o_amount, o_day FROM orders WHERE o_status = 'paid'`)
	f.check2(`SELECT count(*) FROM paid WHERE o_day < 0`, "0")
	f.exec(`DROP VIEW cust_paid`)
	f.exec(`DROP VIEW IF EXISTS cust_paid`)

	// driver chatter: SET of unknown parameters, SHOW, no-op statements
	f.exec(`SET search_path TO public`)
	f.exec(`SET extra_float_digits = 3`)
	f.exec(`SET application_name = 'psql'`)
	f.check2(`SHOW search_path`, "public")
	f.check2(`SHOW application_name`, "psql")
	f.exec(`SET search_path TO DEFAULT`)
	f.check2(`SHOW search_path`, "$user, public")
	f.exec(`DISCARD ALL`)
	f.exec(`RESET ALL`)
	f.exec(`SET datestyle = 'ISO'`)

	// UNLOAD
	dir := t.TempDir()
	f.exec(fmt.Sprintf(`UNLOAD ('SELECT r_name, r_zone FROM regions WHERE r_zone = ''z1'' ORDER BY r_name') TO '%s/' IAM_ROLE 'arn:aws:iam::0:role/x' FORMAT AS CSV HEADER ALLOWOVERWRITE PARALLEL OFF`, dir))
	b, err := os.ReadFile(filepath.Join(dir, "data_000.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "r_name,r_zone\napac,z1\neast,z1\nnorth,z1\n" {
		t.Fatalf("unload csv: %q", b)
	}
	f.exec(fmt.Sprintf(`UNLOAD ('SELECT * FROM regions') TO '%s/p/' FORMAT PARQUET`, dir))
	f.exec(`CREATE TABLE regions2 (r_name VARCHAR, r_zone VARCHAR)`)
	f.exec(fmt.Sprintf(`COPY regions2 FROM '%s/p/' FORMAT AS PARQUET`, dir))
	f.check2(`SELECT count(*) FROM regions2 JOIN regions USING (r_name, r_zone)`, "5")
}

// checkRows compares every row of q, values space-separated.
func (f *fixture) checkRows(q, want string) {
	f.t.Helper()
	r := f.exec(q)
	var lines []string
	for _, row := range r.Rows {
		parts := make([]string, len(row))
		for i, v := range row {
			parts[i] = v.String()
		}
		lines = append(lines, strings.Join(parts, " "))
	}
	if got := strings.Join(lines, "\n"); got != want {
		f.t.Fatalf("%s:\n%s\nwant:\n%s", q, got, want)
	}
}
