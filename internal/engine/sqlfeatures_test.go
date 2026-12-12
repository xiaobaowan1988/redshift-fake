package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// advancedQueries cover outer joins, subqueries, CTEs / derived tables,
// window functions and DISTINCT aggregates.
var advancedQueries = []string{
	// outer joins (orders reference customers 400..449 that do not exist)
	`SELECT c_id, count(o_id) FROM customers LEFT JOIN orders ON o_cust = c_id GROUP BY c_id`,
	`SELECT o_cust, c_name FROM orders LEFT JOIN customers ON o_cust = c_id WHERE c_name IS NULL ORDER BY o_cust LIMIT 20`,
	`SELECT count(*), count(c_id), count(o_id) FROM orders RIGHT JOIN customers ON o_cust = c_id AND o_day < 3`,
	`SELECT count(*), count(c_id), count(o_id), sum(o_qty) FROM customers FULL OUTER JOIN orders ON o_cust = c_id AND o_status = 'paid'`,
	`SELECT c_region, r_zone, count(*) FROM customers FULL JOIN regions ON c_region = r_name GROUP BY c_region, r_zone`,
	`SELECT c_name, o_id FROM customers LEFT JOIN orders ON o_cust = c_id AND o_amount > c_tier * 300 WHERE c_tier = 3 ORDER BY c_name, o_id`,
	`SELECT r_zone, count(o_id) FROM regions LEFT JOIN customers ON c_region = r_name LEFT JOIN orders ON o_cust = c_id AND o_day = 5 GROUP BY r_zone`,
	`SELECT count(*) FROM customers c LEFT JOIN orders o ON o.o_cust = c.c_id JOIN regions r ON c.c_region = r.r_name`,
	`SELECT count(*) FROM customers LEFT JOIN orders ON c_tier > o_qty AND o_day = 7`,
	// subqueries
	`SELECT count(*) FROM orders WHERE o_cust IN (SELECT c_id FROM customers WHERE c_tier = 2)`,
	`SELECT count(*) FROM orders WHERE o_cust NOT IN (SELECT c_id FROM customers WHERE c_region = 'north')`,
	`SELECT count(*) FROM customers WHERE c_region NOT IN (SELECT r_name FROM regions WHERE r_zone = 'z1')`,
	`SELECT count(*) FROM customers WHERE c_region NOT IN (SELECT c_region FROM customers WHERE c_tier = 0)`,
	`SELECT c_name FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.o_cust = c.c_id AND o.o_amount > 990) ORDER BY c_name`,
	`SELECT count(*) FROM customers c WHERE NOT EXISTS (SELECT * FROM orders o WHERE o.o_cust = c.c_id AND o.o_day < 30)`,
	`SELECT c_id, c_tier FROM customers c WHERE c_tier < (SELECT avg(o_qty) FROM orders o WHERE o.o_cust = c.c_id) - 3 ORDER BY c_id`,
	`SELECT c_id, (SELECT count(*) FROM orders o WHERE o.o_cust = c.c_id AND o.o_day < 10) AS n FROM customers c ORDER BY c_id`,
	`SELECT c_id, (SELECT max(o_amount) FROM orders WHERE o_cust = c_id) FROM customers WHERE c_id < 40 ORDER BY 1`,
	`SELECT o_id FROM orders WHERE o_amount > (SELECT avg(o_amount) * 1.9 FROM orders) ORDER BY o_id`,
	`SELECT o_status, count(*) FROM orders GROUP BY o_status HAVING count(*) > (SELECT count(*) / 5 FROM orders)`,
	`SELECT c_id, (SELECT r_zone FROM regions WHERE r_name = c_region) z FROM customers ORDER BY c_id`,
	`SELECT count(*) FROM orders o WHERE o.o_qty IN (SELECT c.c_tier FROM customers c WHERE c.c_id = o.o_cust)`,
	`SELECT count(*) FROM customers c WHERE c.c_tier NOT IN (SELECT o.o_qty FROM orders o WHERE o.o_cust = c.c_id)`,
	`SELECT c_id, EXISTS (SELECT 1 FROM orders WHERE o_cust = c_id AND o_qty = 9) AS has9, c_tier IN (SELECT o_qty FROM orders WHERE o_day = 1) AS q FROM customers ORDER BY c_id`,
	`SELECT count(*) FROM orders WHERE o_cust IN (SELECT c_id FROM customers WHERE c_tier = 1) OR o_qty = 9`,
	`SELECT count(*) FROM customers WHERE EXISTS (SELECT 1 FROM regions WHERE r_zone = 'z3')`,
	`SELECT count(*) FROM customers WHERE c_tier = (SELECT max(c_tier) FROM customers)`,
	// general decorrelation: references two levels out, outer columns
	// outside WHERE, LIMIT / GROUP BY / windows / DISTINCT in correlated
	// subqueries, non-equality correlation, subqueries above an aggregation
	`SELECT c_id FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.o_cust = c.c_id AND EXISTS (SELECT 1 FROM regions r WHERE r.r_name = c.c_region AND r.r_zone = 'z1')) ORDER BY c_id`,
	`SELECT c_id, (SELECT count(*) FROM orders o WHERE o.o_cust = c.c_id AND o.o_qty > (SELECT avg(o2.o_qty) FROM orders o2 WHERE o2.o_cust = c.c_id AND o2.o_day < o.o_day)) FROM customers c WHERE c_id < 60 ORDER BY 1`,
	`SELECT c_id, (SELECT max(o_amount) + c.c_tier FROM orders WHERE o_cust = c.c_id) FROM customers c ORDER BY 1`,
	`SELECT c_id, (SELECT r_zone || c.c_name FROM regions WHERE r_name = c.c_region) FROM customers c ORDER BY 1`,
	`SELECT c_id, (SELECT o_id FROM orders WHERE o_cust = c_id ORDER BY o_amount DESC, o_id LIMIT 1) top FROM customers ORDER BY 1`,
	`SELECT count(*) FROM customers c WHERE c.c_tier IN (SELECT o_qty FROM orders o WHERE o.o_cust = c.c_id ORDER BY o_day LIMIT 2)`,
	`SELECT c_id FROM customers c WHERE EXISTS (SELECT o_status FROM orders o WHERE o.o_cust = c.c_id GROUP BY o_status HAVING count(*) > 3) ORDER BY 1`,
	`SELECT count(*) FROM customers c WHERE c.c_tier IN (SELECT count(*) FROM orders o WHERE o.o_cust = c.c_id GROUP BY o.o_status)`,
	`SELECT c_id, (SELECT count(*) FROM orders o WHERE o.o_cust = c.c_id AND o.o_qty > c.c_tier) FROM customers c ORDER BY 1`,
	`SELECT c_id, (SELECT sum(o_qty) FROM orders WHERE o_day < c_tier) FROM customers ORDER BY 1`,
	`SELECT c_id, (SELECT count(o_id) FROM regions r LEFT JOIN orders o ON o.o_cust = c.c_id AND o.o_day < 50 WHERE r.r_name = c.c_region) FROM customers c ORDER BY 1`,
	`SELECT c_region, count(*), (SELECT r_zone FROM regions WHERE r_name = c_region) FROM customers GROUP BY c_region ORDER BY 1`,
	`SELECT o_status, (SELECT count(*) FROM orders o2 WHERE o2.o_status = o.o_status AND o2.o_day < 10) FROM orders o GROUP BY o_status`,
	`SELECT o_cust FROM orders o GROUP BY o_cust HAVING count(*) > (SELECT c_tier FROM customers WHERE c_id = o.o_cust) * 3 ORDER BY 1`,
	`SELECT o_cust, count(*) FROM orders GROUP BY o_cust HAVING EXISTS (SELECT 1 FROM customers WHERE c_id = o_cust AND c_tier = 2) ORDER BY 1`,
	`SELECT count(*) FROM customers c WHERE EXISTS (SELECT count(*) FROM orders o WHERE o.o_cust = c.c_id)`,
	`SELECT count(*) FROM customers c WHERE NOT EXISTS (SELECT max(o_qty) FROM orders o WHERE o.o_cust = c.c_id HAVING max(o_qty) > 8)`,
	`SELECT c_id, (SELECT count(*) FROM orders o WHERE o.o_cust = c.c_id HAVING count(*) > 20) FROM customers c ORDER BY 1`,
	`SELECT c_id FROM customers c WHERE 2 IN (SELECT row_number() OVER (ORDER BY o_amount, o_id) FROM orders o WHERE o.o_cust = c.c_id AND o.o_qty > 5) ORDER BY 1`,
	`SELECT count(*) FROM customers c WHERE c.c_tier IN (SELECT DISTINCT o_qty - c.c_tier FROM orders o WHERE o.o_cust = c.c_id)`,
	`SELECT c_id, (SELECT count(*) FROM customers c2 WHERE c2.c_region = c.c_region OR (c2.c_region IS NULL AND c.c_region IS NULL)) FROM customers c WHERE c_id < 100 ORDER BY 1`,
	// derived tables and CTEs
	`SELECT t.c_region, t.n FROM (SELECT c_region, count(*) n FROM customers GROUP BY c_region) t WHERE t.n > 70 ORDER BY 1`,
	`WITH big AS (SELECT o_cust, sum(o_amount) s FROM orders GROUP BY o_cust) SELECT c_name, s FROM customers JOIN big ON o_cust = c_id WHERE s > 15000 ORDER BY s DESC LIMIT 10`,
	`WITH a AS (SELECT o_status st, count(*) n FROM orders GROUP BY o_status), b AS (SELECT max(n) m FROM a) SELECT st FROM a, b WHERE n = m`,
	`WITH t (k, v) AS (SELECT o_cust, o_qty FROM orders WHERE o_day < 20) SELECT k, sum(v) FROM t GROUP BY k ORDER BY k LIMIT 15`,
	`SELECT x.c, y.c FROM (SELECT count(*) c FROM orders) x CROSS JOIN (SELECT count(*) c FROM customers) y`,
	`SELECT s.o_status, s.total, r.cnt FROM (SELECT o_status, sum(o_qty) total FROM orders GROUP BY o_status) s JOIN (SELECT o_status, count(*) cnt FROM orders WHERE o_day < 100 GROUP BY o_status) r ON s.o_status = r.o_status`,
	`SELECT count(*) FROM orders JOIN (SELECT c_id FROM customers WHERE c_tier = 3 ORDER BY c_id LIMIT 30) top ON o_cust = top.c_id`,
	// window functions
	`SELECT o_id, o_cust, row_number() OVER (PARTITION BY o_cust ORDER BY o_day, o_id) rn FROM orders WHERE o_cust < 20`,
	`SELECT o_id, rank() OVER (PARTITION BY o_cust ORDER BY o_qty DESC) r, dense_rank() OVER (PARTITION BY o_cust ORDER BY o_qty DESC) d FROM orders WHERE o_cust BETWEEN 5 AND 30`,
	`SELECT o_id, sum(o_amount) OVER (PARTITION BY o_cust ORDER BY o_day, o_id) running, count(*) OVER (PARTITION BY o_cust) n FROM orders WHERE o_cust < 50`,
	`SELECT o_id, avg(o_qty) OVER (PARTITION BY o_cust ORDER BY o_day, o_id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) m FROM orders WHERE o_cust < 60`,
	`SELECT o_id, lag(o_amount) OVER (PARTITION BY o_cust ORDER BY o_id) p, lead(o_day, 2, -1) OVER (PARTITION BY o_cust ORDER BY o_id) nx FROM orders WHERE o_cust < 25`,
	`SELECT o_id, first_value(o_id) OVER (PARTITION BY o_cust ORDER BY o_amount, o_id) f, last_value(o_id) OVER (PARTITION BY o_cust ORDER BY o_day ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) l FROM orders WHERE o_cust < 30`,
	`SELECT o_id, min(o_amount) OVER (PARTITION BY o_status ORDER BY o_day RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) mn, max(o_qty) OVER (PARTITION BY o_cust ORDER BY o_id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) mx FROM orders WHERE o_cust < 40`,
	`SELECT o_id, ntile(4) OVER (PARTITION BY o_cust ORDER BY o_id) q, percent_rank() OVER (PARTITION BY o_cust ORDER BY o_qty) pr, cume_dist() OVER (PARTITION BY o_cust ORDER BY o_qty) cd FROM orders WHERE o_cust < 30`,
	`SELECT c_region, count(*) n, rank() OVER (ORDER BY count(*) DESC) r, sum(count(*)) OVER () total FROM customers GROUP BY c_region ORDER BY r, c_region`,
	`SELECT o_status, o_day, sum(o_qty) s, sum(sum(o_qty)) OVER (PARTITION BY o_status ORDER BY o_day) cum FROM orders WHERE o_day < 15 GROUP BY o_status, o_day`,
	`SELECT * FROM (SELECT o_cust, o_id, row_number() OVER (PARTITION BY o_cust ORDER BY o_amount DESC, o_id) rn FROM orders) t WHERE rn <= 2 AND o_cust < 100 ORDER BY o_cust, rn`,
	`SELECT c_id, c_tier, row_number() OVER (ORDER BY c_tier, c_id) FROM customers ORDER BY 3 LIMIT 50`,
	// RANGE frames with offsets (o_amount has NULLs)
	`SELECT o_id, sum(o_qty) OVER (PARTITION BY o_cust ORDER BY o_day RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) s, count(*) OVER (PARTITION BY o_cust ORDER BY o_day RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) c FROM orders WHERE o_cust < 40`,
	`SELECT o_id, count(o_id) OVER (PARTITION BY o_status ORDER BY o_amount DESC RANGE BETWEEN 10 PRECEDING AND 5 FOLLOWING) c, max(o_id) OVER (PARTITION BY o_status ORDER BY o_amount RANGE BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) m FROM orders WHERE o_cust < 30`,
	`SELECT o_id, avg(o_amount) OVER (ORDER BY o_day DESC RANGE 5 PRECEDING) a, first_value(o_id) OVER (PARTITION BY o_cust ORDER BY o_day RANGE BETWEEN 4 PRECEDING AND 2 PRECEDING) f FROM orders WHERE o_cust < 20`,
	// DISTINCT aggregates
	`SELECT count(DISTINCT o_cust), count(DISTINCT o_status), sum(DISTINCT o_qty), avg(DISTINCT o_qty) FROM orders`,
	`SELECT o_status, count(DISTINCT o_cust), count(*), sum(o_qty) FROM orders GROUP BY o_status`,
	`SELECT c_region, count(DISTINCT o_cust) FROM orders JOIN customers ON o_cust = c_id GROUP BY c_region HAVING count(DISTINCT o_cust) > 50`,
	`SELECT o_day % 10 d, count(DISTINCT o_amount), sum(DISTINCT o_amount), max(DISTINCT o_qty) FROM orders GROUP BY 1`,
}

func TestAdvancedSQLMatchesReference(t *testing.T) {
	for _, workers := range []int{1, 3} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			f := newFixture(t, workers)
			f.cacheRef = true
			for _, q := range advancedQueries {
				f.check(q)
			}
			f.exec(`SET join_reorder = off`)
			f.exec(`SET result_cache = off`)
			for _, q := range advancedQueries {
				f.check(q)
			}
		})
	}
}

func TestAdvancedSQLSpillAndAnalyze(t *testing.T) {
	f := newFixture(t, 2)
	f.cacheRef = true
	f.exec(`ANALYZE`)
	f.exec(`SET result_cache = off`)
	f.exec(`SET query_memory = 20000`)
	for _, q := range advancedQueries {
		f.check(q)
	}
}

func TestAdvancedSQLErrors(t *testing.T) {
	f := newFixture(t, 2)
	for q, want := range map[string]string{
		`SELECT (SELECT o_id FROM orders) FROM customers`:                                  "more than one row",
		`SELECT c_id, (SELECT o_id FROM orders WHERE o_cust = c_id) FROM customers`:        "more than one row",
		`SELECT c_id FROM customers WHERE c_id IN (SELECT o_id, o_cust FROM orders)`:       "too many columns",
		`SELECT row_number() OVER () FROM customers WHERE rank() OVER (ORDER BY c_id) > 1`: "not allowed",
		`SELECT sum(c_id) OVER (ORDER BY c_region RANGE 1 PRECEDING) FROM customers`:       "numeric ORDER BY",
		`SELECT sum(c_id) OVER (ORDER BY c_tier, c_id RANGE 1 PRECEDING) FROM customers`:   "exactly one ORDER BY",
		`SELECT * FROM (SELECT 1)`: "alias",
		`SELECT c_id, (SELECT count(*) FROM orders o RIGHT JOIN regions r ON o.o_cust = c.c_id) FROM customers c`:      "RIGHT or FULL JOIN",
		`SELECT o_day % 7, (SELECT count(*) FROM orders o2 WHERE o2.o_qty = o.o_qty) FROM orders o GROUP BY o_day % 7`: "ungrouped column",
	} {
		_, err := f.s.Query(context.Background(), q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want error containing %q", q, err, want)
		}
	}
	r := f.exec(`EXPLAIN SELECT count(*) FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.o_cust = c.c_id)`)
	if !strings.Contains(r.Format(), "HashJoin ANTI") {
		t.Fatalf("plan:\n%s", r.Format())
	}
	r = f.exec(`EXPLAIN SELECT count(*) FROM orders WHERE o_cust NOT IN (SELECT c_id FROM customers)`)
	if !strings.Contains(r.Format(), "MARK (null-aware)") {
		t.Fatalf("plan:\n%s", r.Format())
	}
}
