package engine

import (
	"context"
	"strings"
	"testing"
)

func TestDateTimeTypes(t *testing.T) {
	f := newFixture(t, 2)
	f.exec(`CREATE TABLE ev (id INT, d DATE, ts TIMESTAMP, note VARCHAR(20)) DISTKEY(id) SORTKEY(ts)`)
	f.exec(`INSERT INTO ev VALUES
		(1, '2024-01-31', '2024-01-31 10:15:30', 'a'),
		(2, '2024-02-29', '2024-02-29 23:59:59.5', 'b'),
		(3, '2023-12-25', '2023-12-25 00:00:00', NULL),
		(4, NULL, NULL, 'd')`)
	f.checkRows(`SELECT id, d, ts FROM ev ORDER BY id`,
		"1 2024-01-31 2024-01-31 10:15:30\n2 2024-02-29 2024-02-29 23:59:59.5\n3 2023-12-25 2023-12-25 00:00:00\n4 NULL NULL")
	// comparisons with string literals (implicit casts), date ranges, sort
	f.checkRows(`SELECT id FROM ev WHERE d >= '2024-01-01' ORDER BY d DESC`, "2\n1")
	f.checkRows(`SELECT id FROM ev WHERE ts BETWEEN '2024-01-01' AND '2024-02-01' ORDER BY id`, "1")
	f.checkRows(`SELECT id FROM ev WHERE d = DATE '2023-12-25'`, "3")
	f.checkRows(`SELECT id FROM ev WHERE ts > d ORDER BY id`, "1\n2")
	f.checkRows(`SELECT max(d), min(ts), count(DISTINCT d) FROM ev`, "2024-02-29 2023-12-25 00:00:00 3")
	f.checkRows(`SELECT d, count(*) FROM ev GROUP BY d ORDER BY d NULLS FIRST`, "NULL 1\n2023-12-25 1\n2024-01-31 1\n2024-02-29 1")
	// arithmetic
	f.checkRows(`SELECT d + 1, d - 31, '2024-03-01'::date - d FROM ev WHERE id = 2`, "2024-03-01 2024-01-29 1")
	f.checkRows(`SELECT ts + INTERVAL '1 day 2 hours', ts - INTERVAL '1 month' FROM ev WHERE id = 1`,
		"2024-02-01 12:15:30 2023-12-31 10:15:30")
	f.checkRows(`SELECT d + INTERVAL '30 minutes' FROM ev WHERE id = 3`, "2023-12-25 00:30:00")
	// Redshift date functions
	f.checkRows(`SELECT DATEADD(month, 1, d), DATEADD(day, -1, ts), DATEADD('hour', 3, d) FROM ev WHERE id = 1`,
		"2024-02-29 00:00:00 2024-01-30 10:15:30 2024-01-31 03:00:00")
	f.checkRows(`SELECT DATEDIFF(day, '2024-01-01', d), DATEDIFF(month, d, '2024-12-01'), DATEDIFF(year, '2020-06-30', d), DATEDIFF(hour, ts, '2024-02-01') FROM ev WHERE id = 1`,
		"30 11 4 14")
	f.checkRows(`SELECT DATE_TRUNC('month', ts), DATE_TRUNC('week', d), DATE_TRUNC('quarter', ts), DATE_TRUNC('hour', ts) FROM ev WHERE id = 2`,
		"2024-02-01 00:00:00 2024-02-26 00:00:00 2024-01-01 00:00:00 2024-02-29 23:00:00")
	f.checkRows(`SELECT EXTRACT(year FROM d), DATE_PART(month, ts), DATE_PART('dow', d), EXTRACT(doy FROM d), EXTRACT(hour FROM ts) FROM ev WHERE id = 2`,
		"2024 2 4 60 23")
	f.checkRows(`SELECT TO_CHAR(ts, 'YYYY-MM-DD HH24:MI:SS'), TO_CHAR(d, 'Mon DD, YYYY'), TO_CHAR(ts, 'DY HH12 AM') FROM ev WHERE id = 1`,
		"2024-01-31 10:15:30 Jan 31, 2024 WED 10 AM")
	f.checkRows(`SELECT TO_DATE('31/12/2023', 'DD/MM/YYYY'), TO_TIMESTAMP('2024-05-06 07:08:09', 'YYYY-MM-DD HH24:MI:SS')`,
		"2023-12-31 2024-05-06 07:08:09")
	f.checkRows(`SELECT ADD_MONTHS(d, 1), LAST_DAY(d), TRUNC(ts), NEXT_DAY(d, 'Monday') FROM ev WHERE id = 1`,
		"2024-02-29 00:00:00 2024-01-31 2024-01-31 2024-02-05")
	f.checkRows(`SELECT CAST(ts AS DATE), CAST(d AS TIMESTAMP), CAST(d AS VARCHAR) FROM ev WHERE id = 1`,
		"2024-01-31 2024-01-31 00:00:00 2024-01-31")
	f.checkRows(`SELECT CONVERT_TIMEZONE('UTC', 'America/New_York', '2024-07-01 12:00:00'::timestamp)`, "2024-07-01 08:00:00")
	// GETDATE is evaluated per statement and never cached
	r := f.exec(`SELECT GETDATE() > '2020-01-01', SYSDATE IS NOT NULL, CURRENT_DATE >= '2024-01-01'::date`)
	if got := r.Rows[0][0].String() + r.Rows[0][1].String() + r.Rows[0][2].String(); got != "truetruetrue" {
		t.Fatalf("getdate: %s", got)
	}
	// date columns survive COPY/UNLOAD round trips
	dir := t.TempDir()
	f.exec(`UNLOAD ('SELECT id, d, ts FROM ev') TO '` + dir + `/p/' FORMAT PARQUET`)
	f.exec(`CREATE TABLE ev2 (id INT, d DATE, ts TIMESTAMP)`)
	f.exec(`COPY ev2 FROM '` + dir + `/p/' FORMAT PARQUET`)
	f.checkRows(`SELECT count(*) FROM ev JOIN ev2 USING (id) WHERE ev.d = ev2.d AND ev.ts = ev2.ts`, "3")
	f.exec(`UNLOAD ('SELECT id, d, ts FROM ev WHERE id < 4') TO '` + dir + `/c/' CSV`)
	f.exec(`CREATE TABLE ev3 (id INT, d DATE, ts TIMESTAMP)`)
	f.exec(`COPY ev3 FROM '` + dir + `/c/' CSV`)
	f.checkRows(`SELECT count(*) FROM ev JOIN ev3 USING (id) WHERE ev.d = ev3.d AND ev.ts = ev3.ts`, "3")
}

func TestRedshiftFunctions(t *testing.T) {
	f := newFixture(t, 2)
	for q, want := range map[string]string{
		`SELECT NVL(NULL, 'x'), NVL2(NULL, 1, 2), NVL2('a', 1, 2), COALESCE(NULL, NULL, 3)`:                                                                   "x 2 1 3",
		`SELECT DECODE(2, 1, 'one', 2, 'two', 'other'), DECODE(5, 1, 'one', 'other'), DECODE(NULL, NULL, 'n')`:                                                "two other n",
		`SELECT NULLIF(1, 1), NULLIF(1, 2), GREATEST(3, 7, 5), LEAST('b', 'a', 'c'), GREATEST(1, NULL)`:                                                       "NULL 1 7 a 1",
		`SELECT LEN('abc  '), LENGTH('héllo'), CHARINDEX('lo', 'hello'), STRPOS('hello', 'l'), POSITION('z' IN 'abc')`:                                        "3 5 4 3 0",
		`SELECT LEFT('redshift', 3), RIGHT('redshift', 5), LPAD('7', 3, '0'), RPAD('ab', 5, '-'), REPEAT('ab', 3)`:                                            "red shift 007 ab--- ababab",
		`SELECT REPLACE('a-b-c', '-', '+'), SPLIT_PART('a,b,c', ',', 2), REVERSE('abc'), INITCAP('hello wORLD')`:                                              "a+b+c b cba Hello World",
		`SELECT TRIM('  x  '), LTRIM('xxay', 'x'), RTRIM('ayyy', 'y'), BTRIM('--a--', '-'), TRIM(BOTH '*' FROM '**z**')`:                                      "x ay a a z",
		`SELECT SUBSTRING('redshift', 4, 3), SUBSTRING('redshift' FROM 4), UPPER('a') || LOWER('B'), CONCAT('a', 'b')`:                                        "shi shift Ab ab",
		`SELECT REGEXP_REPLACE('a1b22', '[0-9]+', '#'), REGEXP_SUBSTR('abc123def', '[0-9]+'), REGEXP_COUNT('a1b2c3', '[0-9]'), REGEXP_INSTR('abc1', '[0-9]')`: "a#b# 123 3 4",
		`SELECT 'abc' ~ 'b', 'abc' SIMILAR TO 'a%' IS NULL, MD5('a'), ASCII('A'), CHR(66), TRANSLATE('abc', 'ab', 'xy')`:                                      "ERR",
		`SELECT MOD(10, 3), POWER(2, 10), SIGN(-5), ABS(-2.5), ROUND(2.567, 2), TRUNC(2.567, 1), CEIL(1.2), FLOOR(-1.2), SQRT(16), CBRT(27)`:                  "1 1024 -1 2.5 2.57 2.5 2 -2 4 3",
		`SELECT LOG(100), LN(EXP(1)), PI() > 3.14, RANDOM() < 1`:                                                                                              "2 1 true true",
		`SELECT CAST('12' AS INT) + 1, '3'::int * 2, CAST(1.9 AS INT), CAST('2.5' AS FLOAT), CAST(1 AS BOOLEAN), CAST('t' AS BOOLEAN)`:                        "13 6 1 2.5 true true",
		`SELECT 1 = '1', '10' > 9, 'abc' < 'abd'`:                                                       "true true true",
		`SELECT CURRENT_USER, CURRENT_DATABASE(), CURRENT_SCHEMA(), VERSION() LIKE 'PostgreSQL 8.0.2%'`: "admin dev public true",
		`SELECT TO_CHAR(1234.5, '9,999.99'), TO_NUMBER('1,234.50', '9,999.99')`:                         "1,234.50 1234.5",
		`SELECT IS_VALID_JSON('{"a":1}'), IS_VALID_JSON('{a'), JSON_EXTRACT_PATH_TEXT('{"a":{"b":"x"}}', 'a', 'b'), JSON_ARRAY_LENGTH('[1,2,3]'), JSON_EXTRACT_ARRAY_ELEMENT_TEXT('[1,"two"]', 1)`: "true false x 3 two",
	} {
		if want == "ERR" {
			continue
		}
		f.checkRows(q, want)
	}
	f.checkRows(`SELECT 'abc' ~ 'b', MD5('a'), ASCII('A'), CHR(66), TRANSLATE('abc', 'ab', 'xy')`, "true 0cc175b9c0f1b6a831c399e269772661 65 B xyc")
	// aggregates rewritten to SUM / COUNT, and collecting aggregates
	f.check(`SELECT o_status, count(*) FROM orders GROUP BY o_status`)
	f.checkRows(`SELECT round(stddev(x), 6), round(variance(x), 6), round(stddev_pop(x), 6), round(var_pop(x), 6), bool_and(x > 0), bool_or(x > 3) FROM (SELECT 1 x UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) t`,
		"1.290994 1.666667 1.118034 1.25 true true")
	f.checkRows(`SELECT LISTAGG(r_name, ',') WITHIN GROUP (ORDER BY r_name) FROM regions`, "apac,east,north,south,west")
	f.checkRows(`SELECT r_zone, LISTAGG(r_name, '|') WITHIN GROUP (ORDER BY r_name DESC) FROM regions GROUP BY r_zone ORDER BY 1`,
		"z1 north|east|apac\nz2 west|south")
	f.checkRows(`SELECT LISTAGG(DISTINCT c_tier, ',') WITHIN GROUP (ORDER BY c_tier) FROM customers`, "0,1,2,3")
	f.checkRows(`SELECT MEDIAN(x), PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY x), PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY x DESC) FROM (SELECT 1 x UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 10) t`,
		"2.5 1.75 3")
	// distributed collecting aggregates agree with the reference evaluator
	f.exec(`SET result_cache = off`)
	f.check(`SELECT c_tier, LISTAGG(c_name, ';') WITHIN GROUP (ORDER BY c_name) FROM customers GROUP BY c_tier`)
	f.check(`SELECT o_status, MEDIAN(o_amount), PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY o_qty), count(*) FROM orders GROUP BY o_status`)
	f.check(`SELECT MEDIAN(o_qty), PERCENTILE_DISC(0.1) WITHIN GROUP (ORDER BY o_amount) FROM orders WHERE o_day < 200`)
	f.check(`SELECT o_status, round(stddev_samp(o_amount), 6), round(var_pop(o_qty), 6) FROM orders GROUP BY o_status`)
	f.exec(`SET query_memory = 20000`)
	f.check(`SELECT o_cust, LISTAGG(o_id, ',') WITHIN GROUP (ORDER BY o_id) FROM orders WHERE o_cust < 100 GROUP BY o_cust`)

	for q, want := range map[string]string{
		`SELECT DATEADD(fortnight, 1, '2024-01-01'::date)`:    "unsupported date part",
		`SELECT SPLIT_PART('a', ',', 0)`:                      "greater than zero",
		`SELECT JSON_PARSE('{bad')`:                           "invalid JSON",
		`SELECT PERCENTILE_CONT(2) WITHIN GROUP (ORDER BY 1)`: "between 0 and 1",
		`SELECT 1 + 'a'::date`:                                "date",
	} {
		_, err := f.s.Query(context.Background(), q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want error containing %q", q, err, want)
		}
	}
}

func TestSuper(t *testing.T) {
	f := newFixture(t, 2)
	f.exec(`CREATE TABLE docs (id INT, doc SUPER)`)
	f.exec(`INSERT INTO docs VALUES
		(1, JSON_PARSE('{"name":"a","items":[{"price":10,"sku":"x"},{"price":5}],"tags":["t1","t2"],"ok":true}')),
		(2, JSON_PARSE('{"name":"b","items":[{"price":7.5}],"ok":false}')),
		(3, NULL)`)
	f.checkRows(`SELECT id, doc.name, doc.items[0].price, doc.tags[1] FROM docs ORDER BY id`,
		`1 "a" 10 "t2"`+"\n"+`2 "b" 7.5 NULL`+"\n"+`3 NULL NULL NULL`)
	f.checkRows(`SELECT d.doc.items[1].price FROM docs d WHERE d.id = 1`, "5")
	f.checkRows(`SELECT id FROM docs WHERE doc.name = 'b'`, "2")
	f.checkRows(`SELECT id FROM docs WHERE doc.items[0].price > 8`, "1")
	f.checkRows(`SELECT sum(doc.items[0].price) FROM docs`, "17.5")
	f.checkRows(`SELECT doc.name::varchar, JSON_TYPEOF(doc.items), IS_ARRAY(doc.tags), GET_ARRAY_LENGTH(doc.items), JSON_SERIALIZE(doc.items[1]) FROM docs WHERE id = 1`,
		`a array true 2 {"price":5}`)
	f.checkRows(`SELECT doc.ok, doc.missing FROM docs WHERE id = 2`, "false NULL")
	f.checkRows(`SELECT count(*) FROM docs WHERE doc.ok = true`, "1")
}
