package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestDecimal: NUMERIC / DECIMAL values are exact 128-bit fixed point with
// Redshift's result precision and scale rules.
func TestDecimal(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	want := func(q, w string) {
		t.Helper()
		if got := rsRows(t, s, q); got != w {
			t.Errorf("%s\n got %s\nwant %s", q, got, w)
		}
	}
	fails := func(q, msg string) {
		t.Helper()
		_, err := s.Execute(t.Context(), q)
		if err == nil || !strings.Contains(err.Error(), msg) {
			t.Errorf("%s: want error %q, got %v", q, msg, err)
		}
	}

	// literals and arithmetic: exact, with Redshift's scales
	want(`select 0.1 + 0.2, 0.1 + 0.2 = 0.3, 1.0 / 3, 10 / 4.0, 2.50 * 4, 7 % 2.5, -1.5`,
		"0.3,true,0.3333,2.5000,10.00,2.0,-1.5")
	want(`select 12345678901234567.89 * 100, 99999999999999999999999999999999999999 - 1`,
		"1234567890123456789.00,99999999999999999999999999999999999998")
	want(`select 1.5::int, 2.5::bigint, -2.5::int, 1.239::numeric(5,2), 1.5::float, '12.345'::decimal(6,1), 2.5::numeric`,
		"2,3,-3,1.24,1.5,12.3,3")
	want(`select round(2.345, 2), round(2.5), trunc(2.789, 1), ceil(1.2), floor(-1.2), abs(-1.25), mod(7.5, 2), sign(-0.5)`,
		"2.35,3,2.7,2,-2,1.25,1.5,-1")
	fails(`select 1.5 / 0`, "division by zero")
	fails(`select 99999999999999999999999999999999999999 + 1`, "Numeric data overflow")
	fails(`select 123.456::numeric(4,2)`, "Numeric data overflow")

	// columns
	rsExec(t, s, `create table d (id int, a numeric(10,2), b decimal(38,10), c int, f float)`,
		`insert into d values (1, 1.25, 0.1, 2, 0.5), (2, 2.505, 1234567890123456789012345678.0123456789, 3, 1.5), (3, null, -0.0000000001, 4, 2.5)`)
	want(`select id, a, b from d order by id`,
		"1,1.25,0.1000000000;2,2.51,1234567890123456789012345678.0123456789;3,NULL,-0.0000000001")
	want(`select a + c, a * c, a / c, a * f from d where id = 1`, "3.25,2.50,0.6250000000000,0.625")
	want(`select sum(a), avg(a), min(a), max(a), sum(b), count(distinct a), sum(distinct a) from d`,
		"3.76,1.88,1.25,2.51,1234567890123456789012345678.1123456788,2,3.76")
	// AVG of an integer is a BIGINT, the quotient truncated
	want(`select avg(c), avg(id) filter (where id < 3), avg(distinct c), avg(f) from d`, "3,1,3,1.5")
	want(`select avg(id) over (order by id rows between current row and 1 following) from d order by id`, "1;2;3")
	want(`select sum(a) over (order by id rows unbounded preceding), avg(a) over () from d order by id`,
		"1.25,1.88;3.76,1.88;3.76,1.88")
	want(`select id from d where a > 1.3 and a < 3 and b > 1e3`, "2")
	want(`select id from d where a in (1.250, 9) or b = 0.1`, "1")
	want(`select x.id, y.id from d x join d y on x.a = y.c - 0.75 order by 1`, "1,1")
	want(`select a from d union select 1.5 order by 1`, "1.25;1.50;2.51;NULL")
	want(`select a, count(*) from d group by a order by a nulls first`, "NULL,1;1.25,1;2.51,1")
	fails(`insert into d (id, a) values (9, 123456789.5)`, "Numeric data overflow")
	fails(`update d set a = a * 1000000000 where id = 1`, "Numeric data overflow")

	// division by zero is an error for every numeric type; CASE and AND
	// evaluate a guarded division only where the guard holds
	fails(`select 1 / 0`, "division by zero")
	fails(`select 7 % 0`, "division by zero")
	fails(`select 1.5::float / 0`, "division by zero")
	fails(`select c / (id - 1) from d`, "division by zero")
	want(`select id, case when id - 1 <> 0 then 10 / (id - 1) else -1 end, nullif(id - 1, 0) from d order by id`, "1,-1,NULL;2,10,1;3,5,2")
	want(`select count(*) from d where id - 1 <> 0 and 10 / (id - 1) > 6`, "1")
	want(`select stddev_samp(c), var_pop(c) from d where id = 1`, "NULL,0")

	// declared types in the catalog and CTAS
	rsExec(t, s, `create table d2 as select a * 2 as a2, sum(b) as sb from d group by a`)
	want(`select column_name, data_type, numeric_precision, numeric_scale from information_schema.columns
		where table_name = 'd2' order by ordinal_position`, "a2,numeric,12,2;sb,numeric,38,10")

	// stored procedures keep the variables' scale
	rsExec(t, s, `create procedure p_dec(x numeric(10,3), inout y numeric(12,4)) as $$
declare z numeric(10,3);
begin
  z := x * 2;
  y := z + 0.0005;
end $$ language plpgsql`)
	want(`call p_dec(1.2345, 0)`, "2.4705") // x rounds to 1.235

	// COPY / UNLOAD / Parquet round trips stay exact
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "d.csv"), []byte("1,12.345,99999999999999999999.99\n2,-0.005,1e2\n"), 0o644)
	rsExec(t, s, `create table dc (id int, a numeric(8,2), b numeric(22,2))`,
		`copy dc from '`+dir+`/d.csv' csv`)
	want(`select id, a, b from dc order by id`, "1,12.35,99999999999999999999.99;2,-0.01,100.00")
	rsExec(t, s, `unload ('select * from dc') to '`+dir+`/pq_' format as parquet parallel off`,
		`create table dp (id int, a numeric(8,2), b numeric(22,2))`,
		`copy dp from '`+dir+`/pq_' format as parquet`)
	want(`select id, a, b from dp order by id`, "1,12.35,99999999999999999999.99;2,-0.01,100.00")
	rsExec(t, s, `unload ('select * from dc order by id') to '`+dir+`/js_' format as json parallel off`)
	js, _ := filepath.Glob(filepath.Join(dir, "js_*"))
	if len(js) == 1 {
		b, _ := os.ReadFile(js[0])
		if !strings.Contains(string(b), `"b":99999999999999999999.99`) {
			t.Errorf("JSON unload: %s", b)
		}
	} else {
		t.Errorf("JSON unload files: %v", js)
	}
}
