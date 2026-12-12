package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// rsRows runs q and renders its rows as "a,b;c,d".
func rsRows(t *testing.T, s *Session, q string) string {
	t.Helper()
	rs, err := s.Execute(context.Background(), q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	r := rs[len(rs)-1]
	var out []string
	for _, row := range r.Rows {
		var f []string
		for _, v := range row {
			if v.Null {
				f = append(f, "NULL")
			} else {
				f = append(f, fmt.Sprint(v.String()))
			}
		}
		out = append(out, strings.Join(f, ","))
	}
	return strings.Join(out, ";")
}

func rsExec(t *testing.T, s *Session, qs ...string) {
	t.Helper()
	for _, q := range qs {
		if _, err := s.Execute(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func TestAlterTableAndSchemas(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create table a (id int, v varchar(10)) distkey(id) sortkey(id)`,
		`insert into a values (1, 'x'), (2, 'y')`,
		`alter table a add column n int default 7`,
		`alter table a rename column v to w`,
		`alter table a alter column n set default 9`,
		`insert into a (id, w) values (3, 'z')`,
	)
	if got := rsRows(t, s, `select id, w, n from a order by id`); got != "1,x,7;2,y,7;3,z,9" {
		t.Fatalf("after add/rename: %s", got)
	}
	rsExec(t, s, `alter table a drop column n`, `alter table a rename to b`, `alter table b alter diststyle all`, `alter table b alter sortkey (w)`)
	if got := rsRows(t, s, `select * from b order by id`); got != "1,x;2,y;3,z" {
		t.Fatalf("after drop: %s", got)
	}
	if _, err := s.Execute(context.Background(), `select * from a`); err == nil {
		t.Fatal("old name still resolves")
	}
	// APPEND moves the rows and empties the source.
	rsExec(t, s, `create table c (like b)`, `insert into c values (4, 'q')`, `alter table b append from c`)
	if got := rsRows(t, s, `select count(*), (select count(*) from c) from b`); got != "4,0" {
		t.Fatalf("append: %s", got)
	}
	rsExec(t, s, `truncate b`, `comment on table c is 'hello'`, `comment on column c.w is 'col'`)
	if got := rsRows(t, s, `select count(*) from b`); got != "0" {
		t.Fatalf("truncate: %s", got)
	}
	// Schemas and search_path.
	rsExec(t, s,
		`create schema sales`,
		`create table sales.t (k int)`,
		`insert into sales.t values (5)`,
		`set search_path to sales, public`,
		`create table u (k int)`,
	)
	if got := rsRows(t, s, `select k from t`); got != "5" {
		t.Fatalf("search_path: %s", got)
	}
	if got := rsRows(t, s, `select count(*) from sales.u`); got != "0" {
		t.Fatalf("create in first schema: %s", got)
	}
	rsExec(t, s, `set search_path to public`, `drop schema sales cascade`)
	if _, err := s.Execute(context.Background(), `select * from sales.t`); err == nil {
		t.Fatal("schema table survived DROP SCHEMA CASCADE")
	}
	// SQL UDFs, nested.
	rsExec(t, s,
		`create function f_sq(float) returns float immutable as $$ select $1 * $1 $$ language sql`,
		`create function f_hyp(float, float) returns float immutable as $$ select sqrt(f_sq($1) + f_sq($2)) $$ language sql`,
	)
	if got := rsRows(t, s, `select f_hyp(3, 4), f_sq(id) from b union all select 0, 0`); got != "0,0" {
		t.Fatalf("udf on empty: %s", got)
	}
	if got := rsRows(t, s, `select f_hyp(3, 4)`); got != "5" {
		t.Fatalf("udf: %s", got)
	}
	rsExec(t, s, `drop function f_hyp(float, float)`)
	if _, err := s.Execute(context.Background(), `select f_hyp(3, 4)`); err == nil {
		t.Fatal("dropped function still callable")
	}
}

func TestUpdateFromDeleteUsing(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create table t (id int, v int, s varchar(5))`,
		`insert into t values (1, 10, 'a'), (2, 20, 'b'), (2, 20, 'b'), (3, 30, null)`,
		`create table u (id int, w int)`,
		`insert into u values (2, 5), (3, 7)`,
		`update t set v = t.v + u.w from u where t.id = u.id`,
	)
	if got := rsRows(t, s, `select id, v from t order by id, v`); got != "1,10;2,25;2,25;3,37" {
		t.Fatalf("update from: %s", got)
	}
	rsExec(t, s, `update t x set s = 'z' where x.id in (select id from u where w > 6)`)
	if got := rsRows(t, s, `select id, s from t where s = 'z'`); got != "3,z" {
		t.Fatalf("update with subquery: %s", got)
	}
	rsExec(t, s, `update t set v = (select max(w) from u where u.id = t.id) where id = 2`)
	if got := rsRows(t, s, `select v from t where id = 2`); got != "5;5" {
		t.Fatalf("correlated set: %s", got)
	}
	rsExec(t, s, `delete from t using u where t.id = u.id and u.w = 5`)
	if got := rsRows(t, s, `select id from t order by id`); got != "1;3" {
		t.Fatalf("delete using: %s", got)
	}
	rsExec(t, s, `delete from t where not exists (select 1 from u where u.id = t.id)`)
	if got := rsRows(t, s, `select id from t`); got != "3" {
		t.Fatalf("delete not exists: %s", got)
	}
}

func TestMerge(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create table tgt (id int, v varchar(5))`,
		`insert into tgt values (1, 'a'), (2, 'b')`,
		`create table src (id int, v varchar(5))`,
		`insert into src values (2, 'B'), (3, 'C')`,
		`merge into tgt using src s on tgt.id = s.id when matched then update set v = s.v when not matched then insert (id, v) values (s.id, s.v)`,
	)
	if got := rsRows(t, s, `select id, v from tgt order by id`); got != "1,a;2,B;3,C" {
		t.Fatalf("merge: %s", got)
	}
	rsExec(t, s, `insert into src values (4, 'D')`, `merge into tgt t using src on t.id = src.id when matched then delete when not matched then insert values (src.id, src.v)`)
	if got := rsRows(t, s, `select id, v from tgt order by id`); got != "1,a;4,D" {
		t.Fatalf("merge delete: %s", got)
	}
	rsExec(t, s, `update src set v = lower(v)`, `merge into tgt using src on tgt.id = src.id remove duplicates`)
	if got := rsRows(t, s, `select id, v from tgt order by id`); got != "1,a;2,b;3,c;4,d" {
		t.Fatalf("merge remove duplicates: %s", got)
	}
	rsExec(t, s, `create table dv (id int identity(1,1), s varchar(5) default 'x')`, `insert into dv default values`, `insert into dv default values`)
	if got := rsRows(t, s, `select id, s from dv order by id`); got != "1,x;2,x" {
		t.Fatalf("default values: %s", got)
	}
}

func TestGroupingSets(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s, `create table g (a varchar(3), b varchar(3), x int)`,
		`insert into g values ('p', 'u', 1), ('p', 'v', 2), ('q', 'u', 4)`)
	cases := []struct{ q, want string }{
		{`select a, b, sum(x) from g group by rollup (a, b) order by a nulls last, b nulls last`, "p,u,1;p,v,2;p,NULL,3;q,u,4;q,NULL,4;NULL,NULL,7"},
		{`select a, b, sum(x) as s from g group by cube (a, b) order by a nulls last, b nulls last`, "p,u,1;p,v,2;p,NULL,3;q,u,4;q,NULL,4;NULL,u,5;NULL,v,2;NULL,NULL,7"},
		{`select a, b, count(*) from g group by grouping sets ((a), (b), ()) order by a nulls last, b nulls last`, "p,NULL,2;q,NULL,1;NULL,u,2;NULL,v,1;NULL,NULL,3"},
		{`select a, grouping(a), sum(x) from g group by rollup(a) order by 2, 1`, "p,0,3;q,0,4;NULL,1,7"},
		{`select a, sum(x) from g group by a, rollup(b) having sum(x) > 3 order by 1, 2`, "q,4;q,4"},
		{`select a, grouping(a) from g group by a order by a`, "p,0;q,0"},
	}
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}

func TestQualify(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s, `create table q (g int, x int)`, `insert into q values (1, 5), (1, 7), (2, 3), (2, 9), (2, 1)`)
	cases := []struct{ q, want string }{
		{`select g, x, row_number() over (partition by g order by x desc) as rn from q qualify rn = 1 order by g`, "1,7,1;2,9,1"},
		{`select * from q qualify row_number() over (partition by g order by x) = 1 order by q.g`, "1,5;2,1"},
		{`select g, x from q where x > 1 qualify count(*) over (partition by g) > 1 order by x limit 3`, "2,3;1,5;1,7"},
		{`select g from (select g, x from q qualify x = max(x) over (partition by g)) t order by g`, "1;2"},
	}
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}

func TestNaturalAndOuterPlus(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s, `create table na (id int, a varchar(3))`, `insert into na values (1, 'x'), (2, 'y')`,
		`create table nb (id int, b int)`, `insert into nb values (1, 10), (3, 30)`)
	cases := []struct{ q, want string }{
		{`select * from na natural join nb`, "1,x,10"},
		{`select id, a, b from na natural left join nb order by id`, "1,x,10;2,y,NULL"},
		{`select na.id, b from na, nb where na.id = nb.id(+) order by 1`, "1,10;2,NULL"},
		{`select na.id, b from nb, na where nb.id(+) = na.id and na.a <> 'z' order by 1`, "1,10;2,NULL"},
		{`select na.id, b from na, nb where na.id = nb.id(+) and nb.b(+) > 20 order by 1`, "1,NULL;2,NULL"},
	}
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}

func TestWindowExtras(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s, `create table w (g int, o int, x int)`,
		`insert into w values (1, 1, null), (1, 2, 5), (1, 3, null), (1, 4, 7), (2, 1, 3), (2, 2, null)`)
	cases := []struct{ q, want string }{
		{`select o, first_value(x ignore nulls) over (partition by g order by o rows between unbounded preceding and unbounded following) from w where g = 1 order by o`, "1,5;2,5;3,5;4,5"},
		{`select o, last_value(x ignore nulls) over (partition by g order by o rows between unbounded preceding and current row) from w where g = 1 order by o`, "1,NULL;2,5;3,5;4,7"},
		{`select o, lag(x) ignore nulls over (partition by g order by o) from w where g = 1 order by o`, "1,NULL;2,NULL;3,5;4,5"},
		{`select o, lead(x, 1) ignore nulls over (order by g, o) from w order by g, o`, "1,5;2,7;3,7;4,3;1,NULL;2,NULL"},
		{`select o, nth_value(x, 2) over (partition by g order by o rows between unbounded preceding and unbounded following) from w where g = 1 order by o`, "1,5;2,5;3,5;4,5"},
		{`select o, nth_value(x, 2) from last ignore nulls over (partition by g order by o rows between unbounded preceding and unbounded following) from w where g = 1 order by o`, "1,5;2,5;3,5;4,5"},
		{`select g, o, median(x) over (partition by g) from w order by g, o`, "1,1,6;1,2,6;1,3,6;1,4,6;2,1,3;2,2,3"},
		{`select g, o, listagg(x, '-') within group (order by o desc) over (partition by g) from w order by g, o`, "1,1,7-5;1,2,7-5;1,3,7-5;1,4,7-5;2,1,3;2,2,3"},
		{`select g, percentile_cont(0.5) within group (order by x) over (partition by g) from w where o = 2 order by g`, "1,5;2,NULL"},
		{`select o, sum(x) over (partition by g order by o), median(x) over (partition by g order by o rows unbounded preceding) from w where g = 1 order by o`, "1,NULL,NULL;2,5,5;3,5,5;4,12,6"},
	}
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}

func TestPivot(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s, `create table pv (region varchar(5), quarter varchar(2), amt int)`,
		`insert into pv values ('e', 'q1', 10), ('e', 'q2', 20), ('e', 'q1', 5), ('w', 'q2', 7)`)
	cases := []struct{ q, want string }{
		{`select * from pv pivot (sum(amt) for quarter in ('q1', 'q2')) order by region`, "e,15,20;w,NULL,7"},
		{`select region, q1, q2 from (select region, quarter from pv) pivot (count(*) for quarter in ('q1' as q1, 'q2' as q2)) as p order by region`, "e,2,1;w,0,1"},
		{`select * from (select quarter, amt from pv) pivot (sum(amt) as s, max(amt) as m for quarter in ('q1' as a, 'q2' as b))`, "15,10,27,20"},
		{`select * from (select 1 as id, 10 as a, 20 as b, null::int as c) unpivot (val for col in (a, b, c)) order by col`, "1,a,10;1,b,20"},
		{`select id, col, val from (select 1 as id, 10 as a, null::int as c) unpivot include nulls (val for col in (a as x, c)) order by col`, "1,c,NULL;1,x,10"},
	}
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	r, err := s.Execute(context.Background(), `select * from pv pivot (sum(amt) for quarter in ('q1', 'q2'))`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, c := range r[0].Columns {
		names = append(names, c.Name)
	}
	if strings.Join(names, ",") != "region,q1,q2" {
		t.Fatalf("pivot columns: %v", names)
	}
}

func TestWithRecursive(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s, `create table emp (id int, mgr int, name varchar(10))`,
		`insert into emp values (1, null, 'boss'), (2, 1, 'a'), (3, 1, 'b'), (4, 2, 'c'), (5, 4, 'd')`)
	cases := []struct{ q, want string }{
		{`with recursive r(n) as (select 1 union all select n + 1 from r where n < 5) select sum(n) from r`, "15"},
		{`with recursive chain(id, name, lvl) as (select id, name, 0 from emp where mgr is null union all select e.id, e.name, c.lvl + 1 from emp e join chain c on e.mgr = c.id) select name, lvl from chain order by lvl, name`, "boss,0;a,1;b,1;c,2;d,3"},
		{`with recursive g(x) as (select 1 union select x % 3 + 1 from g) select x from g order by x`, "1;2;3"},
		{`with base as (select 2 as s), recursive_t as (select 1) select 1`, "1"},
	}
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	rsExec(t, s, `create table tc as with recursive r(n) as (select 1 union all select n + 1 from r where n < 3) select n from r`)
	if got := rsRows(t, s, `select count(*) from tc`); got != "3" {
		t.Fatalf("ctas recursive: %s", got)
	}
	if _, err := s.Execute(context.Background(), `with recursive r(n) as (select 1 union all select n + 1 from r) select count(*) from r`); err == nil {
		t.Fatal("unbounded recursion succeeded")
	}
}

func TestPartiQLUnnest(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s, `create table j (id int, doc super)`,
		`insert into j values (1, json_parse('{"tags":["a","b"],"orders":[{"n":1,"lines":[10,20]},{"n":2,"lines":[30]}]}')), (2, json_parse('{"tags":[]}')), (3, json_parse('{"tags":["c"]}'))`)
	cases := []struct{ q, want string }{
		{`select t.id, tag from j as t, t.doc.tags as tag order by 1, 2`, `1,"a";1,"b";3,"c"`},
		{`select count(*) from j t, t.doc.orders o, o.lines l`, "3"},
		{`select o.n, l from j t, t.doc.orders o, o.lines l order by l`, "1,10;1,20;2,30"},
		{`select id, tag from j, j.doc.tags tag where tag = 'c'`, `3,"c"`},
		{`select t.id, tag, i from j as t, t.doc.tags as tag at i order by 1, 3`, `1,"a",0;1,"b",1;3,"c",0`},
		{`select o.n, oi, l, li from j t, t.doc.orders as o at oi, o.lines as l at li order by l`, "1,0,10,0;1,0,20,1;2,1,30,0"},
		{`select ts at time zone 'UTC' from (select timestamp '2024-01-01 10:00' as ts) x`, "2024-01-01 10:00:00"},
	}
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}
