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
