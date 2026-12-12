package engine

import (
	"context"
	"strings"
	"testing"
)

func TestStoredProcedures(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	ctx := context.Background()
	rsExec(t, s,
		`create table plog (i int, note varchar(20)) distkey(i)`,
		`create or replace procedure p_fill(n int, inout total int, out msg varchar) as $$
declare
  k int := 0;
  r record;
begin
  total := coalesce(total, 0);
  for i in 1..n loop
    insert into plog values (i, 'n' || i);
    total := total + i;
  end loop;
  create table if not exists p_made (x int) distkey(x) sortkey(x);
  for r in select i, note from plog where i <= 2 order by i loop
    k := k + r.i;
  end loop;
  select count(*) into k from plog where i > 1;
  get diagnostics k := row_count;
  if total > 100 then
    msg := 'big';
  elsif total > 5 then
    msg := 'mid ' || k;
  else
    msg := 'small';
  end if;
  raise info 'filled % rows', n;
end;
$$ language plpgsql`,
	)
	if got := rsRows(t, s, `call p_fill(4, 1)`); got != "11,mid 1" {
		t.Fatalf("call: %s", got)
	}
	if got := rsRows(t, s, `select count(*) from plog`); got != "4" {
		t.Fatalf("rows: %s", got)
	}
	if len(s.Notices) != 1 || s.Notices[0] != "INFO: filled 4 rows" {
		t.Fatalf("notices: %v", s.Notices)
	}
	// errors roll the call back; handlers see SQLERRM
	rsExec(t, s, `create procedure p_fail(x int) as $$
begin
  insert into plog values (100, 'gone');
  if x = 1 then raise exception 'bad value %', x; end if;
  perform 1 / (x - 2);
end $$ language plpgsql`)
	if r, err := s.Execute(ctx, `call p_fail(1)`); err == nil || !strings.Contains(err.Error(), "bad value 1") {
		t.Fatalf("raise: %v %+v %v", err, r[0], s.TxStatus())
	}
	if got := rsRows(t, s, `select count(*) from plog where i = 100`); got != "0" {
		t.Fatalf("failed call not rolled back: %s", got)
	}
	rsExec(t, s, `create procedure p_catch() as $$
declare e varchar(100);
begin
  insert into plog values (200, 'x');
  begin
    raise exception 'boom %', 7;
  exception when others then
    e := sqlerrm;
    insert into plog values (201, substring(e, 1, 20));
  end;
end $$ language plpgsql`, `call p_catch()`)
	if got := rsRows(t, s, `select i, note from plog where i >= 200 order by i`); got != "201,boom 7" {
		t.Fatalf("exception handler: %s", got)
	}
	// COMMIT inside a procedure; loops with EXIT / CONTINUE, WHILE, CASE,
	// dynamic SQL, nested CALL
	rsExec(t, s, `create procedure p_loop(lim int) nonatomic as $$
declare i int := 0; s int := 0; cnt int;
begin
  loop
    i := i + 1;
    continue when i % 2 = 0;
    exit when i > lim;
    s := s + i;
  end loop;
  while s > 10 loop s := s - 10; end loop;
  case s when 9 then s := 90; when 6 then s := 40; else s := -1; end case;
  execute 'insert into plog values (' || s || ', ''dyn'')';
  commit;
  execute 'select count(*) from plog where i = $1' into cnt using s;
  call p_note(cnt);
end $$ language plpgsql`,
		`create procedure p_note(c int) as $$ begin insert into plog values (c + 1000, 'note'); end $$ language plpgsql`,
		`call p_loop(7)`)
	if got := rsRows(t, s, `select i, note from plog where note in ('dyn', 'note') order by i`); got != "40,dyn;1001,note" {
		t.Fatalf("loops: %s", got)
	}
	// inside a transaction block: the call's work is part of it; COMMIT is refused
	rsExec(t, s, `begin`, `call p_note(5)`, `rollback`)
	if got := rsRows(t, s, `select count(*) from plog where i = 1005`); got != "0" {
		t.Fatalf("call in tx: %s", got)
	}
	rsExec(t, s, `begin`)
	if _, err := s.Execute(ctx, `call p_loop(1)`); err == nil || !strings.Contains(err.Error(), "COMMIT") {
		t.Fatalf("commit in tx block: %v", err)
	}
	rsExec(t, s, `rollback`, `drop procedure p_note(int)`, `drop procedure p_fill`)
	if _, err := s.Execute(ctx, `call p_note(1)`); err == nil {
		t.Fatal("dropped procedure callable")
	}
}
