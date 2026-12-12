package engine

import "testing"

func TestMergeConditions(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create table mt (id int, v int, note varchar(10)) distkey(id)`,
		`insert into mt values (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 40, 'd')`,
		`create table ms (id int, v int) distkey(id)`,
		`insert into ms values (1, 0), (2, 25), (3, 35), (5, 50), (6, -1)`,
	)
	if got := rsRows(t, s, `merge into mt using ms s on mt.id = s.id
when matched and s.v = 0 then delete
when matched and s.v > mt.v + 10 then do nothing
when matched then update set v = s.v, note = 'upd'
when not matched and s.v > 0 then insert values (s.id, s.v, 'new')
when not matched then do nothing`); got != "" {
		t.Logf("merge result %q", got)
	}
	if got := rsRows(t, s, `select id, v, note from mt order by id`); got != "2,25,upd;3,35,upd;4,40,d;5,50,new" {
		t.Fatalf("after merge: %s", got)
	}
	rsExec(t, s, `merge into mt t using ms on t.id = ms.id
when matched then update set note = 'm'
when not matched by source and t.v > 39 then delete`)
	if got := rsRows(t, s, `select id, note from mt order by id`); got != "2,m;3,m;5,m" {
		t.Fatalf("by source: %s", got)
	}
}

func TestMergeMultipleMatches(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create table mm (id int, v int)`,
		`insert into mm values (1, 1), (1, 1), (2, 2)`,
		`create table ms2 (id int, v int)`,
		`insert into ms2 values (1, 10), (2, 20), (2, 21)`,
	)
	// equal target rows each matching one source row are fine
	rsExec(t, s, `merge into mm using (select * from ms2 where id = 1) s on mm.id = s.id when matched then update set v = s.v`)
	if got := rsRows(t, s, `select id, v from mm order by 1, 2`); got != "1,10;1,10;2,2" {
		t.Fatalf("got %s", got)
	}
	_, err = s.Execute(t.Context(), `merge into mm using ms2 s on mm.id = s.id when matched then delete`)
	if err == nil || err.Error() != "Found multiple matches to update the same tuple." {
		t.Fatalf("err = %v", err)
	}
	if got := rsRows(t, s, `select count(*) from mm`); got != "3" {
		t.Fatalf("rolled back: %s", got)
	}
}
