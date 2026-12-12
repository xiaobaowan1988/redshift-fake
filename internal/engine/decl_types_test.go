package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDeclaredTypes(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	ctx := t.Context()
	rsExec(t, s, `create table dt (s smallint, i integer, b bigint, r real, n numeric(6,2), d decimal, v varchar(5),
		c char(3), t text, ts timestamptz, nv nvarchar(max))`)
	want := func(q, w string) {
		t.Helper()
		if got := rsRows(t, s, q); got != w {
			t.Errorf("%s\n got %s\nwant %s", q, got, w)
		}
	}
	fails := func(q, msg string) {
		t.Helper()
		_, err := s.Execute(ctx, q)
		if err == nil || !strings.Contains(err.Error(), msg) {
			t.Errorf("%s: want error %q, got %v", q, msg, err)
		}
	}
	// catalog views report the declared types
	want(`select "column", type from pg_table_def where tablename = 'dt' order by 1`,
		"b,bigint;c,character(3);d,numeric(18,0);i,integer;n,numeric(6,2);nv,character varying(65535);"+
			"r,real;s,smallint;t,character varying(256);ts,timestamp with time zone;v,character varying(5)")
	want(`select column_name, data_type, character_maximum_length, numeric_precision, numeric_scale, udt_name
		from information_schema.columns where table_name = 'dt' and column_name in ('s', 'n', 'v', 'c') order by 1`,
		"c,character,3,NULL,NULL,bpchar;n,numeric,NULL,6,2,numeric;s,smallint,NULL,16,0,int2;v,character varying,5,NULL,NULL,varchar")
	want(`select format_type(atttypid, atttypmod) from pg_attribute where attrelid = 'dt'::regclass and attname in ('n', 'v') order by attnum`,
		"numeric(6,2);character varying(5)")

	// values are conformed: numeric rounds to its scale, real to single
	// precision, char drops trailing blanks
	rsExec(t, s, `insert into dt values (1, 2, 3, 0.1, 1234.567, 2.5, 'abc', 'xy ', 'free', '2024-01-02 03:04:05', 'n')`)
	want(`select n, d, c, length(c), r = 0.1::real, r < 0.1000001 from dt`, "1234.57,3,xy,2,true,true")
	// casts without modifiers: numeric(18,0), varchar(256), char(1)
	want(`select 2.5::numeric, cast(-7.5 as decimal), length(repeat('ab', 200)::varchar), 'xyz'::char`, "3,-8,256,x")
	// range and length checks
	fails(`insert into dt (s) values (40000)`, "out of range for type smallint")
	fails(`insert into dt (i) values (3000000000)`, "out of range for type integer")
	fails(`insert into dt (n) values (12345.6)`, "overflow")
	fails(`insert into dt (v) values ('toolong')`, "value too long for type character varying(5)")
	fails(`insert into dt (c) values ('abcd')`, "too long")
	fails(`update dt set v = 'sixsix'`, "value too long")
	rsExec(t, s, `insert into dt (v) values ('abc     ')`) // blanks over the length are cut
	want(`select count(*) from dt where v = 'abc  '`, "1")

	// COPY: errors are load errors; TRUNCATECOLUMNS cuts
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "v.txt"), []byte("abcdefgh\nok\n"), 0o644)
	if _, err := s.Execute(ctx, `copy dt (v) from '`+dir+`/v.txt'`); err == nil || !strings.Contains(err.Error(), "String length exceeds DDL length") {
		t.Errorf("COPY of a too long value: %v", err)
	}
	want(`select err_code, colname from stl_load_errors order by starttime desc limit 1`, "1204,v")
	rsExec(t, s, `copy dt (v) from '`+dir+`/v.txt' truncatecolumns`)
	want(`select v from dt where v in ('abcde', 'ok') order by 1`, "abcde;ok")

	// ALTER COLUMN TYPE: a longer VARCHAR always, a shorter one when the
	// data fits
	rsExec(t, s, `alter table dt alter column v type varchar(10)`)
	want(`select type from pg_table_def where tablename = 'dt' and "column" = 'v'`, "character varying(10)")
	rsExec(t, s, `insert into dt (v) values ('abcdefghij')`)
	fails(`alter table dt alter column v type varchar(3)`, "greater or equal to current maximum column size")

	// CTAS and views keep the declared types of plain columns
	rsExec(t, s, `create table dt2 as select s, n, v, i + 1 as j from dt`, `create view dtv as select c, s from dt`)
	want(`select "column", type from pg_table_def where tablename = 'dt2' order by 1`,
		"j,bigint;n,numeric(6,2);s,smallint;v,character varying(10)")
	want(`select column_name, data_type from information_schema.columns where table_name = 'dtv' order by 1`,
		"c,character;s,smallint")
	if got := rsRows(t, s, `show table dt`); !strings.Contains(got, "n numeric(6,2)") || !strings.Contains(got, "c character(3)") {
		t.Errorf("show table: %s", got)
	}
}
