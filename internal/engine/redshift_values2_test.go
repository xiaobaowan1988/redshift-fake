package engine

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRedshiftValues2 checks the results (not just acceptance) of the
// forms added for the second syntax probe.
func TestRedshiftValues2(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create table v2 (id int not null, name varchar(20) default 'x', qty int, primary key (id)) distkey(id) sortkey(id)`,
		`insert into v2 values (1, 'a', 10), (2, 'b', 20), (3, default, 30)`,
		`create schema s2`,
		`create view s2.vv as select id from v2`,
		`create external schema ext1 from data catalog database 'spectrum' iam_role 'arn:aws:iam::123:role/r'`,
	)
	cases := []struct{ q, want string }{
		{`select timestamp 'epoch' + 1199145600 * interval '1 second'`, "2008-01-01 00:00:00"},
		{`select date '2020-01-31' + 2 * interval '1 month', timestamp '2020-01-01' - interval '1 day' * 3`, "2020-03-31 00:00:00,2019-12-29 00:00:00"},
		{`select interval_cmp(interval '1 day', interval '2 days'), interval_cmp(interval '30 days', interval '1 month')`, "-1,0"},
		{`select regexp_substr('a1b22c333', '[0-9]+', 1, 2), regexp_substr('ABC', 'b', 1, 1, 'i'), regexp_substr('ab12', '([a-z]+)([0-9]+)', 1, 1, 'e')`, "22,B,ab"},
		{`select regexp_replace('aaa', 'a', 'b', 2), regexp_count('a1b2', '[0-9]', 1, 'c'), regexp_count('a1b2c3', '[0-9]', 4)`, "abb,2,2"},
		{`select regexp_instr('abcabc', 'c', 1, 2), regexp_instr('abc', 'b', 1, 1, 1), regexp_instr('abc', 'z')`, "6,3,0"},
		{`select split_part('a-b-c', '-', -1), split_part('a-b-c', '-', -3), split_part('a-b-c', '-', -4)`, "c,a,"},
		{`select soundex('Robert'), soundex('Rupert'), soundex('Tymczak'), difference('Robert', 'Rupert'), difference('abc', 'xyz')`, "R163,R163,T522,4,1"},
		{`select octetindex('b', 'abc'), octetindex('z', 'abc'), from_hex('616263')`, "2,0,616263"},
		{`select json_extract_array_element_text('["a","b"]', 1, true), json_extract_array_element_text('[bad', 1, true) is null, json_size(json_parse('{"a":1}'))`, "b,true,7"},
		{`select array_contains(array(1, 2), 2), array_position(array(1, 2), 2), array_position(array('a'), 'z'), json_serialize(array_positions(array(1, 2, 1), 1))`, "true,1,-1,[0,2]"},
		{`select json_serialize(array_distinct(array(1, 1, 2))), json_serialize(array_union(array(1), array(2, 1))), json_serialize(array_intersection(array(1, 2), array(2, 3))), json_serialize(array_except(array(1, 2), array(2)))`, "[1,2],[1,2],[2],[1]"},
		{`select arrays_overlap(array(1, 2), array(2)), json_serialize(array_sort(array(3, 1, 2))), json_serialize(array_sort(array(3, 1, 2), true))`, "true,[1,2,3],[3,2,1]"},
		{`select json_serialize(object_transform(json_parse('{"a":1,"b":{"c":2,"d":3}}') keep '"b"."c"' set '"e"', 5))`, `{"b":{"c":2},"e":5}`},
		{`select current_setting('search_path'), set_config('search_path', 'public', false), slice_num(), current_aws_account()`, "$user, public,public,NULL,123456789012"},
		{`select table_name, table_type from svv_all_tables where schema_name = 's2'`, "vv,VIEW"},
		{`select schema_name, schema_type, source_database from svv_all_schemas where schema_name in ('ext1', 's2') order by 1`, "ext1,external,spectrum;s2,local,NULL"},
		{`select schemaname, databasename from svv_external_schemas`, "ext1,spectrum"},
		{`select column_name, is_nullable, column_default from svv_redshift_columns where table_name = 'v2' order by ordinal_position`, "id,NO,NULL;name,YES,'x';qty,YES,NULL"},
		{`select name, sum(rows) from stv_tbl_perm where name = 'v2' group by name`, "v2,3"},
		{`select database_name from svv_redshift_databases`, "dev"},
	}
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	shows := []struct{ q, want string }{
		{`show tables from schema dev.s2`, "dev,s2,vv,VIEW,NULL,NULL"},
		{`show tables from schema dev.public like 'v%' limit 1`, "dev,public,v2,TABLE,NULL,NULL"},
		{`show columns from table dev.public.v2 like 'q%'`, "dev,public,v2,qty,3,NULL,YES,integer,NULL,32,0,NULL"},
		{`show databases`, "dev,100,local,NULL,NULL,Snapshot Isolation"},
	}
	for _, c := range shows {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	ddl := rsRows(t, s, `show table v2`)
	for _, want := range []string{"CREATE TABLE public.v2 (", "id integer NOT NULL", "name character varying(20) DEFAULT 'x'", "PRIMARY KEY (id)", "DISTKEY (id)", "SORTKEY (id)"} {
		if !strings.Contains(ddl, want) {
			t.Errorf("SHOW TABLE: missing %q in\n%s", want, ddl)
		}
	}
	if v := rsRows(t, s, `show view s2.vv`); !strings.HasPrefix(v, "CREATE OR REPLACE VIEW s2.vv AS") {
		t.Errorf("SHOW VIEW: %s", v)
	}

	// compressed COPY / UNLOAD
	bz, _ := hex.DecodeString("425a6839314159265359a9fcf6da00000149800010300030000004200030c0069a6d01eaa2e177245385090a9fcf6da0")
	path := filepath.Join(t.TempDir(), "rows.bz2")
	if err := os.WriteFile(path, bz, 0o644); err != nil {
		t.Fatal(err)
	}
	rsExec(t, s,
		`create table cz (id int, name varchar(10))`,
		`copy cz from '`+path+`'`,
		`unload ('select * from cz') to 's3://bkt/z/' iam_role default zstd`,
		`copy cz from 's3://bkt/z/' iam_role default zstd`,
	)
	if got := rsRows(t, s, `select id, name, count(*) from cz group by 1, 2 order by 1`); got != "1,a,2;2,b,2" {
		t.Errorf("bzip2 / zstd round trip: %s", got)
	}
}
