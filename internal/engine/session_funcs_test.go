package engine

import (
	"strings"
	"testing"
)

func TestSessionFunctions(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create table sl (id int, v int) distkey(id)`,
		`insert into sl select g, g from (select 1 as g union all select 2 union all select 3 union all select 4 union all select 5 union all select 6 union all select 7 union all select 8) x`,
		`create schema admin`,
	)
	cases := []struct{ q, want string }{
		{`select current_user, session_user, user`, "admin,admin,admin"},
		{`select current_setting('datestyle'), current_setting('nope', true) is null`, "ISO, MDY,true"},
		{`select set_config('application_name', 'probe', false), current_setting('application_name')`, "probe,"},
		{`select current_setting('application_name')`, "probe"},
		{`select current_schema(), current_schemas(true)`, "admin,{pg_catalog,admin,public}"},
		{`select set_config('search_path', 'public', false)`, "public"},
		{`select current_schema()`, "public"},
		{`select current_setting(name, true) from (select 'application_name' as name) x`, "probe"},
		{`select set_config('enable_result_cache_for_session', 'off', false)`, "off"},
		{`select current_setting('enable_result_cache_for_session')`, "off"},
		{`select slice_num() is null`, "true"},
	}
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	if _, err := s.Execute(t.Context(), `select current_setting('no_such_param')`); err == nil || !strings.Contains(err.Error(), "unrecognized configuration parameter") {
		t.Errorf("unknown parameter: %v", err)
	}
	// set_config(..., true) lasts until the end of the transaction
	rsExec(t, s, `begin`)
	if got := rsRows(t, s, `select set_config('application_name', 'tx', true)`); got != "tx" {
		t.Errorf("local set_config: %s", got)
	}
	if got := rsRows(t, s, `select current_setting('application_name')`); got != "tx" {
		t.Errorf("inside the transaction: %s", got)
	}
	rsExec(t, s, `commit`)
	if got := rsRows(t, s, `select current_setting('application_name')`); got != "probe" {
		t.Errorf("after commit: %s", got)
	}
	// set_config over computed arguments: per row, the last call wins
	rsExec(t, s, `create table cfg (k varchar(30), v varchar(30), n int)`,
		`insert into cfg values ('application_name', 'from_table', 1), ('statement_timeout', '5000', 2)`)
	if got := rsRows(t, s, `select set_config(k, case when n = 1 then v || '_' || n else v end, false) from cfg order by n`); got != "from_table_1;5000" {
		t.Errorf("computed set_config: %s", got)
	}
	if got := rsRows(t, s, `select current_setting('application_name'), current_setting('statement_timeout')`); got != "from_table_1,5000" {
		t.Errorf("after computed set_config: %s", got)
	}
	if _, err := s.Execute(t.Context(), `select set_config(k, v, false) from cfg where n = 1 and 1.0 / (n - 1) = 0`); err == nil {
		t.Error("failing statement: want an error")
	}
	if _, err := s.Execute(t.Context(), `select set_config('enable_result_cache_for_session', v, false) from cfg`); err == nil {
		t.Error("invalid computed value: want an error")
	}
	if got := rsRows(t, s, `select current_setting('application_name')`); got != "from_table_1" {
		t.Errorf("after failed statements: %s", got)
	}
	// SLICE_NUM() is the slice that stores the row: the same as STV_TBL_PERM
	got := rsRows(t, s, `select slice_num(), count(*) from sl group by 1 order by 1`)
	want := rsRows(t, s, `select slice, rows from stv_tbl_perm where name = 'sl' and rows > 0 order by 1`)
	if got != want || strings.Count(got, ";") < 1 {
		t.Errorf("slice_num: %s, stv_tbl_perm: %s", got, want)
	}
	if got := rsRows(t, s, `select count(distinct slice_num()) from sl where id = 3`); got != "1" {
		t.Errorf("one row, one slice: %s", got)
	}
	t.Setenv("RSF_AWS_ACCOUNT", "210987654321")
	if got := rsRows(t, s, `select current_aws_account()`); got != "210987654321" {
		t.Errorf("current_aws_account: %s", got)
	}
}
