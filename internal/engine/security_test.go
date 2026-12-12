package engine

import (
	"strings"
	"testing"
)

func TestSecurity(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx := t.Context()
	admin := l.NewSession()
	rsExec(t, admin,
		`create table t (a int, b int, secret varchar(10))`,
		`insert into t values (1, 2, 'x')`,
		`create user alice password 'Passw0rd1'`,
		`create user bob password 'md5aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'`,
		`create group g1 with user bob`,
		`create schema sa`,
		`create table sa.x (i int)`,
		`insert into sa.x values (7)`,
	)
	login := func(name string) *Session {
		u, err := l.Engine.LookupUser(ctx, name)
		if err != nil || u == nil {
			t.Fatalf("lookup %s: %v", name, err)
		}
		s := l.NewSession()
		s.LoginCatalogUser(u)
		return s
	}
	alice, bob := login("alice"), login("bob")
	denied := func(s *Session, q, msg string) {
		t.Helper()
		_, err := s.Execute(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "permission denied") || !strings.Contains(err.Error(), msg) {
			t.Errorf("%s: want permission denied (%s), got %v", q, msg, err)
		}
	}
	want := func(s *Session, q, w string) {
		t.Helper()
		if got := rsRows(t, s, q); got != w {
			t.Errorf("%s\n got %s\nwant %s", q, got, w)
		}
	}
	want(alice, `select current_user, current_user_id > 100`, "alice,true")
	denied(alice, `select * from t`, "relation t")
	rsExec(t, admin, `grant select on t to alice`)
	want(alice, `select a from t`, "1")
	denied(alice, `insert into t values (2, 3, 'y')`, "relation t")
	denied(alice, `delete from t`, "relation t")

	// column privileges
	rsExec(t, admin, `grant select (a, b) on t to bob`)
	want(bob, `select a, b from t`, "1,2")
	denied(bob, `select secret from t`, "column secret")
	denied(bob, `select * from t`, "column secret")

	// schema usage through a group
	denied(bob, `select * from sa.x`, "schema sa")
	rsExec(t, admin, `grant usage on schema sa to group g1`, `grant select on all tables in schema sa to group g1`)
	want(bob, `select i from sa.x`, "7")
	denied(alice, `select * from sa.x`, "schema sa")

	// a view is checked against its owner's privileges
	rsExec(t, alice, `create view av as select a from t`, `grant select on av to bob`)
	want(bob, `select a from av`, "1")
	want(admin, `select viewowner from pg_views where viewname = 'av'`, "alice")
	rsExec(t, admin, `revoke select on t from alice`)
	denied(bob, `select a from av`, "relation t")

	// privilege inquiry functions
	want(admin, `select has_table_privilege('alice', 't', 'select'), has_table_privilege('bob', 't', 'insert'),
		has_column_privilege('bob', 't', 'a', 'select'), has_column_privilege('bob', 't', 'secret', 'select'),
		has_schema_privilege('bob', 'sa', 'usage'), has_schema_privilege('alice', 'sa', 'usage')`,
		"false,false,true,false,true,false")
	want(alice, `select has_table_privilege('av', 'select'), has_table_privilege('t', 'select')`, "true,false")
	want(admin, `select pg_get_userbyid(usesysid) from pg_user where usename = 'bob'`, "bob")
	// over catalog columns: answered per row
	want(alice, `select relname, has_table_privilege(oid, 'select'), has_table_privilege('alice', relname, 'select')
		from pg_class where relname in ('t', 'av') order by relname`, "av,true,true;t,false,false")
	want(bob, `select attname from pg_attribute a join pg_class c on c.oid = a.attrelid
		where c.relname = 't' and has_column_privilege(c.oid, a.attname, 'select') order by attname`, "a;b")
	want(admin, `select nspname, has_schema_privilege('bob', nspname, 'usage'), has_schema_privilege('alice', nspname, 'usage')
		from pg_namespace where nspname = 'sa'`, "sa,true,false")
	want(admin, `select relname from pg_class where relname = 't' and has_table_privilege(relname, 'select with grant option')`, "t")

	// default privileges
	rsExec(t, admin, `alter default privileges for user alice in schema public grant select on tables to bob`)
	rsExec(t, alice, `create table at2 (i int)`, `insert into at2 values (5)`)
	want(bob, `select i from at2`, "5")
	want(admin, `select tableowner from pg_tables where tablename = 'at2'`, "alice")
	denied(bob, `drop table at2`, "at2")

	// SHOW GRANTS and the privilege views
	bobID := itoa(t, admin, "bob")
	want(admin, `show grants on table t`, "dev,public,t.a,COLUMN,SELECT,"+bobID+",bob,user,false,TABLES,admin;"+
		"dev,public,t.b,COLUMN,SELECT,"+bobID+",bob,user,false,TABLES,admin")
	if r, err := admin.Execute(ctx, `show grants for bob`); err != nil || len(r) != 1 || len(r[0].Rows) != 6 {
		// t.a, t.b, av, sa.x and schema sa (group g1), at2 (default privileges)
		t.Errorf("show grants for bob: %v %v", err, rsRows(t, admin, `show grants for bob`))
	}
	want(admin, `select count(*) from svv_relation_privileges where identity_name = 'bob' and relation_name = 'at2'`, "1")
	want(admin, `select namespace_name, privilege_type, identity_name, identity_type from svv_schema_privileges where namespace_name = 'sa'`,
		"sa,USAGE,g1,group")
	want(admin, `select usename from pg_user order by usesysid`, "rdsdb;admin;alice;bob")
	want(admin, `select groname from pg_group`, "g1")

	// SET SESSION AUTHORIZATION
	rsExec(t, admin, `set session authorization 'alice'`)
	want(admin, `select current_user, session_user`, "alice,admin")
	denied(admin, `select * from t`, "relation t")
	rsExec(t, admin, `reset session authorization`)
	want(admin, `select current_user`, "admin")
	if _, err := alice.Execute(ctx, `set session authorization 'bob'`); err == nil {
		t.Error("a regular user changed the session authorization")
	}

	// a SECURITY DEFINER procedure runs as its owner
	rsExec(t, admin,
		`create procedure ins_t(x int) as $$ begin insert into t values (x, x, 'p'); end; $$ language plpgsql security definer`,
		`grant execute on procedure ins_t(int) to alice`)
	rsExec(t, alice, `call ins_t(9)`)
	want(admin, `select count(*) from t where a = 9`, "1")
	denied(alice, `insert into t values (8, 8, 'z')`, "relation t")

	// users see their own queries in STL_QUERY
	rsExec(t, admin, `select 'admin-marker'`)
	want(alice, `select count(*) from stl_query where querytxt like '%admin-marker%'`, "0")
	want(admin, `select count(*) > 0 from stl_query where querytxt like '%admin-marker%'`, "true")

	// DDL needs ownership; users that own objects cannot be dropped
	denied(bob, `alter table t add column c int`, "t")
	denied(bob, `create user eve password 'Passw0rd1'`, "")
	if _, err := admin.Execute(ctx, `drop user alice`); err == nil || !strings.Contains(err.Error(), "owns") {
		t.Errorf("drop user that owns objects: %v", err)
	}
	rsExec(t, admin, `alter table at2 owner to bob`, `alter view av owner to bob`)
	want(admin, `select tableowner from pg_tables where tablename = 'at2'`, "bob")
	if _, err := admin.Execute(ctx, `create user weak password 'short'`); err == nil {
		t.Error("weak password accepted")
	}
	rsExec(t, admin, `alter user alice rename to carol`)
	want(admin, `select count(*) from pg_user where usename = 'carol'`, "1")
}

func itoa(t *testing.T, s *Session, user string) string {
	t.Helper()
	return rsRows(t, s, `select usesysid from pg_user where usename = '`+user+`'`)
}
