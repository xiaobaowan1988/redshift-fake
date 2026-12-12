package pgwire

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
)

// startServer runs a server on a loopback port and returns its address.
func startServer(t *testing.T, auth AuthMethod, users map[string]string) (*Server, string) {
	t.Helper()
	l, err := engine.NewLocal(engine.LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Close)
	srv := &Server{Engine: l.Engine, Auth: auth, Users: users, Logf: t.Logf}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return srv, ln.Addr().String()
}

func connString(addr, user, password string) string {
	host, port, _ := net.SplitHostPort(addr)
	s := fmt.Sprintf("host=%s port=%s user=%s dbname=dev sslmode=disable", host, port, user)
	if password != "" {
		s += " password='" + password + "'"
	}
	return s
}

func connect(t *testing.T, addr string, mode pgx.QueryExecMode) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig(connString(addr, "admin", ""))
	if err != nil {
		t.Fatal(err)
	}
	cfg.DefaultQueryExecMode = mode
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	return c
}

func TestAuthMethods(t *testing.T) {
	users := map[string]string{"alice": "s3cret pw"}
	for _, m := range []AuthMethod{AuthTrust, AuthPassword, AuthMD5, AuthSCRAM} {
		t.Run(string(m), func(t *testing.T) {
			_, addr := startServer(t, m, users)
			ctx := context.Background()
			c, err := pgx.Connect(ctx, connString(addr, "alice", "s3cret pw"))
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			var u string
			if err := c.QueryRow(ctx, "select current_user").Scan(&u); err != nil {
				t.Fatal(err)
			}
			if v := c.PgConn().ParameterStatus("server_version"); v != "8.0.2" {
				t.Errorf("server_version = %q", v)
			}
			c.Close(ctx)
			if m == AuthTrust {
				return
			}
			_, err = pgx.Connect(ctx, connString(addr, "alice", "wrong"))
			var pe *pgconn.PgError
			if !errors.As(err, &pe) || pe.Code != "28P01" {
				t.Fatalf("wrong password: got %v, want SQLSTATE 28P01", err)
			}
			if _, err = pgx.Connect(ctx, connString(addr, "mallory", "s3cret pw")); err == nil {
				t.Fatal("unknown user authenticated")
			}
		})
	}
}

func TestQueryModes(t *testing.T) {
	_, addr := startServer(t, AuthTrust, nil)
	ctx := context.Background()
	setup := connect(t, addr, pgx.QueryExecModeSimpleProtocol)
	if _, err := setup.Exec(ctx, `create table ev (id int, name varchar(20), amount float8, ok boolean, d date, ts timestamp)
		distkey(id) sortkey(d);
		insert into ev values (1, 'a''b', 1.5, true, '2024-01-02', '2024-01-02 03:04:05.25'),
		                      (2, null, -2.25, false, '2024-02-03', '2024-02-03 00:00:00'),
		                      (3, 'c', 1e20, null, null, null)`); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeCacheStatement, pgx.QueryExecModeCacheDescribe,
		pgx.QueryExecModeDescribeExec, pgx.QueryExecModeExec, pgx.QueryExecModeSimpleProtocol} {
		t.Run(mode.String(), func(t *testing.T) {
			c := connect(t, addr, mode)
			rows, err := c.Query(ctx, "select id, name, amount, ok, d, ts from ev where id >= $1 and (name <> $2 or name is null) order by id", 1, "zzz")
			if err != nil {
				t.Fatal(err)
			}
			type row struct {
				id     int64
				name   *string
				amount float64
				ok     *bool
				d      *time.Time
				ts     *time.Time
			}
			var got []row
			for rows.Next() {
				var r row
				if err := rows.Scan(&r.id, &r.name, &r.amount, &r.ok, &r.d, &r.ts); err != nil {
					t.Fatal(err)
				}
				got = append(got, r)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if len(got) != 3 {
				t.Fatalf("got %d rows", len(got))
			}
			if *got[0].name != "a'b" || got[0].amount != 1.5 || !*got[0].ok || got[0].d.Format("2006-01-02") != "2024-01-02" ||
				got[0].ts.Format("2006-01-02 15:04:05.00") != "2024-01-02 03:04:05.25" {
				t.Errorf("row 1 = %+v", got[0])
			}
			if got[1].name != nil || got[1].amount != -2.25 || *got[1].ok {
				t.Errorf("row 2 = %+v", got[1])
			}
			if got[2].amount != 1e20 || got[2].ok != nil || got[2].d != nil || got[2].ts != nil {
				t.Errorf("row 3 = %+v", got[2])
			}

			// typed parameters of every kind
			var n int64
			day := time.Date(2024, 2, 3, 0, 0, 0, 0, time.UTC)
			if err := c.QueryRow(ctx, "select count(*) from ev where d = $1 or ts = $2 or amount = $3 or ok = $4",
				day, time.Date(2024, 1, 2, 3, 4, 5, 250000000, time.UTC), 1e20, false).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != 3 {
				t.Errorf("typed parameters matched %d rows, want 3", n)
			}
			// NULL parameter, LIMIT parameter, parameter reused
			if err := c.QueryRow(ctx, "select count(*) from (select id from ev where $1::varchar is null or id = $2 limit $3) q", nil, 2, 2).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != 2 {
				t.Errorf("limit parameter: %d rows", n)
			}
			// DML with parameters
			tag, err := c.Exec(ctx, "insert into ev (id, name) values ($1, $2)", 100+int(mode), "x")
			if err != nil {
				t.Fatal(err)
			}
			if tag.String() != "INSERT 0 1" || tag.RowsAffected() != 1 {
				t.Errorf("tag %q", tag)
			}
			if tag, err = c.Exec(ctx, "delete from ev where id = $1", 100+int(mode)); err != nil || tag.String() != "DELETE 1" {
				t.Errorf("delete: %q %v", tag, err)
			}
			// errors carry SQLSTATE and leave the connection usable
			_, err = c.Exec(ctx, "select nosuch from ev")
			var pe *pgconn.PgError
			if !errors.As(err, &pe) || pe.Code != "42703" {
				t.Errorf("unknown column: %v", err)
			}
			_, err = c.Exec(ctx, "select * from nosuch_table")
			if !errors.As(err, &pe) || pe.Code != "42P01" {
				t.Errorf("unknown table: %v", err)
			}
			var s string
			if err := c.QueryRow(ctx, "select 'still ok'").Scan(&s); err != nil || s != "still ok" {
				t.Errorf("after error: %q %v", s, err)
			}
		})
	}
}

func TestTransactionsAndParameterStatus(t *testing.T) {
	_, addr := startServer(t, AuthTrust, nil)
	ctx := context.Background()
	c := connect(t, addr, pgx.QueryExecModeCacheStatement)
	if _, err := c.Exec(ctx, "create table acct (id int, bal int)"); err != nil {
		t.Fatal(err)
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st := c.PgConn().TxStatus(); st != 'T' {
		t.Errorf("TxStatus in block = %c", st)
	}
	if _, err := tx.Exec(ctx, "insert into acct values (1, 10)"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "select 1 from nosuch"); err == nil {
		t.Fatal("expected error")
	}
	if st := c.PgConn().TxStatus(); st != 'E' {
		t.Errorf("TxStatus after error = %c", st)
	}
	_, err = tx.Exec(ctx, "select 1")
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || pe.Code != "25P02" {
		t.Errorf("in failed block: %v", err)
	}
	tx.Rollback(ctx)
	var n int64
	if err := c.QueryRow(ctx, "select count(*) from acct").Scan(&n); err != nil || n != 0 {
		t.Errorf("after rollback: %d %v", n, err)
	}
	if c.PgConn().TxStatus() != 'I' {
		t.Error("not idle after rollback")
	}

	if _, err := c.Exec(ctx, "set application_name = 'wiretest'"); err != nil {
		t.Fatal(err)
	}
	if v := c.PgConn().ParameterStatus("application_name"); v != "wiretest" {
		t.Errorf("application_name ParameterStatus = %q", v)
	}

	// several statements in one simple Query message
	res, err := c.PgConn().Exec(ctx, "insert into acct values (1, 5); insert into acct values (2, 7); select sum(bal) from acct").ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 3 || res[0].CommandTag.String() != "INSERT 0 1" || string(res[2].Rows[0][0]) != "12" ||
		res[2].FieldDescriptions[0].Name != "sum" {
		t.Errorf("multi-statement results: %+v", res)
	}
	// empty query
	if res, err := c.PgConn().Exec(ctx, " ; -- nothing").ReadAll(); err != nil || len(res) != 0 {
		t.Errorf("empty query: %v %v", res, err)
	}

	// SQL-level PREPARE / EXECUTE
	if _, err := c.Exec(ctx, "prepare byid (int) as select bal from acct where id = $1", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatal(err)
	}
	var bal int64
	if err := c.QueryRow(ctx, "execute byid (2)", pgx.QueryExecModeSimpleProtocol).Scan(&bal); err != nil || bal != 7 {
		t.Errorf("EXECUTE: %d %v", bal, err)
	}
	if _, err := c.Exec(ctx, "deallocate byid", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatal(err)
	}
}

// TestRawProtocol drives the extended protocol message by message: named
// statements, binary formats, Describe, row limits with PortalSuspended
// and error recovery at Sync.
func TestRawProtocol(t *testing.T) {
	_, addr := startServer(t, AuthTrust, nil)
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	nc.SetDeadline(time.Now().Add(20 * time.Second))
	fe := pgproto3.NewFrontend(nc, nc)
	recv := func() pgproto3.BackendMessage {
		t.Helper()
		m, err := fe.Receive()
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	until := func(want string) []pgproto3.BackendMessage {
		t.Helper()
		var got []pgproto3.BackendMessage
		for {
			m := recv()
			if dr, ok := m.(*pgproto3.DataRow); ok { // Receive reuses the message
				cp := &pgproto3.DataRow{}
				for _, v := range dr.Values {
					cp.Values = append(cp.Values, append([]byte(nil), v...))
				}
				m = cp
			}
			got = append(got, m)
			if strings.TrimPrefix(fmt.Sprintf("%T", m), "*pgproto3.") == want {
				return got
			}
		}
	}
	send := func(msgs ...pgproto3.FrontendMessage) {
		t.Helper()
		for _, m := range msgs {
			fe.Send(m)
		}
		if err := fe.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// SSL is declined, then the startup proceeds in the clear.
	send(&pgproto3.SSLRequest{})
	var b [1]byte
	if _, err := nc.Read(b[:]); err != nil || b[0] != 'N' {
		t.Fatalf("SSLRequest answer %q %v", b[0], err)
	}
	send(&pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersionNumber, Parameters: map[string]string{"user": "admin"}})
	msgs := until("ReadyForQuery")
	var sawKey bool
	for _, m := range msgs {
		if _, ok := m.(*pgproto3.BackendKeyData); ok {
			sawKey = true
		}
	}
	if !sawKey {
		t.Error("no BackendKeyData")
	}

	send(&pgproto3.Query{String: "create table r (i int, s varchar(10)); insert into r values (1,'a'),(2,'b'),(3,'c')"})
	until("ReadyForQuery")

	send(&pgproto3.Parse{Name: "q", Query: "select i, s, i * 1.5::float8 as f, i > 1 as b from r where i >= $1 order by i", ParameterOIDs: []uint32{oidInt4}},
		&pgproto3.Describe{ObjectType: 'S', Name: "q"},
		&pgproto3.Bind{DestinationPortal: "p", PreparedStatement: "q", ParameterFormatCodes: []int16{1},
			Parameters: [][]byte{{0, 0, 0, 1}}, ResultFormatCodes: []int16{1, 0, 1, 1}},
		&pgproto3.Describe{ObjectType: 'P', Name: "p"},
		&pgproto3.Execute{Portal: "p", MaxRows: 2},
		&pgproto3.Execute{Portal: "p", MaxRows: 2},
		&pgproto3.Sync{})
	msgs = until("ReadyForQuery")
	var kinds []string
	var rows [][][]byte
	for _, m := range msgs {
		kinds = append(kinds, strings.TrimPrefix(fmt.Sprintf("%T", m), "*pgproto3."))
		switch m := m.(type) {
		case *pgproto3.ParameterDescription:
			if len(m.ParameterOIDs) != 1 || m.ParameterOIDs[0] != oidInt4 {
				t.Errorf("ParameterDescription %v", m.ParameterOIDs)
			}
		case *pgproto3.RowDescription:
			if len(m.Fields) != 4 || m.Fields[0].DataTypeOID != oidInt4 || m.Fields[1].DataTypeOID != oidVarchar ||
				m.Fields[2].DataTypeOID != oidFloat8 || m.Fields[3].DataTypeOID != oidBool || string(m.Fields[2].Name) != "f" {
				t.Errorf("RowDescription %+v", m.Fields)
			}
		case *pgproto3.DataRow:
			rows = append(rows, m.Values)
		}
	}
	want := "ParseComplete ParameterDescription RowDescription BindComplete RowDescription DataRow DataRow PortalSuspended DataRow CommandComplete ReadyForQuery"
	if strings.Join(kinds, " ") != want {
		t.Errorf("message flow:\n got %s\nwant %s", strings.Join(kinds, " "), want)
	}
	if len(rows) == 3 {
		// binary int4 1 (an INT column), text 'a', binary float8 1.5,
		// binary bool false
		if fmt.Sprint(rows[0][0]) != "[0 0 0 1]" || string(rows[0][1]) != "a" ||
			fmt.Sprint(rows[0][2]) != "[63 248 0 0 0 0 0 0]" || fmt.Sprint(rows[0][3]) != "[0]" {
			t.Errorf("binary row %v", rows)
		}
	}

	// An error skips the rest of the batch until Sync; the next batch runs.
	send(&pgproto3.Parse{Query: "select * from nosuch"},
		&pgproto3.Bind{},
		&pgproto3.Execute{},
		&pgproto3.Sync{},
		&pgproto3.Parse{Query: "select count(*) from r"},
		&pgproto3.Bind{},
		&pgproto3.Execute{},
		&pgproto3.Sync{})
	msgs = append(until("ReadyForQuery"), until("ReadyForQuery")...)
	kinds = kinds[:0]
	for _, m := range msgs {
		kinds = append(kinds, strings.TrimPrefix(fmt.Sprintf("%T", m), "*pgproto3."))
	}
	want = "ErrorResponse ReadyForQuery ParseComplete BindComplete DataRow CommandComplete ReadyForQuery"
	if strings.Join(kinds, " ") != want {
		t.Errorf("error recovery:\n got %s\nwant %s", strings.Join(kinds, " "), want)
	}

	// Two statements cannot be prepared together.
	send(&pgproto3.Parse{Query: "select 1; select 2"}, &pgproto3.Sync{})
	if e, ok := recv().(*pgproto3.ErrorResponse); !ok || e.Code != "42601" {
		t.Errorf("multi-statement Parse: %+v", e)
	}
	until("ReadyForQuery")
	send(&pgproto3.Terminate{})
}

func TestCancelRequest(t *testing.T) {
	srv, addr := startServer(t, AuthTrust, nil)
	c := connect(t, addr, pgx.QueryExecModeCacheStatement)
	pid := c.PgConn().PID()
	srv.mu.Lock()
	sc := srv.conns[int32(pid)]
	srv.mu.Unlock()
	if sc == nil {
		t.Fatal("connection not registered")
	}
	// A cancel with the wrong key is ignored; the right one fires.
	fired := make(chan struct{}, 1)
	sc.cancelMu.Lock()
	sc.cancel = func() { fired <- struct{}{} }
	sc.cancelMu.Unlock()
	srv.cancelRequest(int32(pid), sc.secret+1)
	select {
	case <-fired:
		t.Fatal("cancel with wrong key fired")
	default:
	}
	if err := c.PgConn().CancelRequest(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("cancel request not delivered")
	}
	sc.cancelMu.Lock()
	sc.cancel = nil
	sc.cancelMu.Unlock()
}

// TestPsql runs the real psql client, including its catalog queries for
// \dt and \d, when it is installed.
func TestPsql(t *testing.T) {
	psql, err := exec.LookPath("psql")
	if err != nil {
		t.Skip("psql not installed")
	}
	_, addr := startServer(t, AuthTrust, nil)
	host, port, _ := net.SplitHostPort(addr)
	cmd := exec.Command(psql, "-X", "-h", host, "-p", port, "-U", "admin", "-d", "dev", "-v", "ON_ERROR_STOP=1", "-f", "-")
	cmd.Stdin = strings.NewReader(`create table orders (id int primary key, note varchar(30) not null default 'n/a', d date) distkey(id) sortkey(d);
insert into orders values (1, 'x', '2024-05-06');
select id, note, d from orders;
\dt
\d orders
create schema sales;
create table sales.leads (k int);
\dn
\dt sales.*
\d sales.leads
`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("psql: %v\n%s", err, out)
	}
	for _, want := range []string{"2024-05-06", "public | orders | table", `Table "public.orders"`, "not null | 'n/a'",
		"sales  |", "sales  | leads | table", `Table "sales.leads"`} {
		if !strings.Contains(string(out), want) {
			t.Errorf("psql output lacks %q:\n%s", want, out)
		}
	}
}

// TestProcedureNotices checks CALL with OUT parameters and RAISE notices
// over the wire.
func TestProcedureNotices(t *testing.T) {
	_, addr := startServer(t, AuthTrust, nil)
	ctx := context.Background()
	cfg, err := pgx.ParseConfig(connString(addr, "admin", ""))
	if err != nil {
		t.Fatal(err)
	}
	var notices []string
	cfg.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) { notices = append(notices, n.Severity+" "+n.Message) }
	c, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	if _, err := c.Exec(ctx, `create procedure p_sq(x int, out y int) as $$ begin y := x * x; raise notice 'squared %', x; end $$ language plpgsql`); err != nil {
		t.Fatal(err)
	}
	var y int64
	if err := c.QueryRow(ctx, `call p_sq(7)`).Scan(&y); err != nil || y != 49 {
		t.Fatalf("call: %v %d", err, y)
	}
	if len(notices) != 1 || notices[0] != "NOTICE squared 7" {
		t.Fatalf("notices: %v", notices)
	}
}

// TestCatalogUserLogin logs in as users created with CREATE USER.
func TestCatalogUserLogin(t *testing.T) {
	for _, m := range []AuthMethod{AuthTrust, AuthPassword, AuthMD5, AuthSCRAM} {
		t.Run(string(m), func(t *testing.T) {
			_, addr := startServer(t, m, map[string]string{"admin": "Admin123"})
			ctx := context.Background()
			adm, err := pgx.Connect(ctx, connString(addr, "admin", "Admin123"))
			if err != nil {
				t.Fatalf("admin: %v", err)
			}
			defer adm.Close(ctx)
			for _, q := range []string{
				`create user dana password 'Dana1234' connection limit 1`,
				`create user old password 'Old12345' valid until '2001-01-01'`,
				`create user nopw password disable`,
				`alter user dana set datestyle to 'ISO, DMY'`,
			} {
				if _, err := adm.Exec(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			c, err := pgx.Connect(ctx, connString(addr, "dana", "Dana1234"))
			if err != nil {
				t.Fatalf("dana: %v", err)
			}
			var u, ds string
			if err := c.QueryRow(ctx, "select current_user, current_setting('datestyle')").Scan(&u, &ds); err != nil {
				t.Fatal(err)
			}
			if u != "dana" || ds != "ISO, DMY" {
				t.Errorf("current_user %q, datestyle %q", u, ds)
			}
			var pe *pgconn.PgError
			// CONNECTION LIMIT 1
			if _, err := pgx.Connect(ctx, connString(addr, "dana", "Dana1234")); !errors.As(err, &pe) || pe.Code != "53300" {
				t.Errorf("second connection: %v", err)
			}
			c.Close(ctx)
			if _, err := pgx.Connect(ctx, connString(addr, "nobody", "x")); err == nil {
				t.Error("unknown user logged in")
			}
			if m == AuthTrust {
				return
			}
			if _, err := pgx.Connect(ctx, connString(addr, "dana", "wrong")); !errors.As(err, &pe) || pe.Code != "28P01" {
				t.Errorf("wrong password: %v", err)
			}
			if _, err := pgx.Connect(ctx, connString(addr, "old", "Old12345")); err == nil {
				t.Error("expired user logged in")
			}
			if _, err := pgx.Connect(ctx, connString(addr, "nopw", "")); err == nil {
				t.Error("user with a disabled password logged in")
			}
			// md5 hashes given to CREATE USER work for md5 and cleartext
			if _, err := adm.Exec(ctx, `alter user dana password 'md5`+md5hex("Other123dana")+`'`); err != nil {
				t.Fatal(err)
			}
			if m == AuthSCRAM {
				return // no SCRAM verifier can be derived from an md5 hash
			}
			c2, err := pgx.Connect(ctx, connString(addr, "dana", "Other123"))
			if err != nil {
				t.Fatalf("md5-hashed password: %v", err)
			}
			c2.Close(ctx)
		})
	}
}

func md5hex(s string) string {
	h := md5.Sum([]byte(s))
	return hex.EncodeToString(h[:])
}

// TestDeclaredTypesOnWire: table columns go out with their declared types.
func TestDeclaredTypesOnWire(t *testing.T) {
	_, addr := startServer(t, AuthTrust, nil)
	ctx := context.Background()
	setup := connect(t, addr, pgx.QueryExecModeSimpleProtocol)
	for _, q := range []string{
		`create table wt (s smallint, i integer, r real, n numeric(8,3), c char(4), v varchar(10), ts timestamptz)`,
		`insert into wt values (-7, 123456, 1.25, -12.5, 'ab', 'vv', '2024-03-04 05:06:07')`,
	} {
		if _, err := setup.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeSimpleProtocol, pgx.QueryExecModeCacheStatement, pgx.QueryExecModeExec} {
		c := connect(t, addr, mode)
		rows, err := c.Query(ctx, `select s, i, r, n, c, v, ts from wt`)
		if err != nil {
			t.Fatal(err)
		}
		var oids []uint32
		for _, fd := range rows.FieldDescriptions() {
			oids = append(oids, fd.DataTypeOID)
		}
		if fmt.Sprint(oids) != "[21 23 700 1700 1042 1043 1184]" {
			t.Errorf("mode %v: OIDs %v", mode, oids)
		}
		if !rows.Next() {
			t.Fatalf("mode %v: no row: %v", mode, rows.Err())
		}
		vals, err := rows.Values()
		if err != nil {
			t.Fatalf("mode %v: %v", mode, err)
		}
		rows.Close()
		n := vals[3].(pgtype.Numeric)
		f, _ := n.Float64Value()
		ts := vals[6].(time.Time)
		got := fmt.Sprintf("%v %v %v %v %q %q %s", vals[0], vals[1], vals[2], f.Float64, vals[4], vals[5], ts.UTC().Format(time.RFC3339))
		if got != `-7 123456 1.25 -12.5 "ab  " "vv" 2024-03-04T05:06:07Z` {
			t.Errorf("mode %v: %s", mode, got)
		}
		if _, ok := vals[0].(int16); !ok {
			t.Errorf("mode %v: smallint decoded as %T", mode, vals[0])
		}
		// exact numeric parameters and results (binary in the extended modes)
		var p pgtype.Numeric
		if err := p.Scan("12345678901234567890.1234"); err != nil {
			t.Fatal(err)
		}
		var out string
		if err := c.QueryRow(ctx, `select ($1::numeric(30,4) + 0.0001)::varchar`, p).Scan(&out); err != nil {
			t.Fatalf("mode %v: numeric parameter: %v", mode, err)
		} else if out != "12345678901234567890.1235" {
			t.Errorf("mode %v: numeric parameter: %s", mode, out)
		}
		var gotN pgtype.Numeric
		if err := c.QueryRow(ctx, `select 98765432109876543210.98765::numeric(25,5)`).Scan(&gotN); err != nil {
			t.Fatalf("mode %v: numeric result: %v", mode, err)
		}
		if b, _ := gotN.MarshalJSON(); string(b) != "98765432109876543210.98765" {
			t.Errorf("mode %v: numeric result %s", mode, b)
		}
	}
}
