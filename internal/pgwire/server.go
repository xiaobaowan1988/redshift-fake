package pgwire

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Server accepts PostgreSQL protocol connections and runs each on its own
// engine session.
type Server struct {
	Engine *engine.Engine
	// Auth is the authentication method (default trust).
	Auth AuthMethod
	// Users maps user names to passwords for password authentication.
	Users map[string]string
	// Logf, if set, receives connection-level log lines.
	Logf func(format string, args ...any)

	mu     sync.Mutex
	ln     net.Listener
	conns  map[int32]*conn
	nextID int32
	closed bool
	wg     sync.WaitGroup
}

// ListenAndServe listens on addr and serves until Close.
func (s *Server) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve accepts connections on ln until Close.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		ln.Close()
		return net.ErrClosed
	}
	s.ln = ln
	if s.conns == nil {
		s.conns = map[int32]*conn{}
	}
	s.mu.Unlock()
	for {
		nc, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return err
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.serveConn(nc)
		}()
	}
}

// Addr returns the listening address once Serve has started.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Close stops accepting connections, closes open ones and waits for
// their goroutines to finish.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	if s.ln != nil {
		s.ln.Close()
	}
	for _, c := range s.conns {
		c.cancelQuery()
		c.nc.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return nil
}

// connsOf counts the authenticated connections of user, including the
// one being opened.
func (s *Server) connsOf(user string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 1
	for _, c := range s.conns {
		if c.user == user {
			n++
		}
	}
	return n
}

func (s *Server) logf(format string, args ...any) {
	if s.Logf != nil {
		s.Logf(format, args...)
	}
}

// conn is one client connection.
type conn struct {
	srv    *Server
	nc     net.Conn
	r      reader
	w      writer
	sess   *engine.Session
	user   string // set once authenticated
	id     int32
	secret int32

	cancelMu sync.Mutex
	cancel   context.CancelFunc

	stmts      map[string]*prepared
	portals    map[string]*portal
	skipToSync bool
	reported   map[string]string

	wcols   []wireCol
	wcolsOf *types.Column
}

// reportedParams are sent as ParameterStatus at startup and whenever SET
// changes them: protocol name -> session parameter name.
var reportedParams = [][2]string{
	{"server_version", "server_version"}, {"server_encoding", "server_encoding"},
	{"client_encoding", "client_encoding"}, {"DateStyle", "datestyle"}, {"TimeZone", "timezone"},
	{"integer_datetimes", "integer_datetimes"}, {"standard_conforming_strings", "standard_conforming_strings"},
	{"IntervalStyle", "intervalstyle"}, {"is_superuser", "is_superuser"},
	{"session_authorization", "session_authorization"}, {"application_name", "application_name"},
}

func (s *Server) serveConn(nc net.Conn) {
	c := &conn{srv: s, nc: nc, r: reader{r: bufio.NewReaderSize(nc, 64<<10)}, w: writer{w: bufio.NewWriterSize(nc, 64<<10)},
		stmts: map[string]*prepared{}, portals: map[string]*portal{}}
	defer nc.Close()
	params, err := c.startup()
	if err != nil || params == nil {
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, errAuthFailed) {
			s.logf("pgwire: %s: startup: %v", nc.RemoteAddr(), err)
		}
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.nextID++
	c.id = s.nextID
	var sec [4]byte
	rand.Read(sec[:])
	c.secret = int32(binary.BigEndian.Uint32(sec[:]))
	s.conns[c.id] = c
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, c.id)
		s.mu.Unlock()
	}()

	c.sess = s.Engine.NewSession()
	c.sess.OnNotice = c.sendNotice
	user := params["user"]
	c.sess.Params["session_authorization"] = user
	for k, v := range params {
		switch k {
		case "user", "database", "options", "replication":
		default:
			c.sess.Params[strings.ToLower(k)] = v
		}
	}
	if err := c.authenticate(user); err != nil {
		if !errors.Is(err, errAuthFailed) {
			s.logf("pgwire: %s: auth: %v", nc.RemoteAddr(), err)
		}
		return
	}
	c.reported = map[string]string{}
	for _, p := range reportedParams {
		v := c.sess.Params[p[1]]
		c.reported[p[0]] = v
		c.parameterStatus(p[0], v)
	}
	c.w.start('K')
	c.w.int32(c.id)
	c.w.int32(c.secret)
	c.w.end()
	c.readyForQuery()
	if err := c.w.flush(); err != nil {
		return
	}
	defer func() {
		if c.sess.TxStatus() != 'I' {
			c.sess.Run(context.Background(), &sql.Rollback{})
		}
	}()
	if err := c.loop(); err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		s.logf("pgwire: %s: %v", nc.RemoteAddr(), err)
	}
}

// startup negotiates the protocol. It returns nil params for a handled
// cancel request.
func (c *conn) startup() (map[string]string, error) {
	for {
		b, err := c.r.startup()
		if err != nil {
			return nil, err
		}
		m := buf{b: b}
		code := m.int32()
		switch code {
		case sslRequest, gssEncRequest:
			// Encryption is not offered: the client continues in the clear.
			if _, err := c.nc.Write([]byte{'N'}); err != nil {
				return nil, err
			}
			continue
		case cancelRequest:
			pid, key := m.int32(), m.int32()
			if m.err == nil {
				c.srv.cancelRequest(pid, key)
			}
			return nil, nil
		case protoV3:
		default:
			major, minor := code>>16, code&0xffff
			c.sendError(&pgError{Code: "0A000", Msg: fmt.Sprintf("unsupported frontend protocol %d.%d: server supports 3.0", major, minor)})
			c.w.flush()
			return nil, fmt.Errorf("unsupported protocol %d.%d", major, minor)
		}
		params := map[string]string{}
		for len(m.b) > 1 && m.err == nil {
			k := m.string()
			v := m.string()
			params[k] = v
		}
		if m.err != nil {
			return nil, m.err
		}
		if params["user"] == "" {
			c.sendError(&pgError{Code: errInvalidAuthSpc, Msg: "no PostgreSQL user name specified in startup packet"})
			c.w.flush()
			return nil, errors.New("no user name in startup packet")
		}
		return params, nil
	}
}

func (s *Server) cancelRequest(pid, key int32) {
	s.mu.Lock()
	c := s.conns[pid]
	s.mu.Unlock()
	if c != nil && c.secret == key {
		c.cancelQuery()
	}
}

func (c *conn) cancelQuery() {
	c.cancelMu.Lock()
	if c.cancel != nil {
		c.cancel()
	}
	c.cancelMu.Unlock()
}

// loop reads and dispatches messages until the client terminates.
func (c *conn) loop() error {
	for {
		t, body, err := c.r.next()
		if err != nil {
			return err
		}
		if t == 'X' {
			return nil
		}
		if c.skipToSync && t != 'S' {
			continue
		}
		var perr error
		switch t {
		case 'Q':
			perr = c.simpleQuery(body)
		case 'P':
			perr = c.parse(body)
		case 'B':
			perr = c.bind(body)
		case 'D':
			perr = c.describe(body)
		case 'E':
			perr = c.execute(body)
		case 'C':
			perr = c.closeMsg(body)
		case 'S':
			c.skipToSync = false
			c.readyForQuery()
			perr = c.w.flush()
		case 'H':
			perr = c.w.flush()
		case 'd', 'c', 'f':
			// stray COPY data outside a COPY: ignored as PostgreSQL does
		case 'F':
			c.extendedError(&pgError{Code: "0A000", Msg: "function call protocol is not supported"})
		default:
			c.sendError(&pgError{Code: errProtocol, Msg: fmt.Sprintf("invalid frontend message type %q", t)})
			c.w.flush()
			return fmt.Errorf("invalid message type %q", t)
		}
		if perr != nil {
			return perr
		}
	}
}

// run executes one statement with a cancellable context.
func (c *conn) run(st sql.Stmt) (*types.Result, error) {
	ctx, cancel := context.WithCancel(context.Background())
	c.cancelMu.Lock()
	c.cancel = cancel
	c.cancelMu.Unlock()
	defer func() {
		c.cancelMu.Lock()
		c.cancel = nil
		c.cancelMu.Unlock()
		cancel()
	}()
	r, err := c.sess.Run(ctx, st)
	if err != nil && ctx.Err() != nil {
		err = &pgError{Code: "57014", Msg: "canceling statement due to user request"}
	}
	return r, err
}

// simpleQuery runs a Query message: every statement of the text in
// order, stopping at the first error.
func (c *conn) simpleQuery(body []byte) error {
	m := buf{b: body}
	text := m.string()
	if m.err != nil {
		return c.protocolError("malformed Query message")
	}
	delete(c.portals, "")
	stmts, err := sql.ParseMulti(text)
	if err != nil {
		c.sendError(err)
	} else if len(stmts) == 0 {
		c.w.simple('I')
	} else {
		for _, st := range stmts {
			r, err := c.run(st)
			if err != nil {
				c.sendError(err)
				break
			}
			if r.Columns != nil || (engine.ReturnsRows(st) && r.Message == "") {
				c.rowDescription(r.Columns, nil)
				for _, row := range r.Rows {
					c.dataRow(r.Columns, row, nil)
				}
			}
			c.commandComplete(st, r, len(r.Rows))
			c.reportChanges()
		}
	}
	c.readyForQuery()
	return c.w.flush()
}

func (c *conn) readyForQuery() {
	c.w.start('Z')
	c.w.byte(c.sess.TxStatus())
	c.w.end()
}

func (c *conn) parameterStatus(k, v string) {
	c.w.start('S')
	c.w.string(k)
	c.w.string(v)
	c.w.end()
}

// reportChanges sends ParameterStatus for reported parameters that SET
// changed.
func (c *conn) reportChanges() {
	for _, p := range reportedParams {
		v := c.sess.Params[p[1]]
		if c.reported[p[0]] != v {
			c.reported[p[0]] = v
			c.parameterStatus(p[0], v)
		}
	}
}

// rowDescription sends a RowDescription; formats follow the Bind
// result-format rules (none: all text; one: applies to all).
func (c *conn) rowDescription(cols []types.Column, formats []int16) {
	c.w.start('T')
	c.w.int16(int16(len(cols)))
	for i, col := range cols {
		w := wireOf(col)
		c.w.string(col.Name)
		c.w.int32(0)
		c.w.int16(0)
		c.w.int32(int32(w.oid))
		c.w.int16(w.size)
		c.w.int32(w.typmod)
		c.w.int16(formatFor(formats, i))
	}
	c.w.end()
}

func formatFor(formats []int16, i int) int16 {
	switch len(formats) {
	case 0:
		return 0
	case 1:
		return formats[0]
	}
	if i < len(formats) {
		return formats[i]
	}
	return 0
}

// wireCols returns the wire description of cols, cached for the rows of
// one result.
func (c *conn) wireCols(cols []types.Column) []wireCol {
	if len(cols) > 0 && len(c.wcols) == len(cols) && c.wcolsOf == &cols[0] {
		return c.wcols
	}
	c.wcols = c.wcols[:0]
	for _, col := range cols {
		c.wcols = append(c.wcols, wireOf(col))
	}
	if len(cols) > 0 {
		c.wcolsOf = &cols[0]
	}
	return c.wcols
}

func (c *conn) dataRow(cols []types.Column, row []types.Value, formats []int16) {
	ws := c.wireCols(cols)
	c.w.start('D')
	c.w.int16(int16(len(row)))
	for i, v := range row {
		if v.Null {
			c.w.int32(-1)
			continue
		}
		at := len(c.w.msg)
		c.w.int32(0)
		var w wireCol
		if i < len(ws) {
			w = ws[i]
		}
		if formatFor(formats, i) == 1 {
			c.w.msg = appendBinaryAs(c.w.msg, v, w)
		} else {
			c.w.msg = appendTextAs(c.w.msg, v, w)
		}
		binary.BigEndian.PutUint32(c.w.msg[at:], uint32(len(c.w.msg)-at-4))
	}
	c.w.end()
}

// commandComplete sends the command tag (and a notice for any detail the
// engine attached to its message).
func (c *conn) commandComplete(st sql.Stmt, r *types.Result, rows int) {
	var tag string
	switch st.(type) {
	case *sql.Show:
		tag = "SHOW"
	case *sql.Explain:
		tag = "EXPLAIN"
	default:
		switch {
		case r != nil && r.Message != "":
			tag = r.Message
		case (r != nil && r.Columns != nil) || engine.ReturnsRows(st):
			tag = fmt.Sprintf("SELECT %d", rows)
		}
	}
	if i := strings.IndexAny(tag, "(:"); i > 0 {
		detail := strings.TrimSpace(strings.Trim(strings.TrimSpace(tag[i:]), "():"))
		tag = strings.TrimSpace(tag[:i])
		if detail != "" {
			c.notice(tag + ": " + detail)
		}
	}
	c.w.start('C')
	c.w.string(tag)
	c.w.end()
}

func (c *conn) notice(msg string) {
	c.w.start('N')
	c.w.byte('S')
	c.w.string("NOTICE")
	c.w.byte('V')
	c.w.string("NOTICE")
	c.w.byte('C')
	c.w.string("00000")
	c.w.byte('M')
	c.w.string(msg)
	c.w.byte(0)
	c.w.end()
}

// pgError is an error with a SQLSTATE.
type pgError struct {
	Code string
	Msg  string
}

func (e *pgError) Error() string { return e.Msg }

func (c *conn) sendError(err error) {
	var pe *pgError
	if !errors.As(err, &pe) {
		pe = &pgError{Code: sqlState(err), Msg: err.Error()}
	}
	c.w.start('E')
	c.w.byte('S')
	c.w.string("ERROR")
	c.w.byte('V')
	c.w.string("ERROR")
	c.w.byte('C')
	c.w.string(pe.Code)
	c.w.byte('M')
	c.w.string(pe.Msg)
	c.w.byte(0)
	c.w.end()
}

// sendNotice sends a NoticeResponse (RAISE INFO / NOTICE / ... in stored
// procedures); it is written before the statement's results.
func (c *conn) sendNotice(level, msg string) {
	c.w.start('N')
	for _, f := range []struct {
		t byte
		v string
	}{{'S', level}, {'V', level}, {'C', "00000"}, {'M', msg}} {
		c.w.byte(f.t)
		c.w.string(f.v)
	}
	c.w.byte(0)
	c.w.end()
}

// extendedError reports an error in the extended protocol: the server
// then ignores messages until Sync.
func (c *conn) extendedError(err error) {
	c.sendError(err)
	c.skipToSync = true
}

func (c *conn) protocolError(msg string) error {
	c.sendError(&pgError{Code: errProtocol, Msg: msg})
	c.w.flush()
	return errors.New(msg)
}

// sqlState maps engine errors to SQLSTATE codes.
func sqlState(err error) string {
	if errors.Is(err, context.Canceled) {
		return "57014"
	}
	m := strings.ToLower(err.Error())
	has := func(s ...string) bool {
		for _, x := range s {
			if strings.Contains(m, x) {
				return true
			}
		}
		return false
	}
	switch {
	case has("syntax error"):
		return "42601"
	case has("current transaction is aborted"):
		return "25P02"
	case has("division by zero"):
		return "22012"
	case has("violates not-null", "null value in column"):
		return "23502"
	case has("invalid input syntax", "invalid input for", "cannot cast", "invalid date", "invalid timestamp"):
		return "22P02"
	case has("column") && has("does not exist", "not found", "unknown column"):
		return "42703"
	case has("function") && has("does not exist", "unknown function", "not supported"):
		return "42883"
	case has("does not exist", "not found", "unknown table", "no such table"):
		return "42P01"
	case has("already exists"):
		return "42P07"
	case has("ambiguous"):
		return "42702"
	case has("permission denied", "read-only", "readonly"):
		return "42501"
	case has("not supported", "unsupported"):
		return "0A000"
	case has("serializ", "conflict"):
		return "40001"
	case has("out of memory", "memory budget"):
		return "53200"
	}
	return "XX000"
}

func (c *conn) ctx() context.Context { return context.Background() }
