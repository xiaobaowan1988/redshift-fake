// Package cluster runs the engine as separate processes (step 3): worker
// nodes execute plan fragments sent by a coordinator over HTTP and
// exchange data with each other over TCP. Workers register in the
// metastore under a lease, so the coordinator always knows the live set.
package cluster

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/exec"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// Data connection protocol. A connection carries a sequence of streams:
//
//	header frame (JSON streamHeader)
//	'B' + encoded batch   (repeated)
//	'E'                   end of stream; the receiver answers one byte 'A'
//
// after which the connection returns to the sender's pool. Each frame is
// length-prefixed (vector.WriteFrame). A stream owns its connection
// exclusively, so a slow receiver for one exchange never blocks another
// (no head-of-line blocking). The receiver pushes into a bounded queue; when
// it is full the reader stops reading, the TCP window fills, and the
// sender's writes block: backpressure reaches the upstream scan.

type streamHeader struct {
	Query string `json:"q"`
	Ex    int    `json:"ex"`
	From  int    `json:"from"`
}

const (
	frameBatch = 'B'
	frameEOS   = 'E'
	ackByte    = 'A'
)

// DataServer receives exchange streams into a node's registry.
type DataServer struct {
	Reg *exec.Registry
	ln  net.Listener
	wg  sync.WaitGroup

	mu    sync.Mutex
	conns map[net.Conn]bool
	done  bool
}

// ListenData starts a data server on addr (":0" for any port).
func ListenData(addr string, reg *exec.Registry) (*DataServer, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &DataServer{Reg: reg, ln: ln, conns: map[net.Conn]bool{}}
	s.wg.Add(1)
	go s.accept()
	return s, nil
}

// Addr is the listening address.
func (s *DataServer) Addr() string { return s.ln.Addr().String() }

// Close stops the server and drops every connection.
func (s *DataServer) Close() error {
	s.mu.Lock()
	s.done = true
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	err := s.ln.Close()
	s.wg.Wait()
	return err
}

func (s *DataServer) accept() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.done {
			s.mu.Unlock()
			c.Close()
			return
		}
		s.conns[c] = true
		s.mu.Unlock()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.serve(c)
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
			c.Close()
		}()
	}
}

func (s *DataServer) serve(c net.Conn) {
	r := bufio.NewReaderSize(c, 256<<10)
	for {
		hb, err := vector.ReadFrame(r)
		if err != nil {
			return
		}
		var h streamHeader
		if err := json.Unmarshal(hb, &h); err != nil {
			return
		}
		q := s.Reg.Queue(h.Query, h.Ex)
		ctx := context.Background()
		for {
			fr, err := vector.ReadFrame(r)
			if err != nil || len(fr) == 0 {
				return
			}
			if fr[0] == frameEOS {
				q.CloseSender()
				if _, err := c.Write([]byte{ackByte}); err != nil {
					return
				}
				break
			}
			if fr[0] != frameBatch {
				return
			}
			b, err := vector.DecodeBatch(fr[1:])
			if err != nil {
				return
			}
			if err := q.Push(ctx, b); err != nil {
				// The query was canceled here: drop the connection, the
				// sender sees a write error and stops.
				return
			}
		}
	}
}

// ---- sender side ----

// connPool keeps idle data connections per address.
type connPool struct {
	mu   sync.Mutex
	idle map[string][]*dataConn
}

type dataConn struct {
	c net.Conn
	w *bufio.Writer
	r *bufio.Reader
}

func (p *connPool) get(ctx context.Context, addr string) (*dataConn, error) {
	p.mu.Lock()
	if l := p.idle[addr]; len(l) > 0 {
		dc := l[len(l)-1]
		p.idle[addr] = l[:len(l)-1]
		p.mu.Unlock()
		return dc, nil
	}
	p.mu.Unlock()
	d := net.Dialer{Timeout: 5 * time.Second}
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, &WorkerError{Addr: addr, Err: err}
	}
	return &dataConn{c: c, w: bufio.NewWriterSize(c, 256<<10), r: bufio.NewReaderSize(c, 16)}, nil
}

func (p *connPool) put(addr string, dc *dataConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.idle == nil {
		p.idle = map[string][]*dataConn{}
	}
	if len(p.idle[addr]) >= 64 {
		dc.c.Close()
		return
	}
	p.idle[addr] = append(p.idle[addr], dc)
}

func (p *connPool) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, l := range p.idle {
		for _, dc := range l {
			dc.c.Close()
		}
	}
	p.idle = nil
}

// WorkerError marks a failure to reach a node (retryable by re-planning
// on the surviving workers).
type WorkerError struct {
	Addr string
	ID   string
	Err  error
}

func (e *WorkerError) Error() string {
	if e.ID != "" {
		return fmt.Sprintf("worker %s (%s): %v", e.ID, e.Addr, e.Err)
	}
	return fmt.Sprintf("node %s: %v", e.Addr, e.Err)
}
func (e *WorkerError) Unwrap() error       { return e.Err }
func (e *WorkerError) WorkerFailure() bool { return true }

// TCPTransport implements exec.Transport across processes.
type TCPTransport struct {
	Self  int
	Addrs map[int]string // node index (exec.Coordinator for the coordinator) -> data address
	Reg   *exec.Registry
	pool  *connPool
}

type tcpStream struct {
	t    *TCPTransport
	addr string
	dc   *dataConn
	ctx  context.Context
	buf  []byte
	stop func() bool
}

func (t *TCPTransport) Open(ctx context.Context, qid string, target, exID int) (exec.Stream, error) {
	if target == t.Self {
		// Local delivery: skip the network.
		return &localStream{q: t.Reg.Queue(qid, exID), ctx: ctx}, nil
	}
	addr, ok := t.Addrs[target]
	if !ok {
		return nil, fmt.Errorf("no address for node %d", target)
	}
	dc, err := t.pool.get(ctx, addr)
	if err != nil {
		return nil, err
	}
	hb, _ := json.Marshal(streamHeader{Query: qid, Ex: exID, From: t.Self})
	if err := vector.WriteFrame(dc.w, hb); err != nil {
		dc.c.Close()
		return nil, &WorkerError{Addr: addr, Err: err}
	}
	s := &tcpStream{t: t, addr: addr, dc: dc, ctx: ctx}
	// Unblock writes stuck on a full TCP window when the query is canceled.
	s.stop = context.AfterFunc(ctx, func() { dc.c.SetDeadline(time.Now()) })
	return s, nil
}

func (s *tcpStream) Send(b *vector.Batch) error {
	s.buf = append(s.buf[:0], frameBatch)
	s.buf = vector.EncodeBatch(s.buf, b)
	if err := vector.WriteFrame(s.dc.w, s.buf); err != nil {
		return s.fail(err)
	}
	if err := s.dc.w.Flush(); err != nil {
		return s.fail(err)
	}
	return nil
}

func (s *tcpStream) fail(err error) error {
	s.stop()
	s.dc.c.Close()
	if s.ctx.Err() != nil {
		return exec.ErrQueryCanceled
	}
	return &WorkerError{Addr: s.addr, Err: err}
}

func (s *tcpStream) Close() error {
	if err := vector.WriteFrame(s.dc.w, []byte{frameEOS}); err != nil {
		return s.fail(err)
	}
	if err := s.dc.w.Flush(); err != nil {
		return s.fail(err)
	}
	a, err := s.dc.r.ReadByte()
	if err != nil || a != ackByte {
		if err == nil {
			err = errors.New("bad ack")
		}
		return s.fail(err)
	}
	if !s.stop() {
		s.dc.c.Close() // deadline already set by cancel
		return nil
	}
	s.t.pool.put(s.addr, s.dc)
	return nil
}

type localStream struct {
	q   *exec.Queue
	ctx context.Context
}

func (s *localStream) Send(b *vector.Batch) error { return s.q.Push(s.ctx, b) }
func (s *localStream) Close() error               { s.q.CloseSender(); return nil }

func (t *TCPTransport) Recv(qid string, exID, senders int) exec.RecvQueue {
	return t.Reg.Recv(qid, exID, senders)
}

var _ io.Closer = (*DataServer)(nil)
