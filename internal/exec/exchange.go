package exec

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// QueueDepth is the capacity (in batches) of each exchange receive buffer.
// When it is full, pushes block: over TCP this stops the connection reader,
// the TCP window fills and the sender's writes block, which propagates
// backpressure all the way to the upstream scan.
const QueueDepth = 16

// ErrQueryCanceled is returned by exchange operations of a canceled query.
var ErrQueryCanceled = errors.New("query canceled")

// Queue is the bounded receive buffer (ring buffer) of one exchange on one
// node, fed by Senders streams.
type Queue struct {
	ch       chan *vector.Batch
	mu       sync.Mutex
	expected int
	closed   int
	done     bool
	failed   chan struct{}
	err      error
}

func newQueue() *Queue {
	return &Queue{ch: make(chan *vector.Batch, QueueDepth), failed: make(chan struct{})}
}

// Push appends a batch, blocking while the buffer is full.
func (q *Queue) Push(ctx context.Context, b *vector.Batch) error {
	select {
	case q.ch <- b:
		return nil
	case <-q.failed:
		return q.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CloseSender records the end of one sender's stream.
func (q *Queue) CloseSender() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed++
	q.maybeDone()
}

func (q *Queue) maybeDone() {
	if !q.done && q.expected > 0 && q.closed >= q.expected {
		q.done = true
		close(q.ch)
	}
}

func (q *Queue) setExpected(n int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.expected == 0 {
		q.expected = n
		q.maybeDone()
	}
}

// Fail aborts the queue: blocked and future pushes and reads return err.
func (q *Queue) Fail(err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case <-q.failed:
	default:
		q.err = err
		close(q.failed)
	}
}

// Next returns the next batch or io.EOF after all senders finished.
func (q *Queue) Next(ctx context.Context) (*vector.Batch, error) {
	select {
	case b, ok := <-q.ch:
		if !ok {
			return nil, io.EOF
		}
		return b, nil
	case <-q.failed:
		return nil, q.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Registry holds a node's exchange queues, keyed by query and exchange.
type Registry struct {
	mu     sync.Mutex
	queues map[string]map[int]*Queue
	dead   map[string]error
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{queues: map[string]map[int]*Queue{}, dead: map[string]error{}}
}

// Queue returns (creating if needed) the queue of an exchange.
func (r *Registry) Queue(queryID string, exID int) *Queue {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.queues[queryID]
	if m == nil {
		m = map[int]*Queue{}
		r.queues[queryID] = m
	}
	q := m[exID]
	if q == nil {
		q = newQueue()
		if err, ok := r.dead[queryID]; ok {
			q.Fail(err)
		}
		m[exID] = q
	}
	return q
}

// Recv returns the queue expecting senders streams.
func (r *Registry) Recv(queryID string, exID, senders int) *Queue {
	q := r.Queue(queryID, exID)
	q.setExpected(senders)
	return q
}

// Cancel fails every queue of a query (unblocking senders and receivers)
// and forgets it.
func (r *Registry) Cancel(queryID string, err error) {
	if err == nil {
		err = ErrQueryCanceled
	}
	r.mu.Lock()
	qs := r.queues[queryID]
	delete(r.queues, queryID)
	r.dead[queryID] = err
	if len(r.dead) > 10000 {
		r.dead = map[string]error{queryID: err}
	}
	r.mu.Unlock()
	for _, q := range qs {
		q.Fail(err)
	}
}

// Forget drops a finished query's queues.
func (r *Registry) Forget(queryID string) {
	r.mu.Lock()
	delete(r.queues, queryID)
	r.mu.Unlock()
}

// ---- in-process transport ----

// MemTransport connects fragment instances of one process. Node -1 is the
// coordinator; 0..N-1 are workers.
type MemTransport struct {
	Nodes map[int]*Registry
	Self  int
}

type memStream struct {
	q   *Queue
	ctx context.Context
}

func (s *memStream) Send(b *vector.Batch) error { return s.q.Push(s.ctx, b) }
func (s *memStream) Close() error               { s.q.CloseSender(); return nil }

func (t *MemTransport) Open(ctx context.Context, queryID string, target, exID int) (Stream, error) {
	reg, ok := t.Nodes[target]
	if !ok {
		return nil, fmt.Errorf("no node %d", target)
	}
	return &memStream{q: reg.Queue(queryID, exID), ctx: ctx}, nil
}

func (t *MemTransport) Recv(queryID string, exID, senders int) RecvQueue {
	return t.Nodes[t.Self].Recv(queryID, exID, senders)
}

// ---- exchange sink ----

// ExchangeSink is the root breaker of a worker fragment: it routes every
// output row to its destination stream(s).
type ExchangeSink struct {
	env     *Env
	f       *plan.Fragment
	targets []int
	mu      []sync.Mutex
	streams []Stream
}

// NewExchangeSink creates the sink for fragment f.
func NewExchangeSink(env *Env, f *plan.Fragment) *ExchangeSink {
	s := &ExchangeSink{env: env, f: f}
	if f.SinkKind == plan.ExGather {
		s.targets = []int{Coordinator}
	} else {
		for w := 0; w < env.Workers; w++ {
			s.targets = append(s.targets, w)
		}
	}
	s.mu = make([]sync.Mutex, len(s.targets))
	s.streams = make([]Stream, len(s.targets))
	return s
}

func (s *ExchangeSink) send(i int, b *vector.Batch) error {
	s.mu[i].Lock()
	defer s.mu[i].Unlock()
	if s.streams[i] == nil {
		st, err := s.env.Transport.Open(s.env.Ctx, s.env.QueryID, s.targets[i], s.f.SinkExID)
		if err != nil {
			return err
		}
		s.streams[i] = st
	}
	if b == nil {
		return nil
	}
	s.env.Stats.ExchangeRows.Add(int64(b.Count()))
	s.env.Stats.ExchangeBytes.Add(b.SizeBytes())
	return s.streams[i].Send(b)
}

type exchangeLocal struct{ s *ExchangeSink }

func (s *ExchangeSink) local() Op { return exchangeLocal{s} }

func (l exchangeLocal) Push(b *vector.Batch) error {
	s := l.s
	if b.Count() == 0 {
		return nil
	}
	switch s.f.SinkKind {
	case plan.ExGather:
		return s.send(0, b.Compact())
	case plan.ExBroadcast:
		c := b.Compact()
		for i := range s.targets {
			if err := s.send(i, c); err != nil {
				return err
			}
		}
		return nil
	}
	// HashPartition: worker = (hash % Buckets) % N, the same function that
	// places DISTKEY buckets, so shuffled rows meet co-located ones.
	c := b.Compact()
	kv := make([]*vector.Vector, len(s.f.SinkKeys))
	for i, k := range s.f.SinkKeys {
		kv[i] = expr.EvalVec(k, c)
	}
	h := vector.HashRows(kv, c.N)
	idx := make([][]int32, len(s.targets))
	for r, x := range h {
		w := int(x%catalog.Buckets) % len(s.targets)
		idx[w] = append(idx[w], int32(r))
	}
	for w, ix := range idx {
		if len(ix) == 0 {
			continue
		}
		part := (&vector.Batch{Vecs: c.Vecs, N: c.N, Sel: ix}).Compact()
		if err := s.send(w, part); err != nil {
			return err
		}
	}
	return nil
}

func (l exchangeLocal) Close() error { return nil }

func (s *ExchangeSink) finish(env *Env) error {
	// Every receiver counts end-of-stream from every sender, so streams
	// are opened (and closed) even to targets that got no rows.
	var first error
	for i := range s.targets {
		if err := s.send(i, nil); err != nil && first == nil {
			first = err
		}
		s.mu[i].Lock()
		if s.streams[i] != nil {
			if err := s.streams[i].Close(); err != nil && first == nil {
				first = err
			}
			s.streams[i] = nil
		}
		s.mu[i].Unlock()
	}
	return first
}

// Abort closes any open streams without error handling (on failure).
func (s *ExchangeSink) Abort() {
	for i := range s.streams {
		s.mu[i].Lock()
		s.streams[i] = nil
		s.mu[i].Unlock()
	}
}

// RunWorkerFragment runs a fragment instance whose output goes to an
// exchange.
func RunWorkerFragment(env *Env, f *plan.Fragment) error {
	sink := NewExchangeSink(env, f)
	return RunFragment(env, f, sink)
}
