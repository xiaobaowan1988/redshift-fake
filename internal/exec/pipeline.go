package exec

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// Op is a push-based operator: Push receives a batch and pushes results to
// the next operator by direct call; Close flushes at end of input.
type Op interface {
	Push(b *vector.Batch) error
	Close() error
}

// morsel is a unit of source work; it pushes batches through emit.
type morsel func(emit func(*vector.Batch) error) error

// source produces the morsels of a pipeline.
type source interface {
	morsels(env *Env) ([]morsel, error)
}

// opFactory creates one thread's instance of a streaming operator.
type opFactory func(next Op) Op

// breaker is a pipeline sink with per-thread local state.
type breaker interface {
	local() Op
	finish(env *Env) error
}

type pipeline struct {
	src     source
	ops     []opFactory
	sink    breaker
	ordered bool // single thread, morsels in order (after a Sort)
	deps    []*pipeline
	done    bool
}

type pipeBuilder struct {
	src     source
	ops     []opFactory
	ordered bool
	deps    []*pipeline
}

// Fragment runs one plan fragment instance.
func RunFragment(env *Env, f *plan.Fragment, out breaker) error {
	pb, err := compile(env, f.Root)
	if err != nil {
		return err
	}
	final := &pipeline{src: pb.src, ops: pb.ops, sink: out, ordered: pb.ordered, deps: pb.deps}
	return runPipeline(env, final)
}

func runPipeline(env *Env, p *pipeline) error {
	if p.done {
		return nil
	}
	for _, d := range p.deps {
		if err := runPipeline(env, d); err != nil {
			return err
		}
	}
	if err := env.Ctx.Err(); err != nil {
		return err
	}
	ms, err := p.src.morsels(env)
	if c, ok := p.src.(interface{ cleanup() }); ok {
		defer c.cleanup()
	}
	if err != nil {
		return err
	}
	threads := env.threads()
	if p.ordered || len(ms) < threads {
		threads = max(1, min(threads, len(ms)))
	}
	if p.ordered {
		threads = 1
	}
	chains := make([]Op, threads)
	for t := range chains {
		var op Op = p.sink.local()
		for i := len(p.ops) - 1; i >= 0; i-- {
			op = p.ops[i](op)
		}
		chains[t] = op
	}
	var (
		next    atomic.Int64
		wg      sync.WaitGroup
		mu      sync.Mutex
		first   error
		stopped atomic.Bool
	)
	for t := 0; t < threads; t++ {
		wg.Add(1)
		go func(chain Op) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					mu.Lock()
					if first == nil {
						if re, ok := r.(expr.RuntimeError); ok {
							first = re
						} else {
							first = fmt.Errorf("internal error: %v", r)
						}
					}
					mu.Unlock()
				}
			}()
			for {
				i := int(next.Add(1) - 1)
				if i >= len(ms) || stopped.Load() || env.Ctx.Err() != nil {
					return
				}
				if err := ms[i](chain.Push); err != nil {
					if errors.Is(err, errStop) {
						stopped.Store(true)
						return
					}
					mu.Lock()
					if first == nil {
						first = err
					}
					mu.Unlock()
					stopped.Store(true)
					return
				}
			}
		}(chains[t])
	}
	wg.Wait()
	if first != nil {
		return first
	}
	if err := env.Ctx.Err(); err != nil {
		return err
	}
	for _, c := range chains {
		if err := c.Close(); err != nil && !errors.Is(err, errStop) {
			return err
		}
	}
	p.done = true
	return p.sink.finish(env)
}

// compile turns a plan subtree into an open pipeline producing its output.
func compile(env *Env, n *plan.Node) (*pipeBuilder, error) {
	switch n.Kind {
	case plan.KScan:
		return &pipeBuilder{src: newScanSource(env, n)}, nil
	case plan.KValues:
		return &pipeBuilder{src: &valuesSource{n: n}, ordered: true}, nil
	case plan.KRecv:
		return &pipeBuilder{src: &recvSource{n: n}}, nil
	case plan.KFilter:
		pb, err := compile(env, n.Inputs[0])
		if err != nil {
			return nil, err
		}
		pb.ops = append(pb.ops, filterFactory(n.Pred))
		return pb, nil
	case plan.KProject:
		pb, err := compile(env, n.Inputs[0])
		if err != nil {
			return nil, err
		}
		pb.ops = append(pb.ops, projectFactory(n.Exprs))
		return pb, nil
	case plan.KLimit:
		pb, err := compile(env, n.Inputs[0])
		if err != nil {
			return nil, err
		}
		pb.ops = append(pb.ops, limitFactory(n.Limit, n.Offset))
		return pb, nil
	case plan.KJoin:
		build, err := compile(env, n.Inputs[1])
		if err != nil {
			return nil, err
		}
		ht := newJoinBuild(env, n)
		bp := &pipeline{src: build.src, ops: build.ops, sink: ht, ordered: build.ordered, deps: build.deps}
		probe, err := compile(env, n.Inputs[0])
		if err != nil {
			return nil, err
		}
		probe.deps = append(probe.deps, bp)
		probe.ops = append(probe.ops, probeFactory(env, n, ht))
		probe.ordered = false
		return probe, nil
	case plan.KAgg:
		if n.Codegen && env.Codegen != nil {
			if k := env.Codegen.Lookup(n); k != nil {
				pb, err := compileCodegenAgg(env, n, k)
				if err != nil || pb != nil {
					return pb, err
				}
			}
		}
		in, err := compile(env, n.Inputs[0])
		if err != nil {
			return nil, err
		}
		agg := newAggBreaker(env, n)
		ap := &pipeline{src: in.src, ops: in.ops, sink: agg, ordered: in.ordered, deps: in.deps}
		return &pipeBuilder{src: agg, deps: []*pipeline{ap}}, nil
	case plan.KWindow:
		in, err := compile(env, n.Inputs[0])
		if err != nil {
			return nil, err
		}
		w := newWindowBreaker(env, n)
		wp := &pipeline{src: in.src, ops: in.ops, sink: w, ordered: in.ordered, deps: in.deps}
		return &pipeBuilder{src: w, deps: []*pipeline{wp}}, nil
	case plan.KUnion:
		// Every input pipeline feeds one buffer the union then reads.
		buf := &unionBuffer{}
		var deps []*pipeline
		for _, in := range n.Inputs {
			pb, err := compile(env, in)
			if err != nil {
				return nil, err
			}
			deps = append(deps, &pipeline{src: pb.src, ops: pb.ops, sink: buf, ordered: pb.ordered, deps: pb.deps})
		}
		return &pipeBuilder{src: buf, deps: deps}, nil
	case plan.KSort:
		in, err := compile(env, n.Inputs[0])
		if err != nil {
			return nil, err
		}
		s := newSortBreaker(env, n)
		sp := &pipeline{src: in.src, ops: in.ops, sink: s, ordered: in.ordered, deps: in.deps}
		return &pipeBuilder{src: s, deps: []*pipeline{sp}, ordered: true}, nil
	}
	return nil, fmt.Errorf("exec: cannot compile %s", n.Kind)
}

// ---- materialized output source shared by breakers ----

type materialized struct {
	mu      sync.Mutex
	batches []*vector.Batch
}

func (m *materialized) add(b *vector.Batch) {
	m.mu.Lock()
	m.batches = append(m.batches, b)
	m.mu.Unlock()
}

func (m *materialized) morsels(env *Env) ([]morsel, error) {
	ms := make([]morsel, len(m.batches))
	for i, b := range m.batches {
		b := b
		ms[i] = func(emit func(*vector.Batch) error) error { return emit(b) }
	}
	return ms, nil
}

// unionBuffer collects the rows of every input of a UnionAll.
type unionBuffer struct{ materialized }

type unionLocal struct{ u *unionBuffer }

func (l unionLocal) Push(b *vector.Batch) error {
	if b.Count() > 0 {
		l.u.add(b.Compact())
	}
	return nil
}
func (l unionLocal) Close() error { return nil }

func (u *unionBuffer) local() Op             { return unionLocal{u} }
func (u *unionBuffer) finish(env *Env) error { return nil }

// ---- result collection ----

// Collector is the root sink of the coordinator fragment.
type Collector struct {
	mu      sync.Mutex
	Batches []*vector.Batch
}

type collectorLocal struct{ c *Collector }

func (l collectorLocal) Push(b *vector.Batch) error {
	b = b.Compact()
	l.c.mu.Lock()
	l.c.Batches = append(l.c.Batches, b)
	l.c.mu.Unlock()
	return nil
}
func (l collectorLocal) Close() error { return nil }

func (c *Collector) local() Op             { return collectorLocal{c} }
func (c *Collector) finish(env *Env) error { return nil }

// NewCollector returns an empty result collector.
func NewCollector() *Collector { return &Collector{} }

// Breaker exposes Collector as a fragment sink.
func (c *Collector) Breaker() any { return c }

// RunToCollector runs a fragment whose output is collected locally.
func RunToCollector(env *Env, f *plan.Fragment, c *Collector) error {
	return RunFragment(env, f, c)
}
