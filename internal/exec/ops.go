package exec

import (
	"errors"
	"io"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// ---- Filter ----

type filterOp struct {
	pred *expr.Expr
	next Op
}

func filterFactory(pred *expr.Expr) opFactory {
	return func(next Op) Op { return &filterOp{pred: pred, next: next} }
}

func (f *filterOp) Push(b *vector.Batch) error {
	// Work on a shallow copy so the input's selection vector is untouched.
	c := *b
	if b.Sel != nil {
		c.Sel = append([]int32(nil), b.Sel...)
	}
	expr.Filter(f.pred, &c)
	if c.Count() == 0 {
		return nil
	}
	return f.next.Push(&c)
}

func (f *filterOp) Close() error { return f.next.Close() }

// ---- Project ----

type projectOp struct {
	exprs []*expr.Expr
	next  Op
}

func projectFactory(exprs []*expr.Expr) opFactory {
	return func(next Op) Op { return &projectOp{exprs: exprs, next: next} }
}

func (p *projectOp) Push(b *vector.Batch) error {
	out := &vector.Batch{N: b.Count(), Vecs: make([]*vector.Vector, len(p.exprs))}
	for i, e := range p.exprs {
		out.Vecs[i] = expr.EvalVec(e, b)
	}
	return p.next.Push(out)
}

func (p *projectOp) Close() error { return p.next.Close() }

// ---- Limit ----

// limitState is shared by a LIMIT's per-thread operators: first skip rows
// (OFFSET), then pass at most remaining rows (-1 = no limit).
type limitState struct {
	mu        sync.Mutex
	skip      int64
	remaining int64
}

type limitOp struct {
	st   *limitState
	next Op
}

func limitFactory(n, offset int) opFactory {
	st := &limitState{skip: int64(offset), remaining: int64(n)}
	return func(next Op) Op { return &limitOp{st: st, next: next} }
}

func (l *limitOp) Push(b *vector.Batch) error {
	c := int64(b.Count())
	if c == 0 {
		return nil
	}
	st := l.st
	st.mu.Lock()
	skip := min(st.skip, c)
	st.skip -= skip
	take := c - skip
	if st.remaining >= 0 {
		take = min(take, st.remaining)
		st.remaining -= take
	}
	done := st.remaining == 0
	st.mu.Unlock()
	if take > 0 {
		if take < c {
			cut := *b
			sel := make([]int32, take)
			for k := range sel {
				sel[k] = int32(b.Row(int(skip) + k))
			}
			cut.Sel = sel
			b = &cut
		}
		if err := l.next.Push(b); err != nil {
			return err
		}
	}
	if done {
		return errStop
	}
	return nil
}

func (l *limitOp) Close() error { return l.next.Close() }

// ---- Values ----

type valuesSource struct{ n *plan.Node }

func (v *valuesSource) morsels(env *Env) ([]morsel, error) {
	b := vector.FromRows(v.n.Types(), v.n.Rows)
	b.N = len(v.n.Rows)
	return []morsel{func(emit func(*vector.Batch) error) error { return emit(b) }}, nil
}

// ---- Exchange receiver ----

type recvSource struct{ n *plan.Node }

func (r *recvSource) morsels(env *Env) ([]morsel, error) {
	q := env.Transport.Recv(env.QueryID, r.n.ExID, r.n.Senders)
	// Several threads drain the same queue in parallel.
	t := env.threads()
	ms := make([]morsel, t)
	for i := range ms {
		ms[i] = func(emit func(*vector.Batch) error) error {
			for {
				b, err := q.Next(env.Ctx)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				if err := emit(b); err != nil {
					return err
				}
			}
		}
	}
	return ms, nil
}
