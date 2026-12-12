package exec

import (
	"errors"
	"io"
	"sync/atomic"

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

type limitState struct{ remaining atomic.Int64 }

type limitOp struct {
	st   *limitState
	next Op
}

func limitFactory(n int) opFactory {
	st := &limitState{}
	st.remaining.Store(int64(n))
	return func(next Op) Op { return &limitOp{st: st, next: next} }
}

func (l *limitOp) Push(b *vector.Batch) error {
	c := int64(b.Count())
	if c == 0 {
		return nil
	}
	after := l.st.remaining.Add(-c)
	take := c
	if after < 0 {
		take = c + after
	}
	if take <= 0 {
		return errStop
	}
	if take < c {
		cut := *b
		sel := make([]int32, take)
		for k := range sel {
			sel[k] = int32(b.Row(k))
		}
		cut.Sel = sel
		b = &cut
	}
	if err := l.next.Push(b); err != nil {
		return err
	}
	if after <= 0 {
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
