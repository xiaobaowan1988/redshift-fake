package exec

import (
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// hashTable is the build side of a hash join: all build rows concatenated
// column-wise, their key vectors, and bucket chains.
type hashTable struct {
	data   *vector.Batch
	keys   []*vector.Vector
	hashes []uint64
	heads  []int32
	next   []int32
	mask   uint64
}

func buildHashTable(types_ []types.Type, batches []*vector.Batch, keyExprs []*expr.Expr) *hashTable {
	data := concatBatches(types_, batches)
	ht := &hashTable{data: data}
	for _, k := range keyExprs {
		ht.keys = append(ht.keys, expr.EvalVec(k, data))
	}
	n := data.N
	ht.hashes = vector.HashRows(ht.keys, n)
	size := 1
	for size < 2*n {
		size <<= 1
	}
	ht.heads = make([]int32, size)
	for i := range ht.heads {
		ht.heads[i] = -1
	}
	ht.next = make([]int32, n)
	ht.mask = uint64(size - 1)
	for j := n - 1; j >= 0; j-- {
		nullKey := false
		for _, k := range ht.keys {
			if k.IsNull(j) {
				nullKey = true
			}
		}
		if nullKey {
			ht.next[j] = -1
			continue // NULL keys never match
		}
		b := ht.hashes[j] & ht.mask
		ht.next[j] = ht.heads[b]
		ht.heads[b] = int32(j)
	}
	return ht
}

// concatBatches concatenates batches (compacting selections).
func concatBatches(ts []types.Type, batches []*vector.Batch) *vector.Batch {
	out := &vector.Batch{Vecs: make([]*vector.Vector, len(ts))}
	cols := make([][]*vector.Vector, len(ts))
	for _, b := range batches {
		b = b.Compact()
		out.N += b.N
		for c := range ts {
			cols[c] = append(cols[c], b.Vecs[c])
		}
	}
	for c, t := range ts {
		if len(cols[c]) == 1 {
			out.Vecs[c] = cols[c][0]
		} else {
			out.Vecs[c] = vector.Concat(t, cols[c])
		}
	}
	return out
}

// probe finds matching build rows for every live row of a probe batch.
func (ht *hashTable) probe(keys []*vector.Vector, n int, fn func(k int, j int32) error) error {
	h := vector.HashRows(keys, n)
	for k := 0; k < n; k++ {
		for j := ht.heads[h[k]&ht.mask]; j >= 0; j = ht.next[j] {
			if ht.hashes[j] != h[k] {
				continue
			}
			eq := true
			for c, kv := range keys {
				if !vector.EqualAt(kv, k, ht.keys[c], int(j)) {
					eq = false
					break
				}
			}
			if eq {
				if err := fn(k, j); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// ---- build breaker ----

type joinBuild struct {
	env  *Env
	n    *plan.Node
	mu   sync.Mutex
	rows []*vector.Batch
	size int64

	ht      *hashTable
	spilled *graceJoin // set when the build side exceeded the memory budget
}

func newJoinBuild(env *Env, n *plan.Node) *joinBuild { return &joinBuild{env: env, n: n} }

type joinBuildLocal struct {
	jb   *joinBuild
	rows []*vector.Batch
	size int64
}

func (j *joinBuild) local() Op { return &joinBuildLocal{jb: j} }

func (l *joinBuildLocal) Push(b *vector.Batch) error {
	c := b.Compact()
	l.rows = append(l.rows, c)
	l.size += c.SizeBytes()
	return nil
}

func (l *joinBuildLocal) Close() error {
	l.jb.mu.Lock()
	l.jb.rows = append(l.jb.rows, l.rows...)
	l.jb.size += l.size
	l.jb.mu.Unlock()
	return nil
}

func (j *joinBuild) finish(env *Env) error {
	notePeak(env, j.size)
	if env.MemBudget > 0 && j.size > env.MemBudget {
		g, err := newGraceJoin(env, j.n, j.rows)
		if err != nil {
			return err
		}
		j.spilled = g
		j.rows = nil
		return nil
	}
	j.ht = buildHashTable(j.n.Inputs[1].Types(), j.rows, j.n.BuildKeys)
	j.rows = nil
	return nil
}

func notePeak(env *Env, n int64) {
	for {
		cur := env.Stats.PeakMemory.Load()
		if n <= cur || env.Stats.PeakMemory.CompareAndSwap(cur, n) {
			return
		}
	}
}

// ---- probe operator ----

type probeOp struct {
	env      *Env
	n        *plan.Node
	jb       *joinBuild
	next     Op
	probeW   int
	closeCnt *closeCounter
}

type closeCounter struct {
	mu      sync.Mutex
	threads int
	closed  int
}

func probeFactory(env *Env, n *plan.Node, jb *joinBuild) opFactory {
	cc := &closeCounter{}
	return func(next Op) Op {
		cc.mu.Lock()
		cc.threads++
		cc.mu.Unlock()
		return &probeOp{env: env, n: n, jb: jb, next: next, probeW: len(n.Inputs[0].Out), closeCnt: cc}
	}
}

func (p *probeOp) Push(b *vector.Batch) error {
	if p.jb.spilled != nil {
		return p.jb.spilled.addProbe(b)
	}
	return joinBatch(p.jb.ht, p.n, b, p.next.Push)
}

// joinBatch probes one batch and pushes joined output in BatchSize chunks.
func joinBatch(ht *hashTable, n *plan.Node, b *vector.Batch, emit func(*vector.Batch) error) error {
	cnt := b.Count()
	if cnt == 0 || ht.data.N == 0 {
		return nil
	}
	keys := make([]*vector.Vector, len(n.ProbeKeys))
	for i, k := range n.ProbeKeys {
		keys[i] = expr.EvalVec(k, b)
	}
	var pIdx, bIdx []int32
	flush := func() error {
		if len(pIdx) == 0 {
			return nil
		}
		out := &vector.Batch{N: len(pIdx), Vecs: make([]*vector.Vector, 0, len(b.Vecs)+len(ht.data.Vecs))}
		for _, v := range b.Vecs {
			out.Vecs = append(out.Vecs, v.Gather(pIdx))
		}
		for _, v := range ht.data.Vecs {
			out.Vecs = append(out.Vecs, v.Gather(bIdx))
		}
		pIdx, bIdx = pIdx[:0], bIdx[:0]
		if n.Residual != nil {
			expr.Filter(n.Residual, out)
			if out.Count() == 0 {
				return nil
			}
		}
		return emit(out)
	}
	err := ht.probe(keys, cnt, func(k int, j int32) error {
		pIdx = append(pIdx, int32(b.Row(k)))
		bIdx = append(bIdx, j)
		if len(pIdx) >= vector.BatchSize {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

func (p *probeOp) Close() error {
	if p.jb.spilled != nil {
		// The last thread to finish probing joins the spilled partitions
		// and pushes the result down its own operator chain.
		p.closeCnt.mu.Lock()
		p.closeCnt.closed++
		last := p.closeCnt.closed == p.closeCnt.threads
		p.closeCnt.mu.Unlock()
		if last {
			if err := p.jb.spilled.run(p.next.Push); err != nil {
				return err
			}
		}
	}
	return p.next.Close()
}
