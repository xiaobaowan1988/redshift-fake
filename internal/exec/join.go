package exec

import (
	"sync"
	"sync/atomic"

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

// joinState is a built hash table plus what non-inner join types need:
// per-build-row match flags (FULL) and global build facts (null-aware mark).
type joinState struct {
	ht        *hashTable
	matched   []uint32 // FULL: set atomically when a build row matched
	buildRows int      // rows on the whole build side
	buildNull bool     // some build row has a NULL key
}

func newJoinState(n *plan.Node, ht *hashTable, buildRows int, buildNull bool) *joinState {
	st := &joinState{ht: ht, buildRows: buildRows, buildNull: buildNull}
	if n.JoinType == plan.JoinFull {
		st.matched = make([]uint32, ht.data.N)
	}
	return st
}

type joinBuild struct {
	env  *Env
	n    *plan.Node
	mu   sync.Mutex
	rows []*vector.Batch
	size int64

	st      *joinState
	spilled *graceJoin // set when the build side exceeded the memory budget
	noSpill bool       // probed by a compiled kernel: always in memory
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

// buildFacts counts build rows and detects NULL keys.
func buildFacts(n *plan.Node, rows []*vector.Batch) (int, bool) {
	total, hasNull := 0, false
	for _, b := range rows {
		total += b.N
		if n.NullAware && !hasNull {
			for _, k := range n.BuildKeys {
				v := expr.EvalVec(k, b)
				for i := 0; i < v.Len; i++ {
					if v.IsNull(i) {
						hasNull = true
						break
					}
				}
			}
		}
	}
	return total, hasNull
}

func (j *joinBuild) finish(env *Env) error {
	notePeak(env, j.size)
	total, hasNull := buildFacts(j.n, j.rows)
	if env.MemBudget > 0 && j.size > env.MemBudget && !j.noSpill {
		g, err := newGraceJoin(env, j.n, j.rows, total, hasNull)
		if err != nil {
			return err
		}
		j.spilled = g
		j.rows = nil
		return nil
	}
	ht := buildHashTable(j.n.Inputs[1].Types(), j.rows, j.n.BuildKeys)
	j.st = newJoinState(j.n, ht, total, hasNull)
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
		return &probeOp{env: env, n: n, jb: jb, next: next, closeCnt: cc}
	}
}

func (p *probeOp) Push(b *vector.Batch) error {
	if p.jb.spilled != nil {
		return p.jb.spilled.addProbe(b)
	}
	return joinBatch(p.jb.st, p.n, b, p.next.Push)
}

// match states of a probe row
const (
	mNone uint8 = iota
	mNull       // a key-matching build row made the residual NULL
	mTrue
)

// joinBatch probes one batch and pushes joined output in BatchSize chunks.
func joinBatch(st *joinState, n *plan.Node, b *vector.Batch, emit func(*vector.Batch) error) error {
	cnt := b.Count()
	if cnt == 0 {
		return nil
	}
	ht := st.ht
	jt := n.JoinType
	if ht.data.N == 0 && (jt == plan.JoinInner || jt == plan.JoinSemi) {
		return nil
	}
	keys := make([]*vector.Vector, len(n.ProbeKeys))
	for i, k := range n.ProbeKeys {
		keys[i] = expr.EvalVec(k, b)
	}
	var state []uint8 // per probe row match state, for non-inner joins
	if jt != plan.JoinInner {
		state = make([]uint8, cnt)
	}
	gatherProbe := func(idx []int32) []*vector.Vector {
		out := make([]*vector.Vector, len(b.Vecs))
		for i, v := range b.Vecs {
			out[i] = v.Gather(idx)
		}
		return out
	}
	var kIdx, pIdx, bIdx []int32
	flush := func() error {
		if len(pIdx) == 0 {
			return nil
		}
		defer func() { kIdx, pIdx, bIdx = kIdx[:0], pIdx[:0], bIdx[:0] }()
		needJoined := jt.OutputsBuild() || n.Residual != nil || n.MarkCond != nil
		var out *vector.Batch
		if needJoined {
			out = &vector.Batch{N: len(pIdx), Vecs: gatherProbe(pIdx)}
			for _, v := range ht.data.Vecs {
				out.Vecs = append(out.Vecs, v.Gather(bIdx))
			}
		}
		// The residual must be TRUE for a pair to match; a mark join's
		// MarkCond then decides TRUE / NULL (unknown) / FALSE.
		var res, mc *vector.Vector
		if n.Residual != nil {
			res = expr.EvalVec(n.Residual, out)
		}
		if n.MarkCond != nil {
			mc = expr.EvalVec(n.MarkCond, out)
		}
		var keep []int32
		for i := range pIdx {
			if res != nil && (res.IsNull(i) || res.I64[i] == 0) {
				continue
			}
			ok, null := true, false
			if mc != nil {
				null = mc.IsNull(i)
				ok = !null && mc.I64[i] != 0
			}
			if ok {
				keep = append(keep, int32(i))
			}
			if state != nil {
				k := kIdx[i]
				switch {
				case ok:
					state[k] = mTrue
				case null && state[k] == mNone:
					state[k] = mNull
				}
			}
			if ok && st.matched != nil {
				atomic.StoreUint32(&st.matched[bIdx[i]], 1)
			}
		}
		if !jt.OutputsBuild() || len(keep) == 0 {
			return nil
		}
		if len(keep) < out.N {
			out.Sel = keep
		}
		return emit(out)
	}
	err := ht.probe(keys, cnt, func(k int, j int32) error {
		if state != nil && state[k] == mTrue && !jt.OutputsBuild() {
			return nil // semi/anti/mark: already decided
		}
		kIdx = append(kIdx, int32(k))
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
	if err := flush(); err != nil {
		return err
	}
	switch jt {
	case plan.JoinLeft, plan.JoinFull:
		var idx []int32
		for k := 0; k < cnt; k++ {
			if state[k] != mTrue {
				idx = append(idx, int32(b.Row(k)))
			}
		}
		if len(idx) == 0 {
			return nil
		}
		return emitPadded(gatherProbe(idx), ht.data, len(idx), emit)
	case plan.JoinSemi, plan.JoinAnti:
		want := jt == plan.JoinSemi
		var idx []int32
		for k := 0; k < cnt; k++ {
			if (state[k] == mTrue) == want {
				idx = append(idx, int32(b.Row(k)))
			}
		}
		if len(idx) == 0 {
			return nil
		}
		return emit(&vector.Batch{N: len(idx), Vecs: gatherProbe(idx)})
	case plan.JoinMark:
		mb := vector.NewBuilder(types.Bool, cnt)
		for k := 0; k < cnt; k++ {
			s := state[k]
			if s != mTrue && n.NullAware {
				keyNull := false
				for _, kv := range keys {
					if kv.IsNull(k) {
						keyNull = true
					}
				}
				if (keyNull && st.buildRows > 0) || (!keyNull && st.buildNull) {
					s = mNull
				}
			}
			switch s {
			case mTrue:
				mb.Append(types.BoolValue(true))
			case mNull:
				mb.AppendNull()
			default:
				mb.Append(types.BoolValue(false))
			}
		}
		idx := make([]int32, cnt)
		for k := range idx {
			idx[k] = int32(b.Row(k))
		}
		out := &vector.Batch{N: cnt, Vecs: append(gatherProbe(idx), mb.Build())}
		return emit(out)
	}
	return nil
}

// emitPadded emits probe columns with NULL build columns.
func emitPadded(probe []*vector.Vector, build *vector.Batch, n int, emit func(*vector.Batch) error) error {
	out := &vector.Batch{N: n, Vecs: probe}
	for _, v := range build.Vecs {
		out.Vecs = append(out.Vecs, vector.NullVector(v.Type, n))
	}
	return emit(out)
}

// emitUnmatchedBuild emits FULL join build rows that never matched, with
// NULL probe columns.
func emitUnmatchedBuild(st *joinState, probeTypes []types.Type, emit func(*vector.Batch) error) error {
	var idx []int32
	flush := func() error {
		if len(idx) == 0 {
			return nil
		}
		out := &vector.Batch{N: len(idx)}
		for _, t := range probeTypes {
			out.Vecs = append(out.Vecs, vector.NullVector(t, len(idx)))
		}
		for _, v := range st.ht.data.Vecs {
			out.Vecs = append(out.Vecs, v.Gather(idx))
		}
		idx = idx[:0]
		return emit(out)
	}
	for j := range st.matched {
		if atomic.LoadUint32(&st.matched[j]) == 0 {
			idx = append(idx, int32(j))
			if len(idx) >= vector.BatchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}

func (p *probeOp) Close() error {
	spilled := p.jb.spilled != nil
	if spilled || p.n.JoinType == plan.JoinFull {
		// The last thread to finish probing joins the spilled partitions
		// (or emits unmatched FULL-join build rows) through its own chain.
		p.closeCnt.mu.Lock()
		p.closeCnt.closed++
		last := p.closeCnt.closed == p.closeCnt.threads
		p.closeCnt.mu.Unlock()
		if last {
			var err error
			if spilled {
				err = p.jb.spilled.run(p.next.Push)
			} else {
				err = emitUnmatchedBuild(p.jb.st, p.n.Inputs[0].Types(), p.next.Push)
			}
			if err != nil {
				return err
			}
		}
	}
	return p.next.Close()
}
