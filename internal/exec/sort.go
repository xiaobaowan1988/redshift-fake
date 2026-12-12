package exec

import (
	"container/heap"
	"errors"
	"io"
	"os"
	"sort"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// sortBreaker sorts its input. With a limit it keeps only the top N rows.
// Over the memory budget, each thread writes sorted runs to disk and the
// final output is a k-way merge of the runs (external merge sort).
type sortBreaker struct {
	env *Env
	n   *plan.Node
	materialized

	mu     sync.Mutex
	parts  []*vector.Batch
	runs   []string
	runDir string
}

func newSortBreaker(env *Env, n *plan.Node) *sortBreaker { return &sortBreaker{env: env, n: n} }

type sortLocal struct {
	s     *sortBreaker
	rows  []*vector.Batch
	size  int64
	limit int64
}

func (s *sortBreaker) local() Op {
	l := &sortLocal{s: s}
	if s.env.MemBudget > 0 {
		l.limit = max(s.env.MemBudget/int64(s.env.threads()), 1<<16)
	}
	return l
}

func (l *sortLocal) Push(b *vector.Batch) error {
	c := b.Compact()
	l.rows = append(l.rows, c)
	l.size += c.SizeBytes()
	if l.limit > 0 && l.size > l.limit {
		sorted := l.s.sortRows(l.rows)
		if err := l.s.writeRun(sorted); err != nil {
			return err
		}
		l.rows, l.size = nil, 0
	}
	return nil
}

func (l *sortLocal) Close() error {
	l.s.mu.Lock()
	l.s.parts = append(l.s.parts, l.rows...)
	l.s.mu.Unlock()
	return nil
}

// sortRows concatenates batches and returns them sorted (top-N trimmed).
func (s *sortBreaker) sortRows(batches []*vector.Batch) *vector.Batch {
	all := concatBatches(s.n.Types(), batches)
	keys := make([]*vector.Vector, len(s.n.Keys))
	for i, k := range s.n.Keys {
		keys[i] = expr.EvalVec(k.Expr, all)
	}
	perm := make([]int32, all.N)
	for i := range perm {
		perm[i] = int32(i)
	}
	sort.SliceStable(perm, func(a, b int) bool {
		return compareRows(keys, s.n.Keys, int(perm[a]), keys, int(perm[b])) < 0
	})
	if s.n.Limit >= 0 && len(perm) > s.n.Limit {
		perm = perm[:s.n.Limit]
	}
	return (&vector.Batch{Vecs: all.Vecs, N: all.N, Sel: perm}).Compact()
}

func compareRows(ka []*vector.Vector, spec []plan.SortKey, i int, kb []*vector.Vector, j int) int {
	for c, k := range spec {
		if ni, nj := ka[c].IsNull(i), kb[c].IsNull(j); ni || nj {
			switch {
			case ni && nj:
				continue
			case ni == k.NullsFirst:
				return -1
			default:
				return 1
			}
		}
		r := vector.CompareAt(ka[c], i, kb[c], j)
		if r != 0 {
			if k.Desc {
				return -r
			}
			return r
		}
	}
	return 0
}

func (s *sortBreaker) writeRun(b *vector.Batch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runDir == "" {
		base := s.env.SpillDir
		if base == "" {
			base = os.TempDir()
		}
		os.MkdirAll(base, 0o755)
		dir, err := os.MkdirTemp(base, "rsf-sort-")
		if err != nil {
			return err
		}
		s.runDir = dir
	}
	f, err := os.CreateTemp(s.runDir, "run-")
	if err != nil {
		return err
	}
	defer f.Close()
	w := vector.NewBatchWriter(f)
	for _, part := range vector.Split(b, vector.BatchSize) {
		if err := w.Write(part); err != nil {
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	s.env.Stats.SpilledBytes.Add(w.N)
	s.env.Stats.SpillEvents.Add(1)
	s.runs = append(s.runs, f.Name())
	return nil
}

func (s *sortBreaker) finish(env *Env) error {
	if len(s.runs) == 0 {
		var size int64
		for _, p := range s.parts {
			size += p.SizeBytes()
		}
		notePeak(env, size)
		sorted := s.sortRows(s.parts)
		s.parts = nil
		if sorted.N == 0 {
			return nil
		}
		for _, b := range vector.Split(sorted, vector.BatchSize) {
			s.add(b)
		}
		return nil
	}
	defer os.RemoveAll(s.runDir)
	if len(s.parts) > 0 {
		if err := s.writeRun(s.sortRows(s.parts)); err != nil {
			return err
		}
		s.parts = nil
	}
	return s.merge()
}

// run cursor for the k-way merge
type runCursor struct {
	r    *vector.BatchReader
	f    *os.File
	b    *vector.Batch
	keys []*vector.Vector
	pos  int
}

func (c *runCursor) advance(spec []plan.SortKey) (bool, error) {
	c.pos++
	for c.b == nil || c.pos >= c.b.N {
		b, err := c.r.Read()
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		c.b, c.pos = b, 0
		c.keys = make([]*vector.Vector, len(spec))
		for i, k := range spec {
			c.keys[i] = expr.EvalVec(k.Expr, b)
		}
	}
	return true, nil
}

type runHeap struct {
	cs   []*runCursor
	spec []plan.SortKey
}

func (h *runHeap) Len() int { return len(h.cs) }
func (h *runHeap) Less(i, j int) bool {
	a, b := h.cs[i], h.cs[j]
	return compareRows(a.keys, h.spec, a.pos, b.keys, b.pos) < 0
}
func (h *runHeap) Swap(i, j int) { h.cs[i], h.cs[j] = h.cs[j], h.cs[i] }
func (h *runHeap) Push(x any)    { h.cs = append(h.cs, x.(*runCursor)) }
func (h *runHeap) Pop() any {
	x := h.cs[len(h.cs)-1]
	h.cs = h.cs[:len(h.cs)-1]
	return x
}

func (s *sortBreaker) merge() error {
	h := &runHeap{spec: s.n.Keys}
	defer func() {
		for _, c := range h.cs {
			c.f.Close()
		}
	}()
	for _, path := range s.runs {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		c := &runCursor{r: vector.NewBatchReader(f), f: f, pos: -1}
		ok, err := c.advance(s.n.Keys)
		if err != nil {
			f.Close()
			return err
		}
		if ok {
			h.cs = append(h.cs, c)
		} else {
			f.Close()
		}
	}
	heap.Init(h)
	ts := s.n.Types()
	newBuilders := func() []*vector.Builder {
		bs := make([]*vector.Builder, len(ts))
		for i, t := range ts {
			bs[i] = vector.NewBuilder(t, vector.BatchSize)
		}
		return bs
	}
	out := newBuilders()
	emitted := 0
	flush := func() {
		if out[0] == nil || out[0].Len() == 0 && len(ts) > 0 {
			return
		}
		b := &vector.Batch{Vecs: make([]*vector.Vector, len(ts))}
		for i, bl := range out {
			b.Vecs[i] = bl.Build()
		}
		if len(ts) > 0 {
			b.N = b.Vecs[0].Len
		}
		s.add(b)
		out = newBuilders()
	}
	for h.Len() > 0 && (s.n.Limit < 0 || emitted < s.n.Limit) {
		c := h.cs[0]
		for i, v := range c.b.Vecs {
			out[i].AppendFrom(v, c.pos)
		}
		emitted++
		if len(ts) > 0 && out[0].Len() >= vector.BatchSize {
			flush()
		}
		ok, err := c.advance(s.n.Keys)
		if err != nil {
			return err
		}
		if ok {
			heap.Fix(h, 0)
		} else {
			heap.Pop(h)
			c.f.Close()
		}
	}
	flush()
	return nil
}

var _ = types.Int64
