package exec

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// spillPartitions is the fan-out of partitioned spilling.
const spillPartitions = 16

// spillSet is a set of partition files on local disk (step 8). Rows are
// routed by hash so that each partition can later be processed alone.
type spillSet struct {
	env   *Env
	dir   string
	parts int
	mu    []sync.Mutex
	files []*os.File
	ws    []*vector.BatchWriter
}

func newSpillSet(env *Env, kind string, parts int) (*spillSet, error) {
	base := env.SpillDir
	if base == "" {
		base = os.TempDir()
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(base, "rsf-spill-"+kind+"-")
	if err != nil {
		return nil, err
	}
	s := &spillSet{env: env, dir: dir, parts: parts, mu: make([]sync.Mutex, parts), files: make([]*os.File, parts), ws: make([]*vector.BatchWriter, parts)}
	return s, nil
}

func (s *spillSet) write(p int, b *vector.Batch) error {
	s.mu[p].Lock()
	defer s.mu[p].Unlock()
	if s.files[p] == nil {
		f, err := os.Create(filepath.Join(s.dir, "part"+itoa(p)))
		if err != nil {
			return err
		}
		s.files[p] = f
		s.ws[p] = vector.NewBatchWriter(f)
	}
	before := s.ws[p].N
	err := s.ws[p].Write(b)
	s.env.Stats.SpilledBytes.Add(s.ws[p].N - before)
	return err
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	for ; i > 0; i /= 10 {
		b = append([]byte{byte('0' + i%10)}, b...)
	}
	return string(b)
}

// partitionOf returns the spill partition of every row given its key hash.
// High bits are used so spilling is independent of bucket placement.
func partitionOf(h []uint64, parts int) []int {
	out := make([]int, len(h))
	for i, x := range h {
		out[i] = int((x >> 40) % uint64(parts))
	}
	return out
}

// writeByHash splits a dense batch by partition and appends each piece.
func (s *spillSet) writeByHash(b *vector.Batch, h []uint64) error {
	idx := make([][]int32, s.parts)
	for i, p := range partitionOf(h, s.parts) {
		idx[p] = append(idx[p], int32(i))
	}
	for p, ix := range idx {
		if len(ix) == 0 {
			continue
		}
		if err := s.write(p, (&vector.Batch{Vecs: b.Vecs, N: b.N, Sel: ix}).Compact()); err != nil {
			return err
		}
	}
	return nil
}

// writePartitioned routes rows by the hash of their first keyCols columns.
func (s *spillSet) writePartitioned(b *vector.Batch, keyCols int) error {
	b = b.Compact()
	return s.writeByHash(b, vector.HashRows(b.Vecs[:keyCols], b.N))
}

// writeByExprs routes rows by the hash of key expressions.
func (s *spillSet) writeByExprs(b *vector.Batch, keys []*expr.Expr) error {
	b = b.Compact()
	kv := make([]*vector.Vector, len(keys))
	for i, k := range keys {
		kv[i] = expr.EvalVec(k, b)
	}
	return s.writeByHash(b, vector.HashRows(kv, b.N))
}

// read streams partition p's batches.
func (s *spillSet) read(p int, fn func(*vector.Batch) error) error {
	s.mu[p].Lock()
	f := s.files[p]
	if f == nil {
		s.mu[p].Unlock()
		return nil
	}
	if err := s.ws[p].Flush(); err != nil {
		s.mu[p].Unlock()
		return err
	}
	s.mu[p].Unlock()
	r, err := os.Open(f.Name())
	if err != nil {
		return err
	}
	defer r.Close()
	br := vector.NewBatchReader(r)
	for {
		b, err := br.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := fn(b); err != nil {
			return err
		}
	}
}

func (s *spillSet) remove() {
	for _, f := range s.files {
		if f != nil {
			f.Close()
		}
	}
	os.RemoveAll(s.dir)
}

// ---- grace hash join ----

// graceJoin partitions both join inputs to disk by key hash and joins
// partition by partition, so only one build partition is in memory at once.
type graceJoin struct {
	env       *Env
	n         *plan.Node
	build     *spillSet
	probe     *spillSet
	buildRows int
	buildNull bool
}

func newGraceJoin(env *Env, n *plan.Node, buildRows []*vector.Batch, total int, hasNull bool) (*graceJoin, error) {
	g := &graceJoin{env: env, n: n, buildRows: total, buildNull: hasNull}
	var err error
	if g.build, err = newSpillSet(env, "join-build", spillPartitions); err != nil {
		return nil, err
	}
	if g.probe, err = newSpillSet(env, "join-probe", spillPartitions); err != nil {
		g.build.remove()
		return nil, err
	}
	env.Stats.SpillEvents.Add(1)
	for _, b := range buildRows {
		if err := g.build.writeByExprs(b, n.BuildKeys); err != nil {
			return nil, err
		}
	}
	return g, nil
}

func (g *graceJoin) addProbe(b *vector.Batch) error {
	if b.Count() == 0 {
		return nil
	}
	return g.probe.writeByExprs(b, g.n.ProbeKeys)
}

func (g *graceJoin) run(emit func(*vector.Batch) error) error {
	defer g.build.remove()
	defer g.probe.remove()
	bt := g.n.Inputs[1].Types()
	for p := 0; p < spillPartitions; p++ {
		var rows []*vector.Batch
		var size int64
		if err := g.build.read(p, func(b *vector.Batch) error {
			rows = append(rows, b)
			size += b.SizeBytes()
			return nil
		}); err != nil {
			return err
		}
		if len(rows) == 0 && (g.n.JoinType == plan.JoinInner || g.n.JoinType == plan.JoinSemi) {
			continue
		}
		notePeak(g.env, size)
		ht := buildHashTable(bt, rows, g.n.BuildKeys)
		st := newJoinState(g.n, ht, g.buildRows, g.buildNull)
		if err := g.probe.read(p, func(b *vector.Batch) error {
			return joinBatch(st, g.n, b, emit)
		}); err != nil {
			return err
		}
		if g.n.JoinType == plan.JoinFull {
			if err := emitUnmatchedBuild(st, g.n.Inputs[0].Types(), emit); err != nil {
				return err
			}
		}
	}
	return nil
}
