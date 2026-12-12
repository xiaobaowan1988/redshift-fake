// Package exec runs plan fragments with vectorized, push-based pipelines.
//
// A fragment is compiled into pipelines separated by pipeline breakers
// (HashJoin build, HashAgg, Sort). Each pipeline has a source (table scan,
// exchange receiver, or a breaker's output), a chain of streaming
// operators called as direct function calls, and a sink. A fixed pool of
// threads executes a pipeline's morsels; every thread owns its operator
// chain and a local sink state that is merged when the pipeline finishes.
package exec

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// Stream sends batches to one receiver; Close signals end of stream.
type Stream interface {
	Send(b *vector.Batch) error
	Close() error
}

// RecvQueue yields batches from all senders of an exchange; it returns
// io.EOF once every sender has closed its stream.
type RecvQueue interface {
	Next(ctx context.Context) (*vector.Batch, error)
}

// Coordinator is the Stream target index of the coordinator.
const Coordinator = -1

// Transport moves exchange data between fragment instances.
type Transport interface {
	Open(ctx context.Context, queryID string, target, exID int) (Stream, error)
	Recv(queryID string, exID, senders int) RecvQueue
}

// Stats are counters for one query (shared by all its fragments on a node).
type Stats struct {
	RowGroups      atomic.Int64
	ZoneMapPruned  atomic.Int64
	LatePruned     atomic.Int64
	RowsScanned    atomic.Int64
	BytesScanned   atomic.Int64
	FilesScanned   atomic.Int64
	ExchangeBytes  atomic.Int64
	ExchangeRows   atomic.Int64
	SpilledBytes   atomic.Int64
	SpillEvents    atomic.Int64
	CodegenBatches atomic.Int64
	CodegenUsed    atomic.Bool
	PeakMemory     atomic.Int64
}

// StatsSnapshot is a plain copy of Stats.
type StatsSnapshot struct {
	RowGroups, ZoneMapPruned, LatePruned      int64
	RowsScanned, BytesScanned, FilesScanned   int64
	ExchangeBytes, ExchangeRows               int64
	SpilledBytes, SpillEvents, CodegenBatches int64
	CodegenUsed                               bool
	PeakMemory                                int64
}

// Snapshot copies the counters.
func (s *Stats) Snapshot() StatsSnapshot {
	return StatsSnapshot{
		RowGroups: s.RowGroups.Load(), ZoneMapPruned: s.ZoneMapPruned.Load(), LatePruned: s.LatePruned.Load(),
		RowsScanned: s.RowsScanned.Load(), BytesScanned: s.BytesScanned.Load(), FilesScanned: s.FilesScanned.Load(),
		ExchangeBytes: s.ExchangeBytes.Load(), ExchangeRows: s.ExchangeRows.Load(),
		SpilledBytes: s.SpilledBytes.Load(), SpillEvents: s.SpillEvents.Load(), CodegenBatches: s.CodegenBatches.Load(),
		CodegenUsed: s.CodegenUsed.Load(), PeakMemory: s.PeakMemory.Load(),
	}
}

// Add accumulates another snapshot.
func (s *StatsSnapshot) Add(o StatsSnapshot) {
	s.RowGroups += o.RowGroups
	s.ZoneMapPruned += o.ZoneMapPruned
	s.LatePruned += o.LatePruned
	s.RowsScanned += o.RowsScanned
	s.BytesScanned += o.BytesScanned
	s.FilesScanned += o.FilesScanned
	s.ExchangeBytes += o.ExchangeBytes
	s.ExchangeRows += o.ExchangeRows
	s.SpilledBytes += o.SpilledBytes
	s.SpillEvents += o.SpillEvents
	s.CodegenBatches += o.CodegenBatches
	s.CodegenUsed = s.CodegenUsed || o.CodegenUsed
	s.PeakMemory = max(s.PeakMemory, o.PeakMemory)
}

// CodegenRunner executes a compiled scan->filter->aggregate pipeline for one
// RowGroup (installed by the codegen package).
type CodegenRunner interface {
	// Lookup returns a compiled kernel for the aggregation node, or nil if
	// none is ready yet (in which case a background compile may start).
	Lookup(agg any) Kernel
}

// Kernel is a compiled pipeline: it consumes whole column chunks, probing
// the hash tables of the inner joins fused into it (nearest the scan
// first), and returns one partial-state batch.
type Kernel interface {
	Run(cols []*vector.Vector, n int, deleted []byte, joins []JoinTable) (*vector.Batch, error)
}

// JoinTable is a built join hash table as a kernel reads it.
type JoinTable struct {
	Cols   []*vector.Vector // build rows
	Keys   []*vector.Vector // build key values
	Hashes []uint64         // per build row (vector.HashRows of Keys)
	Heads  []int32          // bucket -> first build row, -1 = empty
	Next   []int32          // build row -> next row in its bucket
	Mask   uint64
}

// Env is everything a fragment instance needs to run.
type Env struct {
	Ctx       context.Context
	QueryID   string
	Worker    int // this worker's index (Coordinator on the coordinator)
	Workers   int
	Catalog   *catalog.Service
	Objects   storage.ObjectStore
	Transport Transport
	Threads   int
	// MemBudget is the per-operator memory budget in bytes (0 = unlimited);
	// HashAgg, HashJoin and Sort spill to SpillDir beyond it.
	MemBudget int64
	SpillDir  string
	Stats     *Stats
	Codegen   CodegenRunner
	// RowsPerBatch overrides vector.BatchSize for scans (tests).
	RowsPerBatch int
}

func (e *Env) threads() int {
	if e.Threads > 0 {
		return e.Threads
	}
	return runtime.NumCPU()
}

func (e *Env) batchSize() int {
	if e.RowsPerBatch > 0 {
		return e.RowsPerBatch
	}
	return vector.BatchSize
}

// errStop ends a pipeline early (LIMIT satisfied).
var errStop = errors.New("pipeline stopped")
