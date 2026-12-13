package engine

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Workload management (step 8): queries are admitted into queues with a
// fixed number of slots. Each slot owns a share of the queue's memory,
// which becomes the per-operator memory budget (operators spill to disk
// beyond it). Short queries (small estimated scans) are routed to a fast
// queue so they don't wait behind long ones. When a queue with concurrency
// scaling is full, queries burst onto transient extra clusters instead of
// waiting.

// QueueConfig describes a WLM queue.
type QueueConfig struct {
	Name     string
	Slots    int
	MemBytes int64   // total memory of the queue, split across slots
	MaxRows  float64 // route here only when the estimated scan is below (0 = any)
	Scaling  bool    // burst to concurrency-scaling clusters when full
	Timeout  time.Duration
}

// DefaultQueues: a short-query queue and a default queue with scaling.
func DefaultQueues() []QueueConfig {
	return []QueueConfig{
		{Name: "short", Slots: 4, MemBytes: 256 << 20, MaxRows: 1e6, Timeout: 30 * time.Second},
		{Name: "default", Slots: 4, MemBytes: 2 << 30, Scaling: true},
	}
}

// DefaultScalingMemory is the memory shared by all concurrency-scaling
// clusters when SetScalingMemory was not called.
const DefaultScalingMemory = 1 << 30

// scalingSlots is how many queries one scaling cluster runs at once.
const scalingSlots = 4

// ScalingFactory starts a transient cluster for concurrency scaling.
type ScalingFactory func(ctx context.Context) (Runner, func(), error)

type queue struct {
	cfg              QueueConfig
	sem              chan struct{}
	mu               sync.Mutex
	queued, admitted int64
	scaled, timeouts int64
	totalWait        time.Duration
}

// WLM admits queries into queues.
type WLM struct {
	queues []*queue

	scaleMu     sync.Mutex
	factory     ScalingFactory
	maxClusters int
	idle        time.Duration
	scalingMem  int64 // memory of all scaling clusters together
	clusters    []*burst
	stop        chan struct{}
	stopOnce    sync.Once
}

type burst struct {
	r        Runner
	shutdown func()
	busy     int
	capacity int
	lastUsed time.Time
}

// NewWLM creates a WLM with the given queues.
func NewWLM(qs []QueueConfig) *WLM {
	w := &WLM{stop: make(chan struct{})}
	w.SetQueues(qs)
	return w
}

// SetQueues replaces the queue configuration (only while idle).
func (w *WLM) SetQueues(qs []QueueConfig) {
	w.queues = nil
	for _, c := range qs {
		if c.Slots <= 0 {
			c.Slots = 1
		}
		w.queues = append(w.queues, &queue{cfg: c, sem: make(chan struct{}, c.Slots)})
	}
}

// EnableScaling turns on concurrency scaling with up to max transient
// clusters that are shut down after idle time without queries.
func (w *WLM) EnableScaling(f ScalingFactory, max int, idle time.Duration) {
	w.scaleMu.Lock()
	defer w.scaleMu.Unlock()
	w.factory, w.maxClusters, w.idle = f, max, idle
	if w.scalingMem == 0 {
		w.scalingMem = DefaultScalingMemory
	}
	go w.reaper()
}

// SetScalingMemory sets the memory all concurrency-scaling clusters have
// together. A query sent to a scaling cluster gets an equal share of it,
// whatever the per-slot memory of the queue it overflowed from: those
// queries run outside the queue's slots, so the queue's memory does not
// account for them. This matters most when scaling clusters run inside
// the coordinator process (rsf coordinator), where their memory is the
// coordinator's own.
func (w *WLM) SetScalingMemory(total int64) {
	w.scaleMu.Lock()
	defer w.scaleMu.Unlock()
	w.scalingMem = total
}

// scalingBudget is the memory budget of one query on a scaling cluster.
func (w *WLM) scalingBudget() int64 {
	n := int64(max(1, w.maxClusters) * scalingSlots)
	return max(w.scalingMem/n, 1<<20)
}

func (w *WLM) reaper() {
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-t.C:
		}
		w.scaleMu.Lock()
		kept := w.clusters[:0]
		for _, c := range w.clusters {
			if c.busy == 0 && time.Since(c.lastUsed) > w.idle {
				go c.shutdown()
				continue
			}
			kept = append(kept, c)
		}
		w.clusters = kept
		w.scaleMu.Unlock()
	}
}

// Close shuts down scaling clusters.
func (w *WLM) Close() {
	w.stopOnce.Do(func() { close(w.stop) })
	w.scaleMu.Lock()
	defer w.scaleMu.Unlock()
	for _, c := range w.clusters {
		c.shutdown()
	}
	w.clusters = nil
}

func (w *WLM) queue(name string) *queue {
	for _, q := range w.queues {
		if q.cfg.Name == name {
			return q
		}
	}
	return nil
}

// Slot is an admitted query's reservation.
type Slot struct {
	Queue     string
	Waited    time.Duration
	MemBudget int64
	Scaling   Runner // non-nil when the query runs on a scaling cluster
	release   func()
}

// Release returns the slot.
func (s *Slot) Release() {
	if s != nil && s.release != nil {
		s.release()
		s.release = nil
	}
}

func (w *WLM) route(est float64, force string) *queue {
	if force != "" {
		if q := w.queue(force); q != nil {
			return q
		}
	}
	for _, q := range w.queues {
		if q.cfg.MaxRows > 0 && est < q.cfg.MaxRows {
			return q
		}
	}
	for _, q := range w.queues {
		if q.cfg.MaxRows == 0 {
			return q
		}
	}
	return w.queues[len(w.queues)-1]
}

// Admit reserves a slot for a query with the estimated scan size.
func (w *WLM) Admit(ctx context.Context, est float64, force string) (*Slot, error) {
	q := w.route(est, force)
	slot := &Slot{Queue: q.cfg.Name, MemBudget: q.cfg.MemBytes / int64(q.cfg.Slots)}
	start := time.Now()
	select {
	case q.sem <- struct{}{}:
		q.mu.Lock()
		q.admitted++
		q.mu.Unlock()
		slot.release = func() { <-q.sem }
		return slot, nil
	default:
	}
	if q.cfg.Scaling {
		if r, rel, budget, ok := w.burst(ctx); ok {
			q.mu.Lock()
			q.admitted++
			q.scaled++
			q.mu.Unlock()
			slot.Scaling, slot.release, slot.MemBudget = r, rel, budget
			return slot, nil
		}
	}
	q.mu.Lock()
	q.queued++
	q.mu.Unlock()
	var timeout <-chan time.Time
	if q.cfg.Timeout > 0 {
		t := time.NewTimer(q.cfg.Timeout)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case q.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timeout:
		q.mu.Lock()
		q.timeouts++
		q.mu.Unlock()
		return nil, fmt.Errorf("query timed out after %v waiting in WLM queue %s", q.cfg.Timeout, q.cfg.Name)
	}
	slot.Waited = time.Since(start)
	q.mu.Lock()
	q.admitted++
	q.totalWait += slot.Waited
	q.mu.Unlock()
	slot.release = func() { <-q.sem }
	return slot, nil
}

// burst finds or starts a scaling cluster with spare capacity.
func (w *WLM) burst(ctx context.Context) (Runner, func(), int64, bool) {
	w.scaleMu.Lock()
	defer w.scaleMu.Unlock()
	if w.factory == nil {
		return nil, nil, 0, false
	}
	var c *burst
	for _, x := range w.clusters {
		if x.busy < x.capacity {
			c = x
			break
		}
	}
	if c == nil {
		if len(w.clusters) >= w.maxClusters {
			return nil, nil, 0, false
		}
		r, shutdown, err := w.factory(ctx)
		if err != nil {
			return nil, nil, 0, false
		}
		c = &burst{r: r, shutdown: shutdown, capacity: scalingSlots}
		w.clusters = append(w.clusters, c)
	}
	c.busy++
	return c.r, func() {
		w.scaleMu.Lock()
		c.busy--
		c.lastUsed = time.Now()
		w.scaleMu.Unlock()
	}, w.scalingBudget(), true
}

// ScalingInfo describes active scaling clusters ("" if disabled).
func (w *WLM) ScalingInfo() string {
	w.scaleMu.Lock()
	defer w.scaleMu.Unlock()
	if w.factory == nil {
		return ""
	}
	busy := 0
	for _, c := range w.clusters {
		busy += c.busy
	}
	return fmt.Sprintf("%d active clusters (max %d), %d running queries, %d MiB per query", len(w.clusters), w.maxClusters, busy, w.scalingBudget()>>20)
}

// ScalingClusters returns the number of active scaling clusters.
func (w *WLM) ScalingClusters() int {
	w.scaleMu.Lock()
	defer w.scaleMu.Unlock()
	return len(w.clusters)
}

func (w *WLM) show() *types.Result {
	r := &types.Result{Columns: []types.Column{{Name: "queue", Type: types.String}, {Name: "slots", Type: types.Int64},
		{Name: "running", Type: types.Int64}, {Name: "mem_per_slot", Type: types.Int64}, {Name: "admitted", Type: types.Int64},
		{Name: "queued", Type: types.Int64}, {Name: "scaled", Type: types.Int64}, {Name: "timeouts", Type: types.Int64},
		{Name: "avg_wait_ms", Type: types.Float64}}}
	for _, q := range w.queues {
		q.mu.Lock()
		avg := 0.0
		if q.queued > 0 {
			avg = float64(q.totalWait.Microseconds()) / 1000 / float64(q.queued)
		}
		r.Rows = append(r.Rows, []types.Value{types.StringValue(q.cfg.Name), types.IntValue(int64(q.cfg.Slots)),
			types.IntValue(int64(len(q.sem))), types.IntValue(q.cfg.MemBytes / int64(q.cfg.Slots)), types.IntValue(q.admitted),
			types.IntValue(q.queued), types.IntValue(q.scaled), types.IntValue(q.timeouts), types.FloatValue(avg)})
		q.mu.Unlock()
	}
	return r
}
