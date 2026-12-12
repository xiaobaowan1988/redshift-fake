// Package meta is the external consensus/metadata service of step 4. The
// cluster itself runs no Raft/Paxos: all durable coordination state (the
// catalog pointer, worker registrations) lives in an etcd-like key/value
// store with
//
//   - a global, monotonically increasing revision; every key records the
//     revision of its last modification (ModRev),
//   - Compare-And-Swap on ModRev (optimistic transactions),
//   - TTL leases: keys attached to a lease vanish when it is not kept alive.
//
// Mem implements it in memory (optionally persisted to a JSON file); Server
// exposes it over HTTP and Client speaks that protocol, so coordinators and
// workers in separate processes share one store.
package meta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// KV is a stored key.
type KV struct {
	Key    string `json:"key"`
	Value  []byte `json:"value"`
	ModRev int64  `json:"mod_rev"`
	Lease  int64  `json:"lease,omitempty"`
}

// Store is the metadata service API.
type Store interface {
	// Get returns nil (and no error) when the key does not exist.
	Get(ctx context.Context, key string) (*KV, error)
	List(ctx context.Context, prefix string) ([]KV, error)
	Put(ctx context.Context, key string, value []byte, lease int64) (int64, error)
	// CAS writes value only if the key's ModRev equals modRev (0 = the key
	// must not exist). It returns whether it succeeded and the new revision.
	CAS(ctx context.Context, key string, modRev int64, value []byte) (bool, int64, error)
	Delete(ctx context.Context, key string) error
	Grant(ctx context.Context, ttl time.Duration) (int64, error)
	KeepAlive(ctx context.Context, lease int64) error
	Revoke(ctx context.Context, lease int64) error
}

// ErrLeaseNotFound is returned for expired or unknown leases.
var ErrLeaseNotFound = errors.New("lease not found or expired")

type lease struct {
	ttl    time.Duration
	expiry time.Time
	keys   map[string]bool
}

// Mem is an in-memory Store.
type Mem struct {
	mu        sync.Mutex
	rev       int64
	kv        map[string]*KV
	leases    map[int64]*lease
	nextLease int64
	persist   string
	now       func() time.Time
	stop      chan struct{}
}

type snapshot struct {
	Rev int64 `json:"rev"`
	KVs []KV  `json:"kvs"`
}

// NewMem creates a store. If persist is non-empty, non-leased keys are
// loaded from and saved to that file.
func NewMem(persist string) (*Mem, error) {
	m := &Mem{kv: map[string]*KV{}, leases: map[int64]*lease{}, persist: persist, now: time.Now, stop: make(chan struct{})}
	if persist != "" {
		b, err := os.ReadFile(persist)
		if err == nil {
			var s snapshot
			if err := json.Unmarshal(b, &s); err != nil {
				return nil, fmt.Errorf("meta: load %s: %w", persist, err)
			}
			m.rev = s.Rev
			for i := range s.KVs {
				kv := s.KVs[i]
				m.kv[kv.Key] = &kv
			}
		} else if !os.IsNotExist(err) {
			return nil, err
		}
	}
	go m.sweep()
	return m, nil
}

// Close stops the lease sweeper.
func (m *Mem) Close() { close(m.stop) }

func (m *Mem) sweep() {
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-t.C:
			m.mu.Lock()
			m.expireLocked()
			m.mu.Unlock()
		}
	}
}

func (m *Mem) expireLocked() {
	now := m.now()
	for id, l := range m.leases {
		if now.After(l.expiry) {
			m.revokeLocked(id)
		}
	}
}

func (m *Mem) revokeLocked(id int64) {
	l := m.leases[id]
	if l == nil {
		return
	}
	for k := range l.keys {
		if kv, ok := m.kv[k]; ok && kv.Lease == id {
			delete(m.kv, k)
			m.rev++
		}
	}
	delete(m.leases, id)
}

func (m *Mem) saveLocked() error {
	if m.persist == "" {
		return nil
	}
	s := snapshot{Rev: m.rev}
	for _, kv := range m.kv {
		if kv.Lease == 0 {
			s.KVs = append(s.KVs, *kv)
		}
	}
	sort.Slice(s.KVs, func(i, j int) bool { return s.KVs[i].Key < s.KVs[j].Key })
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	tmp := m.persist + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, m.persist)
}

func (m *Mem) Get(_ context.Context, key string) (*KV, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if kv, ok := m.kv[key]; ok {
		c := *kv
		return &c, nil
	}
	return nil, nil
}

func (m *Mem) List(_ context.Context, prefix string) ([]KV, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []KV
	for k, kv := range m.kv {
		if strings.HasPrefix(k, prefix) {
			out = append(out, *kv)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (m *Mem) putLocked(key string, value []byte, leaseID int64) (int64, error) {
	if leaseID != 0 {
		l, ok := m.leases[leaseID]
		if !ok {
			return 0, ErrLeaseNotFound
		}
		l.keys[key] = true
	}
	m.rev++
	m.kv[key] = &KV{Key: key, Value: append([]byte(nil), value...), ModRev: m.rev, Lease: leaseID}
	return m.rev, m.saveLocked()
}

func (m *Mem) Put(_ context.Context, key string, value []byte, leaseID int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.putLocked(key, value, leaseID)
}

func (m *Mem) CAS(_ context.Context, key string, modRev int64, value []byte) (bool, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := int64(0)
	if kv, ok := m.kv[key]; ok {
		cur = kv.ModRev
	}
	if cur != modRev {
		return false, cur, nil
	}
	rev, err := m.putLocked(key, value, 0)
	return err == nil, rev, err
}

func (m *Mem) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.kv[key]; ok {
		delete(m.kv, key)
		m.rev++
		return m.saveLocked()
	}
	return nil
}

func (m *Mem) Grant(_ context.Context, ttl time.Duration) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextLease++
	id := m.nextLease + m.rev<<20
	m.leases[id] = &lease{ttl: ttl, expiry: m.now().Add(ttl), keys: map[string]bool{}}
	return id, nil
}

func (m *Mem) KeepAlive(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.leases[id]
	if !ok || m.now().After(l.expiry) {
		return ErrLeaseNotFound
	}
	l.expiry = m.now().Add(l.ttl)
	return nil
}

func (m *Mem) Revoke(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.revokeLocked(id)
	return nil
}

// Session keeps a lease alive in the background, like an etcd session.
type Session struct {
	Lease   int64
	cancel  context.CancelFunc
	done    chan struct{}
	abandon atomic.Bool
	mu      sync.Mutex
	err     error
}

// Err returns the error that stopped the keep-alive loop (lease lost).
func (s *Session) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// NewSession grants a lease and refreshes it every ttl/3 until Close.
func NewSession(s Store, ttl time.Duration) (*Session, error) {
	id, err := s.Grant(context.Background(), ttl)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	sess := &Session{Lease: id, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(sess.done)
		t := time.NewTicker(ttl / 3)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				if !sess.abandon.Load() {
					s.Revoke(context.Background(), id)
				}
				return
			case <-t.C:
				if err := s.KeepAlive(ctx, id); err != nil && ctx.Err() == nil {
					sess.mu.Lock()
					sess.err = err
					sess.mu.Unlock()
					return
				}
			}
		}
	}()
	return sess, nil
}

// Close revokes the lease.
func (s *Session) Close() {
	s.cancel()
	<-s.done
}

// Abandon stops refreshing without revoking (simulates a crashed process).
func (s *Session) Abandon() {
	s.abandon.Store(true)
	s.cancel()
	<-s.done
}
