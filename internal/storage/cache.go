package storage

import (
	"container/list"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

// DefaultBlockSize is the cache granularity.
const DefaultBlockSize = 1 << 20

// CacheStats reports cache effectiveness.
type CacheStats struct {
	Hits, Misses, Evictions atomic.Int64
	BytesFromRemote         atomic.Int64
}

// CachedStore is the step-9 managed-storage tier: every object lives in the
// remote store, and the worker's local disk holds an LRU cache of fixed-size
// blocks of recently read objects. Writes go straight to the remote store
// (objects are immutable, so cached blocks never go stale).
type CachedStore struct {
	Remote    ObjectStore
	dir       string
	capacity  int64
	blockSize int64

	mu    sync.Mutex
	lru   *list.List // front = most recent; values are *cacheEntry
	index map[string]*list.Element
	used  int64
	fill  map[string]*sync.WaitGroup // single-flight block loads

	Stats CacheStats
}

type cacheEntry struct {
	id   string
	size int64
}

// NewCachedStore creates a cache in dir holding up to capacity bytes.
func NewCachedStore(remote ObjectStore, dir string, capacity int64) (*CachedStore, error) {
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &CachedStore{
		Remote: remote, dir: dir, capacity: capacity, blockSize: DefaultBlockSize,
		lru: list.New(), index: map[string]*list.Element{}, fill: map[string]*sync.WaitGroup{},
	}, nil
}

// Used returns the bytes currently cached.
func (c *CachedStore) Used() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}

func (c *CachedStore) Put(key string, r io.Reader) error { return c.Remote.Put(key, r) }
func (c *CachedStore) List(p string) ([]ObjectInfo, error) {
	return c.Remote.List(p)
}
func (c *CachedStore) Delete(key string) error { return c.Remote.Delete(key) }

func (c *CachedStore) Open(key string) (Object, error) {
	o, err := c.Remote.Open(key)
	if err != nil {
		return nil, err
	}
	return &cachedObject{c: c, key: key, remote: o}, nil
}

type cachedObject struct {
	c      *CachedStore
	key    string
	remote Object
}

func (o *cachedObject) Size() int64  { return o.remote.Size() }
func (o *cachedObject) Close() error { return o.remote.Close() }

func (o *cachedObject) ReadAt(b []byte, off int64) (int, error) {
	size := o.remote.Size()
	if off >= size {
		return 0, io.EOF
	}
	n := 0
	for n < len(b) && off < size {
		blk := off / o.c.blockSize
		data, err := o.c.block(o.key, o.remote, blk)
		if err != nil {
			return n, err
		}
		within := off - blk*o.c.blockSize
		k := copy(b[n:], data[within:])
		n += k
		off += int64(k)
	}
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

func (c *CachedStore) blockPath(id string) string {
	h := sha1.Sum([]byte(id))
	return filepath.Join(c.dir, hex.EncodeToString(h[:]))
}

// block returns one block, from local disk if cached, else from remote.
func (c *CachedStore) block(key string, remote Object, blk int64) ([]byte, error) {
	id := fmt.Sprintf("%s#%d", key, blk)
	for {
		c.mu.Lock()
		if el, ok := c.index[id]; ok {
			c.lru.MoveToFront(el)
			c.mu.Unlock()
			data, err := os.ReadFile(c.blockPath(id))
			if err == nil {
				c.Stats.Hits.Add(1)
				return data, nil
			}
			c.mu.Lock()
			c.removeLocked(el)
			c.mu.Unlock()
			continue
		}
		if wg, ok := c.fill[id]; ok {
			c.mu.Unlock()
			wg.Wait()
			continue
		}
		wg := &sync.WaitGroup{}
		wg.Add(1)
		c.fill[id] = wg
		c.mu.Unlock()

		data, err := c.load(remote, blk)
		c.mu.Lock()
		delete(c.fill, id)
		if err == nil {
			c.insertLocked(id, data)
		}
		c.mu.Unlock()
		wg.Done()
		c.Stats.Misses.Add(1)
		return data, err
	}
}

func (c *CachedStore) load(remote Object, blk int64) ([]byte, error) {
	start := blk * c.blockSize
	n := min(c.blockSize, remote.Size()-start)
	data := make([]byte, n)
	if _, err := remote.ReadAt(data, start); err != nil && err != io.EOF {
		return nil, err
	}
	c.Stats.BytesFromRemote.Add(n)
	return data, nil
}

func (c *CachedStore) insertLocked(id string, data []byte) {
	if int64(len(data)) > c.capacity {
		return
	}
	if err := os.WriteFile(c.blockPath(id), data, 0o644); err != nil {
		return
	}
	c.index[id] = c.lru.PushFront(&cacheEntry{id: id, size: int64(len(data))})
	c.used += int64(len(data))
	for c.used > c.capacity {
		c.removeLocked(c.lru.Back())
		c.Stats.Evictions.Add(1)
	}
}

func (c *CachedStore) removeLocked(el *list.Element) {
	e := el.Value.(*cacheEntry)
	c.lru.Remove(el)
	delete(c.index, e.id)
	c.used -= e.size
	os.Remove(c.blockPath(e.id))
}
