// Package storage abstracts the object store that holds immutable data
// files, manifests and deletion vectors (step 4), plus the local NVMe block
// cache that turns worker disks into an LRU tier over it (step 9).
package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

// ErrNotFound is returned for missing objects.
var ErrNotFound = errors.New("object not found")

// Object is an open, immutable object supporting random reads.
type Object interface {
	io.ReaderAt
	Size() int64
	Close() error
}

// ObjectInfo describes a stored object.
type ObjectInfo struct {
	Key     string
	Size    int64
	ModTime time.Time
}

// ObjectStore is an S3/OSS-like key/value blob store. Objects are written
// once and never modified.
type ObjectStore interface {
	Put(key string, r io.Reader) error
	Open(key string) (Object, error)
	List(prefix string) ([]ObjectInfo, error)
	Delete(key string) error
}

// PutBytes stores b under key.
func PutBytes(s ObjectStore, key string, b []byte) error { return s.Put(key, bytes.NewReader(b)) }

// PutFile uploads a local file.
func PutFile(s ObjectStore, key, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return s.Put(key, f)
}

// Get reads a whole object.
func Get(s ObjectStore, key string) ([]byte, error) {
	o, err := s.Open(key)
	if err != nil {
		return nil, err
	}
	defer o.Close()
	b := make([]byte, o.Size())
	if _, err := o.ReadAt(b, 0); err != nil && err != io.EOF {
		return nil, err
	}
	return b, nil
}

// Stats counts traffic to a store.
type Stats struct {
	Gets      atomic.Int64
	BytesRead atomic.Int64
	Puts      atomic.Int64
}

// LocalStore keeps objects as files under Dir. Latency, when set, is added
// to every read request to emulate a remote object store.
type LocalStore struct {
	Dir     string
	Latency time.Duration
	Stats   Stats
}

// NewLocalStore creates the directory if needed.
func NewLocalStore(dir string) (*LocalStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	return &LocalStore{Dir: abs}, nil
}

func (s *LocalStore) path(key string) (string, error) {
	clean := filepath.Clean("/" + key)
	if clean == "/" || strings.Contains(key, "..") {
		return "", fmt.Errorf("invalid object key %q", key)
	}
	return filepath.Join(s.Dir, filepath.FromSlash(clean)), nil
}

func (s *LocalStore) Put(key string, r io.Reader) error {
	p, err := s.path(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".tmp-*")
	if err != nil {
		return err
	}
	if _, err := io.Copy(tmp, r); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	s.Stats.Puts.Add(1)
	// rename is atomic: readers see either nothing or the whole object.
	return os.Rename(tmp.Name(), p)
}

type localObject struct {
	f     *os.File
	size  int64
	store *LocalStore
}

func (o *localObject) ReadAt(b []byte, off int64) (int, error) {
	if o.store.Latency > 0 {
		time.Sleep(o.store.Latency)
	}
	o.store.Stats.Gets.Add(1)
	n, err := o.f.ReadAt(b, off)
	o.store.Stats.BytesRead.Add(int64(n))
	return n, err
}
func (o *localObject) Size() int64  { return o.size }
func (o *localObject) Close() error { return o.f.Close() }

func (s *LocalStore) Open(key string) (Object, error) {
	p, err := s.path(key)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(p)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return &localObject{f: f, size: st.Size(), store: s}, nil
}

func (s *LocalStore) List(prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	root := s.Dir
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() || strings.HasPrefix(d.Name(), ".tmp-") {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		key := filepath.ToSlash(rel)
		if !strings.HasPrefix(key, prefix) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		out = append(out, ObjectInfo{Key: key, Size: info.Size(), ModTime: info.ModTime()})
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, err
}

func (s *LocalStore) Delete(key string) error {
	p, err := s.path(key)
	if err != nil {
		return err
	}
	if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}
