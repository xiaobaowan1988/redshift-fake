package catalog

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/colfile"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// WriteOptions tune data file layout.
type WriteOptions struct {
	RowGroupSize int    // rows per RowGroup (default colfile.DefaultRowGroupSize)
	TempDir      string // where files are staged before upload
}

// BucketOf returns the distribution bucket of every live row of b.
func BucketOf(m *Manifest, b *vector.Batch, start int) []int {
	n := b.Count()
	out := make([]int, n)
	switch m.DistStyle {
	case DistKey:
		v := b.Vecs[m.DistKeyIndex()]
		if b.Sel != nil {
			v = v.Gather(b.Sel)
		}
		h := make([]uint64, n)
		v.Hash(h, true)
		for i := range out {
			out[i] = int(h[i] % Buckets)
		}
	case DistAll:
		// replicated tables live in bucket 0; every worker reads all of it
	default: // EVEN: round robin
		for i := range out {
			out[i] = (start + i) % Buckets
		}
	}
	return out
}

// WriteFiles partitions b by bucket, sorts each bucket by the SORTKEY and
// uploads one new immutable `.col` object per bucket, in parallel. The
// returned files are not visible to anyone until committed.
func (s *Service) WriteFiles(m *Manifest, batches []*vector.Batch, opts WriteOptions) ([]DataFile, error) {
	parts := make([][]*vector.Batch, Buckets)
	start := int(NewIDInt())
	for _, b := range batches {
		if b.Count() == 0 {
			continue
		}
		bk := BucketOf(m, b, start)
		start += b.Count()
		idx := make([][]int32, Buckets)
		for k, bucket := range bk {
			idx[bucket] = append(idx[bucket], int32(b.Row(k)))
		}
		for bucket, ix := range idx {
			if len(ix) > 0 {
				parts[bucket] = append(parts[bucket], &vector.Batch{Vecs: b.Vecs, N: b.N, Sel: ix})
			}
		}
	}
	tmp := opts.TempDir
	if tmp == "" {
		tmp = os.TempDir()
	}
	var (
		mu    sync.Mutex
		files []DataFile
		wg    sync.WaitGroup
		first error
	)
	for bucket, bs := range parts {
		if len(bs) == 0 {
			continue
		}
		wg.Add(1)
		go func(bucket int, bs []*vector.Batch) {
			defer wg.Done()
			f, err := s.writeOne(m, bucket, bs, opts, tmp)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if first == nil {
					first = err
				}
				return
			}
			files = append(files, f)
		}(bucket, bs)
	}
	wg.Wait()
	if first != nil {
		return nil, first
	}
	return files, nil
}

func (s *Service) writeOne(m *Manifest, bucket int, bs []*vector.Batch, opts WriteOptions, tmp string) (DataFile, error) {
	f, err := os.CreateTemp(tmp, "rsf-upload-*.col")
	if err != nil {
		return DataFile{}, err
	}
	path := f.Name()
	f.Close()
	defer os.Remove(path)
	rows := 0
	for _, b := range bs {
		rows += b.Count()
	}
	w, err := colfile.Create(path, &m.Schema, colfile.WriterOptions{
		RowGroupSize: opts.RowGroupSize, SortKey: m.SortKey, SortBufferRows: max(rows, 1),
	})
	if err != nil {
		return DataFile{}, err
	}
	for _, b := range bs {
		if err := w.AppendBatch(b); err != nil {
			w.Close()
			return DataFile{}, err
		}
	}
	if err := w.Close(); err != nil {
		return DataFile{}, err
	}
	st, err := os.Stat(path)
	if err != nil {
		return DataFile{}, err
	}
	key := s.DataKey(m.Name, bucket)
	if err := storage.PutFile(s.Objects, key, path); err != nil {
		return DataFile{}, err
	}
	return DataFile{Key: key, Bucket: bucket, Rows: int64(rows), Bytes: st.Size()}, nil
}

// NewIDInt returns a random small integer (EVEN distribution start).
func NewIDInt() uint32 {
	var b [4]byte
	copy(b[:], NewID())
	return binary.LittleEndian.Uint32(b[:]) % Buckets
}

// ---- deletion vectors (step 7) ----

const dvMagic = "RSDV"

// DeletionVector is a bitmap of deleted row positions within one file.
type DeletionVector struct {
	Bits []byte
	N    int // file rows
}

// NewDV returns an empty deletion vector for a file of n rows.
func NewDV(n int) *DeletionVector { return &DeletionVector{Bits: make([]byte, (n+7)/8), N: n} }

// Deleted reports whether row i is deleted.
func (d *DeletionVector) Deleted(i int) bool {
	return d != nil && d.Bits[i>>3]&(1<<(i&7)) != 0
}

// Set marks row i deleted.
func (d *DeletionVector) Set(i int) { d.Bits[i>>3] |= 1 << (i & 7) }

// Count returns the number of deleted rows.
func (d *DeletionVector) Count() int64 {
	var n int64
	for _, b := range d.Bits {
		for ; b != 0; b &= b - 1 {
			n++
		}
	}
	return n
}

// Encode serializes the deletion vector.
func (d *DeletionVector) Encode() []byte {
	b := []byte(dvMagic)
	b = binary.LittleEndian.AppendUint64(b, uint64(d.N))
	return append(b, d.Bits...)
}

// DecodeDV parses an encoded deletion vector.
func DecodeDV(b []byte) (*DeletionVector, error) {
	if len(b) < 12 || string(b[:4]) != dvMagic {
		return nil, fmt.Errorf("bad deletion vector")
	}
	n := int(binary.LittleEndian.Uint64(b[4:]))
	if len(b)-12 != (n+7)/8 {
		return nil, fmt.Errorf("deletion vector size mismatch")
	}
	return &DeletionVector{Bits: b[12:], N: n}, nil
}

// LoadDV reads a file's deletion vector (nil if none).
func (s *Service) LoadDV(f DataFile) (*DeletionVector, error) {
	if f.DV == "" {
		return nil, nil
	}
	b, err := storage.Get(s.Objects, f.DV)
	if err != nil {
		return nil, err
	}
	return DecodeDV(b)
}

// WriteDV uploads a deletion vector and returns the updated file entry.
func (s *Service) WriteDV(table string, f DataFile, dv *DeletionVector) (DataFile, error) {
	key := s.DVKey(table)
	if err := storage.PutBytes(s.Objects, key, dv.Encode()); err != nil {
		return f, err
	}
	f.DV = key
	f.Deleted = dv.Count()
	return f, nil
}

// TempDirFor returns a per-namespace staging dir under base.
func TempDirFor(base, ns string) string { return filepath.Join(base, ns) }

// ValidateRow checks a row against a schema.
func ValidateRow(s *types.Schema, row []types.Value) error {
	if len(row) != len(s.Cols) {
		return fmt.Errorf("expected %d values, got %d", len(s.Cols), len(row))
	}
	return nil
}
