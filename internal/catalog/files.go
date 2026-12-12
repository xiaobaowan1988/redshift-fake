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
	batches, err := conform(m, batches)
	if err != nil {
		return nil, err
	}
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

// conform checks and conforms the values of batches to the declared types
// of m's columns (integer ranges, numeric precision and scale, REAL
// precision, character lengths). Batches whose columns need no change are
// returned as they are.
func conform(m *Manifest, batches []*vector.Batch) ([]*vector.Batch, error) {
	decls := make([]types.Decl, len(m.Schema.Cols))
	active := false
	for i, c := range m.Schema.Cols {
		if c.Decl != "" {
			decls[i] = types.ParseDecl(c.Decl)
			active = active || decls[i].Active()
		}
	}
	if !active {
		return batches, nil
	}
	out := make([]*vector.Batch, len(batches))
	for bi, b := range batches {
		nb := &vector.Batch{Vecs: append([]*vector.Vector(nil), b.Vecs...), N: b.N, Sel: b.Sel}
		for c, d := range decls {
			if c >= len(b.Vecs) || !d.Active() {
				continue
			}
			v := b.Vecs[c]
			tt := m.Schema.Cols[c].Type
			var bld *vector.Builder // set once a value changes
			n := b.Count()
			if v.Type != tt {
				bld = vector.NewBuilder(tt, n) // e.g. numeric(5,2) into numeric(10,2)
			}
			for k := 0; k < n; k++ {
				row := b.Row(k)
				if v.IsNull(row) {
					if bld != nil {
						bld.AppendNull()
					}
					continue
				}
				fits := false
				switch d.Kind {
				case "varchar":
					fits = len(v.StrBytes(row)) <= d.Len
				case "smallint":
					fits = v.I64[row] >= -32768 && v.I64[row] <= 32767
				case "integer":
					fits = v.I64[row] >= -1<<31 && v.I64[row] <= 1<<31-1
				case "numeric":
					fits = v.Type == tt
				}
				if fits {
					if bld != nil {
						bld.AppendFrom(v, row)
					}
					continue
				}
				val := v.Value(row)
				cv, err := d.Conform(val, false)
				if err != nil {
					return nil, err
				}
				if bld == nil && !sameValue(cv, val) {
					// rebuild the column over the batch's selected rows
					bld = vector.NewBuilder(tt, n)
					for j := 0; j < k; j++ {
						bld.AppendFrom(v, b.Row(j))
					}
				}
				if bld != nil {
					bld.Append(cv)
				}
			}
			if bld != nil {
				// the rebuilt column is dense: select all its rows
				nb = densify(nb, c, bld.Build())
			}
		}
		out[bi] = nb
	}
	return out, nil
}

func sameValue(a, b types.Value) bool {
	return a.Null == b.Null && a.Type == b.Type && a.I == b.I && a.S == b.S && (a.F == b.F || (a.F != a.F && b.F != b.F))
}

// densify returns b with column c replaced by vec, which holds b's selected
// rows densely: the other columns are gathered to match.
func densify(b *vector.Batch, c int, vec *vector.Vector) *vector.Batch {
	if b.Sel == nil {
		b.Vecs[c] = vec
		return b
	}
	nb := &vector.Batch{Vecs: make([]*vector.Vector, len(b.Vecs)), N: len(b.Sel)}
	for i, v := range b.Vecs {
		if i == c {
			nb.Vecs[i] = vec
		} else {
			nb.Vecs[i] = v.Gather(b.Sel)
		}
	}
	return nb
}
