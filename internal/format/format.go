// Package format abstracts columnar file readers so the Scan operator can
// read native `.col` files and external data lake files (Parquet, CSV) the
// same way, with RowGroup statistics for predicate pushdown.
package format

import (
	"fmt"
	"strings"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/colfile"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// FileReader reads one data file as RowGroups of column vectors. Column
// indexes refer to the table schema the reader was opened with.
type FileReader interface {
	NumRowGroups() int
	RowGroupRows(rg int) int
	// ColumnStats returns min/max/null count; ok=false when unknown or the
	// chunk is entirely NULL (see AllNull).
	ColumnStats(rg, col int) (lo, hi types.Value, nulls int64, ok bool)
	ReadColumn(rg, col int) (*vector.Vector, error)
	BytesRead() int64
	Close() error
}

// Opener opens a file of a given format for a table schema.
type Opener func(obj storage.Object, schema *types.Schema, opts Options) (FileReader, error)

// Options carry format-specific settings.
type Options struct {
	Header    bool
	Delimiter rune
	// FieldIDs, when set, map each table column to a field id (Iceberg)
	// that columns of Parquet / Avro files are matched by; 0 matches by
	// name.
	FieldIDs []int
}

var (
	mu      sync.RWMutex
	openers = map[string]Opener{}
)

// Register installs an opener for a format name.
func Register(name string, o Opener) {
	mu.Lock()
	openers[name] = o
	mu.Unlock()
}

func init() {
	Register("col", func(obj storage.Object, schema *types.Schema, _ Options) (FileReader, error) {
		r, err := colfile.NewReader(obj)
		if err != nil {
			return nil, err
		}
		if len(r.Schema().Cols) != len(schema.Cols) {
			r.Close()
			return nil, fmt.Errorf("file has %d columns, table has %d", len(r.Schema().Cols), len(schema.Cols))
		}
		return colReader{r}, nil
	})
}

type colReader struct{ *colfile.Reader }

func (c colReader) ColumnStats(rg, col int) (types.Value, types.Value, int64, bool) {
	return c.Reader.ColumnStats(rg, col)
}

// Open opens key from the object store in the given format.
func Open(objs storage.ObjectStore, key, name string, schema *types.Schema, opts Options) (FileReader, error) {
	if name == "" {
		name = "col"
	}
	mu.RLock()
	o, ok := openers[strings.ToLower(name)]
	mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unsupported file format %q", name)
	}
	obj, err := objs.Open(key)
	if err != nil {
		return nil, err
	}
	r, err := o(obj, schema, opts)
	if err != nil {
		obj.Close()
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	return r, nil
}

// ObjectKey maps an s3:// URI (or a plain key prefix) to an object store
// key: the object store stands in for S3, so "s3://bucket/p/" is the key
// prefix "bucket/p/", as for COPY and UNLOAD.
func ObjectKey(location string) string {
	return strings.TrimPrefix(strings.TrimPrefix(location, "s3://"), "/")
}

// ListFiles lists the data files of an external table location (a key
// prefix or s3:// URI), filtered by extension for the format. Iceberg
// tables are resolved through their metadata instead.
func ListFiles(objs storage.ObjectStore, location, name string) ([]storage.ObjectInfo, error) {
	if strings.EqualFold(name, "iceberg") {
		return icebergFiles(objs, location)
	}
	prefix := ObjectKey(location)
	all, err := objs.List(prefix)
	if err != nil {
		return nil, err
	}
	ext := "." + name
	var out []storage.ObjectInfo
	for _, o := range all {
		if strings.HasSuffix(strings.ToLower(o.Key), ext) {
			out = append(out, o)
		}
	}
	return out, nil
}
