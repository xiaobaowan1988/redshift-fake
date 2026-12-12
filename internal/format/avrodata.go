package format

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// Avro data files (as used by Iceberg tables): top-level record fields are
// matched to table columns by Iceberg field id when one is given, else by
// name. The file is decoded whole; rows are served in RowGroups of
// avroGroupRows with min/max statistics for pruning.

const avroGroupRows = 1 << 16

func init() {
	Register("avro", openAvro)
}

type avroReader struct {
	obj    storage.Object
	groups [][]*vector.Vector
	rows   []int
	stats  [][]colStat
	bytes  int64
}

type colStat struct {
	lo, hi types.Value
	nulls  int64
	ok     bool
}

func openAvro(obj storage.Object, schema *types.Schema, opts Options) (FileReader, error) {
	b := make([]byte, obj.Size())
	if _, err := obj.ReadAt(b, 0); err != nil && err != io.EOF {
		return nil, err
	}
	recs, _, s, err := readAvro(b)
	if err != nil {
		return nil, err
	}
	if s.Type != "record" {
		return nil, fmt.Errorf("avro data file must hold records")
	}
	hasIDs := false
	for _, f := range s.Fields {
		hasIDs = hasIDs || f.FieldID > 0
	}
	// table column -> path of record fields (nil = missing); a dotted
	// column name is a path into nested records (struct fields)
	paths := make([][]string, len(schema.Cols))
	for i, c := range schema.Cols {
		for _, f := range s.Fields {
			// files written without field ids are matched by name
			if hasIDs && i < len(opts.FieldIDs) && opts.FieldIDs[i] > 0 {
				if f.FieldID == opts.FieldIDs[i] {
					paths[i] = []string{f.Name}
				}
			} else if strings.EqualFold(f.Name, c.Name) {
				paths[i] = []string{f.Name}
			}
		}
		if paths[i] == nil && strings.Contains(c.Name, ".") && !(hasIDs && i < len(opts.FieldIDs) && opts.FieldIDs[i] > 0) {
			paths[i] = strings.Split(c.Name, ".")
		}
	}
	return newRecordReader(obj, int64(len(b)), recs, paths, schema), nil
}

// newRecordReader serves decoded records (maps of field name to value) as
// RowGroups: paths[i] is the field path of table column i (nil: NULL).
func newRecordReader(obj storage.Object, size int64, recs []any, paths [][]string, schema *types.Schema) *avroReader {
	get := func(rec any, path []string) any {
		for _, p := range path {
			m, ok := rec.(map[string]any)
			if !ok {
				return nil
			}
			rec = nil
			for k, v := range m {
				if strings.EqualFold(k, p) {
					rec = v
				}
			}
		}
		return rec
	}
	r := &avroReader{obj: obj, bytes: size}
	for start := 0; start < len(recs) || start == 0; start += avroGroupRows {
		end := min(start+avroGroupRows, len(recs))
		var vecs []*vector.Vector
		var st []colStat
		for i, c := range schema.Cols {
			bld := vector.NewBuilder(c.Type, end-start)
			var cs colStat
			for _, rec := range recs[start:end] {
				var x any
				if paths[i] != nil {
					x = get(rec, paths[i])
				}
				v := avroValue(x, c.Type)
				bld.Append(v)
				switch {
				case v.Null:
					cs.nulls++
				case !cs.ok:
					cs.lo, cs.hi, cs.ok = v, v, true
				default:
					if types.Compare(v, cs.lo) < 0 {
						cs.lo = v
					}
					if types.Compare(v, cs.hi) > 0 {
						cs.hi = v
					}
				}
			}
			vecs = append(vecs, bld.Build())
			st = append(st, cs)
		}
		r.groups = append(r.groups, vecs)
		r.rows = append(r.rows, end-start)
		r.stats = append(r.stats, st)
		if end >= len(recs) {
			break
		}
	}
	return r
}

// avroValue converts a decoded Avro value to a column type.
func avroValue(x any, t types.Type) types.Value {
	var v types.Value
	switch y := x.(type) {
	case nil:
		return types.NullValue(t)
	case int64:
		v = types.IntValue(y)
	case float64:
		v = types.FloatValue(y)
	case string:
		v = types.StringValue(y)
	case []byte:
		v = types.StringValue(string(y))
	case bool:
		v = types.BoolValue(y)
	case types.Value:
		v = y
	case map[string]any, []any:
		b, err := json.Marshal(orcJSON(y))
		if err != nil {
			return types.NullValue(t)
		}
		v = types.StringValue(string(b))
	default:
		return types.NullValue(t)
	}
	if v.Null {
		return types.NullValue(t)
	}
	if v.Type == t {
		return v
	}
	c, err := types.Cast(v, t)
	if err != nil {
		return types.NullValue(t)
	}
	return c
}

func (r *avroReader) NumRowGroups() int       { return len(r.groups) }
func (r *avroReader) RowGroupRows(rg int) int { return r.rows[rg] }
func (r *avroReader) ColumnStats(rg, col int) (types.Value, types.Value, int64, bool) {
	s := r.stats[rg][col]
	return s.lo, s.hi, s.nulls, s.ok
}
func (r *avroReader) ReadColumn(rg, col int) (*vector.Vector, error) { return r.groups[rg][col], nil }
func (r *avroReader) BytesRead() int64                               { return r.bytes }
func (r *avroReader) Close() error                                   { return r.obj.Close() }

// AvroField is a column of an Avro data file written by WriteAvroData.
type AvroField struct {
	ID   int // Iceberg field id (0: none)
	Name string
	Type types.Type
}

// WriteAvroData encodes rows as an Avro data file (all fields nullable).
func WriteAvroData(fields []AvroField, rows [][]types.Value, deflate bool) ([]byte, error) {
	var parts []string
	for _, f := range fields {
		t := "string"
		switch f.Type.Phys() {
		case types.Int64:
			t = "long"
		case types.Float64:
			t = "double"
		case types.Bool:
			t = "boolean"
		}
		id := ""
		if f.ID > 0 {
			id = fmt.Sprintf(`,"field-id":%d`, f.ID)
		}
		parts = append(parts, fmt.Sprintf(`{"name":%q,"type":["null",%q]%s}`, f.Name, t, id))
	}
	schema := `{"type":"record","name":"row","fields":[` + strings.Join(parts, ",") + `]}`
	recs := make([]any, len(rows))
	for i, r := range rows {
		m := map[string]any{}
		for j, f := range fields {
			v := r[j]
			switch {
			case v.Null:
				m[f.Name] = nil
			case f.Type == types.Int64:
				m[f.Name] = v.I
			case f.Type == types.Float64:
				m[f.Name] = v.F
			case f.Type == types.Bool:
				m[f.Name] = v.I != 0
			case v.Type.IsDecimal():
				m[f.Name] = v.String()
			default:
				m[f.Name] = v.S
			}
		}
		recs[i] = m
	}
	return WriteAvroFile(schema, recs, nil, deflate)
}

// ReadAvroRecords decodes an Avro object container file into its records
// (maps of field name to value).
func ReadAvroRecords(b []byte) ([]any, error) {
	recs, _, _, err := readAvro(b)
	return recs, err
}
