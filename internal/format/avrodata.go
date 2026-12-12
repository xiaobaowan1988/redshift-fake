package format

import (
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
	field := make([]string, len(schema.Cols)) // table column -> record field ("" = missing)
	for i, c := range schema.Cols {
		for _, f := range s.Fields {
			// files written without field ids are matched by name
			byID := hasIDs && i < len(opts.FieldIDs) && opts.FieldIDs[i] > 0
			if (byID && f.FieldID == opts.FieldIDs[i]) || (!byID && strings.EqualFold(f.Name, c.Name)) {
				field[i] = f.Name
				break
			}
		}
	}
	r := &avroReader{obj: obj, bytes: int64(len(b))}
	for start := 0; start < len(recs) || start == 0; start += avroGroupRows {
		end := min(start+avroGroupRows, len(recs))
		var vecs []*vector.Vector
		var st []colStat
		for i, c := range schema.Cols {
			bld := vector.NewBuilder(c.Type, end-start)
			var cs colStat
			for _, rec := range recs[start:end] {
				m, _ := rec.(map[string]any)
				v := avroValue(m[field[i]], c.Type)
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
	return r, nil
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
	default:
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
		switch f.Type {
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
			default:
				m[f.Name] = v.S
			}
		}
		recs[i] = m
	}
	return WriteAvroFile(schema, recs, nil, deflate)
}
