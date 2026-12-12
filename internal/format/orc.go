package format

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/scritchley/orc"

	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// ORC files (COPY ... FORMAT AS ORC, external tables STORED AS ORC):
// top-level struct fields are matched to table columns by name (a dotted
// column name is a path into nested structs); nested lists and maps are
// read as JSON text.

func init() {
	Register("orc", openORC)
}

type sizedObject struct{ storage.Object }

func (o sizedObject) Size() int64 { return o.Object.Size() }

func openORC(obj storage.Object, schema *types.Schema, _ Options) (FileReader, error) {
	r, err := orc.NewReader(sizedObject{obj})
	if err != nil {
		return nil, fmt.Errorf("orc: %w", err)
	}
	fields := r.Schema().Columns()
	c := r.Select(fields...)
	var recs []any
	for c.Stripes() {
		for c.Next() {
			row := c.Row()
			m := make(map[string]any, len(fields))
			for i, f := range fields {
				if i < len(row) {
					m[f] = orcValue(row[i])
				}
			}
			recs = append(recs, m)
		}
	}
	if err := c.Err(); err != nil {
		return nil, fmt.Errorf("orc: %w", err)
	}
	paths := make([][]string, len(schema.Cols))
	for i, col := range schema.Cols {
		for _, f := range fields {
			if strings.EqualFold(f, col.Name) {
				paths[i] = []string{f}
			}
		}
		if paths[i] == nil && strings.Contains(col.Name, ".") {
			paths[i] = strings.Split(col.Name, ".")
		}
	}
	return newRecordReader(obj, obj.Size(), recs, paths, schema), nil
}

// orcValue converts a decoded ORC value: scalars to the values
// avroValue understands, structs to maps and lists to JSON text.
func orcValue(x any) any {
	switch y := x.(type) {
	case nil:
		return nil
	case int64:
		return y
	case int32:
		return int64(y)
	case int16:
		return int64(y)
	case int8:
		return int64(y)
	case byte:
		return int64(int8(y))
	case orc.Float:
		return float64(y)
	case orc.Double:
		return float64(y)
	case float32:
		return float64(y)
	case float64, string, bool, []byte:
		return y
	case orc.Decimal:
		if y.Int == nil {
			return nil
		}
		return y.String()
	case orc.Date:
		return types.DateValue(y.Time.Unix() / 86400)
	case time.Time:
		return types.TimestampValue(types.TimeToMicros(y.UTC()))
	case orc.Struct:
		m := make(map[string]any, len(y))
		for k, v := range y {
			m[k] = orcValue(v)
		}
		return m
	case []interface{}:
		out := make([]any, len(y))
		for i, v := range y {
			out[i] = orcJSON(orcValue(v))
		}
		b, _ := json.Marshal(out)
		return string(b)
	}
	b, err := json.Marshal(x)
	if err != nil {
		return nil
	}
	return string(b)
}

// orcJSON turns converted values back into JSON-encodable ones.
func orcJSON(x any) any {
	switch y := x.(type) {
	case types.Value:
		return y.String()
	case map[string]any:
		out := make(map[string]any, len(y))
		for k, v := range y {
			out[k] = orcJSON(v)
		}
		return out
	case string:
		if json.Valid([]byte(y)) && (strings.HasPrefix(y, "[") || strings.HasPrefix(y, "{")) {
			return json.RawMessage(y)
		}
	}
	return x
}
