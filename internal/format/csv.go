package format

import (
	"encoding/csv"
	"fmt"
	"io"

	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// csvGroupRows is the RowGroup size CSV files are split into.
const csvGroupRows = 1 << 16

func init() {
	Register("csv", openCSV)
}

// csvReader parses a whole CSV object on open (CSV has no column layout
// to seek in) and serves it as RowGroups, computing min/max per group so
// predicates can still skip groups.
type csvReader struct {
	obj    storage.Object
	groups [][]*vector.Vector
	rows   []int
	stats  [][]chunkStats
	bytes  int64
}

type chunkStats struct {
	lo, hi types.Value
	nulls  int64
	ok     bool
}

func openCSV(obj storage.Object, schema *types.Schema, opts Options) (FileReader, error) {
	r := csv.NewReader(io.NewSectionReader(obj, 0, obj.Size()))
	r.ReuseRecord = true
	r.FieldsPerRecord = len(schema.Cols)
	if opts.Delimiter != 0 {
		r.Comma = opts.Delimiter
	}
	cr := &csvReader{obj: obj, bytes: obj.Size()}
	if opts.Header {
		if _, err := r.Read(); err != nil && err != io.EOF {
			return nil, err
		}
	}
	nc := len(schema.Cols)
	var bl []*vector.Builder
	var st []chunkStats
	reset := func() {
		bl = make([]*vector.Builder, nc)
		st = make([]chunkStats, nc)
		for i, c := range schema.Cols {
			bl[i] = vector.NewBuilder(c.Type, csvGroupRows)
		}
	}
	flush := func() {
		if bl[0].Len() == 0 {
			return
		}
		vs := make([]*vector.Vector, nc)
		for i := range bl {
			vs[i] = bl[i].Build()
		}
		cr.groups = append(cr.groups, vs)
		cr.rows = append(cr.rows, vs[0].Len)
		cr.stats = append(cr.stats, st)
		reset()
	}
	reset()
	line := 0
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		line++
		if err != nil {
			return nil, err
		}
		for i, f := range rec {
			t := schema.Cols[i].Type
			if f == `\N` || (f == "" && t != types.String) {
				bl[i].AppendNull()
				st[i].nulls++
				continue
			}
			v, err := types.ParseValue(t, f)
			if err != nil {
				return nil, fmt.Errorf("line %d column %s: %w", line, schema.Cols[i].Name, err)
			}
			bl[i].Append(v)
			s := &st[i]
			if !s.ok || types.Compare(v, s.lo) < 0 {
				s.lo = v
			}
			if !s.ok || types.Compare(v, s.hi) > 0 {
				s.hi = v
			}
			s.ok = true
		}
		if bl[0].Len() >= csvGroupRows {
			flush()
		}
	}
	flush()
	return cr, nil
}

func (c *csvReader) NumRowGroups() int       { return len(c.groups) }
func (c *csvReader) RowGroupRows(rg int) int { return c.rows[rg] }
func (c *csvReader) ColumnStats(rg, col int) (types.Value, types.Value, int64, bool) {
	s := c.stats[rg][col]
	return s.lo, s.hi, s.nulls, s.ok
}
func (c *csvReader) ReadColumn(rg, col int) (*vector.Vector, error) { return c.groups[rg][col], nil }
func (c *csvReader) BytesRead() int64                               { return c.bytes }
func (c *csvReader) Close() error                                   { return c.obj.Close() }
