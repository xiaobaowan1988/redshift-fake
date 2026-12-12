// Package rowstore is step 0 ("the seed"): a table is one text file, one row
// per line, fields separated by '|'. Every query reads the whole file and
// parses every field of every row, even when it references only two
// columns. It exists as the I/O baseline and as a correctness oracle for the
// columnar engine.
//
// File layout:
//
//	name:type|name:type|...\n   (header)
//	v|v|...\n                   (one line per row, NULL written as \N)
package rowstore

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

const nullToken = `\N`

// Writer appends rows to a row-store file.
type Writer struct {
	f      *os.File
	w      *bufio.Writer
	schema *types.Schema
}

// Create writes the header and returns a Writer.
func Create(path string, s *types.Schema) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := &Writer{f: f, w: bufio.NewWriterSize(f, 1<<20), schema: s}
	for i, c := range s.Cols {
		if i > 0 {
			w.w.WriteByte('|')
		}
		fmt.Fprintf(w.w, "%s:%s", c.Name, c.Type)
	}
	w.w.WriteByte('\n')
	return w, nil
}

// Append writes one row. String values must not contain '|' or newlines.
func (w *Writer) Append(row []types.Value) error {
	if len(row) != len(w.schema.Cols) {
		return fmt.Errorf("row has %d values, schema has %d", len(row), len(w.schema.Cols))
	}
	for i, v := range row {
		if i > 0 {
			w.w.WriteByte('|')
		}
		if v.Null {
			w.w.WriteString(nullToken)
			continue
		}
		if v.Type == types.String && strings.ContainsAny(v.S, "|\n") {
			return fmt.Errorf("string %q contains a separator", v.S)
		}
		w.w.WriteString(v.String())
	}
	return w.w.WriteByte('\n')
}

func (w *Writer) Close() error {
	if err := w.w.Flush(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}

// ReadSchema reads only the header line.
func ReadSchema(path string) (*types.Schema, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	line, err := bufio.NewReader(f).ReadString('\n')
	if err != nil && err != io.EOF {
		return nil, err
	}
	return parseHeader(strings.TrimRight(line, "\n"))
}

func parseHeader(line string) (*types.Schema, error) {
	s := &types.Schema{}
	for _, f := range strings.Split(line, "|") {
		name, typ, ok := strings.Cut(f, ":")
		if !ok {
			return nil, fmt.Errorf("bad header field %q", f)
		}
		t, err := types.ParseType(typ)
		if err != nil {
			return nil, err
		}
		s.Cols = append(s.Cols, types.Column{Name: name, Type: t})
	}
	return s, nil
}

// Stats describes the work done by a scan.
type Stats struct {
	BytesRead    int64
	RowsScanned  int64
	RowsSelected int64
}

// Execute runs q against the file at path, one row at a time.
func Execute(path string, q *types.Query) (*types.Result, Stats, error) {
	var st Stats
	f, err := os.Open(path)
	if err != nil {
		return nil, st, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<26)
	if !sc.Scan() {
		return nil, st, fmt.Errorf("%s: missing header", path)
	}
	st.BytesRead += int64(len(sc.Bytes()) + 1)
	schema, err := parseHeader(sc.Text())
	if err != nil {
		return nil, st, err
	}
	bq, err := types.Bind(q, schema)
	if err != nil {
		return nil, st, err
	}

	agg := newAggregator(bq)
	res := &types.Result{Columns: bq.Names()}
	row := make([]types.Value, len(schema.Cols))

	for sc.Scan() {
		line := sc.Text()
		st.BytesRead += int64(len(line) + 1)
		st.RowsScanned++
		// Step 0's defining inefficiency: split and parse *every* field.
		fields := strings.Split(line, "|")
		if len(fields) != len(schema.Cols) {
			return nil, st, fmt.Errorf("row %d: %d fields, want %d", st.RowsScanned, len(fields), len(schema.Cols))
		}
		for i, fv := range fields {
			if fv == nullToken {
				row[i] = types.NullValue(schema.Cols[i].Type)
				continue
			}
			v, err := types.ParseValue(schema.Cols[i].Type, fv)
			if err != nil {
				return nil, st, fmt.Errorf("row %d col %s: %w", st.RowsScanned, schema.Cols[i].Name, err)
			}
			row[i] = v
		}
		if !matches(bq, row) {
			continue
		}
		st.RowsSelected++
		if bq.Aggregate {
			agg.add(row)
		} else {
			out := make([]types.Value, len(bq.Out))
			for k, o := range bq.Out {
				out[k] = row[o.ProjCol]
			}
			res.Rows = append(res.Rows, out)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, st, err
	}
	if bq.Aggregate {
		res.Rows = agg.result()
	}
	res.Finish(bq.Limit)
	return res, st, nil
}

func matches(bq *types.BoundQuery, row []types.Value) bool {
	for _, p := range bq.Preds {
		v := row[p.Col]
		if v.Null || !p.Op.Holds(types.Compare(v, p.Val)) {
			return false
		}
	}
	return true
}

// ---- scalar hash aggregation ----

type aggState struct {
	isum  int64
	fsum  float64
	count int64
	min   types.Value
	max   types.Value
}

type group struct {
	key    []types.Value
	states []aggState
}

type aggregator struct {
	bq     *types.BoundQuery
	groups map[string]*group
	order  []*group
}

func newAggregator(bq *types.BoundQuery) *aggregator {
	return &aggregator{bq: bq, groups: map[string]*group{}}
}

func (a *aggregator) add(row []types.Value) {
	var kb []byte
	for _, g := range a.bq.GroupBy {
		kb = encodeKey(kb, row[g])
	}
	grp, ok := a.groups[string(kb)]
	if !ok {
		grp = &group{states: make([]aggState, len(a.bq.Aggs))}
		for _, g := range a.bq.GroupBy {
			grp.key = append(grp.key, row[g])
		}
		a.groups[string(kb)] = grp
		a.order = append(a.order, grp)
	}
	for i, ag := range a.bq.Aggs {
		st := &grp.states[i]
		if ag.Col < 0 { // COUNT(*)
			st.count++
			continue
		}
		v := row[ag.Col]
		if v.Null {
			continue
		}
		st.count++
		switch ag.Func {
		case types.Sum, types.Avg:
			if v.Type == types.Int64 {
				st.isum += v.I
			}
			st.fsum += v.AsFloat()
		case types.Min:
			if st.count == 1 || types.Compare(v, st.min) < 0 {
				st.min = v
			}
		case types.Max:
			if st.count == 1 || types.Compare(v, st.max) > 0 {
				st.max = v
			}
		}
	}
}

func (a *aggregator) result() [][]types.Value {
	// An aggregate without GROUP BY over zero rows still yields one row.
	if len(a.order) == 0 && len(a.bq.GroupBy) == 0 {
		a.order = append(a.order, &group{states: make([]aggState, len(a.bq.Aggs))})
	}
	rows := make([][]types.Value, 0, len(a.order))
	for _, g := range a.order {
		out := make([]types.Value, len(a.bq.Out))
		for k, o := range a.bq.Out {
			if o.GroupIdx >= 0 {
				out[k] = g.key[o.GroupIdx]
				continue
			}
			ag, st := a.bq.Aggs[o.AggIdx], g.states[o.AggIdx]
			switch {
			case ag.Func == types.Count:
				out[k] = types.IntValue(st.count)
			case st.count == 0:
				out[k] = types.NullValue(ag.OutType)
			case ag.Func == types.Sum && ag.OutType == types.Int64:
				out[k] = types.IntValue(st.isum)
			case ag.Func == types.Sum:
				out[k] = types.FloatValue(st.fsum)
			case ag.Func == types.Avg:
				out[k] = types.FloatValue(st.fsum / float64(st.count))
			case ag.Func == types.Min:
				out[k] = st.min
			case ag.Func == types.Max:
				out[k] = st.max
			}
		}
		rows = append(rows, out)
	}
	return rows
}

func encodeKey(b []byte, v types.Value) []byte {
	if v.Null {
		return append(b, 0)
	}
	b = append(b, 1)
	switch v.Type {
	case types.Int64:
		return binary.LittleEndian.AppendUint64(b, uint64(v.I))
	case types.Float64:
		return binary.LittleEndian.AppendUint64(b, math.Float64bits(v.F))
	default:
		b = binary.LittleEndian.AppendUint32(b, uint32(len(v.S)))
		return append(b, v.S...)
	}
}
