package exec

import (
	"encoding/binary"
	"math"

	"github.com/xiaobaowan1988/redshift-fake/internal/colfile"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// sink is the terminal operator of a pipeline; Push is called once per batch.
// Each worker owns its own sink, so Push needs no locking; partial states
// are merged when the pipeline finishes (the blocking boundary).
type sink interface {
	Push(b *Batch)
	Merge(other sink)
	Rows() [][]types.Value
}

// aggCol holds one aggregate's state for every group, column-wise.
type aggCol struct {
	types.BoundAgg
	i   []int64   // int sum / min / max
	f   []float64 // float sum / min / max, and avg's running sum
	s   []string  // string min / max
	cnt []int64   // non-NULL inputs seen (also the "has value" flag)
}

func (a *aggCol) grow() {
	a.i, a.f, a.s, a.cnt = append(a.i, 0), append(a.f, 0), append(a.s, ""), append(a.cnt, 0)
}

// hashAgg is the HashAgg operator.
type hashAgg struct {
	bq      *types.BoundQuery
	noGroup bool
	groups  map[string]int32
	keys    []string        // encoded key per group
	vals    [][]types.Value // group-by values per group
	aggs    []aggCol
	gids    []int32
	kb      []byte
}

func newHashAgg(bq *types.BoundQuery) *hashAgg {
	h := &hashAgg{bq: bq, noGroup: len(bq.GroupBy) == 0, groups: map[string]int32{}, gids: make([]int32, BatchSize)}
	for _, a := range bq.Aggs {
		h.aggs = append(h.aggs, aggCol{BoundAgg: a})
	}
	if h.noGroup {
		h.addGroup("", nil)
	}
	return h
}

func (h *hashAgg) addGroup(key string, vals []types.Value) int32 {
	g := int32(len(h.keys))
	h.groups[key] = g
	h.keys = append(h.keys, key)
	h.vals = append(h.vals, vals)
	for i := range h.aggs {
		h.aggs[i].grow()
	}
	return g
}

func appendKey(b []byte, c *colfile.ColumnData, i int) []byte {
	if c.IsNull(i) {
		return append(b, 0)
	}
	b = append(b, 1)
	switch c.Type {
	case types.Int64:
		return binary.LittleEndian.AppendUint64(b, uint64(c.I64[i]))
	case types.Float64:
		return binary.LittleEndian.AppendUint64(b, math.Float64bits(c.F64[i]))
	default:
		s := c.StrBytes(i)
		b = binary.LittleEndian.AppendUint32(b, uint32(len(s)))
		return append(b, s...)
	}
}

func (h *hashAgg) Push(b *Batch) {
	sel := b.selection()
	gids := h.gids[:len(sel)]
	if !h.noGroup {
		for k, r := range sel {
			row := b.Start + int(r)
			h.kb = h.kb[:0]
			for _, gc := range h.bq.GroupBy {
				h.kb = appendKey(h.kb, b.Cols[gc], row)
			}
			g, ok := h.groups[string(h.kb)] // lookup does not allocate
			if !ok {
				vals := make([]types.Value, len(h.bq.GroupBy))
				for j, gc := range h.bq.GroupBy {
					vals[j] = b.Cols[gc].Value(row)
				}
				g = h.addGroup(string(h.kb), vals)
			}
			gids[k] = g
		}
	}
	for ai := range h.aggs {
		a := &h.aggs[ai]
		if a.Col < 0 { // COUNT(*)
			if h.noGroup {
				a.cnt[0] += int64(len(sel))
			} else {
				for _, g := range gids {
					a.cnt[g]++
				}
			}
			continue
		}
		h.update(a, b.Cols[a.Col], b.Start, sel, gids)
	}
}

func (h *hashAgg) update(a *aggCol, c *colfile.ColumnData, start int, sel []uint16, gids []int32) {
	// Fast path: no GROUP BY, no NULLs: a tight branch-free reduction over
	// the selection vector.
	if h.noGroup && c.Nulls == nil {
		switch {
		case a.Func == types.Count:
			a.cnt[0] += int64(len(sel))
			return
		case (a.Func == types.Sum || a.Func == types.Avg) && c.Type == types.Int64:
			v := c.I64[start:]
			var s int64
			for _, r := range sel {
				s += v[r]
			}
			a.i[0] += s
			a.f[0] += float64(s)
			a.cnt[0] += int64(len(sel))
			return
		case (a.Func == types.Sum || a.Func == types.Avg) && c.Type == types.Float64:
			v := c.F64[start:]
			var s float64
			for _, r := range sel {
				s += v[r]
			}
			a.f[0] += s
			a.cnt[0] += int64(len(sel))
			return
		}
	}
	for k, r := range sel {
		row := start + int(r)
		if c.IsNull(row) {
			continue
		}
		g := int32(0)
		if !h.noGroup {
			g = gids[k]
		}
		first := a.cnt[g] == 0
		a.cnt[g]++
		switch a.Func {
		case types.Sum, types.Avg:
			if c.Type == types.Int64 {
				a.i[g] += c.I64[row]
				a.f[g] += float64(c.I64[row])
			} else {
				a.f[g] += c.F64[row]
			}
		case types.Min, types.Max:
			less := a.Func == types.Min
			switch c.Type {
			case types.Int64:
				if v := c.I64[row]; first || better(v, a.i[g], less) {
					a.i[g] = v
				}
			case types.Float64:
				if v := c.F64[row]; first || better(v, a.f[g], less) {
					a.f[g] = v
				}
			default:
				if v := c.Str(row); first || better(v, a.s[g], less) {
					a.s[g] = string(c.StrBytes(row)) // copy: the chunk is transient
				}
			}
		}
	}
}

// better reports whether v should replace cur for MIN (less) or MAX.
func better[T int64 | float64 | string](v, cur T, less bool) bool {
	if less {
		return v < cur
	}
	return v > cur
}

func (h *hashAgg) Merge(other sink) {
	o := other.(*hashAgg)
	for og, key := range o.keys {
		g, ok := h.groups[key]
		if !ok {
			g = h.addGroup(key, o.vals[og])
		}
		for ai := range h.aggs {
			a, b := &h.aggs[ai], &o.aggs[ai]
			if b.cnt[og] == 0 {
				continue
			}
			if a.cnt[g] == 0 {
				a.i[g], a.f[g], a.s[g], a.cnt[g] = b.i[og], b.f[og], b.s[og], b.cnt[og]
				continue
			}
			a.cnt[g] += b.cnt[og]
			switch a.Func {
			case types.Sum, types.Avg:
				a.i[g] += b.i[og]
				a.f[g] += b.f[og]
			case types.Min:
				a.i[g], a.f[g], a.s[g] = min(a.i[g], b.i[og]), min(a.f[g], b.f[og]), min(a.s[g], b.s[og])
			case types.Max:
				a.i[g], a.f[g], a.s[g] = max(a.i[g], b.i[og]), max(a.f[g], b.f[og]), max(a.s[g], b.s[og])
			}
		}
	}
}

func (h *hashAgg) Rows() [][]types.Value {
	rows := make([][]types.Value, 0, len(h.keys))
	for g := range h.keys {
		out := make([]types.Value, len(h.bq.Out))
		for k, o := range h.bq.Out {
			if o.GroupIdx >= 0 {
				out[k] = h.vals[g][o.GroupIdx]
				continue
			}
			a := &h.aggs[o.AggIdx]
			switch {
			case a.Func == types.Count:
				out[k] = types.IntValue(a.cnt[g])
			case a.cnt[g] == 0:
				out[k] = types.NullValue(a.OutType)
			case a.Func == types.Avg:
				out[k] = types.FloatValue(a.f[g] / float64(a.cnt[g]))
			case a.OutType == types.Int64:
				out[k] = types.IntValue(a.i[g])
			case a.OutType == types.Float64:
				out[k] = types.FloatValue(a.f[g])
			default:
				out[k] = types.StringValue(a.s[g])
			}
		}
		rows = append(rows, out)
	}
	return rows
}

// projection materializes the selected rows of the output columns. It is
// the only place row values are built, and only for rows that survived
// every filter.
type projection struct {
	bq   *types.BoundQuery
	rows [][]types.Value
}

func (p *projection) Push(b *Batch) {
	for _, r := range b.selection() {
		row := make([]types.Value, len(p.bq.Out))
		for k, o := range p.bq.Out {
			row[k] = b.Cols[o.ProjCol].Value(b.Start + int(r))
		}
		p.rows = append(p.rows, row)
	}
}

func (p *projection) Merge(other sink)      { p.rows = append(p.rows, other.(*projection).rows...) }
func (p *projection) Rows() [][]types.Value { return p.rows }
