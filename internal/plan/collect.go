package plan

import (
	"encoding/json"
	"math"
	"sort"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/hll"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// CollectFuncs are the aggregates computed from the full list of their
// inputs.
var CollectFuncs = map[string]bool{"listagg": true, "median": true, "percentile_cont": true, "percentile_disc": true,
	"bit_and": true, "bit_or": true, "hll": true, "hll_create_sketch": true, "hll_combine": true}

// IsCollect reports whether a is a collecting aggregate.
func (a AggCall) IsCollect() bool { return CollectFuncs[a.Func] }

// EncodeItems serializes collected items ([value, order keys...]) as a
// partial aggregate state.
func EncodeItems(items [][]types.Value) string {
	b, _ := json.Marshal(items)
	return string(b)
}

// DecodeItems parses a partial state written by EncodeItems.
func DecodeItems(s string) [][]types.Value {
	var items [][]types.Value
	_ = json.Unmarshal([]byte(s), &items)
	return items
}

// CollectValue computes a collecting aggregate's result from its items.
func (a AggCall) CollectValue(items [][]types.Value) types.Value {
	switch a.Func {
	case "hll", "hll_create_sketch", "hll_combine":
		return hllValue(a.Func, items)
	}
	if len(items) == 0 {
		return types.NullValue(a.T)
	}
	sort.SliceStable(items, func(i, j int) bool {
		for k, key := range a.Order {
			if c := types.OrderCompare(items[i][k+1], items[j][k+1], key.Desc, key.NullsFirst); c != 0 {
				return c < 0
			}
		}
		return false
	})
	switch a.Func {
	case "bit_and", "bit_or":
		var acc int64
		n := 0
		for _, it := range items {
			if it[0].Null {
				continue
			}
			switch {
			case n == 0:
				acc = it[0].I
			case a.Func == "bit_and":
				acc &= it[0].I
			default:
				acc |= it[0].I
			}
			n++
		}
		if n == 0 {
			return types.NullValue(types.Int64)
		}
		return types.IntValue(acc)
	case "listagg":
		var sb strings.Builder
		seen := map[string]bool{}
		n := 0
		for _, it := range items {
			s := it[0].String()
			if a.Dedup {
				if seen[s] {
					continue
				}
				seen[s] = true
			}
			if n > 0 {
				sb.WriteString(a.Delim)
			}
			sb.WriteString(s)
			n++
		}
		return types.StringValue(sb.String())
	case "percentile_disc":
		n := len(items)
		i := int(math.Ceil(a.Frac*float64(n))) - 1
		i = max(0, min(i, n-1))
		return items[i][0]
	default: // median, percentile_cont: linear interpolation
		n := len(items)
		pos := a.Frac * float64(n-1)
		lo, hi := int(math.Floor(pos)), int(math.Ceil(pos))
		x, y := items[lo][0].AsFloat(), items[hi][0].AsFloat()
		return types.FloatValue(x + (y-x)*(pos-float64(lo)))
	}
}

// hllValue computes HLL (the estimate), HLL_CREATE_SKETCH and HLL_COMBINE.
func hllValue(fn string, items [][]types.Value) types.Value {
	sk := hll.New()
	any := false
	for _, it := range items {
		if it[0].Null {
			continue
		}
		any = true
		if fn == "hll_combine" {
			o, err := hll.Parse(it[0].S)
			if err != nil {
				panic(expr.RuntimeError(err.Error()))
			}
			if err := sk.Merge(o); err != nil {
				panic(expr.RuntimeError(err.Error()))
			}
			continue
		}
		sk.Add(it[0].String())
	}
	switch {
	case fn == "hll":
		return types.IntValue(sk.Cardinality())
	case fn == "hll_combine" && !any:
		return types.NullValue(types.String)
	}
	return types.StringValue(sk.String())
}
