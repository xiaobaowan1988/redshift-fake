package expr

import (
	"github.com/xiaobaowan1988/redshift-fake/internal/hll"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

func parseSketch(v types.Value) *hll.Sketch {
	s, err := hll.Parse(v.String())
	if err != nil {
		panic(RuntimeError(err.Error()))
	}
	return s
}

func init() {
	funcs["hll_cardinality"] = &fnDef{min: 1, max: 1,
		typ:  func([]*Expr) (types.Type, error) { return types.Int64, nil },
		eval: func(_ *Expr, a []types.Value) types.Value { return types.IntValue(parseSketch(a[0]).Cardinality()) }}
	funcs["hll_combine_sketches"] = &fnDef{min: 2, max: 2, nullOK: true,
		typ: func([]*Expr) (types.Type, error) { return types.String, nil },
		eval: func(_ *Expr, a []types.Value) types.Value {
			s := hll.New()
			n := 0
			for _, v := range a {
				if v.Null {
					continue
				}
				if err := s.Merge(parseSketch(v)); err != nil {
					panic(RuntimeError(err.Error()))
				}
				n++
			}
			if n == 0 {
				return types.NullValue(types.String)
			}
			return types.StringValue(s.String())
		}}
}
