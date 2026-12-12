package colfile

import (
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

func TestRoundTripSortAndZoneMaps(t *testing.T) {
	schema := &types.Schema{Cols: []types.Column{{Name: "k", Type: types.Int64}, {Name: "f", Type: types.Float64},
		{Name: "s", Type: types.String}, {Name: "b", Type: types.Bool}}}
	path := filepath.Join(t.TempDir(), "t.col")
	w, err := Create(path, schema, WriterOptions{RowGroupSize: 100, SortKey: []string{"k"}})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1))
	want := map[int64]int{}
	for i := 0; i < 1000; i++ {
		k := int64(rng.Intn(500))
		want[k]++
		f := types.FloatValue(float64(i) / 4)
		if i%10 == 0 {
			f = types.NullValue(types.Float64)
		}
		if err := w.Append([]types.Value{types.IntValue(k), f, types.StringValue("s" + string(rune('a'+i%26))), types.BoolValue(i%2 == 0)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.NumRowGroups() != 10 {
		t.Fatalf("rowgroups = %d", r.NumRowGroups())
	}
	prevHi := int64(-1)
	nulls := 0
	for rg := 0; rg < r.NumRowGroups(); rg++ {
		lo, hi, _, ok := r.ColumnStats(rg, 0)
		if !ok || lo.I < prevHi || lo.I > hi.I {
			t.Fatalf("rowgroup %d zone map [%v,%v] not sorted after %d", rg, lo, hi, prevHi)
		}
		prevHi = hi.I
		kv, err := r.ReadColumn(rg, 0)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < kv.Len; i++ {
			k := kv.I64[i]
			if k < lo.I || k > hi.I {
				t.Fatalf("value %d outside zone map", k)
			}
			want[k]--
		}
		fv, _ := r.ReadColumn(rg, 1)
		for i := 0; i < fv.Len; i++ {
			if fv.IsNull(i) {
				nulls++
			}
		}
		if _, err := r.ReadColumn(rg, 2); err != nil {
			t.Fatal(err)
		}
	}
	for k, n := range want {
		if n != 0 {
			t.Fatalf("key %d count off by %d", k, n)
		}
	}
	if nulls != 100 {
		t.Fatalf("nulls = %d", nulls)
	}
}
