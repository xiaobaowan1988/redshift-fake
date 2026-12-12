package colfile

import (
	"path/filepath"
	"testing"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

func TestRoundTripSortAndZoneMaps(t *testing.T) {
	schema := &types.Schema{Cols: []types.Column{
		{Name: "k", Type: types.Int64},
		{Name: "f", Type: types.Float64},
		{Name: "s", Type: types.String},
		{Name: "allnull", Type: types.Int64},
	}}
	path := filepath.Join(t.TempDir(), "t.col")
	w, err := Create(path, schema, WriterOptions{RowGroupSize: 100, SortKey: []string{"k"}})
	if err != nil {
		t.Fatal(err)
	}
	const n = 1050
	for i := 0; i < n; i++ {
		k := int64((i * 7919) % n) // a permutation of 0..n-1
		f := types.FloatValue(float64(k) / 2)
		if k%10 == 0 {
			f = types.NullValue(types.Float64)
		}
		s := types.StringValue(string(rune('a' + k%26)))
		if k%13 == 0 {
			s = types.StringValue("") // empty, not NULL
		}
		if err := w.Append([]types.Value{types.IntValue(k), f, s, types.NullValue(types.Int64)}); err != nil {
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
	if got := r.Footer.NumRows(); got != n {
		t.Fatalf("NumRows = %d, want %d", got, n)
	}
	if len(r.Footer.RowGroups) != 11 || r.Footer.RowGroups[10].NumRows != 50 {
		t.Fatalf("unexpected rowgroup layout: %d groups", len(r.Footer.RowGroups))
	}

	next := int64(0)
	for rg, meta := range r.Footer.RowGroups {
		kc, err := r.ReadColumn(rg, 0)
		if err != nil {
			t.Fatal(err)
		}
		fc, _ := r.ReadColumn(rg, 1)
		sc, _ := r.ReadColumn(rg, 2)
		nc, _ := r.ReadColumn(rg, 3)
		for i := 0; i < meta.NumRows; i++ {
			k := kc.I64[i]
			if k != next {
				t.Fatalf("rowgroup %d row %d: k=%d, want %d (not sorted)", rg, i, k, next)
			}
			next++
			if (k%10 == 0) != fc.IsNull(i) {
				t.Fatalf("k=%d: null flag wrong", k)
			}
			if !fc.IsNull(i) && fc.F64[i] != float64(k)/2 {
				t.Fatalf("k=%d: f=%v", k, fc.F64[i])
			}
			want := string(rune('a' + k%26))
			if k%13 == 0 {
				want = ""
			}
			if sc.IsNull(i) || sc.Str(i) != want {
				t.Fatalf("k=%d: s=%q want %q", k, sc.Str(i), want)
			}
			if !nc.IsNull(i) {
				t.Fatalf("allnull column not null")
			}
		}
		km := meta.Chunks[0]
		if km.Min.I != kc.I64[0] || km.Max.I != kc.I64[meta.NumRows-1] {
			t.Fatalf("rowgroup %d zone map [%v,%v] wrong", rg, km.Min, km.Max)
		}
		if meta.Chunks[3].HasStats || int(meta.Chunks[3].NullCount) != meta.NumRows {
			t.Fatalf("all-null chunk should have no stats")
		}
	}
}

func TestMayMatch(t *testing.T) {
	c := ChunkMeta{HasStats: true, Min: types.IntValue(10), Max: types.IntValue(20)}
	cases := []struct {
		op   types.CmpOp
		v    int64
		want bool
	}{
		{types.EQ, 9, false}, {types.EQ, 10, true}, {types.EQ, 21, false},
		{types.LT, 10, false}, {types.LT, 11, true},
		{types.LE, 10, true}, {types.LE, 9, false},
		{types.GT, 20, false}, {types.GT, 19, true},
		{types.GE, 20, true}, {types.GE, 21, false},
		{types.NE, 15, true},
	}
	for _, tc := range cases {
		if got := c.MayMatch(tc.op, types.IntValue(tc.v)); got != tc.want {
			t.Errorf("[10,20] %v %d: got %v want %v", tc.op, tc.v, got, tc.want)
		}
	}
	same := ChunkMeta{HasStats: true, Min: types.IntValue(5), Max: types.IntValue(5)}
	if same.MayMatch(types.NE, types.IntValue(5)) {
		t.Error("[5,5] != 5 should be prunable")
	}
	if (&ChunkMeta{}).MayMatch(types.GE, types.IntValue(0)) {
		t.Error("all-NULL chunk should never match")
	}
}

func TestCorruptTrailer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.col")
	w, _ := Create(path, &types.Schema{Cols: []types.Column{{Name: "a", Type: types.Int64}}}, WriterOptions{})
	w.Append([]types.Value{types.IntValue(1)})
	w.Close()
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	r.Close()
	if _, err := Open(filepath.Join(t.TempDir(), "missing.col")); err == nil {
		t.Fatal("expected error for missing file")
	}
}
