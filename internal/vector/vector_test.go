package vector

import (
	"bytes"
	"testing"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

func TestCodecRoundTrip(t *testing.T) {
	ts := []types.Type{types.Int64, types.Float64, types.String, types.Bool}
	var rows [][]types.Value
	for i := 0; i < 300; i++ {
		r := []types.Value{types.IntValue(int64(i)), types.FloatValue(float64(i) * 1.5), types.StringValue(string(rune('a' + i%26))), types.BoolValue(i%3 == 0)}
		if i%7 == 0 {
			r[i%4] = types.NullValue(ts[i%4])
		}
		rows = append(rows, r)
	}
	b := FromRows(ts, rows)
	b.Sel = []int32{1, 5, 7, 100, 299}
	var buf bytes.Buffer
	w := NewBatchWriter(&buf)
	if err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	got, err := NewBatchReader(&buf).Read()
	if err != nil {
		t.Fatal(err)
	}
	want := b.Rows()
	g := got.Rows()
	if len(g) != len(want) {
		t.Fatalf("%d rows, want %d", len(g), len(want))
	}
	for i := range want {
		for j := range want[i] {
			if types.Compare(g[i][j], want[i][j]) != 0 || g[i][j].Null != want[i][j].Null {
				t.Fatalf("row %d col %d: %v != %v", i, j, g[i][j], want[i][j])
			}
		}
	}
	// Window keeps null bitmaps aligned.
	v := b.Vecs[0].Window(8, 40)
	for i := 0; i < 40; i++ {
		if v.IsNull(i) != b.Vecs[0].IsNull(8+i) || (!v.IsNull(i) && v.I64[i] != b.Vecs[0].I64[8+i]) {
			t.Fatalf("window mismatch at %d", i)
		}
	}
}
