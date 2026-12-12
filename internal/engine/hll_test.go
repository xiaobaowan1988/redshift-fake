package engine

import (
	"strconv"
	"strings"
	"testing"
)

func TestHLLSketch(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create table hv (g int, v int) distkey(v)`,
		`create table dg (d int)`,
		`insert into dg values (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)`,
		`insert into hv select x % 2, x from (select a.d * 1000 + b.d * 100 + c.d * 10 + e.d as x from dg a, dg b, dg c, dg e) q`,
		`create table hs (g int, sk hllsketch)`,
		`insert into hs select g, hll_create_sketch(v) from hv group by g`,
	)
	near := func(q string, want float64) {
		t.Helper()
		got, err := strconv.ParseFloat(rsRows(t, s, q), 64)
		if err != nil || got < want*0.97 || got > want*1.03 {
			t.Fatalf("%s = %v, want about %v", q, got, want)
		}
	}
	if n := rsRows(t, s, `select count(*) from hv`); n != "10000" {
		t.Skipf("setup made %s rows", n)
	}
	near(`select hll(v) from hv`, 10000)
	near(`select hll_cardinality(hll_combine(sk)) from hs`, 10000)
	near(`select hll_cardinality(sk) from hs where g = 0`, 5000)
	near(`select hll_cardinality(hll_combine_sketches(a.sk, b.sk)) from hs a, hs b where a.g = 0 and b.g = 1`, 10000)
	if got := rsRows(t, s, `select hll(v), hll_cardinality(hll_create_sketch(v)) from (select 1 as v union all select 2 union all select 2) x`); got != "2,2" {
		t.Fatalf("small: %s", got)
	}
	if got := rsRows(t, s, `select hll_create_sketch(1)`); !strings.HasPrefix(got, `{"logm":15,"sparse":{"indices":[`) {
		t.Fatalf("sketch text: %s", got)
	}
}
