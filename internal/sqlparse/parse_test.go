package sqlparse

import (
	"testing"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

func TestParse(t *testing.T) {
	q, err := Parse("select region, Sum(amount), COUNT(*) from orders where year = 2026 and amount >= -1.5 and status <> 'it''s' group by region limit 10;")
	if err != nil {
		t.Fatal(err)
	}
	if q.Table != "orders" || q.Limit != 10 || len(q.Select) != 3 || len(q.Where) != 3 || len(q.GroupBy) != 1 {
		t.Fatalf("unexpected parse: %+v", q)
	}
	if q.Select[1].Agg.Func != types.Sum || q.Select[2].Agg.Col != "*" {
		t.Fatalf("aggregates parsed wrong: %+v", q.Select)
	}
	if p := q.Where[1]; p.Op != types.GE || p.Val.Type != types.Float64 || p.Val.F != -1.5 {
		t.Fatalf("bad predicate %+v", p)
	}
	if p := q.Where[2]; p.Op != types.NE || p.Val.S != "it's" {
		t.Fatalf("bad predicate %+v", p)
	}
	if q, err = Parse("SELECT * FROM t"); err != nil || !q.Star || q.Limit != -1 {
		t.Fatalf("star: %+v %v", q, err)
	}
}

func TestParseErrors(t *testing.T) {
	for _, s := range []string{
		"",
		"SELECT FROM t",
		"SELECT a FROM",
		"SELECT a FROM t WHERE a",
		"SELECT a FROM t WHERE a = ",
		"SELECT a FROM t WHERE a = 'x",
		"SELECT foo(a) FROM t",
		"SELECT a FROM t LIMIT -1",
		"SELECT a FROM t extra",
		"SELECT a FROM t WHERE a = b",
	} {
		if _, err := Parse(s); err == nil {
			t.Errorf("Parse(%q) succeeded, want error", s)
		}
	}
}
