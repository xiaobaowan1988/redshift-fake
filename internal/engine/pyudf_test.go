package engine

import (
	"context"
	"os/exec"
	"strings"
	"testing"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
)

func TestPythonUDF(t *testing.T) {
	if _, err := exec.LookPath(expr.PythonBinary()); err != nil {
		t.Skip("no python3")
	}
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create function f_py(a int, b varchar) returns varchar immutable as $$
  if b is None:
      return None
  return b * a
$$ language plpythonu`,
		`create function f_dt(date) returns int stable as $$ return arg1.year * 100 + arg1.month $$ language plpythonu`,
		`create function f_inv(x float) returns float immutable as $$ return 1/x $$ language plpythonu`,
		`create table pyt (i int, s varchar(10)) distkey(i)`,
		`insert into pyt values (1, 'a'), (2, 'b'), (3, null)`,
	)
	if got := rsRows(t, s, `select f_py(3, 'ab'), f_py(2, null), f_dt(date '2024-03-05'), f_inv(4)`); got != "ababab,NULL,202403,0.25" {
		t.Fatalf("got %s", got)
	}
	if got := rsRows(t, s, `select i, f_py(i + 1, s) from pyt order by i`); got != "1,aa;2,bbb;3,NULL" {
		t.Fatalf("got %s", got)
	}
	_, err = s.Execute(context.Background(), `select f_inv(0)`)
	if err == nil || !strings.Contains(err.Error(), "ZeroDivisionError") {
		t.Fatalf("err = %v", err)
	}
}
