package expr

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Python UDFs (CREATE FUNCTION ... LANGUAGE plpythonu) run in a pool of
// python3 processes. The binder turns a call into
//
//	rsf_pyudf(name, arg names (JSON), arg types (JSON), body, return type, args...)
//
// and each evaluation sends one JSON line to a worker, which compiles the
// body once as def f(arg names): body and returns f(*args). Like Redshift,
// NULL arrives as None, DATE / TIMESTAMP as datetime objects, and a Python
// exception fails the query.

const pyServer = `
import sys, json, datetime, decimal, textwrap
fns = {}
def cin(t, v):
    if v is None:
        return None
    if t == 'date':
        return datetime.date.fromisoformat(v)
    if t == 'timestamp':
        return datetime.datetime.fromisoformat(v)
    if t == 'numeric':
        return decimal.Decimal(str(v))
    return v
def cout(r):
    if r is None or isinstance(r, (bool, int, float, str)):
        return r
    if isinstance(r, datetime.datetime):
        return r.isoformat(' ')
    if isinstance(r, datetime.date):
        return r.isoformat()
    if isinstance(r, decimal.Decimal):
        return float(r)
    if isinstance(r, bytes):
        return r.decode('utf-8', 'replace')
    return str(r)
for line in sys.stdin:
    req = json.loads(line)
    try:
        f = fns.get(req['k'])
        if f is None:
            body = textwrap.dedent(req['src'].strip('\n'))
            code = 'def __udf(' + ', '.join(req['names']) + '):\n' + textwrap.indent(body, '    ') + '\n'
            g = {'__name__': '__udf__'}
            exec(compile(code, req['name'], 'exec'), g)
            f = fns[req['k']] = g['__udf']
        out = {'ok': cout(f(*[cin(t, v) for t, v in zip(req['types'], req['args'])]))}
    except Exception as e:
        out = {'err': type(e).__name__ + ': ' + str(e)}
    sys.stdout.write(json.dumps(out) + '\n')
    sys.stdout.flush()
`

type pyWorker struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	out *bufio.Reader
}

var pyPool = struct {
	sync.Mutex
	idle []*pyWorker
}{}

// PythonBinary is the interpreter Python UDFs run in ($RSF_PYTHON or
// python3 on the PATH).
func PythonBinary() string {
	if p := os.Getenv("RSF_PYTHON"); p != "" {
		return p
	}
	return "python3"
}

func getPyWorker() (*pyWorker, error) {
	pyPool.Lock()
	if n := len(pyPool.idle); n > 0 {
		w := pyPool.idle[n-1]
		pyPool.idle = pyPool.idle[:n-1]
		pyPool.Unlock()
		return w, nil
	}
	pyPool.Unlock()
	cmd := exec.Command(PythonBinary(), "-u", "-c", pyServer)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("Python UDFs need a Python 3 interpreter (%s): %v", PythonBinary(), err)
	}
	return &pyWorker{cmd: cmd, in: in, out: bufio.NewReaderSize(out, 1<<16)}, nil
}

func putPyWorker(w *pyWorker) {
	pyPool.Lock()
	defer pyPool.Unlock()
	if len(pyPool.idle) >= 16 {
		w.in.Close()
		go w.cmd.Wait()
		return
	}
	pyPool.idle = append(pyPool.idle, w)
}

type pyRequest struct {
	K     string   `json:"k"`
	Name  string   `json:"name"`
	Src   string   `json:"src"`
	Names []string `json:"names"`
	Types []string `json:"types"`
	Args  []any    `json:"args"`
}

func pyArg(v types.Value) any {
	if v.Null {
		return nil
	}
	if v.Type.IsDecimal() {
		return v.AsFloat()
	}
	switch v.Type {
	case types.Int64:
		return v.I
	case types.Float64:
		return v.F
	case types.Bool:
		return v.I != 0
	case types.String:
		return v.S
	case types.Super:
		return types.SuperText(v)
	}
	return v.String()
}

func pyTypeName(t string) string {
	pt, err := types.ParseType(t)
	if err != nil {
		return "text"
	}
	switch pt {
	case types.Date:
		return "date"
	case types.Timestamp:
		return "timestamp"
	}
	if l := strings.ToLower(t); l == "numeric" || l == "decimal" {
		return "numeric"
	}
	return "other"
}

func callPython(name, names, argTypes, body string, ret types.Type, args []types.Value) types.Value {
	var req pyRequest
	req.Name, req.Src = name, body
	if err := json.Unmarshal([]byte(names), &req.Names); err != nil {
		panic(RuntimeError("python UDF: bad argument names"))
	}
	var ts []string
	_ = json.Unmarshal([]byte(argTypes), &ts)
	for _, t := range ts {
		req.Types = append(req.Types, pyTypeName(t))
	}
	h := sha256.Sum256([]byte(name + "\x00" + names + "\x00" + body))
	req.K = hex.EncodeToString(h[:8])
	for _, a := range args {
		req.Args = append(req.Args, pyArg(a))
	}
	line, err := json.Marshal(req)
	if err != nil {
		panic(RuntimeError("python UDF: " + err.Error()))
	}
	w, err := getPyWorker()
	if err != nil {
		panic(RuntimeError(err.Error()))
	}
	if _, err := w.in.Write(append(line, '\n')); err != nil {
		w.cmd.Process.Kill()
		panic(RuntimeError("python UDF: worker died: " + err.Error()))
	}
	resp, err := w.out.ReadBytes('\n')
	if err != nil {
		w.cmd.Process.Kill()
		panic(RuntimeError("python UDF: worker died: " + err.Error()))
	}
	putPyWorker(w)
	var out struct {
		OK  any    `json:"ok"`
		Err string `json:"err"`
	}
	dec := json.NewDecoder(strings.NewReader(string(resp)))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		panic(RuntimeError("python UDF: bad reply"))
	}
	if out.Err != "" {
		panic(RuntimeError(fmt.Sprintf("python UDF %s: %s", name, out.Err)))
	}
	var v types.Value
	switch r := out.OK.(type) {
	case nil:
		return types.NullValue(ret)
	case bool:
		v = types.BoolValue(r)
	case json.Number:
		if i, err := r.Int64(); err == nil {
			v = types.IntValue(i)
		} else {
			f, _ := r.Float64()
			v = types.FloatValue(f)
		}
	case string:
		v = types.StringValue(r)
	default:
		v = types.StringValue(fmt.Sprint(r))
	}
	if v.Type == ret {
		return v
	}
	if ret == types.String {
		return types.StringValue(v.String())
	}
	c, err := types.Cast(v, ret)
	if err != nil {
		panic(RuntimeError(fmt.Sprintf("python UDF %s: cannot return %v as %v", name, v, ret)))
	}
	return c
}

func init() {
	funcs["rsf_pyudf"] = &fnDef{min: 5, max: -1, nullOK: true,
		typ: func(a []*Expr) (types.Type, error) {
			if a[4].Kind != KConst {
				return 0, fmt.Errorf("rsf_pyudf: bad return type")
			}
			return types.ParseType(a[4].Val.S)
		},
		eval: func(e *Expr, a []types.Value) types.Value {
			return callPython(a[0].S, a[1].S, a[2].S, a[3].S, e.T, a[5:])
		}}
}
