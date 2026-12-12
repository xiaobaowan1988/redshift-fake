// Package codegen is step 5: it compiles a scan -> filter -> project ->
// aggregate pipeline into a single C function (one fused loop per RowGroup,
// no per-batch interpretation, no intermediate vectors), builds it into a
// shared library with the system C compiler, loads it with dlopen and calls
// it through cgo.
//
// Compilation takes tens of milliseconds, so it runs in the background:
// until the kernel is ready the query runs on the vectorized interpreter.
// Compiled libraries are cached on disk by the hash of their source, so a
// query shape is compiled once per cluster (the "compile cache").
//
// Supported: aggregations without GROUP BY of count/sum/avg/min/max over
// numeric expressions, with filters made of arithmetic, comparisons,
// AND/OR/NOT, IS [NOT] NULL, IN over constants and int->float casts.
package codegen

/*
#cgo LDFLAGS: -ldl
#include <dlfcn.h>
#include <stdint.h>
#include <stdlib.h>

typedef void (*rsf_kernel_fn)(const void **cols, const uint8_t **nulls, int64_t n,
                              const uint8_t *deleted, int64_t *iout, double *fout);

static void *rsf_open(const char *path, char **err) {
	void *h = dlopen(path, RTLD_NOW | RTLD_LOCAL);
	if (!h) *err = dlerror();
	return h;
}

static void *rsf_sym(void *h, const char *name) { return dlsym(h, name); }

static void rsf_call(void *fn, const void **cols, const uint8_t **nulls, int64_t n,
                     const uint8_t *deleted, int64_t *iout, double *fout) {
	((rsf_kernel_fn)fn)(cols, nulls, n, deleted, iout, fout);
}
*/
import "C"

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
	"unsafe"

	rexec "github.com/xiaobaowan1988/redshift-fake/internal/exec"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

func init() {
	plan.CodegenEligible = Eligible
}

// Eligible reports whether an aggregation pipeline can be compiled.
func Eligible(agg *plan.Node) bool {
	_, err := Generate(agg)
	return err == nil
}

// Compiler compiles and caches kernels.
type Compiler struct {
	Dir string // .so cache directory
	CC  string // C compiler (default "cc")
	// Wait is how long Lookup waits for a compilation in progress
	// (0 = never: the first queries of a new shape are interpreted).
	Wait time.Duration

	mu      sync.Mutex
	kernels map[string]*entry
	// Compiles counts compiler invocations (cache misses).
	Compiles int
}

type entry struct {
	done chan struct{}
	k    *kernel
	err  error
}

// New returns a compiler caching libraries in dir, or nil if no C
// compiler is available.
func New(dir string) *Compiler {
	cc := os.Getenv("CC")
	if cc == "" {
		cc = "cc"
	}
	if _, err := exec.LookPath(cc); err != nil {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil
	}
	return &Compiler{Dir: dir, CC: cc, kernels: map[string]*entry{}}
}

// Lookup implements exec.CodegenRunner.
func (c *Compiler) Lookup(agg any) rexec.Kernel {
	n, ok := agg.(*plan.Node)
	if !ok {
		return nil
	}
	g, err := Generate(n)
	if err != nil {
		return nil
	}
	sum := sha256.Sum256([]byte(g.Source))
	key := hex.EncodeToString(sum[:12])
	c.mu.Lock()
	e, ok := c.kernels[key]
	if !ok {
		e = &entry{done: make(chan struct{})}
		c.kernels[key] = e
		go func() {
			e.k, e.err = c.build(key, g)
			close(e.done)
		}()
	}
	c.mu.Unlock()
	if c.Wait > 0 {
		select {
		case <-e.done:
		case <-time.After(c.Wait):
		}
	}
	select {
	case <-e.done:
		if e.err != nil {
			return nil
		}
		return e.k
	default:
		return nil // still compiling: interpret this time
	}
}

// Ready waits until every pending compilation finished.
func (c *Compiler) Ready() {
	c.mu.Lock()
	var es []*entry
	for _, e := range c.kernels {
		es = append(es, e)
	}
	c.mu.Unlock()
	for _, e := range es {
		<-e.done
	}
}

func (c *Compiler) build(key string, g *Generated) (*kernel, error) {
	so := filepath.Join(c.Dir, "k"+key+".so")
	if _, err := os.Stat(so); err != nil {
		src := filepath.Join(c.Dir, "k"+key+".c")
		if err := os.WriteFile(src, []byte(g.Source), 0o644); err != nil {
			return nil, err
		}
		tmp := fmt.Sprintf("%s.%d.tmp", so, os.Getpid())
		out, err := exec.Command(c.CC, "-O3", "-fwrapv", "-fno-math-errno", "-shared", "-fPIC", "-o", tmp, src, "-lm").CombinedOutput()
		if err != nil {
			return nil, fmt.Errorf("cc: %v: %s", err, out)
		}
		if err := os.Rename(tmp, so); err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.Compiles++
		c.mu.Unlock()
	}
	cpath := C.CString(so)
	defer C.free(unsafe.Pointer(cpath))
	var cerr *C.char
	h := C.rsf_open(cpath, &cerr)
	if h == nil {
		return nil, fmt.Errorf("dlopen %s: %s", so, C.GoString(cerr))
	}
	sym := C.CString("rsf_kernel")
	defer C.free(unsafe.Pointer(sym))
	fn := C.rsf_sym(h, sym)
	if fn == nil {
		return nil, errors.New("rsf_kernel not found")
	}
	return &kernel{fn: fn, g: g}, nil
}

// ---- generation ----

// Generated is a kernel's C source and calling convention.
type Generated struct {
	Source  string
	ColT    []types.Type // scan column types (kernel inputs)
	Aggs    []plan.AggCall
	Partial bool
}

type gen struct {
	body strings.Builder
	tmp  int
	colT []types.Type
}

func ctype(t types.Type) string {
	if t == types.Float64 {
		return "double"
	}
	return "int64_t"
}

func (g *gen) newTmp(t types.Type) (string, string) {
	g.tmp++
	v, nl := fmt.Sprintf("v%d", g.tmp), fmt.Sprintf("n%d", g.tmp)
	fmt.Fprintf(&g.body, "\t\t%s %s; int %s;\n", ctype(t), v, nl)
	return v, nl
}

func (g *gen) emit(format string, args ...any) {
	g.body.WriteString("\t\t")
	fmt.Fprintf(&g.body, format, args...)
	g.body.WriteByte('\n')
}

func lit(v types.Value) (string, error) {
	switch v.Type {
	case types.Int64, types.Bool:
		return fmt.Sprintf("((int64_t)%dLL)", v.I), nil
	case types.Float64:
		return fmt.Sprintf("%.17g", v.F), nil
	}
	return "", fmt.Errorf("unsupported constant %s", v.Type)
}

var cOps = map[expr.Op]string{expr.Add: "+", expr.Sub: "-", expr.Mul: "*", expr.Eq: "==", expr.Ne: "!=",
	expr.Lt: "<", expr.Le: "<=", expr.Gt: ">", expr.Ge: ">="}

func numeric(t types.Type) bool { return t == types.Int64 || t == types.Float64 || t == types.Bool }

// expr generates code computing e for row r; it returns the value and
// null-flag variable names.
func (g *gen) expr(e *expr.Expr) (string, string, error) {
	if !numeric(e.T) {
		return "", "", fmt.Errorf("type %s", e.T)
	}
	switch e.Kind {
	case expr.KCol:
		t := g.colT[e.Col]
		if !numeric(t) {
			return "", "", fmt.Errorf("column type %s", t)
		}
		v, nl := g.newTmp(t)
		g.emit("%s = ((const %s*)cols[%d])[r]; %s = ISNULL(nulls[%d], r);", v, ctype(t), e.Col, nl, e.Col)
		return v, nl, nil
	case expr.KConst:
		if e.Val.Null {
			v, nl := g.newTmp(e.T)
			g.emit("%s = 0; %s = 1;", v, nl)
			return v, nl, nil
		}
		l, err := lit(e.Val)
		return l, "0", err
	case expr.KCast:
		a, an, err := g.expr(e.Args[0])
		if err != nil {
			return "", "", err
		}
		from := e.Args[0].T
		switch {
		case from == e.T:
			return a, an, nil
		case e.T == types.Float64 && from == types.Int64:
			return "((double)" + a + ")", an, nil
		}
		return "", "", fmt.Errorf("cast %s -> %s", from, e.T)
	case expr.KUnary:
		a, an, err := g.expr(e.Args[0])
		if err != nil {
			return "", "", err
		}
		v, nl := g.newTmp(e.T)
		switch e.Op {
		case expr.IsNull:
			g.emit("%s = %s; %s = 0;", v, an, nl)
		case expr.IsNotNull:
			g.emit("%s = !%s; %s = 0;", v, an, nl)
		case expr.Not:
			g.emit("%s = !%s; %s = %s;", v, a, nl, an)
		case expr.Neg:
			g.emit("%s = -%s; %s = %s;", v, a, nl, an)
		default:
			return "", "", fmt.Errorf("unary %v", e.Op)
		}
		return v, nl, nil
	case expr.KIn:
		if e.Neg {
			return "", "", errors.New("NOT IN")
		}
		a, an, err := g.expr(e.Args[0])
		if err != nil {
			return "", "", err
		}
		var parts []string
		for _, c := range e.Args[1:] {
			if c.Kind != expr.KConst || c.Val.Null {
				return "", "", errors.New("IN list must be non-null constants")
			}
			l, err := lit(c.Val)
			if err != nil {
				return "", "", err
			}
			parts = append(parts, a+" == "+l)
		}
		v, nl := g.newTmp(types.Bool)
		g.emit("%s = (%s); %s = %s;", v, strings.Join(parts, " || "), nl, an)
		return v, nl, nil
	case expr.KBin:
		a, an, err := g.expr(e.Args[0])
		if err != nil {
			return "", "", err
		}
		b, bn, err := g.expr(e.Args[1])
		if err != nil {
			return "", "", err
		}
		v, nl := g.newTmp(e.T)
		switch e.Op {
		case expr.And:
			g.emit("{ int f = (!%s && !%s) || (!%s && !%s); %s = !f; %s = !f && (%s || %s); }", an, a, bn, b, v, nl, an, bn)
		case expr.Or:
			g.emit("{ int t = (!%s && %s) || (!%s && %s); %s = t; %s = !t && (%s || %s); }", an, a, bn, b, v, nl, an, bn)
		case expr.Div, expr.Mod:
			t := e.Args[0].T
			if t != e.Args[1].T {
				return "", "", errors.New("mixed types")
			}
			g.emit("%s = %s || %s || %s == 0;", nl, an, bn, b)
			switch {
			case t == types.Float64 && e.Op == expr.Div:
				g.emit("%s = %s ? 0 : %s / %s;", v, nl, a, b)
			case t == types.Float64:
				g.emit("%s = %s ? 0 : fmod(%s, %s);", v, nl, a, b)
			case e.Op == expr.Div:
				g.emit("%s = %s ? 0 : (%s == -1 ? -%s : %s / %s);", v, nl, b, a, a, b)
			default:
				g.emit("%s = %s ? 0 : (%s == -1 ? 0 : %s %% %s);", v, nl, b, a, b)
			}
		default:
			op, ok := cOps[e.Op]
			if !ok {
				return "", "", fmt.Errorf("operator %v", e.Op)
			}
			if e.Args[0].T != e.Args[1].T {
				return "", "", errors.New("mixed types")
			}
			g.emit("%s = %s %s %s; %s = %s || %s;", v, a, op, b, nl, an, bn)
		}
		return v, nl, nil
	}
	return "", "", fmt.Errorf("expression kind %v", e.Kind)
}

// subst replaces column references with the expressions of the layer below.
func subst(e *expr.Expr, layer []*expr.Expr) *expr.Expr {
	if e == nil {
		return nil
	}
	if e.Kind == expr.KCol {
		return layer[e.Col]
	}
	c := *e
	c.Args = make([]*expr.Expr, len(e.Args))
	for i, a := range e.Args {
		c.Args[i] = subst(a, layer)
	}
	return &c
}

// Generate produces the C source for an aggregation pipeline.
func Generate(agg *plan.Node) (*Generated, error) {
	if agg.Kind != plan.KAgg || len(agg.Groups) > 0 || (agg.AggMode != plan.AggComplete && agg.AggMode != plan.AggPartial) {
		return nil, errors.New("not a global raw aggregation")
	}
	for _, a := range agg.Aggs {
		if a.Distinct {
			return nil, errors.New("DISTINCT aggregates are interpreted")
		}
	}
	// Collect the chain down to the scan.
	var chain []*plan.Node
	n := agg.Inputs[0]
	for n.Kind == plan.KFilter || n.Kind == plan.KProject {
		chain = append(chain, n)
		n = n.Inputs[0]
	}
	if n.Kind != plan.KScan {
		return nil, errors.New("input is not a scan")
	}
	scan := n
	g := &gen{colT: scan.Types()}
	layer := make([]*expr.Expr, len(g.colT))
	for i, t := range g.colT {
		layer[i] = expr.Col(i, t, "")
	}
	var preds []*expr.Expr
	if scan.Filter != nil {
		preds = append(preds, scan.Filter)
	}
	for i := len(chain) - 1; i >= 0; i-- {
		x := chain[i]
		if x.Kind == plan.KFilter {
			preds = append(preds, subst(x.Pred, layer))
			continue
		}
		next := make([]*expr.Expr, len(x.Exprs))
		for j, e := range x.Exprs {
			next[j] = subst(e, layer)
		}
		layer = next
	}
	out := &Generated{ColT: g.colT, Aggs: agg.Aggs, Partial: agg.AggMode == plan.AggPartial}
	for _, p := range preds {
		for _, c := range expr.Conjuncts(p) {
			v, nl, err := g.expr(c)
			if err != nil {
				return nil, err
			}
			g.emit("if (%s || !%s) continue;", nl, v)
		}
	}
	// Aggregate updates. Slots: iout[2j] = count, iout[2j+1] = int value,
	// fout[j] = float value.
	for j, a := range agg.Aggs {
		if a.Arg == nil {
			g.emit("iout[%d]++;", 2*j)
			continue
		}
		v, nl, err := g.expr(subst(a.Arg, layer))
		if err != nil {
			return nil, err
		}
		t := a.Arg.T
		switch a.Func {
		case "count":
			g.emit("iout[%d] += !%s;", 2*j, nl)
		case "sum", "avg":
			if t == types.Float64 || a.Func == "avg" {
				g.emit("if (!%s) { fout[%d] += %s; iout[%d]++; }", nl, j, v, 2*j)
			} else {
				g.emit("if (!%s) { iout[%d] += %s; iout[%d]++; }", nl, 2*j+1, v, 2*j)
			}
		case "min", "max":
			cmp := "<"
			if a.Func == "max" {
				cmp = ">"
			}
			if t == types.Float64 {
				g.emit("if (!%s && (iout[%d] == 0 || %s %s fout[%d])) { fout[%d] = %s; } if (!%s) iout[%d]++;", nl, 2*j, v, cmp, j, j, v, nl, 2*j)
			} else {
				g.emit("if (!%s && (iout[%d] == 0 || %s %s iout[%d])) { iout[%d] = %s; } if (!%s) iout[%d]++;", nl, 2*j, v, cmp, 2*j+1, 2*j+1, v, nl, 2*j)
			}
		default:
			return nil, fmt.Errorf("aggregate %s", a.Func)
		}
	}
	var src strings.Builder
	src.WriteString("#include <stdint.h>\n#include <math.h>\n")
	src.WriteString("#define ISNULL(nb, i) ((nb) && (((nb)[(i) >> 3] >> ((i) & 7)) & 1))\n")
	fmt.Fprintf(&src, "/* %s */\n", strings.ReplaceAll(agg.Explain(), "*/", "* /"))
	src.WriteString("void rsf_kernel(const void **cols, const uint8_t **nulls, int64_t n, const uint8_t *deleted, int64_t *iout, double *fout) {\n")
	src.WriteString("\tfor (int64_t r = 0; r < n; r++) {\n")
	src.WriteString("\t\tif (deleted && ((deleted[r >> 3] >> (r & 7)) & 1)) continue;\n")
	src.WriteString(g.body.String())
	src.WriteString("\t}\n}\n")
	out.Source = src.String()
	return out, nil
}

// ---- execution ----

type kernel struct {
	fn unsafe.Pointer
	g  *Generated
}

// Run executes the compiled loop over one RowGroup and returns one row of
// partial aggregate state.
func (k *kernel) Run(cols []*vector.Vector, n int, deleted []byte) (*vector.Batch, error) {
	nc := len(cols)
	if nc != len(k.g.ColT) {
		return nil, fmt.Errorf("kernel expects %d columns, got %d", len(k.g.ColT), nc)
	}
	var pin runtime.Pinner
	defer pin.Unpin()
	// The pointer tables live in C memory and hold pinned Go pointers as
	// integers: no GC write barriers ever see them.
	ptrs := (*[1 << 20]uintptr)(C.malloc(C.size_t(2*max(nc, 1)) * C.size_t(unsafe.Sizeof(uintptr(0)))))[: 2*max(nc, 1) : 2*max(nc, 1)]
	base := unsafe.Pointer(&ptrs[0])
	defer C.free(base)
	for i, v := range cols {
		var p unsafe.Pointer
		switch {
		case v.Type == types.Float64 && len(v.F64) > 0:
			p = unsafe.Pointer(&v.F64[0])
		case v.Type != types.Float64 && len(v.I64) > 0:
			p = unsafe.Pointer(&v.I64[0])
		}
		if p != nil {
			pin.Pin(p)
		}
		ptrs[i] = uintptr(p)
		var nb unsafe.Pointer
		if v.Nulls != nil {
			nb = unsafe.Pointer(&v.Nulls[0])
			pin.Pin(nb)
		}
		ptrs[nc+i] = uintptr(nb)
	}
	na := len(k.g.Aggs)
	iout := make([]int64, 2*na+1)
	fout := make([]float64, na+1)
	var del *C.uint8_t
	if deleted != nil {
		pin.Pin(&deleted[0])
		del = (*C.uint8_t)(unsafe.Pointer(&deleted[0]))
	}
	pin.Pin(&iout[0])
	pin.Pin(&fout[0])
	C.rsf_call(k.fn, (*unsafe.Pointer)(base), (**C.uint8_t)(unsafe.Add(base, nc*int(unsafe.Sizeof(uintptr(0))))), C.int64_t(n), del,
		(*C.int64_t)(unsafe.Pointer(&iout[0])), (*C.double)(unsafe.Pointer(&fout[0])))

	// Render the partial state in the layout of plan.AggCall.StateTypes.
	b := &vector.Batch{N: 1}
	for j, a := range k.g.Aggs {
		st := a.StateTypes()
		cnt := iout[2*j]
		switch a.Func {
		case "count":
			b.Vecs = append(b.Vecs, vector.FromValues(types.Int64, []types.Value{types.IntValue(cnt)}))
		case "sum", "avg":
			s := types.IntValue(iout[2*j+1])
			if st[0] == types.Float64 {
				s = types.FloatValue(fout[j])
			}
			b.Vecs = append(b.Vecs, vector.FromValues(st[0], []types.Value{s}), vector.FromValues(types.Int64, []types.Value{types.IntValue(cnt)}))
		default:
			v := types.NullValue(st[0])
			if cnt > 0 {
				if st[0] == types.Float64 {
					v = types.FloatValue(fout[j])
				} else {
					v = types.Value{Type: st[0], I: iout[2*j+1]}
				}
			}
			b.Vecs = append(b.Vecs, vector.FromValues(st[0], []types.Value{v}))
		}
	}
	return b, nil
}
