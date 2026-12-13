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
// Supported: count/sum/avg/min/max (and their DISTINCT forms) over numeric
// expressions, count over strings, with or without GROUP BY on integer,
// boolean, float or string expressions (an open-addressing hash table in the
// generated C), with filters made of arithmetic, comparisons (strings
// included), AND/OR/NOT, IS [NOT] NULL, IN over constants, CASE and int->float
// casts. Inner hash joins whose probe side is the scanned table are fused
// into the loop: the build sides are built by the interpreter as usual and
// the generated code probes their hash tables directly (the C hash functions
// match the engine's bit for bit), with the join residual as a filter.
package codegen

/*
#cgo LDFLAGS: -ldl
#include <dlfcn.h>
#include <stdint.h>
#include <stdlib.h>

typedef struct {
	const void *data;
	const uint8_t *nulls;
	const uint8_t *bytes;
} rsf_col;

typedef struct {
	const int32_t *heads, *next;
	const uint64_t *hashes;
	uint64_t mask;
	const rsf_col *cols;
	const rsf_col *keys;
} rsf_join;

typedef struct {
	int64_t ngroups, cap;
	int64_t *keys;
	uint8_t *knull;
	uint8_t **kstr;
	int64_t *iout;
	double *fout;
	int32_t *table;
	int64_t tsize;
	int64_t nd, dcap;
	int64_t *dg;
	int32_t *dj;
	int64_t *dv;
	uint8_t **dstr;
	int32_t *dtable;
	int64_t dtsize;
} rsf_result;

typedef void (*rsf_kernel_fn)(const rsf_col *cols, int64_t n, const uint8_t *deleted,
                              const rsf_join *joins, rsf_result *res);
typedef void (*rsf_free_fn)(rsf_result *res);

static void *rsf_open(const char *path, char **err) {
	void *h = dlopen(path, RTLD_NOW | RTLD_LOCAL);
	if (!h) *err = dlerror();
	return h;
}

static void *rsf_sym(void *h, const char *name) { return dlsym(h, name); }

static void rsf_call(void *fn, const rsf_col *cols, int64_t n, const uint8_t *deleted,
                     const rsf_join *joins, rsf_result *res) {
	((rsf_kernel_fn)fn)(cols, n, deleted, joins, res);
}

static void rsf_call_free(void *fn, rsf_result *res) { ((rsf_free_fn)fn)(res); }
*/
import "C"

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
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
	removeStaleTemps(dir, staleTempAge)
	return &Compiler{Dir: dir, CC: cc, kernels: map[string]*entry{}}
}

// staleTempAge is how old a leftover partial library must be before it is
// removed: other processes sharing the cache directory may be compiling
// into their own temporary files right now.
const staleTempAge = 10 * time.Minute

// removeStaleTemps deletes partial libraries (k<key>.so.<pid>.tmp) left by
// processes that exited while compiling.
func removeStaleTemps(dir string, age time.Duration) {
	tmps, _ := filepath.Glob(filepath.Join(dir, "k*.so.*.tmp"))
	for _, t := range tmps {
		if st, err := os.Stat(t); err == nil && time.Since(st.ModTime()) > age {
			os.Remove(t)
		}
	}
}

// Flush waits up to timeout for compilations in progress, so that a
// process about to exit (a one-shot `rsf sql -e`) still stores the kernels
// it started compiling in the on-disk cache for the next run. It reports
// whether all of them finished.
func (c *Compiler) Flush(timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		c.Ready()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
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
		if _, err := os.Stat(c.libPath(key)); err == nil {
			// Compiled by an earlier process: loading it takes
			// milliseconds, so this query can use it already.
			c.mu.Unlock()
			e.k, e.err = c.build(key, g)
			close(e.done)
			if e.err != nil {
				return nil
			}
			return e.k
		}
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

func (c *Compiler) libPath(key string) string { return filepath.Join(c.Dir, "k"+key+".so") }

func (c *Compiler) build(key string, g *Generated) (*kernel, error) {
	so := c.libPath(key)
	if _, err := os.Stat(so); err != nil {
		src := filepath.Join(c.Dir, "k"+key+".c")
		if err := os.WriteFile(src, []byte(g.Source), 0o644); err != nil {
			return nil, err
		}
		tmp := fmt.Sprintf("%s.%d.tmp", so, os.Getpid())
		out, err := exec.Command(c.CC, "-O3", "-fwrapv", "-fno-math-errno", "-shared", "-fPIC", "-o", tmp, src, "-lm").CombinedOutput()
		if err != nil {
			os.Remove(tmp)
			return nil, fmt.Errorf("cc: %v: %s", err, out)
		}
		if err := os.Rename(tmp, so); err != nil {
			os.Remove(tmp)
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
	fsym := C.CString("rsf_free")
	defer C.free(unsafe.Pointer(fsym))
	free := C.rsf_sym(h, fsym)
	if free == nil {
		return nil, errors.New("rsf_free not found")
	}
	return &kernel{fn: fn, free: free, g: g}, nil
}

// ---- generation ----

// joinBase encodes build-side column c of the j-th join (counting up from
// the scan) as column id joinBase*(j+1)+c in generator expressions.
const joinBase = 1 << 20

// Generated is a kernel's C source and calling convention.
type Generated struct {
	Source  string
	ColT    []types.Type // scan column types (kernel inputs)
	GroupT  []types.Type // GROUP BY key types
	Aggs    []plan.AggCall
	Partial bool
	Joins   int // inner hash joins probed in the loop
}

type gen struct {
	body  strings.Builder
	tmp   int
	colT  []types.Type
	joinT [][]types.Type
}

// val is a generated value: C expressions for the value (for strings a
// pointer and a length) and its NULL flag.
type val struct {
	v, l, n string
	t       types.Type
}

func ctype(t types.Type) string {
	if t == types.Float64 {
		return "double"
	}
	return "int64_t"
}

func (g *gen) newTmp(t types.Type) val {
	g.tmp++
	x := val{v: fmt.Sprintf("v%d", g.tmp), n: fmt.Sprintf("n%d", g.tmp), t: t}
	if t == types.String {
		x.l = fmt.Sprintf("l%d", g.tmp)
		g.emit("const uint8_t *%s; int64_t %s; int %s;", x.v, x.l, x.n)
	} else {
		g.emit("%s %s; int %s;", ctype(t), x.v, x.n)
	}
	return x
}

func (g *gen) emit(format string, args ...any) {
	g.body.WriteString("\t\t")
	fmt.Fprintf(&g.body, format, args...)
	g.body.WriteByte('\n')
}

func lit(v types.Value) (string, error) {
	switch v.Type.Phys() {
	case types.Int64, types.Bool:
		return fmt.Sprintf("((int64_t)%dLL)", v.I), nil
	case types.Float64:
		if math.IsInf(v.F, 0) || math.IsNaN(v.F) {
			return "", errors.New("non-finite constant")
		}
		return fmt.Sprintf("%.17g", v.F), nil
	}
	return "", fmt.Errorf("unsupported constant %s", v.Type)
}

// cString renders bytes as a C string literal.
func cString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		fmt.Fprintf(&b, "\\x%02x", s[i])
	}
	b.WriteByte('"')
	return b.String()
}

var cOps = map[expr.Op]string{expr.Add: "+", expr.Sub: "-", expr.Mul: "*", expr.Eq: "==", expr.Ne: "!=",
	expr.Lt: "<", expr.Le: "<=", expr.Gt: ">", expr.Ge: ">="}

func supported(t types.Type) bool {
	return t == types.Int64 || t == types.Float64 || t == types.Bool || t == types.String
}

// column generates a load of a scan or build column.
func (g *gen) column(id int, t types.Type) val {
	src, row := fmt.Sprintf("cols[%d]", id), "r"
	if id >= joinBase {
		j, c := id/joinBase-1, id%joinBase
		src, row = fmt.Sprintf("joins[%d].cols[%d]", j, c), fmt.Sprintf("b%d", j)
	}
	x := g.newTmp(t)
	if t == types.String {
		g.emit("{ const uint32_t *o = (const uint32_t*)%s.data; %s = %s.bytes + o[%s]; %s = (int64_t)(o[%s+1] - o[%s]); } %s = ISNULL(%s.nulls, %s);",
			src, x.v, src, row, x.l, row, row, x.n, src, row)
	} else {
		g.emit("%s = ((const %s*)%s.data)[%s]; %s = ISNULL(%s.nulls, %s);", x.v, ctype(t), src, row, x.n, src, row)
	}
	return x
}

func (g *gen) colType(id int) types.Type {
	if id >= joinBase {
		return g.joinT[id/joinBase-1][id%joinBase]
	}
	return g.colT[id]
}

// expr generates code computing e for the current row.
func (g *gen) expr(e *expr.Expr) (val, error) {
	if !supported(e.T) {
		return val{}, fmt.Errorf("type %s", e.T)
	}
	switch e.Kind {
	case expr.KCol:
		t := g.colType(e.Col)
		if !supported(t) {
			return val{}, fmt.Errorf("column type %s", t)
		}
		return g.column(e.Col, t), nil
	case expr.KConst:
		if e.Val.Null {
			x := g.newTmp(e.T)
			if e.T == types.String {
				g.emit("%s = (const uint8_t*)\"\"; %s = 0; %s = 1;", x.v, x.l, x.n)
			} else {
				g.emit("%s = 0; %s = 1;", x.v, x.n)
			}
			return x, nil
		}
		if e.T == types.String {
			return val{v: "(const uint8_t*)" + cString(e.Val.S), l: fmt.Sprint(len(e.Val.S)), n: "0", t: e.T}, nil
		}
		l, err := lit(e.Val)
		return val{v: l, n: "0", t: e.T}, err
	case expr.KCast:
		a, err := g.expr(e.Args[0])
		if err != nil {
			return val{}, err
		}
		from := e.Args[0].T
		switch {
		case from == e.T:
			return a, nil
		case e.T == types.Float64 && from == types.Int64:
			return val{v: "((double)" + a.v + ")", n: a.n, t: e.T}, nil
		}
		return val{}, fmt.Errorf("cast %s -> %s", from, e.T)
	case expr.KUnary:
		a, err := g.expr(e.Args[0])
		if err != nil {
			return val{}, err
		}
		x := g.newTmp(e.T)
		switch e.Op {
		case expr.IsNull:
			g.emit("%s = %s; %s = 0;", x.v, a.n, x.n)
		case expr.IsNotNull:
			g.emit("%s = !%s; %s = 0;", x.v, a.n, x.n)
		case expr.Not:
			g.emit("%s = !%s; %s = %s;", x.v, a.v, x.n, a.n)
		case expr.Neg:
			if a.t == types.String {
				return val{}, errors.New("string negation")
			}
			g.emit("%s = -%s; %s = %s;", x.v, a.v, x.n, a.n)
		default:
			return val{}, fmt.Errorf("unary %v", e.Op)
		}
		return x, nil
	case expr.KCase:
		if e.T == types.String {
			return val{}, errors.New("string CASE")
		}
		// branches are side-effect free: evaluate all, then select
		var conds, vals []val
		for i, a := range e.Args {
			v, err := g.expr(a)
			if err != nil {
				return val{}, err
			}
			if i%2 == 0 && i+1 < len(e.Args) {
				conds = append(conds, v)
			} else {
				vals = append(vals, v)
			}
		}
		x := g.newTmp(e.T)
		var sb strings.Builder
		for i := range conds {
			fmt.Fprintf(&sb, "if (!%s && %s) { %s = %s; %s = %s; } else ", conds[i].n, conds[i].v, x.v, vals[i].v, x.n, vals[i].n)
		}
		last := len(vals) - 1
		fmt.Fprintf(&sb, "{ %s = %s; %s = %s; }", x.v, vals[last].v, x.n, vals[last].n)
		g.emit("%s", sb.String())
		return x, nil
	case expr.KIn:
		if e.Neg {
			return val{}, errors.New("NOT IN")
		}
		a, err := g.expr(e.Args[0])
		if err != nil {
			return val{}, err
		}
		var parts []string
		for _, c := range e.Args[1:] {
			if c.Kind != expr.KConst || c.Val.Null {
				return val{}, errors.New("IN list must be non-null constants")
			}
			if a.t == types.String {
				parts = append(parts, fmt.Sprintf("(%s == %d && memcmp(%s, %s, %d) == 0)", a.l, len(c.Val.S), a.v, cString(c.Val.S), len(c.Val.S)))
				continue
			}
			l, err := lit(c.Val)
			if err != nil {
				return val{}, err
			}
			parts = append(parts, a.v+" == "+l)
		}
		x := g.newTmp(types.Bool)
		g.emit("%s = (%s); %s = %s;", x.v, strings.Join(parts, " || "), x.n, a.n)
		return x, nil
	case expr.KBin:
		a, err := g.expr(e.Args[0])
		if err != nil {
			return val{}, err
		}
		b, err := g.expr(e.Args[1])
		if err != nil {
			return val{}, err
		}
		x := g.newTmp(e.T)
		if a.t == types.String || b.t == types.String {
			op, ok := cOps[e.Op]
			if !ok || !e.Op.IsCompare() || a.t != b.t {
				return val{}, fmt.Errorf("string operator %v", e.Op)
			}
			g.emit("%s = rsf_scmp(%s, %s, %s, %s) %s 0; %s = %s || %s;", x.v, a.v, a.l, b.v, b.l, op, x.n, a.n, b.n)
			return x, nil
		}
		switch e.Op {
		case expr.And:
			g.emit("{ int f = (!%s && !%s) || (!%s && !%s); %s = !f; %s = !f && (%s || %s); }", a.n, a.v, b.n, b.v, x.v, x.n, a.n, b.n)
		case expr.Or:
			g.emit("{ int t = (!%s && %s) || (!%s && %s); %s = t; %s = !t && (%s || %s); }", a.n, a.v, b.n, b.v, x.v, x.n, a.n, b.n)
		case expr.Div, expr.Mod:
			t := e.Args[0].T
			if t != e.Args[1].T {
				return val{}, errors.New("mixed types")
			}
			if d := e.Args[1]; d.Kind != expr.KConst || d.Val.Null || d.Val.AsFloat() == 0 {
				// a zero divisor is an error, which kernels cannot raise:
				// the interpreter evaluates it
				return val{}, errors.New("division by a non-constant")
			}
			g.emit("%s = %s || %s || %s == 0;", x.n, a.n, b.n, b.v)
			switch {
			case t == types.Float64 && e.Op == expr.Div:
				g.emit("%s = %s ? 0 : %s / %s;", x.v, x.n, a.v, b.v)
			case t == types.Float64:
				g.emit("%s = %s ? 0 : fmod(%s, %s);", x.v, x.n, a.v, b.v)
			case e.Op == expr.Div:
				g.emit("%s = %s ? 0 : (%s == -1 ? -%s : %s / %s);", x.v, x.n, b.v, a.v, a.v, b.v)
			default:
				g.emit("%s = %s ? 0 : (%s == -1 ? 0 : %s %% %s);", x.v, x.n, b.v, a.v, b.v)
			}
		default:
			op, ok := cOps[e.Op]
			if !ok {
				return val{}, fmt.Errorf("operator %v", e.Op)
			}
			if e.Args[0].T != e.Args[1].T {
				return val{}, errors.New("mixed types")
			}
			g.emit("%s = %s %s %s; %s = %s || %s;", x.v, a.v, op, b.v, x.n, a.n, b.n)
		}
		return x, nil
	}
	return val{}, fmt.Errorf("expression kind %v", e.Kind)
}

// hashOf generates the engine's (Go-compatible) hash of a non-NULL value.
func hashOf(x val) string {
	switch x.t.Phys() {
	case types.Float64:
		return "rsf_hfloat(" + x.v + ")"
	case types.String:
		return fmt.Sprintf("rsf_hbytes(%s, %s)", x.v, x.l)
	}
	return "rsf_hint((int64_t)" + x.v + ")"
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

// Chain returns the nodes between an aggregation and its scan (top down)
// if the pipeline has a shape the generator handles: filters, projections
// and inner hash joins probed by the scan side.
func Chain(agg *plan.Node) ([]*plan.Node, *plan.Node, error) {
	var chain []*plan.Node
	n := agg.Inputs[0]
	for n.Kind == plan.KFilter || n.Kind == plan.KProject || (n.Kind == plan.KJoin && n.JoinType == plan.JoinInner && len(n.ProbeKeys) > 0) {
		chain = append(chain, n)
		n = n.Inputs[0]
	}
	if n.Kind != plan.KScan {
		return nil, nil, errors.New("input is not a scan")
	}
	return chain, n, nil
}

// Generate produces the C source for an aggregation pipeline.
func Generate(agg *plan.Node) (*Generated, error) {
	if agg.Kind != plan.KAgg || (agg.AggMode != plan.AggComplete && agg.AggMode != plan.AggPartial) {
		return nil, errors.New("not a raw aggregation")
	}
	for _, e := range agg.Groups {
		if !supported(e.T) {
			return nil, fmt.Errorf("GROUP BY key type %s", e.T)
		}
	}
	for _, a := range agg.Aggs {
		switch a.Func {
		case "count", "sum", "avg", "min", "max":
		default:
			return nil, fmt.Errorf("aggregate %s", a.Func)
		}
		if a.Arg != nil && !supported(a.Arg.T) {
			return nil, fmt.Errorf("aggregate argument type %s", a.Arg.T)
		}
	}
	chain, scan, err := Chain(agg)
	if err != nil {
		return nil, err
	}
	g := &gen{colT: scan.Types()}
	layer := make([]*expr.Expr, len(g.colT))
	for i, t := range g.colT {
		layer[i] = expr.Col(i, t, "")
	}
	out := &Generated{ColT: g.colT, Aggs: agg.Aggs, Partial: agg.AggMode == plan.AggPartial}
	filter := func(p *expr.Expr) error {
		for _, c := range expr.Conjuncts(p) {
			x, err := g.expr(c)
			if err != nil {
				return err
			}
			g.emit("if (%s || !%s) continue;", x.n, x.v)
		}
		return nil
	}
	if scan.Filter != nil {
		if err := filter(scan.Filter); err != nil {
			return nil, err
		}
	}
	// Bottom-up: each inner join opens a loop over the matching build
	// rows; "continue" then skips the current (probe row, build rows) pair.
	for i := len(chain) - 1; i >= 0; i-- {
		x := chain[i]
		switch x.Kind {
		case plan.KFilter:
			if err := filter(subst(x.Pred, layer)); err != nil {
				return nil, err
			}
		case plan.KProject:
			next := make([]*expr.Expr, len(x.Exprs))
			for j, e := range x.Exprs {
				next[j] = subst(e, layer)
			}
			layer = next
		case plan.KJoin:
			j := out.Joins
			out.Joins++
			bt := x.Inputs[1].Types()
			g.joinT = append(g.joinT, bt)
			var keys []val
			for _, k := range x.ProbeKeys {
				kv, err := g.expr(subst(k, layer))
				if err != nil {
					return nil, err
				}
				keys = append(keys, kv)
			}
			var nulls []string
			for _, k := range keys {
				nulls = append(nulls, k.n)
			}
			g.emit("if (%s) continue;", strings.Join(nulls, " || "))
			g.emit("uint64_t h%d = %s;", j, hashOf(keys[0]))
			for _, k := range keys[1:] {
				g.emit("h%d = rsf_mix(h%d * 31 + %s);", j, j, hashOf(k))
			}
			g.emit("for (int32_t b%d = joins[%d].heads[h%d & joins[%d].mask]; b%d >= 0; b%d = joins[%d].next[b%d]) {", j, j, j, j, j, j, j, j)
			g.emit("if (joins[%d].hashes[b%d] != h%d) continue;", j, j, j)
			for i, k := range keys {
				if x.BuildKeys[i].T != k.t {
					return nil, errors.New("join key types differ")
				}
				src := fmt.Sprintf("joins[%d].keys[%d]", j, i)
				g.emit("if (ISNULL(%s.nulls, b%d)) continue;", src, j)
				if k.t == types.String {
					g.emit("{ const uint32_t *o = (const uint32_t*)%s.data; if ((int64_t)(o[b%d+1] - o[b%d]) != %s || memcmp(%s.bytes + o[b%d], %s, %s) != 0) continue; }",
						src, j, j, k.l, src, j, k.v, k.l)
				} else {
					g.emit("if (((const %s*)%s.data)[b%d] != %s) continue;", ctype(k.t), src, j, k.v)
				}
			}
			for c, t := range bt {
				layer = append(layer, expr.Col(joinBase*(j+1)+c, t, ""))
			}
			if x.Residual != nil {
				if err := filter(subst(x.Residual, layer)); err != nil {
					return nil, err
				}
			}
		}
	}
	// Group lookup: keys into k[] (string keys: length in k[], bytes in
	// kp[]), NULL flags in kn[], then the group's state slots.
	nk := len(agg.Groups)
	var kstr []string
	for i, e := range agg.Groups {
		x, err := g.expr(subst(e, layer))
		if err != nil {
			return nil, err
		}
		out.GroupT = append(out.GroupT, e.T)
		switch e.T.Phys() {
		case types.String:
			g.emit("k[%d] = %s ? 0 : %s; kp[%d] = %s; kn[%d] = %s;", i, x.n, x.l, i, x.v, i, x.n)
			kstr = append(kstr, "1")
		case types.Float64:
			g.emit("{ double d = %s ? 0 : %s; if (d == 0) d = 0; memcpy(&k[%d], &d, 8); } kn[%d] = %s;", x.n, x.v, i, i, x.n)
			kstr = append(kstr, "0")
		default:
			g.emit("k[%d] = %s ? 0 : (int64_t)%s; kn[%d] = %s;", i, x.n, x.v, i, x.n)
			kstr = append(kstr, "0")
		}
	}
	if nk > 0 {
		g.emit("int64_t g = rsf_find(res, k, kn, kp);")
	} else {
		g.emit("int64_t g = 0;")
	}
	g.emit("int64_t *io = res->iout + g * 2 * NA1; double *fo = res->fout + g * NA1; (void)io; (void)fo;")
	// Aggregate updates. Slots: io[2j] = count, io[2j+1] = int value,
	// fo[j] = float value. DISTINCT aggregates add to the value set.
	for j, a := range agg.Aggs {
		if a.Arg == nil {
			g.emit("io[%d]++;", 2*j)
			continue
		}
		x, err := g.expr(subst(a.Arg, layer))
		if err != nil {
			return nil, err
		}
		t := a.Arg.T
		if a.Distinct {
			switch t.Phys() {
			case types.String:
				g.emit("if (!%s) rsf_dadd(res, g, %d, %s, %s);", x.n, j, x.l, x.v)
			case types.Float64:
				g.emit("if (!%s) { double d = %s; int64_t bits; if (d == 0) d = 0; memcpy(&bits, &d, 8); rsf_dadd(res, g, %d, bits, 0); }", x.n, x.v, j)
			default:
				g.emit("if (!%s) rsf_dadd(res, g, %d, (int64_t)%s, 0);", x.n, j, x.v)
			}
			continue
		}
		if t == types.String && a.Func != "count" {
			return nil, fmt.Errorf("%s over strings", a.Func)
		}
		switch a.Func {
		case "count":
			g.emit("io[%d] += !%s;", 2*j, x.n)
		case "sum", "avg":
			if t == types.Float64 || a.T == types.Float64 {
				g.emit("if (!%s) { fo[%d] += %s; io[%d]++; }", x.n, j, x.v, 2*j)
			} else {
				g.emit("if (!%s) { io[%d] += %s; io[%d]++; }", x.n, 2*j+1, x.v, 2*j)
			}
		case "min", "max":
			cmp := "<"
			if a.Func == "max" {
				cmp = ">"
			}
			if t == types.Float64 {
				g.emit("if (!%s && (io[%d] == 0 || %s %s fo[%d])) { fo[%d] = %s; } if (!%s) io[%d]++;", x.n, 2*j, x.v, cmp, j, j, x.v, x.n, 2*j)
			} else {
				g.emit("if (!%s && (io[%d] == 0 || %s %s io[%d])) { io[%d] = %s; } if (!%s) io[%d]++;", x.n, 2*j, x.v, cmp, 2*j+1, 2*j+1, x.v, x.n, 2*j)
			}
		default:
			return nil, fmt.Errorf("aggregate %s", a.Func)
		}
	}
	for j := 0; j < out.Joins; j++ {
		g.emit("}")
	}
	if len(kstr) == 0 {
		kstr = []string{"0"}
	}
	var src strings.Builder
	fmt.Fprintf(&src, "/* %s */\n", strings.ReplaceAll(agg.Explain(), "*/", "* /"))
	fmt.Fprintf(&src, kernelPrelude, nk, len(agg.Aggs), strings.Join(kstr, ", "))
	src.WriteString("void rsf_kernel(const rsf_col *cols, int64_t n, const uint8_t *deleted, const rsf_join *joins, rsf_result *res) {\n")
	src.WriteString("\tint64_t k[NK1]; uint8_t kn[NK1]; const uint8_t *kp[NK1]; (void)k; (void)kn; (void)kp; (void)joins;\n")
	src.WriteString("\tmemset(kp, 0, sizeof(kp));\n")
	src.WriteString("\tif (NK == 0 && res->ngroups == 0) rsf_newgroup(res, k, kn, kp);\n")
	src.WriteString("\tfor (int64_t r = 0; r < n; r++) {\n")
	src.WriteString("\t\tif (deleted && ((deleted[r >> 3] >> (r & 7)) & 1)) continue;\n")
	src.WriteString(g.body.String())
	src.WriteString("\t}\n}\n")
	out.Source = src.String()
	return out, nil
}

// kernelPrelude is the generated library's fixed part: the structures
// shared with Go, the engine's hash functions (bit-for-bit those of the
// types package, so the kernel can probe hash tables built in Go), the
// group hash table (open addressing over the keys and their NULL flags;
// string keys are copied into malloc'ed memory) and the set of distinct
// values of DISTINCT aggregates.
const kernelPrelude = `#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>
#define ISNULL(nb, i) ((nb) && (((nb)[(i) >> 3] >> ((i) & 7)) & 1))
#define NK %d
#define NA %d
#define NK1 (NK > 0 ? NK : 1)
#define NA1 (NA > 0 ? NA : 1)
static const int KSTR[NK1] = {%s};
typedef struct {
	const void *data;     /* int64/double values, or uint32 string offsets */
	const uint8_t *nulls; /* bit set = NULL; NULL when nothing is NULL */
	const uint8_t *bytes; /* string bytes */
} rsf_col;

typedef struct {
	const int32_t *heads, *next;
	const uint64_t *hashes;
	uint64_t mask;
	const rsf_col *cols; /* build rows */
	const rsf_col *keys; /* build key vectors */
} rsf_join;

typedef struct {
	int64_t ngroups, cap;
	int64_t *keys;   /* per group and key: value, float bits, or string length */
	uint8_t *knull;
	uint8_t **kstr;  /* string keys' bytes */
	int64_t *iout;
	double *fout;
	int32_t *table;
	int64_t tsize;
	int64_t nd, dcap; /* DISTINCT values: group, aggregate, value (length), bytes */
	int64_t *dg;
	int32_t *dj;
	int64_t *dv;
	uint8_t **dstr;
	int32_t *dtable;
	int64_t dtsize;
} rsf_result;

static inline uint64_t rsf_mix(uint64_t x) {
	x ^= x >> 30; x *= 0xbf58476d1ce4e5b9ULL; x ^= x >> 27; x *= 0x94d049bb133111ebULL; x ^= x >> 31;
	return x;
}
static inline uint64_t rsf_hint(int64_t i) { return rsf_mix((uint64_t)i + 0x9e3779b97f4a7c15ULL); }
static inline uint64_t rsf_hfloat(double f) {
	uint64_t b;
	if (f == 0) f = 0;
	memcpy(&b, &f, 8);
	return rsf_mix(b ^ 0x5bd1e995ULL);
}
static inline uint64_t rsf_hbytes(const uint8_t *p, int64_t n) {
	uint64_t h = 14695981039346656037ULL;
	for (int64_t i = 0; i < n; i++) { h ^= p[i]; h *= 1099511628211ULL; }
	return rsf_mix(h);
}
static inline int rsf_scmp(const uint8_t *a, int64_t al, const uint8_t *b, int64_t bl) {
	int c = memcmp(a, b, (size_t)(al < bl ? al : bl));
	if (c) return c;
	return al < bl ? -1 : al > bl;
}
static uint8_t *rsf_copy(const uint8_t *p, int64_t n) {
	uint8_t *d = malloc(n > 0 ? n : 1);
	if (n > 0) memcpy(d, p, n);
	return d;
}

static int64_t rsf_newgroup(rsf_result *res, const int64_t *k, const uint8_t *kn, const uint8_t *const *kp) {
	if (res->ngroups == res->cap) {
		int64_t c = res->cap ? res->cap * 2 : 64;
		res->keys = realloc(res->keys, sizeof(int64_t) * NK1 * c);
		res->knull = realloc(res->knull, NK1 * c);
		res->kstr = realloc(res->kstr, sizeof(uint8_t*) * NK1 * c);
		res->iout = realloc(res->iout, sizeof(int64_t) * 2 * NA1 * c);
		res->fout = realloc(res->fout, sizeof(double) * NA1 * c);
		memset(res->iout + 2 * NA1 * res->cap, 0, sizeof(int64_t) * 2 * NA1 * (c - res->cap));
		memset(res->fout + NA1 * res->cap, 0, sizeof(double) * NA1 * (c - res->cap));
		res->cap = c;
	}
	int64_t g = res->ngroups++;
	memcpy(res->keys + g * NK1, k, sizeof(int64_t) * NK1);
	memcpy(res->knull + g * NK1, kn, NK1);
	for (int i = 0; i < NK1; i++) {
		res->kstr[g * NK1 + i] = (i < NK && KSTR[i] && !kn[i]) ? rsf_copy(kp[i], k[i]) : NULL;
	}
	return g;
}

static uint64_t rsf_ghash(const int64_t *k, const uint8_t *kn, const uint8_t *const *kp) {
	uint64_t h = 0x9E3779B97F4A7C15ULL;
	for (int i = 0; i < NK; i++) {
		uint64_t x = kn[i] ? 0x51ED270B27F4A7C5ULL : KSTR[i] ? rsf_hbytes(kp[i], k[i]) : (uint64_t)k[i];
		h = rsf_mix(h * 31 + x);
	}
	return h;
}

static void rsf_rehash(rsf_result *res) {
	int64_t size = res->tsize ? res->tsize * 2 : 1024;
	free(res->table);
	res->table = malloc(sizeof(int32_t) * size);
	memset(res->table, 0xff, sizeof(int32_t) * size);
	res->tsize = size;
	for (int64_t g = 0; g < res->ngroups; g++) {
		uint64_t i = rsf_ghash(res->keys + g * NK1, res->knull + g * NK1, (const uint8_t *const *)res->kstr + g * NK1) & (size - 1);
		while (res->table[i] >= 0) i = (i + 1) & (size - 1);
		res->table[i] = (int32_t)g;
	}
}

static int64_t rsf_find(rsf_result *res, const int64_t *k, const uint8_t *kn, const uint8_t *const *kp) {
	if ((res->ngroups + 1) * 2 > res->tsize) rsf_rehash(res);
	uint64_t mask = res->tsize - 1;
	uint64_t i = rsf_ghash(k, kn, kp) & mask;
	for (;;) {
		int32_t g = res->table[i];
		if (g < 0) {
			g = (int32_t)rsf_newgroup(res, k, kn, kp);
			res->table[i] = g;
			return g;
		}
		const int64_t *gk = res->keys + (int64_t)g * NK1;
		const uint8_t *gn = res->knull + (int64_t)g * NK1;
		uint8_t *const *gs = res->kstr + (int64_t)g * NK1;
		int eq = 1;
		for (int j = 0; j < NK && eq; j++) {
			if (gn[j] != kn[j]) eq = 0;
			else if (!kn[j] && (gk[j] != k[j] || (KSTR[j] && memcmp(gs[j], kp[j], k[j]) != 0))) eq = 0;
		}
		if (eq) return g;
		i = (i + 1) & mask;
	}
}

/* rsf_dadd adds value v (for strings: length v, bytes p) of DISTINCT
   aggregate j to group g's set. */
static uint64_t rsf_dhash(int64_t g, int32_t j, int64_t v, const uint8_t *p) {
	uint64_t h = rsf_mix((uint64_t)g * 31 + (uint64_t)j);
	return rsf_mix(h * 31 + (p ? rsf_hbytes(p, v) : (uint64_t)v));
}

static void rsf_drehash(rsf_result *res) {
	int64_t size = res->dtsize ? res->dtsize * 2 : 1024;
	free(res->dtable);
	res->dtable = malloc(sizeof(int32_t) * size);
	memset(res->dtable, 0xff, sizeof(int32_t) * size);
	res->dtsize = size;
	for (int64_t e = 0; e < res->nd; e++) {
		uint64_t i = rsf_dhash(res->dg[e], res->dj[e], res->dv[e], res->dstr[e]) & (size - 1);
		while (res->dtable[i] >= 0) i = (i + 1) & (size - 1);
		res->dtable[i] = (int32_t)e;
	}
}

static void rsf_dadd(rsf_result *res, int64_t g, int32_t j, int64_t v, const uint8_t *p) {
	if ((res->nd + 1) * 2 > res->dtsize) rsf_drehash(res);
	uint64_t mask = res->dtsize - 1;
	uint64_t i = rsf_dhash(g, j, v, p) & mask;
	for (;;) {
		int32_t e = res->dtable[i];
		if (e < 0) break;
		if (res->dg[e] == g && res->dj[e] == j && res->dv[e] == v &&
		    (!p || memcmp(res->dstr[e], p, v) == 0)) return;
		i = (i + 1) & mask;
	}
	if (res->nd == res->dcap) {
		int64_t c = res->dcap ? res->dcap * 2 : 64;
		res->dg = realloc(res->dg, sizeof(int64_t) * c);
		res->dj = realloc(res->dj, sizeof(int32_t) * c);
		res->dv = realloc(res->dv, sizeof(int64_t) * c);
		res->dstr = realloc(res->dstr, sizeof(uint8_t*) * c);
		res->dcap = c;
	}
	int64_t e = res->nd++;
	res->dg[e] = g; res->dj[e] = j; res->dv[e] = v;
	res->dstr[e] = p ? rsf_copy(p, v) : NULL;
	res->dtable[i] = (int32_t)e;
}

void rsf_free(rsf_result *res) {
	if (res->kstr) for (int64_t i = 0; i < res->ngroups * NK1; i++) free(res->kstr[i]);
	for (int64_t e = 0; e < res->nd; e++) free(res->dstr[e]);
	free(res->keys); free(res->knull); free(res->kstr); free(res->iout); free(res->fout); free(res->table);
	free(res->dg); free(res->dj); free(res->dv); free(res->dstr); free(res->dtable);
	memset(res, 0, sizeof(*res));
}

`

// ---- execution ----

type kernel struct {
	fn   unsafe.Pointer
	free unsafe.Pointer
	g    *Generated
}

// cmem is a C allocation of rsf_col / rsf_join records holding pinned Go
// pointers as integers: no GC write barrier ever sees them.
type cmem struct {
	pin   runtime.Pinner
	alloc []unsafe.Pointer
}

func (m *cmem) calloc(n int, size uintptr) unsafe.Pointer {
	p := C.calloc(C.size_t(max(n, 1)), C.size_t(size))
	m.alloc = append(m.alloc, p)
	return p
}

func (m *cmem) release() {
	m.pin.Unpin()
	for _, p := range m.alloc {
		C.free(p)
	}
}

func (m *cmem) ptr(p unsafe.Pointer) unsafe.Pointer {
	if p != nil {
		m.pin.Pin(p)
	}
	return p
}

// cols lays out vectors as an rsf_col array.
func (m *cmem) cols(vs []*vector.Vector) *C.rsf_col {
	arr := m.calloc(len(vs), unsafe.Sizeof(C.rsf_col{}))
	out := unsafe.Slice((*C.rsf_col)(arr), max(len(vs), 1))
	for i, v := range vs {
		if v == nil {
			continue
		}
		var data, bytes unsafe.Pointer
		switch v.Type.Phys() {
		case types.Float64:
			if len(v.F64) > 0 {
				data = unsafe.Pointer(&v.F64[0])
			}
		case types.String:
			if len(v.Offsets) > 0 {
				data = unsafe.Pointer(&v.Offsets[0])
			}
			if len(v.Bytes) > 0 {
				bytes = unsafe.Pointer(&v.Bytes[0])
			} else {
				bytes = unsafe.Pointer(&emptyBytes[0])
			}
		default:
			if len(v.I64) > 0 {
				data = unsafe.Pointer(&v.I64[0])
			}
		}
		var nb unsafe.Pointer
		if len(v.Nulls) > 0 {
			nb = unsafe.Pointer(&v.Nulls[0])
		}
		*(*uintptr)(unsafe.Pointer(&out[i].data)) = uintptr(m.ptr(data))
		*(*uintptr)(unsafe.Pointer(&out[i].nulls)) = uintptr(m.ptr(nb))
		*(*uintptr)(unsafe.Pointer(&out[i].bytes)) = uintptr(m.ptr(bytes))
	}
	return (*C.rsf_col)(arr)
}

var emptyBytes = []byte{0}

func slicePtr[T any](s []T) unsafe.Pointer {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Pointer(&s[0])
}

// Run executes the compiled loop over one RowGroup, probing the given join
// hash tables, and returns its partial aggregate state: one row per group
// (group keys, then state columns) and, for DISTINCT aggregates, one more
// row per distinct value (its value in that aggregate's state column,
// neutral states elsewhere).
func (k *kernel) Run(cols []*vector.Vector, n int, deleted []byte, joins []rexec.JoinTable) (*vector.Batch, error) {
	if len(cols) != len(k.g.ColT) {
		return nil, fmt.Errorf("kernel expects %d columns, got %d", len(k.g.ColT), len(cols))
	}
	if len(joins) != k.g.Joins {
		return nil, fmt.Errorf("kernel expects %d join tables, got %d", k.g.Joins, len(joins))
	}
	var m cmem
	defer m.release()
	ccols := m.cols(cols)
	jarr := m.calloc(len(joins), unsafe.Sizeof(C.rsf_join{}))
	js := unsafe.Slice((*C.rsf_join)(jarr), max(len(joins), 1))
	for i, j := range joins {
		*(*uintptr)(unsafe.Pointer(&js[i].heads)) = uintptr(m.ptr(slicePtr(j.Heads)))
		*(*uintptr)(unsafe.Pointer(&js[i].next)) = uintptr(m.ptr(slicePtr(j.Next)))
		*(*uintptr)(unsafe.Pointer(&js[i].hashes)) = uintptr(m.ptr(slicePtr(j.Hashes)))
		js[i].mask = C.uint64_t(j.Mask)
		js[i].cols = m.cols(j.Cols)
		js[i].keys = m.cols(j.Keys)
	}
	var del *C.uint8_t
	if deleted != nil {
		del = (*C.uint8_t)(m.ptr(unsafe.Pointer(&deleted[0])))
	}
	res := (*C.rsf_result)(C.calloc(1, C.size_t(unsafe.Sizeof(C.rsf_result{}))))
	defer C.free(unsafe.Pointer(res))
	C.rsf_call(k.fn, ccols, C.int64_t(n), del, (*C.rsf_join)(jarr), res)
	defer C.rsf_call_free(k.free, res)

	ng, nd := int(res.ngroups), int(res.nd)
	nk, na := max(len(k.g.GroupT), 1), max(len(k.g.Aggs), 1)
	var keys []int64
	var knull []byte
	var kstr []*C.uint8_t
	var iout []int64
	var fout []float64
	if ng > 0 {
		keys = unsafe.Slice((*int64)(unsafe.Pointer(res.keys)), ng*nk)
		knull = unsafe.Slice((*byte)(unsafe.Pointer(res.knull)), ng*nk)
		kstr = unsafe.Slice(res.kstr, ng*nk)
		iout = unsafe.Slice((*int64)(unsafe.Pointer(res.iout)), ng*2*na)
		fout = unsafe.Slice((*float64)(unsafe.Pointer(res.fout)), ng*na)
	}
	var dg, dv []int64
	var dj []int32
	var dstr []*C.uint8_t
	if nd > 0 {
		dg = unsafe.Slice((*int64)(unsafe.Pointer(res.dg)), nd)
		dv = unsafe.Slice((*int64)(unsafe.Pointer(res.dv)), nd)
		dj = unsafe.Slice((*int32)(unsafe.Pointer(res.dj)), nd)
		dstr = unsafe.Slice(res.dstr, nd)
	}
	total := ng + nd
	// group returns the group of output row r.
	group := func(r int) int {
		if r < ng {
			return r
		}
		return int(dg[r-ng])
	}
	b := &vector.Batch{N: total}
	for c, t := range k.g.GroupT {
		bl := vector.NewBuilder(t, total)
		for r := 0; r < total; r++ {
			g := group(r)
			switch {
			case knull[g*nk+c] != 0:
				bl.AppendNull()
			case t == types.String:
				bl.Append(types.StringValue(cString2(kstr[g*nk+c], keys[g*nk+c])))
			case t == types.Float64:
				bl.AppendFloat(math.Float64frombits(uint64(keys[g*nk+c])))
			default:
				bl.Append(types.Value{Type: t, I: keys[g*nk+c]})
			}
		}
		b.Vecs = append(b.Vecs, bl.Build())
	}
	// States in the layout of plan.AggCall.StateTypes.
	for j, a := range k.g.Aggs {
		st := a.StateTypes()
		b0 := vector.NewBuilder(st[0], total)
		var b1 *vector.Builder
		if len(st) > 1 {
			b1 = vector.NewBuilder(st[1], total)
		}
		for r := 0; r < total; r++ {
			if r >= ng { // a distinct-value row
				e := r - ng
				switch {
				case a.Distinct && int(dj[e]) == j:
					switch st[0] {
					case types.String:
						b0.Append(types.StringValue(cString2(dstr[e], dv[e])))
					case types.Float64:
						b0.AppendFloat(math.Float64frombits(uint64(dv[e])))
					default:
						b0.Append(types.Value{Type: st[0], I: dv[e]})
					}
				case a.Func == "count" && !a.Distinct:
					b0.AppendInt(0)
				case (a.Func == "sum" || a.Func == "avg") && !a.Distinct:
					b0.Append(types.Value{Type: st[0]})
					b1.AppendInt(0)
				default:
					b0.AppendNull()
				}
				continue
			}
			g := r
			cnt := iout[g*2*na+2*j]
			switch {
			case a.Distinct:
				b0.AppendNull()
			case a.Func == "count":
				b0.AppendInt(cnt)
			case a.Func == "sum" || a.Func == "avg":
				if st[0] == types.Float64 {
					b0.AppendFloat(fout[g*na+j])
				} else {
					b0.AppendInt(iout[g*2*na+2*j+1])
				}
				b1.AppendInt(cnt)
			case cnt == 0:
				b0.AppendNull()
			case st[0] == types.Float64:
				b0.AppendFloat(fout[g*na+j])
			default:
				b0.Append(types.Value{Type: st[0], I: iout[g*2*na+2*j+1]})
			}
		}
		b.Vecs = append(b.Vecs, b0.Build())
		if b1 != nil {
			b.Vecs = append(b.Vecs, b1.Build())
		}
	}
	return b, nil
}

func cString2(p *C.uint8_t, n int64) string {
	if n == 0 {
		return ""
	}
	return C.GoStringN((*C.char)(unsafe.Pointer(p)), C.int(n))
}
