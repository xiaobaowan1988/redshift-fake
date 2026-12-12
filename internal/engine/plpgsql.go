package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Stored procedures: CALL runs a PL/pgSQL interpreter over the tree that
// libpg_query's PL/pgSQL parser produces. Expressions and SQL statements
// run through the engine, with the procedure's variables substituted as
// literals. A CALL outside a transaction block runs in its own
// transaction, which COMMIT / ROLLBACK in the procedure end and restart;
// an error rolls the transaction back.

const maxCallDepth = 32

// plNode is one node of the JSON tree: {"Kind": {fields}}.
type plNode = map[string]any

func nodeKind(v any) (string, plNode) {
	m, _ := v.(map[string]any)
	for k, x := range m {
		body, _ := x.(map[string]any)
		return k, body
	}
	return "", nil
}

func list(v any) []any {
	l, _ := v.([]any)
	return l
}

func str(m plNode, k string) string {
	s, _ := m[k].(string)
	return s
}

func num(m plNode, k string) int {
	f, _ := m[k].(float64)
	return int(f)
}

func flag(m plNode, k string) bool {
	b, _ := m[k].(bool)
	return b
}

// exprQuery returns the query text of a {"PLpgSQL_expr": {...}} field.
func exprQuery(m plNode, k string) (string, bool) {
	if m[k] == nil {
		return "", false
	}
	_, e := nodeKind(m[k])
	q := str(e, "query")
	return q, q != ""
}

type plVar struct {
	kind  string // PLpgSQL_var, PLpgSQL_rec, PLpgSQL_recfield, PLpgSQL_row
	name  string
	line  int
	typ   types.Type
	val   types.Value
	isC   bool
	def   string // default expression
	cols  []string
	vals  []types.Value // record value (nil: unassigned)
	field string
	par   int
	row   []int // PLpgSQL_row: field datums
}

type plExec struct {
	s        *Session
	ctx      context.Context
	vars     []*plVar
	names    map[string]int
	rowCount int64
	canTx    bool // the procedure may COMMIT / ROLLBACK
	proc     string
}

type plExit struct {
	label string
	exit  bool // EXIT (else CONTINUE)
}

func (e *plExit) Error() string { return "EXIT / CONTINUE outside a loop" }

var errPlReturn = errors.New("RETURN")

// plRaise is an error raised by RAISE EXCEPTION.
type plRaise struct{ msg string }

func (e *plRaise) Error() string { return e.msg }

var procCache sync.Map // procedure text -> parsed tree

func parseProc(text string) (plNode, error) {
	if v, ok := procCache.Load(text); ok {
		return v.(plNode), nil
	}
	j, err := sql.ParseProcedure(text)
	if err != nil {
		return nil, err
	}
	var root []any
	if err := json.Unmarshal([]byte(j), &root); err != nil || len(root) != 1 {
		return nil, fmt.Errorf("procedure: cannot read the parse tree")
	}
	_, fn := nodeKind(root[0])
	procCache.Store(text, fn)
	return fn, nil
}

func plType(name string) types.Type {
	n := strings.TrimSpace(strings.TrimPrefix(name, "pg_catalog."))
	n = strings.Trim(n, `"`)
	if t, err := types.ParseType(n); err == nil && t.IsDecimal() {
		return t // numeric(p,s)
	}
	if i := strings.IndexByte(n, '('); i >= 0 {
		n = strings.TrimSpace(n[:i])
	}
	if t, err := types.ParseType(n); err == nil {
		return t
	}
	switch strings.ToLower(n) {
	case "int2", "int4", "int8":
		return types.Int64
	}
	return types.String
}

// call runs CALL name(args).
func (s *Session) call(ctx context.Context, st *sql.Call) (*types.Result, error) {
	if s.callDepth >= maxCallDepth {
		return nil, fmt.Errorf("procedure calls nested more than %d levels", maxCallDepth)
	}
	res, err := s.resolver(ctx)
	if err != nil {
		return nil, err
	}
	def := res.Procedure(st.Name, len(st.Args))
	if def == nil {
		return nil, fmt.Errorf("procedure %s with %d arguments does not exist", st.Name, len(st.Args))
	}
	// argument values
	var args []types.Value
	if len(st.Args) > 0 {
		sel := &sql.Select{Limit: -1}
		for _, a := range st.Args {
			sel.Items = append(sel.Items, sql.SelectItem{Expr: a})
		}
		r, _, err := s.query(ctx, sel, false)
		if err != nil {
			return nil, err
		}
		args = r.Rows[0]
	}
	fn, err := parseProc(def.Body)
	if err != nil {
		return nil, err
	}
	top := s.callDepth == 0
	began := false
	if s.tx == nil {
		if _, err := s.begin(ctx); err != nil {
			return nil, err
		}
		began = true
	}
	canTx := began || (!top && s.callCanTx)
	savedCan := s.callCanTx
	s.callDepth++
	s.callCanTx = canTx
	defer func() { s.callDepth--; s.callCanTx = savedCan }()

	if def.SecurityDefiner {
		// run with the owner's privileges
		saved := s.user
		s.user = res.userName(def.OwnerID)
		defer func() { s.user = saved }()
	}
	p := &plExec{s: s, ctx: ctx, names: map[string]int{}, canTx: canTx, proc: def.Name}
	out, err := p.run(fn, def, args)
	if err != nil {
		if began || (canTx && top) {
			s.rollback()
		} else if s.tx != nil {
			s.tx.failed = true
		}
		return nil, fmt.Errorf("%w (in procedure %s)", err, def.Name)
	}
	if began && s.tx != nil {
		if _, err := s.commit(ctx); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// run executes the procedure and returns its OUT / INOUT parameters.
func (p *plExec) run(fn plNode, def *catalog.FuncDef, args []types.Value) (*types.Result, error) {
	for _, d := range list(fn["datums"]) {
		k, m := nodeKind(d)
		v := &plVar{kind: k, name: str(m, "refname"), line: num(m, "lineno"), isC: flag(m, "isconst")}
		switch k {
		case "PLpgSQL_var":
			_, dt := nodeKind(m["datatype"])
			v.typ = plType(str(dt, "typname"))
			v.val = types.NullValue(v.typ)
			v.def, _ = exprQuery(m, "default_val")
		case "PLpgSQL_recfield":
			v.field, v.par = str(m, "fieldname"), num(m, "recparentno")
		case "PLpgSQL_row":
			for _, f := range list(m["fields"]) {
				fm, _ := f.(map[string]any)
				v.row = append(v.row, num(fm, "varno"))
			}
		}
		p.vars = append(p.vars, v)
	}
	// parameters are the first datums
	ai := 0
	for i := range def.ArgTypes {
		if i >= len(p.vars) {
			break
		}
		v := p.vars[i]
		if t, err := types.ParseType(def.ArgTypes[i]); err == nil && t.IsDecimal() {
			v.typ, v.val = t, types.NullValue(t) // the parse tree drops typmods
		}
		if def.ArgModes[i] != "out" {
			if ai < len(args) {
				v.val = castVal(args[ai], v.typ)
			}
			ai++
		}
	}
	for i, v := range p.vars {
		if v.kind == "PLpgSQL_var" || v.kind == "PLpgSQL_rec" {
			p.names[v.name] = i
		}
		if i < len(def.ArgTypes) && def.ArgNames[i] == "" {
			p.names[fmt.Sprintf("$%d", i+1)] = i
		}
	}
	for i := len(def.ArgTypes); i < len(p.vars); i++ {
		v := p.vars[i]
		if v.kind == "PLpgSQL_var" && v.def != "" {
			val, err := p.eval(v.def)
			if err != nil {
				return nil, err
			}
			v.val = castVal(val, v.typ)
		}
	}
	_, action := nodeKind(fn["action"])
	err := p.block(action)
	var ex *plExit
	switch {
	case errors.Is(err, errPlReturn):
		err = nil
	case errors.As(err, &ex):
		err = errors.New("EXIT / CONTINUE cannot be used outside a loop")
	}
	if err != nil {
		return nil, err
	}
	r := &types.Result{}
	for i, m := range def.ArgModes {
		if m == "in" {
			continue
		}
		name := def.ArgNames[i]
		if name == "" {
			name = fmt.Sprintf("column%d", i+1)
		}
		t := p.vars[i].typ
		r.Columns = append(r.Columns, types.Column{Name: name, Type: t})
		if len(r.Rows) == 0 {
			r.Rows = [][]types.Value{{}}
		}
		r.Rows[0] = append(r.Rows[0], p.vars[i].val)
	}
	if r.Columns == nil {
		r.Message = "CALL"
	}
	return r, nil
}

func castVal(v types.Value, t types.Type) types.Value {
	if v.Null {
		return types.NullValue(t)
	}
	if v.Type == t || t == types.Unknown {
		return v
	}
	if t == types.String {
		return types.StringValue(v.String())
	}
	c, err := types.Cast(v, t)
	if err != nil {
		return types.NullValue(t)
	}
	return c
}

// literal renders a value as SQL text of the same type.
func literal(v types.Value) string {
	if v.Null {
		if v.Type == types.Unknown {
			return "NULL"
		}
		return "CAST(NULL AS " + v.Type.SQLName() + ")"
	}
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	switch v.Type {
	case types.Int64:
		if v.I < 0 {
			return "(" + strconv.FormatInt(v.I, 10) + ")"
		}
		return strconv.FormatInt(v.I, 10)
	case types.Float64:
		if math.IsInf(v.F, 0) || math.IsNaN(v.F) {
			return "CAST(" + quote(v.String()) + " AS double precision)"
		}
		return "CAST(" + strconv.FormatFloat(v.F, 'g', -1, 64) + " AS double precision)"
	case types.Bool:
		if v.I != 0 {
			return "TRUE"
		}
		return "FALSE"
	case types.String:
		return "CAST(" + quote(v.S) + " AS varchar)"
	case types.Super:
		return "JSON_PARSE(" + quote(types.SuperText(v)) + ")"
	}
	return "CAST(" + quote(v.String()) + " AS " + v.Type.SQLName() + ")"
}

// subst replaces variable references in a query by literals.
func (p *plExec) subst(q string) (string, error) {
	return sql.SubstituteVars(q, func(qual, name string) (string, bool) {
		if qual != "" {
			i, ok := p.names[qual]
			if !ok || p.vars[i].kind != "PLpgSQL_rec" {
				return "", false
			}
			v := p.vars[i]
			for c, n := range v.cols {
				if n == name {
					return literal(v.vals[c]), true
				}
			}
			return "", false
		}
		i, ok := p.names[name]
		if !ok || p.vars[i].kind != "PLpgSQL_var" {
			return "", false
		}
		return literal(p.vars[i].val), true
	})
}

// sqlRun runs one SQL statement (variables substituted when subst).
func (p *plExec) sqlRun(q string, subst bool) (*types.Result, error) {
	if subst {
		var err error
		if q, err = p.subst(q); err != nil {
			return nil, err
		}
	}
	st, err := sql.Parse(q)
	if err != nil {
		return nil, err
	}
	switch st.(type) {
	case *sql.Begin, *sql.Commit, *sql.Rollback:
		return nil, errors.New("use COMMIT / ROLLBACK statements of the procedure, not transaction SQL")
	}
	r, err := p.s.exec(p.ctx, st)
	if err != nil {
		return nil, err
	}
	p.rowCount = 0
	if r.Columns != nil {
		p.rowCount = int64(len(r.Rows))
	} else if f := strings.Fields(r.Message); len(f) > 1 {
		if n, err := strconv.ParseInt(f[len(f)-1], 10, 64); err == nil {
			p.rowCount = n
		}
	}
	p.setFound(p.rowCount > 0)
	return r, nil
}

func (p *plExec) setFound(b bool) {
	if i, ok := p.names["found"]; ok {
		p.vars[i].val = types.BoolValue(b)
	}
}

// eval evaluates an expression to one value.
func (p *plExec) eval(q string) (types.Value, error) {
	q = strings.TrimSpace(q)
	text, err := p.subst(q)
	if err != nil {
		return types.Value{}, err
	}
	if w := sql.FirstWord(text); w != "select" && w != "with" {
		text = "SELECT " + text
	}
	sel, err := sql.ParseSelect(text)
	if err != nil {
		return types.Value{}, fmt.Errorf("in expression %q: %w", q, err)
	}
	r, _, err := p.s.query(p.ctx, sel, false)
	if err != nil {
		return types.Value{}, err
	}
	if len(r.Columns) != 1 {
		return types.Value{}, fmt.Errorf("expression %q returned %d columns", q, len(r.Columns))
	}
	switch len(r.Rows) {
	case 0:
		return types.NullValue(r.Columns[0].Type), nil
	case 1:
		return r.Rows[0][0], nil
	}
	return types.Value{}, fmt.Errorf("expression %q returned more than one row", q)
}

func (p *plExec) cond(q string) (bool, error) {
	v, err := p.eval(q)
	if err != nil {
		return false, err
	}
	if v.Null {
		return false, nil
	}
	if v.Type != types.Bool {
		c, err := types.Cast(v, types.Bool)
		if err != nil {
			return false, fmt.Errorf("condition %q is not boolean", q)
		}
		v = c
	}
	return v.I != 0, nil
}

// assign stores a value into datum d.
func (p *plExec) assign(d int, v types.Value) error {
	if d < 0 || d >= len(p.vars) {
		return fmt.Errorf("procedure: bad variable reference")
	}
	x := p.vars[d]
	switch x.kind {
	case "PLpgSQL_var":
		if x.isC {
			return fmt.Errorf("variable %q is declared CONSTANT", x.name)
		}
		x.val = castVal(v, x.typ)
	case "PLpgSQL_recfield":
		r := p.vars[x.par]
		for c, n := range r.cols {
			if n == x.field {
				r.vals[c] = v
				return nil
			}
		}
		return fmt.Errorf("record %q has no field %q", r.name, x.field)
	default:
		return fmt.Errorf("cannot assign to %q", x.name)
	}
	return nil
}

// target finds the datum a node ({"PLpgSQL_var"|...: {...}}) stands for.
func (p *plExec) target(n any) int {
	k, m := nodeKind(n)
	if _, ok := m["dno"]; ok {
		return num(m, "dno")
	}
	for i, v := range p.vars {
		if v.kind == k && v.name == str(m, "refname") && v.line == num(m, "lineno") {
			return i
		}
	}
	if i, ok := p.names[str(m, "refname")]; ok {
		return i
	}
	return -1
}

// setRow stores a result row into a target (record or row of variables).
func (p *plExec) setRow(t any, cols []types.Column, row []types.Value) error {
	k, m := nodeKind(t)
	if k == "PLpgSQL_row" {
		fields := list(m["fields"])
		for i, f := range fields {
			fm, _ := f.(map[string]any)
			v := types.NullValue(types.Unknown)
			if row != nil && i < len(row) {
				v = row[i]
			}
			if err := p.assign(num(fm, "varno"), v); err != nil {
				return err
			}
		}
		if row != nil && len(row) != len(fields) {
			return fmt.Errorf("query returned %d columns into %d variables", len(row), len(fields))
		}
		return nil
	}
	d := p.target(t)
	if d < 0 {
		return fmt.Errorf("unknown INTO target")
	}
	x := p.vars[d]
	if x.kind == "PLpgSQL_rec" {
		x.cols = x.cols[:0]
		for _, c := range cols {
			x.cols = append(x.cols, c.Name)
		}
		if row == nil {
			row = make([]types.Value, len(cols))
			for i, c := range cols {
				row[i] = types.NullValue(c.Type)
			}
		}
		x.vals = append([]types.Value(nil), row...)
		return nil
	}
	if row == nil {
		return p.assign(d, types.NullValue(types.Unknown))
	}
	return p.assign(d, row[0])
}

func (p *plExec) stmts(l []any) error {
	for _, st := range l {
		if err := p.ctx.Err(); err != nil {
			return err
		}
		if err := p.stmt(st); err != nil {
			return err
		}
	}
	return nil
}

func (p *plExec) block(m plNode) error {
	err := p.stmts(list(m["body"]))
	if err == nil || m["exceptions"] == nil {
		return err
	}
	var ex *plExit
	if errors.Is(err, errPlReturn) || errors.As(err, &ex) {
		return err
	}
	_, eb := nodeKind(m["exceptions"])
	for _, e := range list(eb["exc_list"]) {
		_, em := nodeKind(e)
		if !p.matches(err, list(em["conditions"])) {
			continue
		}
		// Like Redshift, an error ends the transaction: its changes are
		// rolled back before the handler runs.
		if p.canTx {
			p.s.rollback()
			if _, berr := p.s.begin(p.ctx); berr != nil {
				return berr
			}
		} else if p.s.tx != nil {
			p.s.tx.failed = false
		}
		msg := err.Error()
		var r *plRaise
		if errors.As(err, &r) {
			msg = r.msg
		}
		for name, val := range map[string]string{"sqlerrm": msg, "sqlstate": sqlState(err)} {
			for i, v := range p.vars {
				if v.name == name && v.kind == "PLpgSQL_var" {
					p.vars[i].val = types.StringValue(val)
				}
			}
			if i, ok := p.names[name]; ok {
				p.vars[i].val = types.StringValue(val)
			}
		}
		return p.stmts(list(em["action"]))
	}
	return err
}

func sqlState(err error) string {
	var r *plRaise
	switch {
	case errors.As(err, &r):
		return "P0001"
	case strings.Contains(err.Error(), "division by zero"):
		return "22012"
	}
	return "XX000"
}

func (p *plExec) matches(err error, conds []any) bool {
	for _, c := range conds {
		_, cm := nodeKind(c)
		name := strings.ToLower(str(cm, "condname"))
		state := sqlState(err)
		switch {
		case name == "others":
			return true
		case name == "raise_exception" && state == "P0001",
			name == "division_by_zero" && state == "22012",
			str(cm, "sqlerrstate") != "" && str(cm, "sqlerrstate") == state:
			return true
		}
	}
	return false
}

// loopBody runs one iteration; it reports whether the loop ends.
func (p *plExec) loopBody(m plNode) (bool, error) {
	err := p.stmts(list(m["body"]))
	var ex *plExit
	if errors.As(err, &ex) {
		if ex.label != "" && ex.label != str(m, "label") {
			return true, err
		}
		return ex.exit, nil
	}
	return err != nil, err
}

// bindLoopVar makes name refer to the loop's own variable while it runs.
func (p *plExec) bindLoopVar(v any) (int, func()) {
	d := p.target(v)
	if d < 0 {
		return -1, func() {}
	}
	name := p.vars[d].name
	old, had := p.names[name]
	p.names[name] = d
	return d, func() {
		if had {
			p.names[name] = old
		} else {
			delete(p.names, name)
		}
	}
}

func (p *plExec) stmt(n any) error {
	k, m := nodeKind(n)
	switch k {
	case "PLpgSQL_stmt_block":
		return p.block(m)

	case "PLpgSQL_stmt_assign":
		q, _ := exprQuery(m, "expr")
		e := q
		if i := strings.Index(q, ":="); i >= 0 {
			e = q[i+2:]
		} else if i := strings.Index(q, "="); i >= 0 {
			e = q[i+1:]
		}
		v, err := p.eval(e)
		if err != nil {
			return err
		}
		return p.assign(num(m, "varno"), v)

	case "PLpgSQL_stmt_if":
		q, _ := exprQuery(m, "cond")
		ok, err := p.cond(q)
		if err != nil || ok {
			if err != nil {
				return err
			}
			return p.stmts(list(m["then_body"]))
		}
		for _, e := range list(m["elsif_list"]) {
			_, em := nodeKind(e)
			q, _ := exprQuery(em, "cond")
			ok, err := p.cond(q)
			if err != nil {
				return err
			}
			if ok {
				return p.stmts(list(em["stmts"]))
			}
		}
		return p.stmts(list(m["else_body"]))

	case "PLpgSQL_stmt_case":
		if q, ok := exprQuery(m, "t_expr"); ok {
			v, err := p.eval(q)
			if err != nil {
				return err
			}
			d := num(m, "t_varno")
			if d < len(p.vars) {
				p.vars[d].typ = v.Type
				p.vars[d].val = v
				p.names[p.vars[d].name] = d
			}
		}
		for _, w := range list(m["case_when_list"]) {
			_, wm := nodeKind(w)
			q, _ := exprQuery(wm, "expr")
			ok, err := p.cond(q)
			if err != nil {
				return err
			}
			if ok {
				return p.stmts(list(wm["stmts"]))
			}
		}
		if flag(m, "have_else") {
			return p.stmts(list(m["else_stmts"]))
		}
		return errors.New("case not found")

	case "PLpgSQL_stmt_loop":
		for {
			done, err := p.loopBody(m)
			if done || err != nil {
				return err
			}
		}

	case "PLpgSQL_stmt_while":
		q, _ := exprQuery(m, "cond")
		for {
			ok, err := p.cond(q)
			if err != nil || !ok {
				return err
			}
			done, err := p.loopBody(m)
			if done || err != nil {
				return err
			}
		}

	case "PLpgSQL_stmt_fori":
		bound := func(f string, def int64) (int64, error) {
			q, ok := exprQuery(m, f)
			if !ok {
				return def, nil
			}
			v, err := p.eval(q)
			if err != nil {
				return 0, err
			}
			if v.Null {
				return 0, fmt.Errorf("FOR loop bound cannot be NULL")
			}
			c, err := types.Cast(v, types.Int64)
			return c.I, err
		}
		lo, err := bound("lower", 0)
		if err != nil {
			return err
		}
		hi, err := bound("upper", 0)
		if err != nil {
			return err
		}
		step, err := bound("step", 1)
		if err != nil {
			return err
		}
		if step <= 0 {
			return errors.New("BY value of FOR loop must be greater than zero")
		}
		d, restore := p.bindLoopVar(m["var"])
		defer restore()
		rev := flag(m, "reverse")
		found := false
		for i := lo; (!rev && i <= hi) || (rev && i >= hi); {
			found = true
			if d >= 0 {
				p.vars[d].val = types.IntValue(i)
			}
			done, err := p.loopBody(m)
			if done || err != nil {
				p.setFound(true)
				return err
			}
			if rev {
				i -= step
			} else {
				i += step
			}
		}
		p.setFound(found)
		return nil

	case "PLpgSQL_stmt_fors", "PLpgSQL_stmt_dynfors":
		var r *types.Result
		var err error
		if k == "PLpgSQL_stmt_fors" {
			q, _ := exprQuery(m, "query")
			r, err = p.sqlRun(q, true)
		} else {
			r, err = p.dynamic(m)
		}
		if err != nil {
			return err
		}
		target := m["var"]
		if target == nil {
			target = m["row"]
		}
		_, restore := p.bindLoopVar(target)
		defer restore()
		for _, row := range r.Rows {
			if err := p.setRow(target, r.Columns, row); err != nil {
				return err
			}
			done, err := p.loopBody(m)
			if done || err != nil {
				p.setFound(true)
				return err
			}
		}
		p.setFound(len(r.Rows) > 0)
		return nil

	case "PLpgSQL_stmt_exit":
		if q, ok := exprQuery(m, "cond"); ok {
			yes, err := p.cond(q)
			if err != nil || !yes {
				return err
			}
		}
		return &plExit{label: str(m, "label"), exit: flag(m, "is_exit")}

	case "PLpgSQL_stmt_return":
		return errPlReturn

	case "PLpgSQL_stmt_raise":
		return p.raise(m)

	case "PLpgSQL_stmt_assert":
		q, _ := exprQuery(m, "cond")
		ok, err := p.cond(q)
		if err != nil || ok {
			return err
		}
		msg := "assertion failed"
		if mq, ok := exprQuery(m, "message"); ok {
			v, err := p.eval(mq)
			if err != nil {
				return err
			}
			msg = v.String()
		}
		return &plRaise{msg: msg}

	case "PLpgSQL_stmt_execsql":
		q, _ := exprQuery(m, "sqlstmt")
		return p.execInto(m, func() (*types.Result, error) { return p.sqlRun(q, true) })

	case "PLpgSQL_stmt_dynexecute":
		return p.execInto(m, func() (*types.Result, error) { return p.dynamic(m) })

	case "PLpgSQL_stmt_perform":
		q, _ := exprQuery(m, "expr")
		_, err := p.sqlRun(q, true)
		return err

	case "PLpgSQL_stmt_call":
		q, _ := exprQuery(m, "expr")
		r, err := p.sqlRun(q, true)
		if err != nil {
			return err
		}
		if m["target"] != nil && len(r.Rows) == 1 {
			return p.setRow(m["target"], r.Columns, r.Rows[0])
		}
		return nil

	case "PLpgSQL_stmt_getdiag":
		for _, it := range list(m["diag_items"]) {
			_, im := nodeKind(it)
			var v types.Value
			switch str(im, "kind") {
			case "ROW_COUNT":
				v = types.IntValue(p.rowCount)
			case "PG_CONTEXT":
				v = types.StringValue("PL/pgSQL function " + p.proc)
			default:
				return fmt.Errorf("GET DIAGNOSTICS %s is not supported", str(im, "kind"))
			}
			if err := p.assign(num(im, "target"), v); err != nil {
				return err
			}
		}
		return nil

	case "PLpgSQL_stmt_commit", "PLpgSQL_stmt_rollback":
		if !p.canTx {
			return errors.New("COMMIT / ROLLBACK is not allowed in a procedure called inside a transaction block")
		}
		if k == "PLpgSQL_stmt_commit" {
			if _, err := p.s.commit(p.ctx); err != nil {
				return err
			}
		} else {
			p.s.rollback()
		}
		_, err := p.s.begin(p.ctx)
		return err

	case "":
		return nil
	}
	return fmt.Errorf("PL/pgSQL statement %s is not supported", strings.TrimPrefix(k, "PLpgSQL_stmt_"))
}

// execInto runs a statement and stores its first row INTO the target.
func (p *plExec) execInto(m plNode, run func() (*types.Result, error)) error {
	r, err := run()
	if err != nil {
		return err
	}
	if !flag(m, "into") {
		return nil
	}
	if flag(m, "strict") && len(r.Rows) != 1 {
		if len(r.Rows) == 0 {
			return errors.New("query returned no rows")
		}
		return errors.New("query returned more than one row")
	}
	var row []types.Value
	if len(r.Rows) > 0 {
		row = r.Rows[0]
	}
	p.setFound(len(r.Rows) > 0)
	return p.setRow(m["target"], r.Columns, row)
}

// dynamic runs EXECUTE expr [USING params]; a statement the procedure's
// text wrapped (sql.SQLTag) runs as written, with variables substituted.
func (p *plExec) dynamic(m plNode) (*types.Result, error) {
	q, _ := exprQuery(m, "query")
	t := strings.TrimSpace(q)
	if strings.HasPrefix(t, sql.SQLTag) && strings.HasSuffix(t, sql.SQLTag) && len(t) >= 2*len(sql.SQLTag) {
		return p.sqlRun(t[len(sql.SQLTag):len(t)-len(sql.SQLTag)], true)
	}
	v, err := p.eval(q)
	if err != nil {
		return nil, err
	}
	if v.Null {
		return nil, errors.New("query string argument of EXECUTE is null")
	}
	text := v.String()
	if params := list(m["params"]); len(params) > 0 {
		var lits []string
		for _, pe := range params {
			_, em := nodeKind(pe)
			pv, err := p.eval(str(em, "query"))
			if err != nil {
				return nil, err
			}
			lits = append(lits, literal(pv))
		}
		if text, err = sql.SubstituteParams(text, sql.ScanParams(text), lits); err != nil {
			return nil, err
		}
	}
	return p.sqlRun(text, false)
}

func (p *plExec) raise(m plNode) error {
	msg := str(m, "message")
	params := list(m["params"])
	var sb strings.Builder
	pi := 0
	for i := 0; i < len(msg); i++ {
		c := msg[i]
		if c != '%' {
			sb.WriteByte(c)
			continue
		}
		if i+1 < len(msg) && msg[i+1] == '%' {
			sb.WriteByte('%')
			i++
			continue
		}
		if pi >= len(params) {
			return errors.New("too few parameters specified for RAISE")
		}
		_, em := nodeKind(params[pi])
		pi++
		v, err := p.eval(str(em, "query"))
		if err != nil {
			return err
		}
		if v.Null {
			sb.WriteString("<NULL>")
		} else {
			sb.WriteString(v.String())
		}
	}
	text := sb.String()
	for _, o := range list(m["options"]) {
		_, om := nodeKind(o)
		if str(om, "opt_type") == "PLPGSQL_RAISEOPTION_MESSAGE" || num(om, "opt_type") == 1 {
			q, _ := exprQuery(om, "expr")
			v, err := p.eval(q)
			if err != nil {
				return err
			}
			text = v.String()
		}
	}
	if text == "" && str(m, "condname") != "" {
		text = str(m, "condname")
	}
	level := num(m, "elog_level")
	if level == 0 || level >= 21 { // ERROR / EXCEPTION
		return &plRaise{msg: text}
	}
	name := map[int]string{15: "LOG", 17: "INFO", 18: "NOTICE", 19: "WARNING"}[level]
	if name == "" {
		name = "DEBUG"
	}
	p.s.notice(name, text)
	return nil
}
