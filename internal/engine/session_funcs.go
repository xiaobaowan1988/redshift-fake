package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Session-dependent functions, bound per statement from the session's
// state (plan.SessionFuncs).

// BootstrapUser is the superuser a session runs as until it logs in as
// someone else (Redshift's admin user).
const BootstrapUser = "admin"

// AWSAccount is what CURRENT_AWS_ACCOUNT() returns: $RSF_AWS_ACCOUNT, or a
// placeholder account id.
func AWSAccount() string {
	if a := os.Getenv("RSF_AWS_ACCOUNT"); a != "" {
		return a
	}
	return expr.AWSAccount
}

// User is the session's current user.
func (s *Session) User() string {
	if s.user == "" {
		return BootstrapUser
	}
	return s.user
}

// paramValue returns a run-time parameter as SHOW / current_setting
// report it.
func (s *Session) paramValue(name string) (string, bool) {
	onoff := func(b bool) string {
		if b {
			return "on"
		}
		return "off"
	}
	switch strings.ToLower(name) {
	case "join_reorder", "enable_join_reorder":
		return onoff(s.Settings.JoinReorder), true
	case "codegen", "enable_codegen":
		return onoff(s.Settings.Codegen), true
	case "enable_result_cache_for_session", "result_cache":
		return onoff(s.Settings.ResultCache), true
	case "mv_rewrite", "enable_mv_rewrite":
		return onoff(s.Settings.MVRewrite), true
	case "query_group", "wlm_queue":
		if s.Settings.Queue == "" {
			return "default", true
		}
		return s.Settings.Queue, true
	case "is_superuser":
		return onoff(s.isSuperuser()), true
	case "session_authorization":
		return s.User(), true
	}
	v, ok := s.Params[strings.ToLower(name)]
	return v, ok
}

// currentSchemas resolves the search_path to existing schemas.
func (v *txView) currentSchemas() []string {
	s := v.s
	exists := map[string]bool{"public": true, "pg_catalog": true}
	for _, n := range v.schemaNames() {
		exists[n] = true
	}
	var out []string
	for _, p := range strings.Split(s.Params["search_path"], ",") {
		p = strings.ToLower(strings.Trim(strings.TrimSpace(p), `"'`))
		if p == "$user" {
			p = strings.ToLower(s.User())
		}
		if p != "" && exists[p] {
			out = append(out, p)
		}
	}
	return out
}

func constStrings(args []*expr.Expr) ([]string, bool) {
	out := make([]string, len(args))
	for i, a := range args {
		if a.Kind != expr.KConst {
			return nil, false
		}
		if a.Val.Null {
			out[i] = "\x00"
			continue
		}
		out[i] = a.Val.String()
	}
	return out, true
}

func boolArg(s string) bool {
	b, _ := parseBool(strings.ToLower(s))
	return b
}

// SessionFunc implements plan.SessionFuncs.
func (v *txView) SessionFunc(name string, args []*expr.Expr) (*expr.Expr, bool, error) {
	s := v.s
	if s == nil {
		return nil, false, nil
	}
	str := func(x string) *expr.Expr { return expr.Const(types.StringValue(x)) }
	switch name {
	case "current_user", "user", "current_role":
		if len(args) == 0 {
			return str(s.User()), true, nil
		}
	case "session_user":
		if len(args) == 0 {
			return str(s.SessionUser()), true, nil
		}
	case "current_user_id":
		if len(args) == 0 {
			return expr.Const(types.IntValue(v.userID(s.User()))), true, nil
		}
	case "current_aws_account":
		if len(args) == 0 {
			return str(AWSAccount()), true, nil
		}
	case "current_schema":
		if len(args) == 0 {
			if sc := v.currentSchemas(); len(sc) > 0 {
				return str(sc[0]), true, nil
			}
			return expr.Const(types.NullValue(types.String)), true, nil
		}
	case "current_schemas":
		if len(args) == 1 {
			vals, ok := constStrings(args)
			if !ok {
				return nil, true, fmt.Errorf("current_schemas requires a constant argument")
			}
			sc := v.currentSchemas()
			if boolArg(vals[0]) {
				sc = append([]string{"pg_catalog"}, sc...)
			}
			seen := map[string]bool{}
			var out []string
			for _, x := range sc {
				if !seen[x] {
					seen[x] = true
					out = append(out, x)
				}
			}
			return str("{" + strings.Join(out, ",") + "}"), true, nil
		}
	case "current_setting":
		if len(args) < 1 || len(args) > 2 {
			return nil, false, nil
		}
		missingOK := false
		if len(args) == 2 {
			vals, ok := constStrings(args[1:])
			if !ok {
				return nil, true, fmt.Errorf("current_setting: missing_ok must be a constant")
			}
			missingOK = boolArg(vals[0])
		}
		if vals, ok := constStrings(args[:1]); ok {
			if vals[0] == "\x00" {
				return expr.Const(types.NullValue(types.String)), true, nil
			}
			if val, ok := s.paramValue(vals[0]); ok {
				return str(val), true, nil
			}
			if missingOK {
				return expr.Const(types.NullValue(types.String)), true, nil
			}
			return nil, true, fmt.Errorf("unrecognized configuration parameter %q", vals[0])
		}
		// a computed name: look it up in a snapshot of the parameters
		all := map[string]string{}
		for k := range s.Params {
			all[k], _ = s.paramValue(k)
		}
		for _, k := range []string{"enable_result_cache_for_session", "query_group", "is_superuser", "session_authorization"} {
			all[k], _ = s.paramValue(k)
		}
		blob, _ := json.Marshal(all)
		mk := "error"
		if missingOK {
			mk = "null"
		}
		return &expr.Expr{Kind: expr.KFunc, Name: "rsf_lookup", T: types.String,
			Args: []*expr.Expr{str(string(blob)), args[0], str(mk)}}, true, nil
	case "pg_get_userbyid":
		if len(args) != 1 {
			return nil, false, nil
		}
		names := map[string]string{fmt.Sprint(catalog.BootstrapID): BootstrapUser}
		for _, u := range v.security().Users {
			names[fmt.Sprint(u.ID)] = u.Name
		}
		blob, _ := json.Marshal(names)
		return &expr.Expr{Kind: expr.KFunc, Name: "rsf_lookup", T: types.String,
			Args: []*expr.Expr{str(string(blob)), expr.Cast(args[0], types.String), str("uid")}}, true, nil
	case "has_table_privilege", "has_schema_privilege", "has_database_privilege", "has_function_privilege",
		"has_column_privilege", "has_language_privilege":
		for _, a := range args {
			if a.Kind != expr.KConst {
				// over catalog columns (client tools): answered per row
				// from a snapshot of the user's privileges
				r, ok, err := v.hasPrivilegeRows(name, args)
				return r, ok, err
			}
		}
		r, err := v.hasPrivilege(name, args)
		if err != nil {
			return nil, true, err
		}
		return r, true, nil
	case "set_config":
		if len(args) != 3 {
			return nil, false, nil
		}
		vals, ok := constStrings(args)
		if !ok {
			// computed per row (e.g. over a table's columns): the calls
			// reach the session through a statement-scoped callback; as
			// with constants, the last call wins when the statement ends
			tok := s.registerDynamicSets()
			return &expr.Expr{Kind: expr.KFunc, Name: "rsf_set_config", T: types.String,
				Args: []*expr.Expr{str(tok), expr.Cast(args[0], types.String), expr.Cast(args[1], types.String),
					expr.Cast(args[2], types.Bool)}}, true, nil
		}
		local := boolArg(vals[2])
		if vals[0] == "\x00" {
			return nil, true, fmt.Errorf("SET requires parameter name")
		}
		val := vals[1]
		if val == "\x00" {
			val = "default"
		}
		out, err := s.setConfig(vals[0], val, local)
		if err != nil {
			return nil, true, err
		}
		return str(out), true, nil
	}
	return nil, false, nil
}

// setConfig validates a set_config call, queues it for the end of the
// statement and returns the value it reports.
func (s *Session) setConfig(name, val string, local bool) (string, error) {
	pname := strings.ToLower(name)
	// validate now (unknown WLM queue, bad booleans, ...) on a copy
	probe := &Session{e: s.e, Settings: s.Settings, Params: map[string]string{}}
	if _, err := probe.set(&sql.Set{Name: pname, Value: val}); err != nil {
		return "", err
	}
	out, ok := probe.paramValue(pname)
	if !ok || val == "default" {
		if d, ok := defaultParams()[pname]; ok {
			out = d
		} else if !ok {
			out = val
		}
	}
	if local && (s.tx == nil || !s.tx.explicit) {
		// outside a transaction block a local setting ends with the
		// statement: nothing to change
		return out, nil
	}
	s.queueSet(pendingSet{name: pname, value: val, local: local})
	return out, nil
}

var dynSetSeq atomic.Int64

// registerDynamicSets makes set_config calls of the running statement
// reachable from rsf_set_config (evaluated by the executors, possibly on
// several goroutines); applyPendingSets unregisters it.
func (s *Session) registerDynamicSets() string {
	tok := fmt.Sprintf("setcfg-%d", dynSetSeq.Add(1))
	expr.DynamicSets.Store(tok, func(name, val string, local bool) (string, error) {
		s.dynMu.Lock()
		defer s.dynMu.Unlock()
		return s.setConfig(name, val, local)
	})
	s.dynTokens = append(s.dynTokens, tok)
	return tok
}

type pendingSet struct {
	name, value string
	local       bool
}

func (s *Session) queueSet(p pendingSet) {
	for i, q := range s.pendingSets {
		if q.name == p.name {
			s.pendingSets[i] = p
			return
		}
	}
	s.pendingSets = append(s.pendingSets, p)
}

// applyPendingSets makes the set_config calls of a finished statement
// take effect (ok) or drops them (the statement failed).
func (s *Session) applyPendingSets(ok bool) {
	for _, tok := range s.dynTokens {
		expr.DynamicSets.Delete(tok)
	}
	s.dynTokens = nil
	s.dynMu.Lock()
	ps := s.pendingSets
	s.pendingSets = nil
	s.dynMu.Unlock()
	if !ok {
		return
	}
	for _, p := range ps {
		if p.local && s.tx != nil {
			if s.tx.localSaved == nil {
				s.tx.localSaved = map[string]*string{}
			}
			if _, saved := s.tx.localSaved[p.name]; !saved {
				if old, ok := s.paramValue(p.name); ok {
					s.tx.localSaved[p.name] = &old
				} else {
					s.tx.localSaved[p.name] = nil
				}
			}
		}
		s.set(&sql.Set{Name: p.name, Value: p.value})
	}
}

// restoreLocal undoes set_config(..., true) at the end of a transaction.
func (s *Session) restoreLocal(tx *txState) {
	for k, old := range tx.localSaved {
		if old == nil {
			delete(s.Params, k)
		} else {
			s.set(&sql.Set{Name: k, Value: *old})
		}
	}
}

// hasPrivilege implements the HAS_*_PRIVILEGE inquiry functions:
// has_x_privilege([user,] object, [column,] privileges). user is a name
// or a usesysid; privileges is a comma-separated list, any of which may
// carry WITH GRANT OPTION.
func (v *txView) hasPrivilege(name string, args []*expr.Expr) (*expr.Expr, error) {
	kind := strings.TrimSuffix(strings.TrimPrefix(name, "has_"), "_privilege")
	need := 2
	if kind == "column" {
		need = 3
	}
	if len(args) != need && len(args) != need+1 {
		return nil, fmt.Errorf("function %s does not take %d arguments", name, len(args))
	}
	vals := make([]types.Value, len(args))
	for i, a := range args {
		vals[i] = a.Val
		if vals[i].Null {
			return expr.Const(types.NullValue(types.Bool)), nil
		}
	}
	user := v.s.User()
	if len(vals) == need+1 {
		u := vals[0]
		vals = vals[1:]
		if u.Type == types.String {
			user = u.String()
			if v.userID(user) == 0 && strings.ToLower(user) != "public" {
				return nil, fmt.Errorf("user %q does not exist", user)
			}
		} else {
			id, _ := strconv.ParseInt(u.String(), 10, 64)
			user = v.userName(id)
		}
	}
	ctx := context.Background()
	obj := vals[0].String()
	col := ""
	switch kind {
	case "table", "column":
		m, _, err := v.Table(ctx, obj)
		if err != nil || m == nil {
			return nil, fmt.Errorf("relation %q does not exist", obj)
		}
		obj = m.Name
		kind = "table"
		if len(vals) == 3 {
			col = strings.ToLower(vals[1].String())
			found := false
			for _, c := range m.Schema.Cols {
				found = found || c.Name == col
			}
			if !found {
				return nil, fmt.Errorf("column %q of relation %q does not exist", col, relName(m.Name))
			}
			vals = append(vals[:1], vals[2])
		}
	case "schema":
		obj = strings.ToLower(obj)
		if _, ok := v.snap.Cat.Schemas[obj]; !ok && obj != "public" && obj != "pg_catalog" && obj != "information_schema" {
			return nil, fmt.Errorf("schema %q does not exist", obj)
		}
	case "database":
		obj = strings.ToLower(obj)
	case "language":
		obj = strings.ToLower(obj)
	case "function":
		fn, argList, _ := strings.Cut(obj, "(")
		argList = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(argList), ")"))
		n := 0
		if argList != "" {
			n = strings.Count(argList, ",") + 1
		}
		key := catalog.FuncKey(strings.ToLower(strings.TrimSpace(fn)), n)
		if v.funcByKey(key) == nil {
			if v.funcByKey("proc:"+key) == nil {
				return nil, fmt.Errorf("function %q does not exist", obj)
			}
			kind = "procedure"
		}
		obj = key
	}
	ok := false
	for _, p := range strings.Split(vals[len(vals)-1].String(), ",") {
		p = strings.ToUpper(strings.Join(strings.Fields(p), " "))
		grant := false
		if q, found := strings.CutSuffix(p, " WITH GRANT OPTION"); found {
			p, grant = q, true
		}
		switch p {
		case "SELECT", "INSERT", "UPDATE", "DELETE", "REFERENCES", "DROP", "ALTER", "TRUNCATE", "RULE", "TRIGGER",
			"USAGE", "CREATE", "TEMP", "TEMPORARY", "EXECUTE":
		default:
			return nil, fmt.Errorf("unrecognized privilege type: %q", p)
		}
		if p == "TEMPORARY" {
			p = "TEMP"
		}
		var has bool
		if strings.ToLower(user) == "public" {
			has, _ = v.security().HasGrant("public", kind, obj, col, p)
		} else if grant {
			has = v.canGrant(ctx, user, kind, obj, p)
		} else {
			has = v.can(ctx, user, kind, obj, col, p)
		}
		ok = ok || has
	}
	return expr.Const(types.BoolValue(ok)), nil
}

// privSets lists the privileges each kind of object can be asked about.
var privSets = map[string][]string{
	"table":    {"SELECT", "INSERT", "UPDATE", "DELETE", "REFERENCES", "DROP", "ALTER", "TRUNCATE", "RULE", "TRIGGER"},
	"column":   {"SELECT", "INSERT", "UPDATE", "REFERENCES"},
	"schema":   {"USAGE", "CREATE", "ALTER", "DROP"},
	"database": {"CREATE", "TEMP", "USAGE"},
	"language": {"USAGE"},
}

// hasPrivilegeRows binds HAS_*_PRIVILEGE whose object (or column, or
// privilege list) is not a constant, e.g. has_table_privilege(c.oid,
// 'select') over pg_class: the privileges the user holds on every object
// of that kind, keyed by name and OID, go into rsf_haspriv, which looks up
// each row's object. Objects outside the snapshot (system relations, an
// unknown function) are answered true. A non-constant user argument keeps
// the context-free fallback.
func (v *txView) hasPrivilegeRows(name string, args []*expr.Expr) (*expr.Expr, bool, error) {
	kind := strings.TrimSuffix(strings.TrimPrefix(name, "has_"), "_privilege")
	need := 2
	if kind == "column" {
		need = 3
	}
	if len(args) != need && len(args) != need+1 {
		return nil, true, fmt.Errorf("function %s does not take %d arguments", name, len(args))
	}
	user := v.s.User()
	if len(args) == need+1 {
		u := args[0]
		if u.Kind != expr.KConst {
			return nil, false, nil
		}
		if u.Val.Null {
			return expr.Const(types.NullValue(types.Bool)), true, nil
		}
		args = args[1:]
		if u.Val.Type == types.String {
			user = u.Val.String()
			if v.userID(user) == 0 && strings.ToLower(user) != "public" {
				return nil, true, fmt.Errorf("user %q does not exist", user)
			}
		} else {
			id, _ := strconv.ParseInt(u.Val.String(), 10, 64)
			user = v.userName(id)
		}
	}
	ctx := context.Background()
	held := func(kind, obj, col string) string {
		var has, grant []string
		ps := privSets[kind]
		if col != "" {
			ps = privSets["column"]
		}
		for _, p := range ps {
			var h, g bool
			if strings.ToLower(user) == "public" {
				h, _ = v.security().HasGrant("public", kind, obj, col, p)
			} else {
				h = v.can(ctx, user, kind, obj, col, p)
				g = col == "" && v.canGrant(ctx, user, kind, obj, p)
			}
			if h {
				has = append(has, p)
			}
			if g {
				grant = append(grant, p)
			}
		}
		return strings.Join(has, ",") + "|" + strings.Join(grant, ",")
	}
	snap := map[string]string{}
	switch kind {
	case "table", "column":
		for _, n := range v.names() {
			m, _, err := v.Table(ctx, n)
			if err != nil || m == nil {
				continue
			}
			keys := []string{strings.ToLower(m.Name), fmt.Sprint(tableOID(m.Name))}
			if !strings.Contains(m.Name, ".") {
				keys = append(keys, "public."+strings.ToLower(m.Name))
			}
			if kind == "table" {
				h := held("table", m.Name, "")
				for _, k := range keys {
					snap[k] = h
				}
				continue
			}
			for _, c := range m.Schema.Cols {
				h := held("table", m.Name, c.Name)
				for _, k := range keys {
					snap[k+"\x00"+c.Name] = h
				}
			}
		}
	case "schema":
		for _, n := range append([]string{"public", "pg_catalog", "information_schema"}, v.schemaNames()...) {
			h := held("schema", n, "")
			snap[n] = h
			snap[fmt.Sprint(nsOID(n))] = h
		}
		snap[fmt.Sprint(oidPgCatalog)] = snap["pg_catalog"]
		snap[fmt.Sprint(oidInfoSchema)] = snap["information_schema"]
	case "database":
		snap[strings.ToLower(expr.CurrentDatabase)] = held("database", strings.ToLower(expr.CurrentDatabase), "")
	case "language":
		for _, n := range []string{"plpgsql", "sql", "plpythonu", "c", "internal"} {
			snap[n] = held("language", n, "")
		}
	}
	blob, _ := json.Marshal(snap)
	str := func(x string) *expr.Expr { return expr.Const(types.StringValue(x)) }
	col := str("")
	priv := args[1]
	if kind == "column" {
		col, priv = expr.Cast(args[1], types.String), args[2]
	}
	return &expr.Expr{Kind: expr.KFunc, Name: "rsf_haspriv", T: types.Bool,
		Args: []*expr.Expr{str(string(blob)), expr.Cast(args[0], types.String), col, expr.Cast(priv, types.String)}}, true, nil
}
