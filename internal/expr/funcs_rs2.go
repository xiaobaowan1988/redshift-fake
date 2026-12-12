package expr

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"unicode"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Further Redshift functions: the full REGEXP_* signatures, SOUNDEX,
// OCTETINDEX, FROM_HEX, the SUPER array functions, OBJECT_TRANSFORM,
// JSON_SIZE and session/system information.

// Settings answers CURRENT_SETTING for parameters the engine does not track
// per session.
var Settings = map[string]string{
	"search_path":                        "$user, public",
	"datestyle":                          "ISO, MDY",
	"timezone":                           "UTC",
	"enable_case_sensitive_identifier":   "off",
	"enable_result_cache_for_session":    "on",
	"statement_timeout":                  "0",
	"query_group":                        "default",
	"max_concurrency_scaling_clusters":   "1",
	"default_array_search_null_handling": "false",
}

// AWSAccount is what CURRENT_AWS_ACCOUNT returns.
var AWSAccount = "123456789012"

func init() {
	more := map[string]*fnDef{
		// REGEXP_SUBSTR(source, pattern [, position [, occurrence [, parameters]]])
		"regexp_substr": {min: 2, max: 5, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			src, re, pos, occ, sub := regexArgs(a, 2, 3, 4)
			m := nthMatch(re, src, pos, occ)
			if m == nil {
				return types.NullValue(types.String)
			}
			if sub && len(m) >= 4 && m[2] >= 0 {
				return types.StringValue(src[m[2]:m[3]])
			}
			return types.StringValue(src[m[0]:m[1]])
		}},
		// REGEXP_INSTR(source, pattern [, position [, occurrence [, option [, parameters]]]])
		"regexp_instr": {min: 2, max: 6, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			src, re, pos, occ, sub := regexArgs(a, 2, 3, 5)
			m := nthMatch(re, src, pos, occ)
			if m == nil {
				return types.IntValue(0)
			}
			lo, hi := m[0], m[1]
			if sub && len(m) >= 4 && m[2] >= 0 {
				lo, hi = m[2], m[3]
			}
			at := lo
			if len(a) > 4 && ival(a[4]) == 1 {
				at = hi
			}
			return types.IntValue(int64(len([]rune(src[:at]))) + 1)
		}},
		// REGEXP_COUNT(source, pattern [, position [, parameters]])
		"regexp_count": {min: 2, max: 4, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			src, re, pos, _, _ := regexArgs(a, 2, -1, 3)
			return types.IntValue(int64(len(re.FindAllStringIndex(src[pos:], -1))))
		}},
		// REGEXP_REPLACE(source, pattern [, replace [, position [, parameters]]])
		"regexp_replace": {min: 2, max: 5, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			src, re, pos, _, _ := regexArgs(a, 3, -1, 4)
			rep := ""
			if len(a) > 2 {
				rep = pgReplacement(a[2].String())
			}
			return types.StringValue(src[:pos] + re.ReplaceAllString(src[pos:], rep))
		}},
		"soundex": {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			return soundex(a[0].String())
		})},
		"difference": {min: 2, max: 2, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			x, y := soundex(a[0].String()), soundex(a[1].String())
			n := int64(0)
			for i := 0; i < len(x) && i < len(y); i++ {
				if x[i] == y[i] {
					n++
				}
			}
			return n
		})},
		// OCTETINDEX(substring, string): byte position, 0 when absent.
		"octetindex": {min: 2, max: 2, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			return int64(strings.Index(a[1].String(), a[0].String()) + 1)
		})},
		"from_hex": {min: 1, max: 1, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			s := a[0].String()
			if len(s)%2 == 1 {
				s = "0" + s
			}
			b, err := hex.DecodeString(s)
			if err != nil {
				panic(RuntimeError("invalid hexadecimal input"))
			}
			return types.StringValue(hex.EncodeToString(b))
		}},
		"json_extract_array_element_text": {min: 2, max: 3, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			if len(a) == 3 && truthy(a[2]) && !json.Valid([]byte(a[0].String())) {
				return types.NullValue(types.String)
			}
			return superToText(navigate(a[0].String(), []types.Value{types.IntValue(ival(a[1]))}))
		}},
		"json_size": {min: 1, max: 1, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			return int64(len(compactJSON(types.SuperText(a[0]))))
		})},
		"array_contains": {min: 2, max: 3, nullOK: true, typ: fixed(types.Bool), eval: func(_ *Expr, a []types.Value) types.Value {
			if a[0].Null {
				return types.NullValue(types.Bool)
			}
			x, ok := superArray(a[0])
			if !ok {
				return types.NullValue(types.Bool)
			}
			return types.BoolValue(len(arrayPositions(x, a)) > 0)
		}},
		"array_position": {min: 2, max: 3, nullOK: true, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			if a[0].Null {
				return types.NullValue(types.Int64)
			}
			x, ok := superArray(a[0])
			if !ok {
				return types.NullValue(types.Int64)
			}
			if ps := arrayPositions(x, a); len(ps) > 0 {
				return types.IntValue(int64(ps[0]))
			}
			return types.IntValue(-1)
		}},
		"array_positions": {min: 2, max: 3, nullOK: true, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			if a[0].Null {
				return types.NullValue(types.Super)
			}
			x, ok := superArray(a[0])
			if !ok {
				return types.NullValue(types.Super)
			}
			ps := arrayPositions(x, a)
			if ps == nil {
				ps = []int{}
			}
			b, _ := json.Marshal(ps)
			return types.SuperValue(string(b))
		}},
		"array_distinct": arraySetOp(func(x, _ []json.RawMessage) []json.RawMessage { return distinctRaw(x) }, 1),
		"array_union": arraySetOp(func(x, y []json.RawMessage) []json.RawMessage {
			return distinctRaw(append(append([]json.RawMessage{}, x...), y...))
		}, 2),
		"array_intersection": arraySetOp(func(x, y []json.RawMessage) []json.RawMessage {
			in := rawSet(y)
			var out []json.RawMessage
			for _, e := range distinctRaw(x) {
				if in[compactJSON(string(e))] {
					out = append(out, e)
				}
			}
			return out
		}, 2),
		"array_except": arraySetOp(func(x, y []json.RawMessage) []json.RawMessage {
			in := rawSet(y)
			var out []json.RawMessage
			for _, e := range distinctRaw(x) {
				if !in[compactJSON(string(e))] {
					out = append(out, e)
				}
			}
			return out
		}, 2),
		"arrays_overlap": {min: 2, max: 2, typ: fixed(types.Bool), eval: func(_ *Expr, a []types.Value) types.Value {
			x, ok1 := superArray(a[0])
			y, ok2 := superArray(a[1])
			if !ok1 || !ok2 {
				return types.NullValue(types.Bool)
			}
			in := rawSet(y)
			for _, e := range x {
				if string(e) != "null" && in[compactJSON(string(e))] {
					return types.BoolValue(true)
				}
			}
			return types.BoolValue(false)
		}},
		"array_sort": {min: 1, max: 3, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			x, ok := superArray(a[0])
			if !ok {
				return types.NullValue(types.Super)
			}
			desc := len(a) > 1 && truthy(a[1])
			nullsFirst := len(a) > 2 && truthy(a[2])
			out := append([]json.RawMessage{}, x...)
			sort.SliceStable(out, func(i, j int) bool {
				ni, nj := string(out[i]) == "null", string(out[j]) == "null"
				if ni || nj {
					return ni != nj && ni == nullsFirst
				}
				c := types.Compare(types.SuperScalar(string(out[i])), types.SuperScalar(string(out[j])))
				if desc {
					return c > 0
				}
				return c < 0
			})
			return rawArray(out)
		}},
		// OBJECT_TRANSFORM(obj [KEEP path, ...] [SET path, value, ...]); the
		// pre-lexer turns the keywords into '__keep' / '__set' markers.
		"object_transform": {min: 1, max: -1, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			return objectTransform(a)
		}},
		"current_setting": {min: 1, max: 2, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			if v, ok := Settings[strings.ToLower(a[0].String())]; ok {
				return types.StringValue(v)
			}
			if len(a) == 2 && truthy(a[1]) {
				return types.NullValue(types.String)
			}
			panic(RuntimeError("unrecognized configuration parameter \"" + a[0].String() + "\""))
		}},
		"set_config": {min: 3, max: 3, volatile: true, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.StringValue(a[1].String())
		}},
		"interval_cmp": {min: 2, max: 2, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			m1, u1, err1 := ParseInterval(a[0].String())
			m2, u2, err2 := ParseInterval(a[1].String())
			if err1 != nil || err2 != nil {
				panic(RuntimeError("invalid interval"))
			}
			x, y := m1*30*types.MicrosPerDay+u1, m2*30*types.MicrosPerDay+u2
			return int64(types.CmpInt(x, y))
		})},
		// rsf_lookup(json object, key, on_missing): CURRENT_SETTING with a
		// computed parameter name, over the session's parameters.
		"rsf_lookup": {min: 3, max: 3, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			if a[1].Null {
				return types.NullValue(types.String)
			}
			var m map[string]string
			json.Unmarshal([]byte(a[0].String()), &m)
			if v, ok := m[strings.ToLower(a[1].String())]; ok {
				return types.StringValue(v)
			}
			switch a[2].String() {
			case "null":
				return types.NullValue(types.String)
			case "uid":
				return types.StringValue("unknown (UID = " + a[1].String() + ")")
			}
			panic(RuntimeError("unrecognized configuration parameter \"" + a[1].String() + "\""))
		}},
		// rsf_conform(value, declared type): an explicit CAST to a type with
		// a range, precision or length (smallint, numeric(p,s),
		// varchar(n), ...); strings are truncated, numbers checked.
		"rsf_conform": {min: 2, max: 2, typ: func(a []*Expr) (types.Type, error) { return a[0].T, nil },
			eval: func(_ *Expr, a []types.Value) types.Value {
				v, err := types.ParseDecl(a[1].String()).Conform(a[0], true)
				if err != nil {
					panic(RuntimeError(err.Error()))
				}
				return v
			}},
		// rsf_haspriv(snapshot, object, column, privileges): HAS_*_PRIVILEGE
		// over non-constant arguments. The snapshot maps an object (name or
		// OID, "\x00column" appended for column privileges) to
		// "held|grantable" privilege lists.
		"rsf_haspriv": {min: 4, max: 4, typ: fixed(types.Bool), eval: func(_ *Expr, a []types.Value) types.Value {
			for _, x := range a[1:] {
				if x.Null {
					return types.NullValue(types.Bool)
				}
			}
			snap := privSnapshot(a[0].String())
			key := privObjectKey(a[1].String())
			if c := a[2].String(); c != "" {
				key += "\x00" + strings.ToLower(c)
			}
			entry, known := snap[key]
			held, grantable, _ := strings.Cut(entry, "|")
			ok := false
			for _, p := range strings.Split(a[3].String(), ",") {
				p = strings.ToUpper(strings.Join(strings.Fields(p), " "))
				list := held
				if q, found := strings.CutSuffix(p, " WITH GRANT OPTION"); found {
					p, list = q, grantable
				}
				if p == "TEMPORARY" {
					p = "TEMP"
				}
				switch p {
				case "SELECT", "INSERT", "UPDATE", "DELETE", "REFERENCES", "DROP", "ALTER", "TRUNCATE", "RULE", "TRIGGER",
					"USAGE", "CREATE", "TEMP", "EXECUTE":
				default:
					panic(RuntimeError(fmt.Sprintf("unrecognized privilege type: %q", p)))
				}
				ok = ok || !known || strings.Contains(","+list+",", ","+p+",")
			}
			return types.BoolValue(ok)
		}},
		// rsf_set_config(token, name, value, is_local): SET_CONFIG over
		// computed arguments, through the statement's session callback.
		"rsf_set_config": {min: 4, max: 4, nullOK: true, volatile: true, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			f, ok := DynamicSets.Load(a[0].String())
			if !ok {
				panic(RuntimeError("set_config with computed arguments must run in the session's process"))
			}
			if a[1].Null {
				panic(RuntimeError("SET requires parameter name"))
			}
			val := "default"
			if !a[2].Null {
				val = a[2].String()
			}
			out, err := f.(func(string, string, bool) (string, error))(a[1].String(), val, a[3].True())
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.StringValue(out)
		}},
		"current_aws_account": {max: 0, typ: fixed(types.String), eval: strFn(func([]types.Value) string { return AWSAccount })},
	}
	for k, v := range more {
		funcs[k] = v
	}
}

// regexArgs decodes the optional position, occurrence and parameters
// arguments of the REGEXP_* functions (index -1 when absent). The returned
// position is a byte offset.
func regexArgs(a []types.Value, posIdx, occIdx, parIdx int) (src string, re *regexp.Regexp, pos, occ int, sub bool) {
	src = a[0].String()
	pat := a[1].String()
	occ = 1
	if len(a) > posIdx && posIdx >= 0 {
		p := int(ival(a[posIdx]))
		if p < 1 {
			panic(RuntimeError("position must be greater than 0"))
		}
		r := []rune(src)
		if p-1 > len(r) {
			p = len(r) + 1
		}
		pos = len(string(r[:p-1]))
	}
	if occIdx >= 0 && len(a) > occIdx {
		if occ = int(ival(a[occIdx])); occ < 1 {
			panic(RuntimeError("occurrence must be greater than 0"))
		}
	}
	if parIdx >= 0 && len(a) > parIdx {
		flags := ""
		for _, c := range strings.ToLower(a[parIdx].String()) {
			switch c {
			case 'i':
				flags = "(?i)"
			case 'c':
				flags = ""
			case 'e':
				sub = true
			}
		}
		pat = flags + pat
	}
	return src, regex(types.StringValue(pat)), pos, occ, sub
}

// nthMatch returns the submatch indexes of the occ-th match at or after
// byte offset pos, relative to src.
func nthMatch(re *regexp.Regexp, src string, pos, occ int) []int {
	all := re.FindAllStringSubmatchIndex(src[pos:], occ)
	if len(all) < occ {
		return nil
	}
	m := all[occ-1]
	for i := range m {
		if m[i] >= 0 {
			m[i] += pos
		}
	}
	return m
}

func soundex(s string) string {
	code := func(r rune) byte {
		switch unicode.ToUpper(r) {
		case 'B', 'F', 'P', 'V':
			return '1'
		case 'C', 'G', 'J', 'K', 'Q', 'S', 'X', 'Z':
			return '2'
		case 'D', 'T':
			return '3'
		case 'L':
			return '4'
		case 'M', 'N':
			return '5'
		case 'R':
			return '6'
		case 'H', 'W':
			return 'h'
		}
		return '0'
	}
	var out []byte
	var last byte
	for _, r := range s {
		if r > unicode.MaxASCII || !unicode.IsLetter(r) {
			continue
		}
		c := code(r)
		if out == nil {
			out = append(out, byte(unicode.ToUpper(r)))
			last = c
			continue
		}
		if c == 'h' {
			continue
		}
		if c != '0' && c != last {
			out = append(out, c)
		}
		last = c
		if len(out) == 4 {
			break
		}
	}
	if out == nil {
		return ""
	}
	for len(out) < 4 {
		out = append(out, '0')
	}
	return string(out)
}

// arrayPositions returns the 0-based positions of a[1] in x; a NULL search
// value matches NULL elements unless null_match (a[2]) is false.
func arrayPositions(x []json.RawMessage, a []types.Value) []int {
	var out []int
	if a[1].Null {
		if len(a) > 2 && !a[2].Null && !truthy(a[2]) {
			return nil
		}
		for i, e := range x {
			if strings.TrimSpace(string(e)) == "null" {
				out = append(out, i)
			}
		}
		return out
	}
	want := types.SuperScalar(superJSON(a[1]))
	for i, e := range x {
		if strings.TrimSpace(string(e)) == "null" {
			continue
		}
		got := types.SuperScalar(string(e))
		if got.Type == want.Type || (got.Type.IsNumeric() && want.Type.IsNumeric()) {
			if types.Compare(got, want) == 0 {
				out = append(out, i)
			}
		}
	}
	return out
}

func arraySetOp(f func(x, y []json.RawMessage) []json.RawMessage, n int) *fnDef {
	return &fnDef{min: n, max: n, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
		x, ok := superArray(a[0])
		if !ok {
			return types.NullValue(types.Super)
		}
		var y []json.RawMessage
		if n == 2 {
			if y, ok = superArray(a[1]); !ok {
				return types.NullValue(types.Super)
			}
		}
		return rawArray(f(x, y))
	}}
}

func rawSet(xs []json.RawMessage) map[string]bool {
	m := map[string]bool{}
	for _, e := range xs {
		m[compactJSON(string(e))] = true
	}
	return m
}

func distinctRaw(xs []json.RawMessage) []json.RawMessage {
	seen := map[string]bool{}
	var out []json.RawMessage
	for _, e := range xs {
		k := compactJSON(string(e))
		if !seen[k] {
			seen[k] = true
			out = append(out, e)
		}
	}
	return out
}

// objectTransform implements OBJECT_TRANSFORM with KEEP and SET clauses.
func objectTransform(a []types.Value) types.Value {
	if a[0].Null {
		return types.NullValue(types.Super)
	}
	var obj any
	dec := json.NewDecoder(strings.NewReader(types.SuperText(a[0])))
	dec.UseNumber()
	if dec.Decode(&obj) != nil {
		return types.NullValue(types.Super)
	}
	if _, ok := obj.(map[string]any); !ok {
		return a[0]
	}
	var keep [][]string
	type setOp struct {
		path []string
		val  any
	}
	var sets []setOp
	mode := ""
	for i := 1; i < len(a); i++ {
		if !a[i].Null && a[i].Type == types.String && (a[i].S == "__keep" || a[i].S == "__set") {
			mode = a[i].S
			continue
		}
		switch mode {
		case "__keep":
			keep = append(keep, objectPath(a[i].String()))
		case "__set":
			if i+1 >= len(a) {
				panic(RuntimeError("OBJECT_TRANSFORM SET requires a path and a value"))
			}
			var v any
			d := json.NewDecoder(strings.NewReader(superJSON(a[i+1])))
			d.UseNumber()
			if d.Decode(&v) != nil {
				v = a[i+1].String()
			}
			sets = append(sets, setOp{objectPath(a[i].String()), v})
			i++
		default:
			panic(RuntimeError("OBJECT_TRANSFORM expects KEEP or SET"))
		}
	}
	if keep != nil {
		obj = keepPaths(obj, keep)
	}
	for _, s := range sets {
		obj = setPath(obj, s.path, s.val)
	}
	b, _ := json.Marshal(obj)
	return types.SuperValue(string(b))
}

// objectPath splits '"a"."b"' (or a.b) into its keys.
func objectPath(p string) []string {
	var out []string
	var cur strings.Builder
	inQ := false
	for i := 0; i < len(p); i++ {
		c := p[i]
		switch {
		case c == '"' && inQ && i+1 < len(p) && p[i+1] == '"':
			cur.WriteByte('"')
			i++
		case c == '"':
			inQ = !inQ
		case c == '.' && !inQ:
			out = append(out, cur.String())
			cur.Reset()
		default:
			cur.WriteByte(c)
		}
	}
	return append(out, cur.String())
}

func keepPaths(v any, paths [][]string) any {
	m, ok := v.(map[string]any)
	if !ok {
		return v
	}
	out := map[string]any{}
	for _, p := range paths {
		if len(p) == 0 {
			continue
		}
		x, ok := m[p[0]]
		if !ok {
			continue
		}
		if len(p) == 1 {
			out[p[0]] = x
			continue
		}
		sub := keepPaths(x, [][]string{p[1:]})
		if prev, ok := out[p[0]].(map[string]any); ok {
			if sm, ok := sub.(map[string]any); ok {
				for k, y := range sm {
					prev[k] = y
				}
				continue
			}
		}
		out[p[0]] = sub
	}
	return out
}

func setPath(v any, path []string, val any) any {
	if len(path) == 0 {
		return val
	}
	m, ok := v.(map[string]any)
	if !ok {
		m = map[string]any{}
	}
	m[path[0]] = setPath(m[path[0]], path[1:], val)
	return m
}

func truthy(v types.Value) bool { return !v.Null && ival(v) != 0 }

var privSnapshots sync.Map // snapshot JSON -> map[string]string

func privSnapshot(blob string) map[string]string {
	if m, ok := privSnapshots.Load(blob); ok {
		return m.(map[string]string)
	}
	var m map[string]string
	json.Unmarshal([]byte(blob), &m)
	privSnapshots.Store(blob, m)
	return m
}

// privObjectKey normalizes an object name as written in SQL: quoted parts
// keep their case, others are folded to lower case.
func privObjectKey(name string) string {
	var parts []string
	for _, p := range strings.Split(strings.TrimSpace(name), ".") {
		p = strings.TrimSpace(p)
		if len(p) > 1 && strings.HasPrefix(p, `"`) && strings.HasSuffix(p, `"`) {
			parts = append(parts, p[1:len(p)-1])
		} else {
			parts = append(parts, strings.ToLower(p))
		}
	}
	return strings.Join(parts, ".")
}

// DynamicSets maps a statement's token to its session's set_config
// callback (see rsf_set_config).
var DynamicSets sync.Map
