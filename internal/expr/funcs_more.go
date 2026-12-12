package expr

import (
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// More of the Redshift function library: hashing, bit operators, numeric
// helpers, comparison functions, SUPER constructors and VARBYTE helpers.
func init() {
	cmpFn := &fnDef{min: 2, max: 2, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
		x, _ := toMicros(a[0])
		y, _ := toMicros(a[1])
		return types.IntValue(int64(types.CmpInt(x, y)))
	}}
	strCmp := &fnDef{min: 2, max: 2, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
		return types.IntValue(int64(strings.Compare(a[0].String(), a[1].String())))
	}}
	trimCmp := &fnDef{min: 2, max: 2, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
		return types.IntValue(int64(strings.Compare(strings.TrimRight(a[0].String(), " "), strings.TrimRight(a[1].String(), " "))))
	}}
	intOp := func(f func(x, y int64) int64) *fnDef {
		return &fnDef{min: 2, max: 2, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.IntValue(f(ival(a[0]), ival(a[1])))
		}}
	}
	more := map[string]*fnDef{
		// ---- hashing ----
		"sha1": {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			h := sha1.Sum([]byte(a[0].String()))
			return hex.EncodeToString(h[:])
		})},
		"sha2": {min: 2, max: 2, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			b := []byte(a[0].String())
			switch ival(a[1]) {
			case 0, 256:
				h := sha256.Sum256(b)
				return types.StringValue(hex.EncodeToString(h[:]))
			case 224:
				h := sha256.Sum224(b)
				return types.StringValue(hex.EncodeToString(h[:]))
			case 384:
				h := sha512.Sum384(b)
				return types.StringValue(hex.EncodeToString(h[:]))
			case 512:
				h := sha512.Sum512(b)
				return types.StringValue(hex.EncodeToString(h[:]))
			}
			return types.NullValue(types.String)
		}},
		"crc32": {min: 1, max: 1, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			return int64(crc32.ChecksumIEEE([]byte(a[0].String())))
		})},
		// fnv_hash(value [, seed]): 64-bit FNV-1a.
		"fnv_hash": {min: 1, max: 2, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			h := fnv.New64a()
			if len(a) == 2 {
				fmt.Fprintf(h, "%d|", ival(a[1]))
			}
			h.Write([]byte(a[0].String()))
			return int64(h.Sum64())
		})},

		// ---- strings ----
		"bit_length": {min: 1, max: 1, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 { return 8 * int64(len(a[0].String())) })},
		"to_hex": {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			return strconv.FormatUint(uint64(ival(a[0])), 16)
		})},
		"strtol": {min: 2, max: 2, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			s := strings.TrimSpace(a[0].String())
			base := int(ival(a[1]))
			if base == 16 {
				s = strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
			}
			v, err := strconv.ParseInt(s, base, 64)
			if err != nil {
				return types.NullValue(types.Int64)
			}
			return types.IntValue(v)
		}},
		"concat_ws": {min: 2, max: -1, nullOK: true, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			if a[0].Null {
				return types.NullValue(types.String)
			}
			var parts []string
			for _, v := range a[1:] {
				if !v.Null {
					parts = append(parts, v.String())
				}
			}
			return types.StringValue(strings.Join(parts, a[0].String()))
		}},
		"bpcharcmp":          strCmp,
		"bttext_pattern_cmp": strCmp,
		"btrimcmp":           trimCmp,
		// rsf_similar(text, sql_regex): SIMILAR TO with a non-constant
		// pattern.
		"rsf_similar": {min: 2, max: 3, typ: fixed(types.Bool), eval: func(_ *Expr, a []types.Value) types.Value {
			esc := `\`
			if len(a) == 3 {
				esc = a[2].String()
			}
			re, err := regexp.Compile(SimilarToRegexp(a[1].String(), esc))
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.BoolValue(re.MatchString(a[0].String()))
		}},

		// ---- numeric ----
		"dexp":       floatFn(math.Exp),
		"dlog1":      floatFn(math.Log),
		"dlog10":     floatFn(math.Log10),
		"rsf_bitand": intOp(func(x, y int64) int64 { return x & y }),
		"rsf_bitor":  intOp(func(x, y int64) int64 { return x | y }),
		"rsf_bitxor": intOp(func(x, y int64) int64 { return x ^ y }),
		"rsf_shl":    intOp(func(x, y int64) int64 { return x << uint(y&63) }),
		"rsf_shr":    intOp(func(x, y int64) int64 { return x >> uint(y&63) }),
		"rsf_bitnot": {min: 1, max: 1, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 { return ^ival(a[0]) })},

		// ---- date/time ----
		"date_part_year": {min: 1, max: 1, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			us, ok := toMicros(a[0])
			if !ok {
				return types.NullValue(types.Int64)
			}
			return types.IntValue(int64(types.MicrosToTime(us).Year()))
		}},
		"timestamp_cmp":             cmpFn,
		"timestamptz_cmp":           cmpFn,
		"date_cmp_timestamp":        cmpFn,
		"date_cmp_timestamptz":      cmpFn,
		"timestamp_cmp_date":        cmpFn,
		"timestamptz_cmp_date":      cmpFn,
		"timestamp_cmp_timestamptz": cmpFn,
		"timestamptz_cmp_timestamp": cmpFn,
		// timezone(zone, ts) is "ts AT TIME ZONE zone": the wall-clock time
		// ts in zone, as UTC.
		"timezone": {min: 2, max: 2, typ: fixed(types.Timestamp), eval: func(_ *Expr, a []types.Value) types.Value {
			us, ok := toMicros(a[1])
			loc, err := loadZone(a[0].String())
			if !ok || err != nil {
				return types.NullValue(types.Timestamp)
			}
			t := types.MicrosToTime(us)
			wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), loc)
			return types.TimestampValue(types.TimeToMicros(wall.UTC()))
		}},
		"current_time": {max: 0, volatile: true, typ: fixed(types.String), eval: strFn(func([]types.Value) string {
			return time.Now().UTC().Format("15:04:05")
		})},

		// ---- SUPER constructors and predicates ----
		"rsf_array": {min: 0, max: -1, nullOK: true, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			parts := make([]string, len(a))
			for i, v := range a {
				parts[i] = superJSON(v)
			}
			return types.SuperValue("[" + strings.Join(parts, ",") + "]")
		}},
		"object": {min: 0, max: -1, nullOK: true, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			if len(a)%2 != 0 {
				panic(RuntimeError("OBJECT expects key/value pairs"))
			}
			var sb strings.Builder
			sb.WriteByte('{')
			n := 0
			for i := 0; i < len(a); i += 2 {
				if a[i].Null {
					continue
				}
				if n > 0 {
					sb.WriteByte(',')
				}
				k, _ := json.Marshal(a[i].String())
				sb.Write(k)
				sb.WriteByte(':')
				sb.WriteString(superJSON(a[i+1]))
				n++
			}
			sb.WriteByte('}')
			return types.SuperValue(sb.String())
		}},
		"array_concat": {min: 2, max: 2, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			x, ok1 := superArray(a[0])
			y, ok2 := superArray(a[1])
			if !ok1 || !ok2 {
				return types.NullValue(types.Super)
			}
			return rawArray(append(x, y...))
		}},
		"subarray": {min: 2, max: 3, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			x, ok := superArray(a[0])
			if !ok {
				return types.NullValue(types.Super)
			}
			start := int(ival(a[1]))
			end := len(x)
			if len(a) == 3 {
				end = start + int(ival(a[2]))
			}
			start, end = max(0, min(start, len(x))), max(0, min(end, len(x)))
			if end < start {
				end = start
			}
			return rawArray(x[start:end])
		}},
		"array_flatten": {min: 1, max: 1, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			x, ok := superArray(a[0])
			if !ok {
				return types.NullValue(types.Super)
			}
			var out []json.RawMessage
			var flat func([]json.RawMessage)
			flat = func(xs []json.RawMessage) {
				for _, e := range xs {
					var inner []json.RawMessage
					if json.Unmarshal(e, &inner) == nil {
						flat(inner)
					} else {
						out = append(out, e)
					}
				}
			}
			flat(x)
			return rawArray(out)
		}},
		"split_to_array": {min: 1, max: 2, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			sep := ","
			if len(a) == 2 {
				sep = a[1].String()
			}
			parts := strings.Split(a[0].String(), sep)
			b, _ := json.Marshal(parts)
			return types.SuperValue(string(b))
		}},
		"is_integer": superNumKind(func(f float64, s string) bool {
			return !strings.ContainsAny(s, ".eE") && f >= math.MinInt32 && f <= math.MaxInt32
		}),
		"is_smallint": superNumKind(func(f float64, s string) bool {
			return !strings.ContainsAny(s, ".eE") && f >= math.MinInt16 && f <= math.MaxInt16
		}),
		"is_bigint":  superNumKind(func(f float64, s string) bool { return !strings.ContainsAny(s, ".eE") }),
		"is_decimal": superNumKind(func(f float64, s string) bool { return !strings.ContainsAny(s, "eE") }),
		"is_float":   superNumKind(func(f float64, s string) bool { return strings.ContainsAny(s, ".eE") }),
		"is_char":    superKind("string"),

		// ---- VARBYTE (stored as hexadecimal text) ----
		"to_varbyte": {min: 2, max: 2, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			s := a[0].String()
			switch strings.ToLower(a[1].String()) {
			case "hex":
				if _, err := hex.DecodeString(s); err != nil {
					panic(RuntimeError("invalid hexadecimal input"))
				}
				return types.StringValue(strings.ToLower(s))
			case "base64":
				b, err := base64.StdEncoding.DecodeString(s)
				if err != nil {
					panic(RuntimeError("invalid base64 input"))
				}
				return types.StringValue(hex.EncodeToString(b))
			case "binary":
				var b []byte
				for i := 0; i+8 <= len(s); i += 8 {
					v, _ := strconv.ParseUint(s[i:i+8], 2, 8)
					b = append(b, byte(v))
				}
				return types.StringValue(hex.EncodeToString(b))
			}
			return types.StringValue(hex.EncodeToString([]byte(s)))
		}},
		"from_varbyte": {min: 2, max: 2, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			b, err := hex.DecodeString(a[0].String())
			if err != nil {
				return types.NullValue(types.String)
			}
			switch strings.ToLower(a[1].String()) {
			case "hex":
				return types.StringValue(hex.EncodeToString(b))
			case "base64":
				return types.StringValue(base64.StdEncoding.EncodeToString(b))
			case "binary":
				var sb strings.Builder
				for _, c := range b {
					fmt.Fprintf(&sb, "%08b", c)
				}
				return types.StringValue(sb.String())
			}
			return types.StringValue(string(b))
		}},

		// ---- system ----
		"current_schemas": {min: 1, max: 1, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			if a[0].True() {
				return types.StringValue("{pg_catalog,public}")
			}
			return types.StringValue("{public}")
		}},
		"pg_last_query_id": {max: 0, volatile: true, typ: fixed(types.Int64), eval: intFn(func([]types.Value) int64 { return -1 })},
		"pg_get_viewdef": {min: 1, max: 2, typ: fixed(types.String), eval: func(*Expr, []types.Value) types.Value {
			// constant arguments are resolved by the binder
			return types.NullValue(types.String)
		}},
	}
	for k, v := range more {
		if v != nil {
			funcs[k] = v
		}
	}
	for alias, name := range map[string]string{"func_sha1": "sha1"} {
		if d, ok := funcs[name]; ok {
			funcs[alias] = d
		}
	}
	FuncAlias["isnull"] = "coalesce"
	funcs["texttoint"] = &fnDef{min: 1, max: 1, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
		v, err := strconv.ParseInt(strings.TrimSpace(a[0].String()), 10, 64)
		if err != nil {
			return types.NullValue(types.Int64)
		}
		return types.IntValue(v)
	}}
}

// superJSON renders a value as a JSON element of a SUPER constructor.
func superJSON(v types.Value) string {
	if v.Null {
		return "null"
	}
	return types.SuperText(v)
}

func superArray(v types.Value) ([]json.RawMessage, bool) {
	var arr []json.RawMessage
	if json.Unmarshal([]byte(types.SuperText(v)), &arr) != nil {
		if v.Type == types.String && json.Unmarshal([]byte(v.S), &arr) == nil {
			return arr, true
		}
		return nil, false
	}
	return arr, true
}

func rawArray(xs []json.RawMessage) types.Value {
	if xs == nil {
		xs = []json.RawMessage{}
	}
	b, _ := json.Marshal(xs)
	return types.SuperValue(string(b))
}

func superNumKind(ok func(f float64, text string) bool) *fnDef {
	return &fnDef{min: 1, max: 1, typ: fixed(types.Bool), eval: func(_ *Expr, a []types.Value) types.Value {
		s := strings.TrimSpace(types.SuperText(a[0]))
		if jsonTypeof(s) != "number" {
			return types.BoolValue(false)
		}
		f, err := strconv.ParseFloat(s, 64)
		return types.BoolValue(err == nil && ok(f, s))
	}}
}

// SimilarToRegexp translates a SQL SIMILAR TO pattern into an anchored
// regular expression.
func SimilarToRegexp(p, esc string) string {
	var sb strings.Builder
	sb.WriteString("(?s)^(?:")
	rs := []rune(p)
	var e rune = -1
	if esc != "" {
		e = []rune(esc)[0]
	}
	inClass := false
	for i := 0; i < len(rs); i++ {
		c := rs[i]
		if c == e && i+1 < len(rs) {
			i++
			sb.WriteString(regexp.QuoteMeta(string(rs[i])))
			continue
		}
		if inClass {
			if c == ']' {
				inClass = false
			}
			if c == '\\' {
				sb.WriteString(`\\`)
				continue
			}
			sb.WriteRune(c)
			continue
		}
		switch c {
		case '%':
			sb.WriteString(".*")
		case '_':
			sb.WriteString(".")
		case '[':
			inClass = true
			sb.WriteRune(c)
		case '|', '*', '+', '?', '(', ')', '{', '}':
			sb.WriteRune(c)
		default:
			sb.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	sb.WriteString(")$")
	return sb.String()
}

// LikeEscape rewrites a LIKE pattern written with escape character esc to
// use the engine's backslash escapes.
func LikeEscape(p, esc string) string {
	if esc == `\` {
		return p
	}
	var sb strings.Builder
	rs := []rune(p)
	var e rune = -1
	if esc != "" {
		e = []rune(esc)[0]
	}
	for i := 0; i < len(rs); i++ {
		c := rs[i]
		switch {
		case c == e && i+1 < len(rs):
			i++
			sb.WriteRune('\\')
			sb.WriteRune(rs[i])
		case c == '\\':
			sb.WriteString(`\\`)
		default:
			sb.WriteRune(c)
		}
	}
	return sb.String()
}

// FormatMonthsInterval renders an interval in PostgreSQL's output style:
// "1 year 2 mons 3 days 04:05:06".
func FormatMonthsInterval(months, micros int64) string {
	var parts []string
	if y := months / 12; y != 0 {
		parts = append(parts, plural(y, "year"))
	}
	if m := months % 12; m != 0 {
		parts = append(parts, plural(m, "mon"))
	}
	days := micros / types.MicrosPerDay
	rest := micros % types.MicrosPerDay
	if days != 0 {
		parts = append(parts, plural(days, "day"))
	}
	if rest != 0 || len(parts) == 0 {
		sign := ""
		if rest < 0 {
			sign, rest = "-", -rest
		}
		secs := rest / 1000000
		t := fmt.Sprintf("%s%02d:%02d:%02d", sign, secs/3600, secs/60%60, secs%60)
		if us := rest % 1000000; us != 0 {
			t += strings.TrimRight(fmt.Sprintf(".%06d", us), "0")
		}
		parts = append(parts, t)
	}
	return strings.Join(parts, " ")
}

func plural(n int64, unit string) string {
	if n == 1 || n == -1 {
		return fmt.Sprintf("%d %s", n, unit)
	}
	return fmt.Sprintf("%d %ss", n, unit)
}
