package expr

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // CONVERT_TIMEZONE
	"unicode"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// fnDef describes a scalar function of the Redshift function library.
type fnDef struct {
	min, max int // argument count bounds (max -1 = unbounded)
	typ      func(args []*Expr) (types.Type, error)
	eval     func(e *Expr, a []types.Value) types.Value
	// nullOK functions see NULL arguments; the others return NULL when any
	// argument is NULL.
	nullOK bool
	// volatile functions must not be cached or constant-folded across
	// statements (GETDATE, RANDOM).
	volatile bool
}

var funcs map[string]*fnDef

// IsVolatile reports whether the function's result varies between calls.
func IsVolatile(name string) bool {
	d, ok := funcs[name]
	return ok && d.volatile
}

// HasFunc reports whether name is a scalar function of the library.
func HasFunc(name string) bool {
	if _, ok := funcs[name]; ok {
		return true
	}
	switch name {
	case "abs", "round", "floor", "ceil", "sqrt", "ln", "exp", "lower", "upper", "trim", "length", "substr", "substring",
		"concat", "regexp_like", "coalesce", "nvl":
		return true
	}
	return false
}

// ServerVersion is the string version() returns.
const ServerVersion = "PostgreSQL 8.0.2 on x86_64-pc-linux-gnu, compiled by gcc, Redshift 1.0.0 (redshift-fake)"

// Session identity reported by current_user / current_database.
var (
	CurrentUser     = "admin"
	CurrentDatabase = "dev"
)

// regFn builds an object-identifier cast (::regclass and friends): a
// name converts to its OID, an OID to its name.
func regFn(toOID func(string) int64, toName func(int64) string) *fnDef {
	return &fnDef{min: 1, max: 1, typ: func(a []*Expr) (types.Type, error) {
		if a[0].T == types.String || a[0].T == types.Unknown {
			return types.Int64, nil
		}
		return types.String, nil
	}, eval: func(_ *Expr, a []types.Value) types.Value {
		if a[0].Type == types.String {
			if toOID == nil {
				return types.IntValue(0)
			}
			return types.IntValue(toOID(a[0].S))
		}
		if toName == nil {
			return types.StringValue(a[0].String())
		}
		return types.StringValue(toName(a[0].I))
	}}
}

// regclassOID resolves a relation name written in SQL to its OID.
func regclassOID(name string) int64 {
	name = strings.TrimSpace(name)
	if strings.HasPrefix(name, `"`) && strings.HasSuffix(name, `"`) && len(name) > 1 {
		name = name[1 : len(name)-1]
	} else {
		name = strings.ToLower(name)
	}
	return RelOID(strings.TrimPrefix(name, "public."))
}

// RelOID is the OID the virtual catalog gives a relation: a stable hash of
// its catalog name.
func RelOID(name string) int64 {
	h := fnv.New32a()
	h.Write([]byte(name))
	return 100000 + int64(h.Sum32()%900000)
}

func typeOIDByName(name string) int64 {
	if t, err := types.ParseType(strings.ToLower(strings.TrimSpace(name))); err == nil {
		return TypeOID(t)
	}
	return 0
}

// Namespace OIDs of the virtual catalog.
const (
	OIDPgCatalog  = 11
	OIDPublic     = 2200
	OIDInfoSchema = 13000
)

func namespaceOID(name string) int64 {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "pg_catalog":
		return OIDPgCatalog
	case "public":
		return OIDPublic
	case "information_schema":
		return OIDInfoSchema
	}
	return 0
}

func namespaceName(oid int64) string {
	switch oid {
	case OIDPgCatalog:
		return "pg_catalog"
	case OIDPublic:
		return "public"
	case OIDInfoSchema:
		return "information_schema"
	}
	return strconv.FormatInt(oid, 10)
}

func fixed(t types.Type) func([]*Expr) (types.Type, error) {
	return func([]*Expr) (types.Type, error) { return t, nil }
}

func strFn(f func(a []types.Value) string) func(*Expr, []types.Value) types.Value {
	return func(_ *Expr, a []types.Value) types.Value { return types.StringValue(f(a)) }
}

func intFn(f func(a []types.Value) int64) func(*Expr, []types.Value) types.Value {
	return func(_ *Expr, a []types.Value) types.Value { return types.IntValue(f(a)) }
}

func floatFn(f func(x float64) float64) *fnDef {
	return &fnDef{min: 1, max: 1, typ: fixed(types.Float64), eval: func(_ *Expr, a []types.Value) types.Value {
		r := f(a[0].AsFloat())
		if math.IsNaN(r) || math.IsInf(r, 0) {
			return types.NullValue(types.Float64)
		}
		return types.FloatValue(r)
	}}
}

// num converts a value to float for numeric functions (strings parse).
func num(v types.Value) float64 {
	if v.Type.IsDecimal() {
		return types.DecimalFloat(v)
	}
	switch v.Type.Phys() {
	case types.String:
		f, _ := strconv.ParseFloat(strings.TrimSpace(v.S), 64)
		return f
	case types.Float64:
		return v.F
	}
	return float64(v.I)
}

func ival(v types.Value) int64 {
	if v.Type == types.Float64 {
		return int64(math.Round(v.F))
	}
	if v.Type.IsDecimal() {
		return int64(math.Round(types.DecimalFloat(v)))
	}
	if v.Type.Phys() == types.String {
		return int64(num(v))
	}
	return v.I
}

// toMicros converts a temporal (or string) value to a timestamp.
func toMicros(v types.Value) (int64, bool) {
	switch v.Type {
	case types.Timestamp:
		return v.I, true
	case types.Date:
		return v.I * types.MicrosPerDay, true
	case types.String, types.Super:
		us, err := types.ParseTimestamp(strings.Trim(v.S, `"`))
		return us, err == nil
	}
	return 0, false
}

func needTemporal(i int) func([]*Expr) (types.Type, error) {
	return func(args []*Expr) (types.Type, error) {
		if t := args[i].T; !t.IsTemporal() && t != types.String && t != types.Unknown {
			return 0, fmt.Errorf("argument %d must be a date or timestamp, not %v", i+1, t)
		}
		return types.Timestamp, nil
	}
}

func init() {
	funcs = map[string]*fnDef{
		// ---- date / time ----
		"getdate":           {max: 0, typ: fixed(types.Timestamp), eval: nowFn, volatile: true},
		"sysdate":           {max: 0, typ: fixed(types.Timestamp), eval: nowFn, volatile: true},
		"now":               {max: 0, typ: fixed(types.Timestamp), eval: nowFn, volatile: true},
		"current_timestamp": {max: 0, typ: fixed(types.Timestamp), eval: nowFn, volatile: true},
		"current_date": {max: 0, typ: fixed(types.Date), volatile: true, eval: func(*Expr, []types.Value) types.Value {
			return types.DateValue(types.TimeToDays(time.Now().UTC()))
		}},
		"timeofday": {max: 0, typ: fixed(types.String), volatile: true, eval: func(*Expr, []types.Value) types.Value {
			return types.StringValue(time.Now().UTC().Format("Mon Jan 02 15:04:05.000000 2006 UTC"))
		}},
		"dateadd": {min: 3, max: 3, typ: needTemporal(2), eval: func(_ *Expr, a []types.Value) types.Value {
			us, ok := toMicros(a[2])
			if !ok {
				return types.NullValue(types.Timestamp)
			}
			r, err := AddPart(strings.ToLower(a[0].S), ival(a[1]), us)
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.TimestampValue(r)
		}},
		"datediff": {min: 3, max: 3, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			x, ok1 := toMicros(a[1])
			y, ok2 := toMicros(a[2])
			if !ok1 || !ok2 {
				return types.NullValue(types.Int64)
			}
			d, err := DiffPart(strings.ToLower(a[0].S), x, y)
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.IntValue(d)
		}},
		"date_trunc": {min: 2, max: 2, typ: needTemporal(1), eval: func(_ *Expr, a []types.Value) types.Value {
			us, ok := toMicros(a[1])
			if !ok {
				return types.NullValue(types.Timestamp)
			}
			r, err := TruncPart(strings.ToLower(a[0].S), us)
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.TimestampValue(r)
		}},
		"date_part": {min: 2, max: 2, typ: func(args []*Expr) (types.Type, error) {
			if args[0].Kind == KConst && normPart(strings.ToLower(args[0].Val.S)) == "epoch" {
				return types.Float64, nil
			}
			return types.Int64, nil
		}, eval: func(e *Expr, a []types.Value) types.Value {
			us, ok := toMicros(a[1])
			if !ok {
				return types.NullValue(e.T)
			}
			p := normPart(strings.ToLower(a[0].S))
			if p == "epoch" {
				return types.FloatValue(float64(us) / 1e6)
			}
			r, err := ExtractPart(p, us)
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.IntValue(r)
		}},
		"add_months": {min: 2, max: 2, typ: needTemporal(0), eval: func(_ *Expr, a []types.Value) types.Value {
			us, ok := toMicros(a[0])
			if !ok {
				return types.NullValue(types.Timestamp)
			}
			r, _ := AddPart("month", ival(a[1]), us)
			return types.TimestampValue(r)
		}},
		"months_between": {min: 2, max: 2, typ: fixed(types.Float64), eval: func(_ *Expr, a []types.Value) types.Value {
			x, ok1 := toMicros(a[0])
			y, ok2 := toMicros(a[1])
			if !ok1 || !ok2 {
				return types.NullValue(types.Float64)
			}
			tx, ty := types.MicrosToTime(x), types.MicrosToTime(y)
			m := float64((tx.Year()-ty.Year())*12 + int(tx.Month()) - int(ty.Month()))
			if tx.Day() != ty.Day() && !(isLastDay(tx) && isLastDay(ty)) {
				m += float64(tx.Day()-ty.Day()) / 31
			}
			return types.FloatValue(m)
		}},
		"last_day": {min: 1, max: 1, typ: fixed(types.Date), eval: func(_ *Expr, a []types.Value) types.Value {
			us, ok := toMicros(a[0])
			if !ok {
				return types.NullValue(types.Date)
			}
			t := types.MicrosToTime(us)
			first := time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
			return types.DateValue(types.TimeToDays(first.AddDate(0, 1, -1)))
		}},
		"next_day": {min: 2, max: 2, typ: fixed(types.Date), eval: func(_ *Expr, a []types.Value) types.Value {
			us, ok := toMicros(a[0])
			wd, ok2 := weekday(a[1].S)
			if !ok || !ok2 {
				return types.NullValue(types.Date)
			}
			d := types.FloorDiv(us, types.MicrosPerDay)
			cur := int(types.DaysToTime(d).Weekday())
			step := (wd - cur + 7) % 7
			if step == 0 {
				step = 7
			}
			return types.DateValue(d + int64(step))
		}},
		"date": {min: 1, max: 1, typ: fixed(types.Date), eval: func(_ *Expr, a []types.Value) types.Value {
			return castOrNull(a[0], types.Date)
		}},
		"trunc": {min: 1, max: 2, typ: func(args []*Expr) (types.Type, error) {
			if args[0].T.IsTemporal() {
				return types.Date, nil
			}
			if args[0].T.IsDecimal() {
				return roundType("trunc", args), nil
			}
			return types.Float64, nil
		}, eval: func(e *Expr, a []types.Value) types.Value {
			if e.T == types.Date {
				return castOrNull(a[0], types.Date)
			}
			if a[0].Type.IsDecimal() {
				n := 0
				if len(a) == 2 {
					n = int(ival(a[1]))
				}
				return castOrError(types.DecimalRound(a[0], n, true), e.T)
			}
			d := 0.0
			if len(a) == 2 {
				d = num(a[1])
			}
			p := math.Pow(10, d)
			return types.FloatValue(math.Trunc(num(a[0])*p) / p)
		}},
		"to_date": {min: 1, max: 2, typ: fixed(types.Date), eval: func(_ *Expr, a []types.Value) types.Value {
			us, err := parseWithFormat(a)
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.DateValue(types.FloorDiv(us, types.MicrosPerDay))
		}},
		"to_timestamp": {min: 1, max: 2, typ: fixed(types.Timestamp), eval: func(_ *Expr, a []types.Value) types.Value {
			if len(a) == 1 && a[0].Type.IsNumeric() {
				return types.TimestampValue(int64(num(a[0]) * 1e6))
			}
			us, err := parseWithFormat(a)
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.TimestampValue(us)
		}},
		"to_char": {min: 2, max: 2, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			if a[0].Type.IsNumeric() {
				return types.StringValue(formatNumber(num(a[0]), a[1].S))
			}
			us, ok := toMicros(a[0])
			if !ok {
				return types.NullValue(types.String)
			}
			return types.StringValue(FormatTime(types.MicrosToTime(us), a[1].S))
		}},
		"to_number": {min: 1, max: 2, typ: fixed(types.Float64), eval: func(_ *Expr, a []types.Value) types.Value {
			s := strings.Map(func(r rune) rune {
				if unicode.IsDigit(r) || r == '.' || r == '-' || r == '+' || r == 'e' || r == 'E' {
					return r
				}
				return -1
			}, a[0].String())
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				panic(RuntimeError(fmt.Sprintf("invalid input for to_number: %q", a[0].String())))
			}
			return types.FloatValue(f)
		}},
		"convert_timezone": {min: 2, max: 3, typ: fixed(types.Timestamp), eval: func(_ *Expr, a []types.Value) types.Value {
			src, dst, v := "UTC", a[0].S, a[1]
			if len(a) == 3 {
				src, dst, v = a[0].S, a[1].S, a[2]
			}
			us, ok := toMicros(v)
			sl, err1 := loadZone(src)
			dl, err2 := loadZone(dst)
			if !ok || err1 != nil || err2 != nil {
				return types.NullValue(types.Timestamp)
			}
			t := types.MicrosToTime(us)
			wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), sl).In(dl)
			out := time.Date(wall.Year(), wall.Month(), wall.Day(), wall.Hour(), wall.Minute(), wall.Second(), wall.Nanosecond(), time.UTC)
			return types.TimestampValue(types.TimeToMicros(out))
		}},
		"date_cmp": {min: 2, max: 2, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			x, _ := toMicros(a[0])
			y, _ := toMicros(a[1])
			return types.IntValue(int64(types.CmpInt(x, y)))
		}},
		// rsf_add_interval(ts, months, micros): timestamp ± INTERVAL.
		"rsf_add_interval": {min: 3, max: 3, typ: func(args []*Expr) (types.Type, error) {
			if args[0].T == types.Date && args[2].Kind == KConst && args[2].Val.I%types.MicrosPerDay == 0 {
				return types.Timestamp, nil
			}
			return types.Timestamp, nil
		}, eval: func(_ *Expr, a []types.Value) types.Value {
			us, ok := toMicros(a[0])
			if !ok {
				return types.NullValue(types.Timestamp)
			}
			if a[1].I != 0 {
				us, _ = AddPart("month", a[1].I, us)
			}
			return types.TimestampValue(us + a[2].I)
		}},
		// date ± integer days, date - date.
		"rsf_date_add_days": {min: 2, max: 2, typ: fixed(types.Date), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.DateValue(a[0].I + ival(a[1]))
		}},
		"rsf_date_diff_days": {min: 2, max: 2, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.IntValue(a[0].I - a[1].I)
		}},
		"rsf_ts_diff": {min: 2, max: 2, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			x, _ := toMicros(a[0])
			y, _ := toMicros(a[1])
			return types.StringValue(FormatInterval(x - y))
		}},

		// ---- strings ----
		"left": {min: 2, max: 2, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			r, n := []rune(a[0].String()), int(ival(a[1]))
			if n < 0 {
				n = max(0, len(r)+n)
			}
			return string(r[:min(n, len(r))])
		})},
		"right": {min: 2, max: 2, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			r, n := []rune(a[0].String()), int(ival(a[1]))
			if n < 0 {
				n = max(0, len(r)+n)
			}
			return string(r[len(r)-min(n, len(r)):])
		})},
		"lpad": {min: 2, max: 3, typ: fixed(types.String), eval: strFn(func(a []types.Value) string { return pad(a, true) })},
		"rpad": {min: 2, max: 3, typ: fixed(types.String), eval: strFn(func(a []types.Value) string { return pad(a, false) })},
		"replace": {min: 3, max: 3, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			if a[1].String() == "" {
				return a[0].String()
			}
			return strings.ReplaceAll(a[0].String(), a[1].String(), a[2].String())
		})},
		"translate": {min: 3, max: 3, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			from, to := []rune(a[1].String()), []rune(a[2].String())
			return strings.Map(func(r rune) rune {
				for i, f := range from {
					if f == r {
						if i < len(to) {
							return to[i]
						}
						return -1
					}
				}
				return r
			}, a[0].String())
		})},
		"split_part": {min: 3, max: 3, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			n := int(ival(a[2]))
			if n == 0 {
				panic(RuntimeError("field position must not be zero"))
			}
			parts := []string{a[0].String()}
			if d := a[1].String(); d != "" {
				parts = strings.Split(a[0].String(), d)
			}
			if n < 0 {
				// negative positions count from the end
				n = len(parts) + n + 1
				if n <= 0 {
					return ""
				}
			}
			if n > len(parts) {
				return ""
			}
			return parts[n-1]
		})},
		"strpos": {min: 2, max: 2, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			return runeIndex(a[0].String(), a[1].String())
		})},
		"charindex": {min: 2, max: 2, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			return runeIndex(a[1].String(), a[0].String())
		})},
		"reverse": {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			r := []rune(a[0].String())
			for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
				r[i], r[j] = r[j], r[i]
			}
			return string(r)
		})},
		"repeat": {min: 2, max: 2, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			return strings.Repeat(a[0].String(), int(max(0, ival(a[1]))))
		})},
		"ltrim": {min: 1, max: 2, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			return strings.TrimLeft(a[0].String(), trimSet(a))
		})},
		"rtrim": {min: 1, max: 2, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			return strings.TrimRight(a[0].String(), trimSet(a))
		})},
		"initcap": {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			prev := false
			return strings.Map(func(r rune) rune {
				alnum := unicode.IsLetter(r) || unicode.IsDigit(r)
				defer func() { prev = alnum }()
				if alnum && !prev {
					return unicode.ToUpper(r)
				}
				return unicode.ToLower(r)
			}, a[0].String())
		})},
		"md5": {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			h := md5.Sum([]byte(a[0].String()))
			return hex.EncodeToString(h[:])
		})},
		"ascii": {min: 1, max: 1, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			for _, r := range a[0].String() {
				return int64(r)
			}
			return 0
		})},
		"chr":          {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func(a []types.Value) string { return string(rune(ival(a[0]))) })},
		"octet_length": {min: 1, max: 1, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 { return int64(len(a[0].String())) })},
		"quote_ident": {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			return `"` + strings.ReplaceAll(a[0].String(), `"`, `""`) + `"`
		})},
		"quote_literal": {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			return "'" + strings.ReplaceAll(a[0].String(), "'", "''") + "'"
		})},
		"regexp_replace": {min: 2, max: 3, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			rep := ""
			if len(a) == 3 {
				rep = pgReplacement(a[2].String())
			}
			return regex(a[1]).ReplaceAllString(a[0].String(), rep)
		})},
		"regexp_substr": {min: 2, max: 2, typ: fixed(types.String), eval: strFn(func(a []types.Value) string {
			return regex(a[1]).FindString(a[0].String())
		})},
		"regexp_count": {min: 2, max: 2, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			return int64(len(regex(a[1]).FindAllStringIndex(a[0].String(), -1)))
		})},
		"regexp_instr": {min: 2, max: 2, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			s := a[0].String()
			loc := regex(a[1]).FindStringIndex(s)
			if loc == nil {
				return 0
			}
			return int64(len([]rune(s[:loc[0]]))) + 1
		})},

		// ---- math ----
		"mod": {min: 2, max: 2, typ: func(args []*Expr) (types.Type, error) {
			if args[0].T == types.Float64 || args[1].T == types.Float64 {
				return types.Float64, nil
			}
			if args[0].T.IsDecimal() || args[1].T.IsDecimal() {
				return types.DecimalArith('%', args[0].T, args[1].T), nil
			}
			return types.Int64, nil
		}, eval: func(e *Expr, a []types.Value) types.Value {
			if e.T.IsDecimal() {
				v, err := types.DecimalOp('%', e.T, a[0], a[1])
				if err != nil {
					panic(RuntimeError(err.Error()))
				}
				return v
			}
			if e.T == types.Float64 {
				if num(a[1]) == 0 {
					panic(RuntimeError("division by zero"))
				}
				return types.FloatValue(math.Mod(num(a[0]), num(a[1])))
			}
			if a[1].I == 0 {
				panic(RuntimeError("division by zero"))
			}
			return types.IntValue(a[0].I % a[1].I)
		}},
		"power": {min: 2, max: 2, typ: fixed(types.Float64), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.FloatValue(math.Pow(num(a[0]), num(a[1])))
		}},
		"sign": {min: 1, max: 1, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			f := num(a[0])
			switch {
			case f > 0:
				return 1
			case f < 0:
				return -1
			}
			return 0
		})},
		"log": {min: 1, max: 2, typ: fixed(types.Float64), eval: func(_ *Expr, a []types.Value) types.Value {
			if len(a) == 2 {
				return types.FloatValue(math.Log(num(a[1])) / math.Log(num(a[0])))
			}
			return types.FloatValue(math.Log10(num(a[0])))
		}},
		"pi": {max: 0, typ: fixed(types.Float64), eval: func(*Expr, []types.Value) types.Value { return types.FloatValue(math.Pi) }},
		"random": {max: 0, typ: fixed(types.Float64), volatile: true, eval: func(*Expr, []types.Value) types.Value {
			return types.FloatValue(rand.Float64())
		}},
		"cbrt":    floatFn(math.Cbrt),
		"degrees": floatFn(func(x float64) float64 { return x * 180 / math.Pi }),
		"radians": floatFn(func(x float64) float64 { return x * math.Pi / 180 }),
		"sin":     floatFn(math.Sin),
		"cos":     floatFn(math.Cos),
		"tan":     floatFn(math.Tan),
		"asin":    floatFn(math.Asin),
		"acos":    floatFn(math.Acos),
		"atan":    floatFn(math.Atan),
		"cot":     floatFn(func(x float64) float64 { return 1 / math.Tan(x) }),
		"atan2": {min: 2, max: 2, typ: fixed(types.Float64), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.FloatValue(math.Atan2(num(a[0]), num(a[1])))
		}},
		"greatest": {min: 1, max: -1, nullOK: true, typ: commonArgType, eval: func(e *Expr, a []types.Value) types.Value {
			return extreme(e, a, 1)
		}},
		"least": {min: 1, max: -1, nullOK: true, typ: commonArgType, eval: func(e *Expr, a []types.Value) types.Value {
			return extreme(e, a, -1)
		}},
		"checksum": {min: 1, max: 1, typ: fixed(types.Int64), eval: intFn(func(a []types.Value) int64 {
			return int64(types.HashValue(a[0]) >> 33)
		})},

		// ---- JSON / SUPER ----
		"json_parse": {min: 1, max: 1, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			s := a[0].String()
			if !json.Valid([]byte(s)) {
				panic(RuntimeError(fmt.Sprintf("invalid JSON: %.60s", s)))
			}
			return types.SuperValue(compactJSON(s))
		}},
		"json_serialize": {min: 1, max: 1, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.StringValue(types.SuperText(a[0]))
		}},
		"is_valid_json": {min: 1, max: 1, typ: fixed(types.Bool), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.BoolValue(json.Valid([]byte(a[0].String())))
		}},
		"is_valid_json_array": {min: 1, max: 1, typ: fixed(types.Bool), eval: func(_ *Expr, a []types.Value) types.Value {
			s := strings.TrimSpace(a[0].String())
			return types.BoolValue(strings.HasPrefix(s, "[") && json.Valid([]byte(s)))
		}},
		"can_json_parse": {min: 1, max: 1, typ: fixed(types.Bool), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.BoolValue(json.Valid([]byte(a[0].String())))
		}},
		"json_typeof": {min: 1, max: 1, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			return types.StringValue(jsonTypeof(types.SuperText(a[0])))
		}},
		"json_extract_path_text": {min: 2, max: -1, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			steps := make([]types.Value, len(a)-1)
			copy(steps, a[1:])
			return superToText(navigate(a[0].String(), steps))
		}},
		"json_extract_array_element_text": {min: 2, max: 2, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			return superToText(navigate(a[0].String(), []types.Value{types.IntValue(ival(a[1]))}))
		}},
		"json_array_length": {min: 1, max: 1, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			var arr []json.RawMessage
			if json.Unmarshal([]byte(types.SuperText(a[0])), &arr) != nil {
				if a[0].Type == types.String {
					if json.Unmarshal([]byte(a[0].S), &arr) == nil {
						return types.IntValue(int64(len(arr)))
					}
				}
				return types.NullValue(types.Int64)
			}
			return types.IntValue(int64(len(arr)))
		}},
		"get_array_length": {min: 1, max: 1, typ: fixed(types.Int64), eval: func(_ *Expr, a []types.Value) types.Value {
			var arr []json.RawMessage
			if json.Unmarshal([]byte(types.SuperText(a[0])), &arr) != nil {
				return types.NullValue(types.Int64)
			}
			return types.IntValue(int64(len(arr)))
		}},
		"is_array":   superKind("array"),
		"is_object":  superKind("object"),
		"is_scalar":  superKind("scalar"),
		"is_varchar": superKind("string"),
		"is_boolean": superKind("boolean"),
		"is_number":  superKind("number"),
		// rsf_nav(super, step...): SUPER path navigation (lax: NULL when the
		// path does not exist).
		"rsf_nav": {min: 1, max: -1, typ: fixed(types.Super), eval: func(_ *Expr, a []types.Value) types.Value {
			return navigate(types.SuperText(a[0]), a[1:])
		}},

		// ---- system information ----
		"version":          {max: 0, typ: fixed(types.String), eval: strFn(func([]types.Value) string { return ServerVersion })},
		"current_user":     {max: 0, typ: fixed(types.String), eval: strFn(func([]types.Value) string { return CurrentUser })},
		"user":             {max: 0, typ: fixed(types.String), eval: strFn(func([]types.Value) string { return CurrentUser })},
		"session_user":     {max: 0, typ: fixed(types.String), eval: strFn(func([]types.Value) string { return CurrentUser })},
		"current_database": {max: 0, typ: fixed(types.String), eval: strFn(func([]types.Value) string { return CurrentDatabase })},
		"current_schema":   {max: 0, typ: fixed(types.String), eval: strFn(func([]types.Value) string { return "public" })},
		"pg_backend_pid":   {max: 0, typ: fixed(types.Int64), eval: intFn(func([]types.Value) int64 { return 1 })},
		"current_user_id":  {max: 0, typ: fixed(types.Int64), eval: intFn(func([]types.Value) int64 { return 100 })},
		"has_table_privilege": {min: 2, max: 3, typ: fixed(types.Bool), eval: func(*Expr, []types.Value) types.Value {
			return types.BoolValue(true)
		}},
		"has_schema_privilege": {min: 2, max: 3, typ: fixed(types.Bool), eval: func(*Expr, []types.Value) types.Value {
			return types.BoolValue(true)
		}},
		"has_database_privilege": {min: 2, max: 3, typ: fixed(types.Bool), eval: func(*Expr, []types.Value) types.Value {
			return types.BoolValue(true)
		}},
		"has_function_privilege": {min: 2, max: 3, typ: fixed(types.Bool), eval: func(*Expr, []types.Value) types.Value {
			return types.BoolValue(true)
		}},
		"has_language_privilege": {min: 2, max: 3, typ: fixed(types.Bool), eval: func(*Expr, []types.Value) types.Value {
			return types.BoolValue(true)
		}},
		"has_column_privilege": {min: 3, max: 4, typ: fixed(types.Bool), eval: func(*Expr, []types.Value) types.Value {
			return types.BoolValue(true)
		}},
		"pg_get_userbyid": {min: 1, max: 1, typ: fixed(types.String), eval: strFn(func([]types.Value) string { return CurrentUser })},
		"obj_description": {min: 1, max: 2, nullOK: true, typ: fixed(types.String), eval: func(*Expr, []types.Value) types.Value {
			return types.NullValue(types.String)
		}},
		"col_description": {min: 2, max: 2, nullOK: true, typ: fixed(types.String), eval: func(*Expr, []types.Value) types.Value {
			return types.NullValue(types.String)
		}},
		"pg_table_is_visible": {min: 1, max: 1, typ: fixed(types.Bool), eval: func(*Expr, []types.Value) types.Value {
			return types.BoolValue(true)
		}},
		"format_type": {min: 1, max: 2, nullOK: true, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			if a[0].Null {
				return types.NullValue(types.String)
			}
			name := TypeNameByOID(a[0].I)
			if len(a) == 2 && !a[1].Null && a[1].I > 4 {
				switch a[0].I {
				case 1043, 1042, 6551:
					name += "(" + strconv.FormatInt(a[1].I-4, 10) + ")"
				case 1700:
					m := a[1].I - 4
					name += "(" + strconv.FormatInt(m>>16, 10) + "," + strconv.FormatInt(m&0xffff, 10) + ")"
				}
			}
			return types.StringValue(name)
		}},
		"rsf_regclass":     regFn(regclassOID, func(oid int64) string { return strconv.FormatInt(oid, 10) }),
		"rsf_regtype":      regFn(typeOIDByName, TypeNameByOID),
		"rsf_regproc":      regFn(nil, nil),
		"rsf_regprocedure": regFn(nil, nil),
		"rsf_regnamespace": regFn(namespaceOID, namespaceName),
		"rsf_regrole":      regFn(func(string) int64 { return 100 }, func(int64) string { return CurrentUser }),
		"rsf_regoper":      regFn(nil, nil),
		// pg_get_expr(expr, relid [, pretty]): stored expressions are kept as
		// SQL text, so this returns them unchanged.
		"pg_get_expr": {min: 2, max: 3, nullOK: true, typ: fixed(types.String), eval: func(_ *Expr, a []types.Value) types.Value {
			if a[0].Null {
				return types.NullValue(types.String)
			}
			return types.StringValue(a[0].String())
		}},
	}
	for alias, name := range map[string]string{
		"pow": "power", "ceiling": "ceil", "replicate": "repeat", "lcase": "lower", "ucase": "upper",
		"textlen": "length", "len": "length", "date_add": "dateadd", "date_diff": "datediff", "datepart": "date_part",
		"extract": "date_part", "position": "strpos", "instr": "strpos",
	} {
		if d, ok := funcs[name]; ok {
			funcs[alias] = d
		}
	}
}

// FuncAlias maps function aliases handled by the built-in switch.
var FuncAlias = map[string]string{"ceiling": "ceil", "lcase": "lower", "ucase": "upper", "len": "length", "textlen": "length",
	"char_length": "length", "character_length": "length", "nvl": "coalesce", "btrim": "trim"}

func nowFn(*Expr, []types.Value) types.Value {
	return types.TimestampValue(types.TimeToMicros(time.Now().UTC()))
}

func superKind(kind string) *fnDef {
	return &fnDef{min: 1, max: 1, typ: fixed(types.Bool), eval: func(_ *Expr, a []types.Value) types.Value {
		t := jsonTypeof(types.SuperText(a[0]))
		if kind == "scalar" {
			return types.BoolValue(t != "array" && t != "object")
		}
		return types.BoolValue(t == kind)
	}}
}

func commonArgType(args []*Expr) (types.Type, error) {
	t := types.Unknown
	for _, a := range args {
		ct, err := CommonType(t, a.T)
		if err != nil {
			return 0, err
		}
		t = ct
	}
	return t, nil
}

// extreme returns the greatest (dir 1) or least (dir -1) non-NULL value.
func extreme(e *Expr, a []types.Value, dir int) types.Value {
	var best types.Value
	found := false
	for _, v := range a {
		if v.Null {
			continue
		}
		v = castOrNull(v, e.T)
		if !found || types.Compare(v, best)*dir > 0 {
			best, found = v, true
		}
	}
	if !found {
		return types.NullValue(e.T)
	}
	return best
}

func runeIndex(s, sub string) int64 {
	i := strings.Index(s, sub)
	if i < 0 {
		return 0
	}
	return int64(len([]rune(s[:i]))) + 1
}

func pad(a []types.Value, left bool) string {
	s, n := []rune(a[0].String()), int(ival(a[1]))
	fill := []rune(" ")
	if len(a) == 3 {
		fill = []rune(a[2].String())
	}
	if n <= len(s) {
		return string(s[:max(0, n)])
	}
	if len(fill) == 0 {
		return string(s)
	}
	p := make([]rune, 0, n-len(s))
	for i := 0; len(p) < n-len(s); i++ {
		p = append(p, fill[i%len(fill)])
	}
	if left {
		return string(p) + string(s)
	}
	return string(s) + string(p)
}

func trimSet(a []types.Value) string {
	if len(a) == 2 {
		return a[1].String()
	}
	return " "
}

func regex(v types.Value) *regexp.Regexp {
	r, err := regexp.Compile(v.String())
	if err != nil {
		panic(RuntimeError("invalid regular expression: " + err.Error()))
	}
	return r
}

// pgReplacement converts \1 back-references to Go's ${1}.
func pgReplacement(s string) string {
	var sb strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9' {
			sb.WriteString("${" + string(s[i+1]) + "}")
			i++
			continue
		}
		if s[i] == '$' {
			sb.WriteString("$$")
			continue
		}
		sb.WriteByte(s[i])
	}
	return sb.String()
}

func loadZone(name string) (*time.Location, error) {
	switch strings.ToUpper(name) {
	case "UTC", "GMT", "Z":
		return time.UTC, nil
	}
	return time.LoadLocation(name)
}

func weekday(s string) (int, bool) {
	s = strings.ToLower(strings.TrimSpace(s))
	for i, d := range []string{"sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"} {
		if len(s) >= 2 && strings.HasPrefix(d, s) {
			return i, true
		}
	}
	return 0, false
}

func isLastDay(t time.Time) bool { return t.AddDate(0, 0, 1).Day() == 1 }

// ---- date parts ----

func normPart(p string) string {
	switch strings.Trim(p, `'" `) {
	case "millennium", "millennia", "millenniums", "mil", "mils":
		return "millennium"
	case "century", "centuries", "c", "cent", "cents":
		return "century"
	case "decade", "decades", "dec", "decs":
		return "decade"
	case "year", "years", "y", "yr", "yrs", "yy", "yyy", "yyyy":
		return "year"
	case "quarter", "quarters", "qtr", "qtrs", "q":
		return "quarter"
	case "month", "months", "mon", "mons", "mm":
		return "month"
	case "week", "weeks", "w", "wk", "wks", "ww":
		return "week"
	case "dayofweek", "dow", "dw", "weekday":
		return "dow"
	case "dayofyear", "doy", "dy", "yd":
		return "doy"
	case "day", "days", "d", "dd":
		return "day"
	case "hour", "hours", "h", "hr", "hrs", "hh":
		return "hour"
	case "minute", "minutes", "m", "min", "mins", "mi":
		return "minute"
	case "second", "seconds", "s", "sec", "secs":
		return "second"
	case "millisecond", "milliseconds", "ms", "msec", "msecs", "msecond", "mseconds", "millisec", "millisecs", "millisecon":
		return "millisecond"
	case "microsecond", "microseconds", "microsec", "microsecs", "microsecond_", "usec", "usecs", "us", "usecond", "useconds":
		return "microsecond"
	case "epoch":
		return "epoch"
	case "isoyear":
		return "isoyear"
	}
	return p
}

var partMicros = map[string]int64{
	"week": 7 * types.MicrosPerDay, "day": types.MicrosPerDay, "hour": 3600 * types.MicrosPerSecond,
	"minute": 60 * types.MicrosPerSecond, "second": types.MicrosPerSecond, "millisecond": 1000, "microsecond": 1,
}

var partMonths = map[string]int64{"millennium": 12000, "century": 1200, "decade": 120, "year": 12, "quarter": 3, "month": 1}

// AddPart adds n units of part to a timestamp (month arithmetic clamps to
// the end of the month, as Redshift DATEADD does).
func AddPart(part string, n, us int64) (int64, error) {
	p := normPart(part)
	if m, ok := partMonths[p]; ok {
		t := types.MicrosToTime(us)
		total := int64(t.Year())*12 + int64(t.Month()-1) + n*m
		y, mo := int(types.FloorDiv(total, 12)), time.Month(total-types.FloorDiv(total, 12)*12+1)
		last := time.Date(y, mo+1, 0, 0, 0, 0, 0, time.UTC).Day()
		d := min(t.Day(), last)
		r := time.Date(y, mo, d, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
		return types.TimeToMicros(r), nil
	}
	if u, ok := partMicros[p]; ok {
		return us + n*u, nil
	}
	return 0, fmt.Errorf("unsupported date part %q", part)
}

// TruncPart truncates a timestamp to part.
func TruncPart(part string, us int64) (int64, error) {
	p := normPart(part)
	t := types.MicrosToTime(us)
	var r time.Time
	switch p {
	case "millennium":
		r = time.Date((t.Year()-1)/1000*1000+1, 1, 1, 0, 0, 0, 0, time.UTC)
	case "century":
		r = time.Date((t.Year()-1)/100*100+1, 1, 1, 0, 0, 0, 0, time.UTC)
	case "decade":
		r = time.Date(t.Year()/10*10, 1, 1, 0, 0, 0, 0, time.UTC)
	case "year":
		r = time.Date(t.Year(), 1, 1, 0, 0, 0, 0, time.UTC)
	case "quarter":
		r = time.Date(t.Year(), (t.Month()-1)/3*3+1, 1, 0, 0, 0, 0, time.UTC)
	case "month":
		r = time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
	case "week": // ISO weeks start on Monday
		d := types.FloorDiv(us, types.MicrosPerDay)
		wd := (int64(t.Weekday()) + 6) % 7
		return (d - wd) * types.MicrosPerDay, nil
	default:
		u, ok := partMicros[p]
		if !ok {
			return 0, fmt.Errorf("unsupported date part %q", part)
		}
		return types.FloorDiv(us, u) * u, nil
	}
	return types.TimeToMicros(r), nil
}

// DiffPart counts the part boundaries between x and y (y - x).
func DiffPart(part string, x, y int64) (int64, error) {
	p := normPart(part)
	if m, ok := partMonths[p]; ok {
		tx, ty := types.MicrosToTime(x), types.MicrosToTime(y)
		mx := int64(tx.Year())*12 + int64(tx.Month()-1)
		my := int64(ty.Year())*12 + int64(ty.Month()-1)
		if p == "month" {
			return my - mx, nil
		}
		return types.FloorDiv(my, m) - types.FloorDiv(mx, m), nil
	}
	if p == "week" {
		a, _ := TruncPart("week", x)
		b, _ := TruncPart("week", y)
		return (b - a) / (7 * types.MicrosPerDay), nil
	}
	u, ok := partMicros[p]
	if !ok {
		return 0, fmt.Errorf("unsupported date part %q", part)
	}
	return types.FloorDiv(y, u) - types.FloorDiv(x, u), nil
}

// ExtractPart returns a field of a timestamp.
func ExtractPart(p string, us int64) (int64, error) {
	t := types.MicrosToTime(us)
	switch normPart(p) {
	case "millennium":
		return int64((t.Year()-1)/1000 + 1), nil
	case "century":
		return int64((t.Year()-1)/100 + 1), nil
	case "decade":
		return int64(t.Year() / 10), nil
	case "year":
		return int64(t.Year()), nil
	case "isoyear":
		y, _ := t.ISOWeek()
		return int64(y), nil
	case "quarter":
		return int64((t.Month()-1)/3 + 1), nil
	case "month":
		return int64(t.Month()), nil
	case "week":
		_, w := t.ISOWeek()
		return int64(w), nil
	case "day":
		return int64(t.Day()), nil
	case "dow":
		return int64(t.Weekday()), nil
	case "doy":
		return int64(t.YearDay()), nil
	case "hour":
		return int64(t.Hour()), nil
	case "minute":
		return int64(t.Minute()), nil
	case "second":
		return int64(t.Second()), nil
	case "millisecond":
		return int64(t.Second())*1000 + int64(t.Nanosecond()/1e6), nil
	case "microsecond":
		return int64(t.Second())*1e6 + int64(t.Nanosecond()/1e3), nil
	}
	return 0, fmt.Errorf("unsupported date part %q", p)
}

// ParseInterval parses an interval literal ('1 day', '2 hours 30 minutes',
// '3 mons', '01:30:00', '1 year 2 months') into months and microseconds.
func ParseInterval(s string) (months, micros int64, err error) {
	f := strings.Fields(strings.ToLower(strings.TrimSpace(s)))
	neg := false
	for i := 0; i < len(f); i++ {
		w := f[i]
		if w == "ago" {
			neg = true
			continue
		}
		if strings.Contains(w, ":") {
			parts := strings.Split(w, ":")
			sign := int64(1)
			if strings.HasPrefix(parts[0], "-") {
				sign, parts[0] = -1, parts[0][1:]
			}
			var tot float64
			mult := []float64{3600, 60, 1}
			for k, p := range parts {
				if k >= 3 {
					break
				}
				v, e := strconv.ParseFloat(p, 64)
				if e != nil {
					return 0, 0, fmt.Errorf("invalid interval %q", s)
				}
				tot += v * mult[k]
			}
			micros += sign * int64(math.Round(tot*1e6))
			continue
		}
		n, e := strconv.ParseFloat(w, 64)
		unit := ""
		if e != nil {
			// "1day" or a bare unit ("day" = 1 day)
			j := strings.IndexFunc(w, func(r rune) bool { return unicode.IsLetter(r) })
			if j <= 0 {
				if j == 0 {
					n, unit = 1, w
				} else {
					return 0, 0, fmt.Errorf("invalid interval %q", s)
				}
			} else {
				if n, e = strconv.ParseFloat(w[:j], 64); e != nil {
					return 0, 0, fmt.Errorf("invalid interval %q", s)
				}
				unit = w[j:]
			}
		} else if i+1 < len(f) {
			i++
			unit = f[i]
		} else {
			unit = "second"
		}
		p := normPart(strings.TrimSuffix(unit, ","))
		if m, ok := partMonths[p]; ok {
			months += int64(math.Round(n * float64(m)))
		} else if u, ok := partMicros[p]; ok {
			micros += int64(math.Round(n * float64(u)))
		} else {
			return 0, 0, fmt.Errorf("invalid interval unit %q", unit)
		}
	}
	if neg {
		months, micros = -months, -micros
	}
	return months, micros, nil
}

// FormatInterval renders a microsecond duration like PostgreSQL.
func FormatInterval(us int64) string {
	sign := ""
	if us < 0 {
		sign, us = "-", -us
	}
	days := us / types.MicrosPerDay
	rest := us % types.MicrosPerDay
	h, m := rest/3600e6, rest/60e6%60
	sec := float64(rest%60e6) / 1e6
	out := ""
	if days > 0 {
		out = fmt.Sprintf("%s%d days ", sign, days)
		if days == 1 {
			out = fmt.Sprintf("%s1 day ", sign)
		}
		sign = ""
	}
	ss := strconv.FormatFloat(sec, 'f', -1, 64)
	if sec < 10 {
		ss = "0" + ss
	}
	return out + fmt.Sprintf("%s%02d:%02d:%s", sign, h, m, ss)
}

// ---- TO_CHAR / TO_DATE formats ----

var fmtTokens = []string{"HH24", "HH12", "MONTH", "Month", "month", "YYYY", "IYYY", "DDD", "MON", "Mon", "mon", "DAY", "Day", "day",
	"YYY", "MS", "US", "AM", "PM", "am", "pm", "A.M.", "P.M.", "HH", "MI", "SS", "YY", "MM", "DD", "DY", "Dy", "dy", "WW", "IW", "Q", "D", "Y", "FM", "TZ", "tz"}

// FormatTime implements TO_CHAR for timestamps.
func FormatTime(t time.Time, f string) string {
	var sb strings.Builder
	for i := 0; i < len(f); {
		if f[i] == '"' {
			j := strings.IndexByte(f[i+1:], '"')
			if j < 0 {
				sb.WriteString(f[i+1:])
				break
			}
			sb.WriteString(f[i+1 : i+1+j])
			i += j + 2
			continue
		}
		matched := ""
		for _, tok := range fmtTokens {
			if strings.HasPrefix(f[i:], tok) {
				matched = tok
				break
			}
		}
		if matched == "" {
			sb.WriteByte(f[i])
			i++
			continue
		}
		i += len(matched)
		h12 := t.Hour() % 12
		if h12 == 0 {
			h12 = 12
		}
		switch matched {
		case "FM", "TZ", "tz":
		case "HH24":
			fmt.Fprintf(&sb, "%02d", t.Hour())
		case "HH12", "HH":
			fmt.Fprintf(&sb, "%02d", h12)
		case "MI":
			fmt.Fprintf(&sb, "%02d", t.Minute())
		case "SS":
			fmt.Fprintf(&sb, "%02d", t.Second())
		case "MS":
			fmt.Fprintf(&sb, "%03d", t.Nanosecond()/1e6)
		case "US":
			fmt.Fprintf(&sb, "%06d", t.Nanosecond()/1e3)
		case "AM", "PM", "A.M.", "P.M.", "am", "pm":
			ap := "AM"
			if t.Hour() >= 12 {
				ap = "PM"
			}
			if strings.Contains(matched, ".") {
				ap = ap[:1] + "." + ap[1:] + "."
			}
			if matched == "am" || matched == "pm" {
				ap = strings.ToLower(ap)
			}
			sb.WriteString(ap)
		case "YYYY":
			fmt.Fprintf(&sb, "%04d", t.Year())
		case "IYYY":
			y, _ := t.ISOWeek()
			fmt.Fprintf(&sb, "%04d", y)
		case "YYY":
			fmt.Fprintf(&sb, "%03d", t.Year()%1000)
		case "YY":
			fmt.Fprintf(&sb, "%02d", t.Year()%100)
		case "Y":
			fmt.Fprintf(&sb, "%d", t.Year()%10)
		case "MONTH":
			fmt.Fprintf(&sb, "%-9s", strings.ToUpper(t.Month().String()))
		case "Month":
			fmt.Fprintf(&sb, "%-9s", t.Month().String())
		case "month":
			fmt.Fprintf(&sb, "%-9s", strings.ToLower(t.Month().String()))
		case "MON":
			sb.WriteString(strings.ToUpper(t.Month().String()[:3]))
		case "Mon":
			sb.WriteString(t.Month().String()[:3])
		case "mon":
			sb.WriteString(strings.ToLower(t.Month().String()[:3]))
		case "MM":
			fmt.Fprintf(&sb, "%02d", int(t.Month()))
		case "DDD":
			fmt.Fprintf(&sb, "%03d", t.YearDay())
		case "DD":
			fmt.Fprintf(&sb, "%02d", t.Day())
		case "D":
			fmt.Fprintf(&sb, "%d", int(t.Weekday())+1)
		case "DAY":
			fmt.Fprintf(&sb, "%-9s", strings.ToUpper(t.Weekday().String()))
		case "Day":
			fmt.Fprintf(&sb, "%-9s", t.Weekday().String())
		case "day":
			fmt.Fprintf(&sb, "%-9s", strings.ToLower(t.Weekday().String()))
		case "DY":
			sb.WriteString(strings.ToUpper(t.Weekday().String()[:3]))
		case "Dy":
			sb.WriteString(t.Weekday().String()[:3])
		case "dy":
			sb.WriteString(strings.ToLower(t.Weekday().String()[:3]))
		case "WW":
			fmt.Fprintf(&sb, "%02d", (t.YearDay()-1)/7+1)
		case "IW":
			_, w := t.ISOWeek()
			fmt.Fprintf(&sb, "%02d", w)
		case "Q":
			fmt.Fprintf(&sb, "%d", (int(t.Month())-1)/3+1)
		}
	}
	return sb.String()
}

// goLayout converts a TO_DATE format to a Go time layout.
func goLayout(f string) string {
	r := strings.NewReplacer("YYYY", "2006", "HH24", "15", "HH12", "03", "MONTH", "January", "Month", "January", "MON", "Jan", "Mon", "Jan",
		"MM", "01", "DD", "02", "HH", "03", "MI", "04", "SS", "05", "YY", "06", "AM", "PM", "PM", "PM", "US", "000000", "MS", "000", "FM", "")
	return r.Replace(f)
}

func parseWithFormat(a []types.Value) (int64, error) {
	s := strings.TrimSpace(a[0].String())
	if len(a) == 1 || a[0].Type.IsTemporal() {
		if us, ok := toMicros(a[0]); ok {
			return us, nil
		}
		return types.ParseTimestamp(s)
	}
	layout := goLayout(a[1].String())
	if t, err := time.Parse(layout, s); err == nil {
		return types.TimeToMicros(t), nil
	}
	if us, err := types.ParseTimestamp(s); err == nil {
		return us, nil
	}
	return 0, fmt.Errorf("invalid value %q for format %q", s, a[1].String())
}

// formatNumber implements TO_CHAR for numbers with 9/0 . , patterns.
func formatNumber(x float64, f string) string {
	f = strings.ReplaceAll(strings.ReplaceAll(f, "FM", ""), "fm", "")
	dec := 0
	if i := strings.IndexAny(f, ".D"); i >= 0 {
		dec = len(strings.Trim(f[i+1:], "9 0")) // fallback
		dec = strings.Count(f[i+1:], "9") + strings.Count(f[i+1:], "0")
	}
	s := strconv.FormatFloat(math.Abs(x), 'f', dec, 64)
	intPart, frac, _ := strings.Cut(s, ".")
	if strings.Contains(f, ",") || strings.Contains(f, "G") {
		var sb strings.Builder
		for i, c := range intPart {
			if i > 0 && (len(intPart)-i)%3 == 0 {
				sb.WriteByte(',')
			}
			sb.WriteRune(c)
		}
		intPart = sb.String()
	}
	zeros := strings.Count(strings.Split(strings.ReplaceAll(f, ",", ""), ".")[0], "0")
	for len(strings.ReplaceAll(intPart, ",", "")) < zeros {
		intPart = "0" + intPart
	}
	out := intPart
	if frac != "" {
		out += "." + frac
	}
	if x < 0 {
		out = "-" + out
	}
	return out
}

// ---- JSON helpers ----

func compactJSON(s string) string {
	var sb strings.Builder
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return s
	}
	b, err := json.Marshal(v)
	if err != nil {
		return s
	}
	sb.Write(b)
	return sb.String()
}

func jsonTypeof(js string) string {
	js = strings.TrimSpace(js)
	if js == "" || js == "null" {
		return "null"
	}
	switch js[0] {
	case '{':
		return "object"
	case '[':
		return "array"
	case '"':
		return "string"
	case 't', 'f':
		return "boolean"
	}
	return "number"
}

// navigate follows field names / array indexes through JSON text.
func navigate(js string, steps []types.Value) types.Value {
	cur := json.RawMessage(js)
	for _, st := range steps {
		if st.Null {
			return types.NullValue(types.Super)
		}
		cur = json.RawMessage(strings.TrimSpace(string(cur)))
		if len(cur) == 0 {
			return types.NullValue(types.Super)
		}
		switch {
		case st.Type == types.Int64 || st.Type == types.Float64:
			var arr []json.RawMessage
			if json.Unmarshal(cur, &arr) != nil {
				return types.NullValue(types.Super)
			}
			i := ival(st)
			if i < 0 || i >= int64(len(arr)) {
				return types.NullValue(types.Super)
			}
			cur = arr[i]
		default:
			var obj map[string]json.RawMessage
			if json.Unmarshal(cur, &obj) != nil {
				return types.NullValue(types.Super)
			}
			key := st.String()
			v, ok := obj[key]
			if !ok {
				for k, x := range obj {
					if strings.EqualFold(k, key) {
						v, ok = x, true
						break
					}
				}
			}
			if !ok {
				return types.NullValue(types.Super)
			}
			cur = v
		}
	}
	s := strings.TrimSpace(string(cur))
	if s == "null" {
		return types.NullValue(types.Super)
	}
	return types.SuperValue(s)
}

func superToText(v types.Value) types.Value {
	if v.Null {
		return types.NullValue(types.String)
	}
	sc := types.SuperScalar(v.S)
	if sc.Null {
		return types.NullValue(types.String)
	}
	if sc.Type == types.Super {
		return types.StringValue(sc.S)
	}
	return types.StringValue(sc.String())
}

// ---- type OIDs (catalog) ----

// TypeOID returns the PostgreSQL type OID used for t on the wire and in
// pg_catalog.
func TypeOID(t types.Type) int64 {
	if t.IsDecimal() {
		return 1700
	}
	switch t {
	case types.Int64:
		return 20
	case types.Float64:
		return 701
	case types.String, types.Unknown:
		return 1043
	case types.Bool:
		return 16
	case types.Date:
		return 1082
	case types.Timestamp:
		return 1114
	case types.Super:
		return 4000
	}
	return 25
}

// TypeNameByOID is format_type().
func TypeNameByOID(oid int64) string {
	switch oid {
	case 16:
		return "boolean"
	case 20:
		return "bigint"
	case 21:
		return "smallint"
	case 23:
		return "integer"
	case 25:
		return "text"
	case 700:
		return "real"
	case 701:
		return "double precision"
	case 1042:
		return "character"
	case 1043:
		return "character varying"
	case 1082:
		return "date"
	case 1114:
		return "timestamp without time zone"
	case 1184:
		return "timestamp with time zone"
	case 1700:
		return "numeric"
	case 1083:
		return "time without time zone"
	case 1266:
		return "time with time zone"
	case 4000:
		return "super"
	case 6551:
		return "varbyte"
	case 3000:
		return "geometry"
	case 2935:
		return "hllsketch"
	}
	return "unknown"
}
