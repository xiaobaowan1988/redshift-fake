// Package types defines column types, scalar values, comparison and hashing
// shared by every layer of the engine.
package types

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Type is a column's logical type. Decimal(p, s) types carry their
// precision and scale in the upper bits (see decimal.go).
type Type uint16

const (
	Unknown Type = iota
	Int64
	Float64
	String
	Bool // stored as int64 0/1
	// Date is days since 1970-01-01, Timestamp microseconds since the
	// epoch (UTC); both are stored like Int64. Super is a semi-structured
	// value stored as its JSON text, like String.
	Date
	Timestamp
	Super
)

// Phys returns the physical representation of t: Date and Timestamp are
// Int64, Super is String.
func (t Type) Phys() Type {
	switch t {
	case Date, Timestamp:
		return Int64
	case Super:
		return String
	}
	if t.IsDecimal() {
		return String
	}
	return t
}

// IsTemporal reports whether t is Date or Timestamp.
func (t Type) IsTemporal() bool { return t == Date || t == Timestamp }

func (t Type) String() string {
	if t.IsDecimal() {
		return fmt.Sprintf("numeric(%d,%d)", t.Prec(), t.Scale())
	}
	switch t {
	case Int64:
		return "int64"
	case Float64:
		return "float64"
	case String:
		return "string"
	case Bool:
		return "bool"
	case Date:
		return "date"
	case Timestamp:
		return "timestamp"
	case Super:
		return "super"
	}
	return "unknown"
}

// SQLName is the PostgreSQL/Redshift name of t.
func (t Type) SQLName() string {
	if t.IsDecimal() {
		return fmt.Sprintf("numeric(%d,%d)", t.Prec(), t.Scale())
	}
	switch t {
	case Int64:
		return "bigint"
	case Float64:
		return "double precision"
	case String:
		return "character varying"
	case Bool:
		return "boolean"
	case Date:
		return "date"
	case Timestamp:
		return "timestamp without time zone"
	case Super:
		return "super"
	}
	return "unknown"
}

// IsNumeric reports whether t is Int64, Float64 or a decimal.
func (t Type) IsNumeric() bool { return t == Int64 || t == Float64 || t.IsDecimal() }

// ParseType parses SQL type names.
func ParseType(s string) (Type, error) {
	ls := strings.ToLower(strings.TrimSpace(s))
	if name, mods, ok := strings.Cut(ls, "("); ok && (strings.HasPrefix(name, "numeric") || strings.HasPrefix(name, "decimal")) {
		// numeric(p[,s])
		ps := strings.Split(strings.TrimSuffix(mods, ")"), ",")
		p, err := strconv.Atoi(strings.TrimSpace(ps[0]))
		sc := 0
		if err == nil && len(ps) > 1 {
			sc, err = strconv.Atoi(strings.TrimSpace(ps[1]))
		}
		if err != nil || p < 1 || p > MaxDecimalPrecision || sc < 0 || sc > p {
			return Unknown, fmt.Errorf("invalid type %q", s)
		}
		return Decimal(p, sc), nil
	}
	switch ls {
	case "decimal", "numeric":
		return Decimal(DefaultNumPrec, 0), nil
	case "int64", "int", "integer", "bigint", "smallint", "int8", "int4", "int2", "oid", "xid", "regproc", "regtype", "regclass_oid":
		return Int64, nil
	case "float64", "float", "double", "double precision", "real", "float8", "float4":
		return Float64, nil
	case "string", "varchar", "text", "char", "character", "bpchar", "name", "character varying", "nvarchar", "nchar",
		// TIME / TIMETZ are kept as 'HH:MM:SS' text; VARBYTE as hexadecimal text
		"time", "timetz", "time without time zone", "time with time zone", "varbyte", "varbinary", "binary varying", "bytea",
		// HLLSKETCH as its JSON text, GEOMETRY / GEOGRAPHY as hexadecimal EWKB
		"hllsketch", "geometry", "geography":
		return String, nil
	case "bool", "boolean":
		return Bool, nil
	case "date":
		return Date, nil
	case "timestamp", "timestamp without time zone", "timestamptz", "timestamp with time zone", "datetime":
		return Timestamp, nil
	case "super", "json", "jsonb":
		return Super, nil
	}
	return Unknown, fmt.Errorf("unknown type %q", s)
}

// Column describes one column of a table or intermediate result.
type Column struct {
	Name string `json:"name"`
	Type Type   `json:"type"`
	// Decl is the declared type of a table column (see DeclType); empty
	// for computed columns.
	Decl string `json:"decl,omitempty"`
}

// Schema is an ordered list of columns.
type Schema struct {
	Cols []Column `json:"cols"`
}

// Index returns the position of the named column (case-insensitive) or -1.
func (s *Schema) Index(name string) int {
	for i, c := range s.Cols {
		if strings.EqualFold(c.Name, name) {
			return i
		}
	}
	return -1
}

// Value is a single, possibly NULL, scalar.
type Value struct {
	Type Type    `json:"t"`
	Null bool    `json:"n,omitempty"`
	I    int64   `json:"i,omitempty"`
	F    float64 `json:"f,omitempty"`
	S    string  `json:"s,omitempty"`
}

func NullValue(t Type) Value     { return Value{Type: t, Null: true} }
func IntValue(i int64) Value     { return Value{Type: Int64, I: i} }
func FloatValue(f float64) Value { return Value{Type: Float64, F: f} }
func StringValue(s string) Value { return Value{Type: String, S: s} }
func DateValue(d int64) Value    { return Value{Type: Date, I: d} }
func TimestampValue(us int64) Value {
	return Value{Type: Timestamp, I: us}
}
func SuperValue(js string) Value { return Value{Type: Super, S: js} }
func BoolValue(b bool) Value {
	if b {
		return Value{Type: Bool, I: 1}
	}
	return Value{Type: Bool}
}

// AsFloat converts a numeric value to float64.
func (v Value) AsFloat() float64 {
	if v.Type == Float64 {
		return v.F
	}
	if v.Type.IsDecimal() {
		return DecimalFloat(v)
	}
	return float64(v.I)
}

// True reports whether v is a non-NULL true boolean.
func (v Value) True() bool { return !v.Null && v.I != 0 }

func (v Value) String() string {
	if v.Null {
		return "NULL"
	}
	if v.Type.IsDecimal() {
		if i, ok := DecodeDecimal64(v.S); ok && v.Type.Scale() == 0 {
			return strconv.FormatInt(i, 10)
		}
		return FormatDecimal(DecodeDecimal(v.S), v.Type.Scale())
	}
	switch v.Type {
	case Int64:
		return strconv.FormatInt(v.I, 10)
	case Float64:
		return strconv.FormatFloat(v.F, 'f', -1, 64)
	case String, Super:
		return v.S
	case Bool:
		if v.I != 0 {
			return "true"
		}
		return "false"
	case Date:
		return FormatDate(v.I)
	case Timestamp:
		return FormatTimestamp(v.I)
	}
	return "?"
}

// SQL renders v as a SQL literal.
func (v Value) SQL() string {
	if v.Null {
		return "NULL"
	}
	if v.Type.IsDecimal() {
		return v.String() // a numeric literal
	}
	switch v.Type {
	case String:
		return "'" + strings.ReplaceAll(v.S, "'", "''") + "'"
	case Date, Timestamp, Super:
		return v.Type.String() + " '" + strings.ReplaceAll(v.String(), "'", "''") + "'"
	}
	if v.Type == Float64 && v.F == math.Trunc(v.F) && math.Abs(v.F) < 1e15 {
		return strconv.FormatFloat(v.F, 'f', 1, 64)
	}
	return v.String()
}

// ParseValue parses s as a value of type t.
func ParseValue(t Type, s string) (Value, error) {
	if t.IsDecimal() {
		return castDecimal(StringValue(s), t)
	}
	switch t {
	case Int64:
		i, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return Value{}, err
		}
		return IntValue(i), nil
	case Float64:
		f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return Value{}, err
		}
		return FloatValue(f), nil
	case String:
		return StringValue(s), nil
	case Bool:
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "true", "t", "1", "yes":
			return BoolValue(true), nil
		case "false", "f", "0", "no":
			return BoolValue(false), nil
		}
		return Value{}, fmt.Errorf("bad boolean %q", s)
	case Date:
		d, err := ParseDate(s)
		if err != nil {
			return Value{}, err
		}
		return DateValue(d), nil
	case Timestamp:
		us, err := ParseTimestamp(s)
		if err != nil {
			return Value{}, err
		}
		return TimestampValue(us), nil
	case Super:
		return SuperValue(s), nil
	}
	return Value{}, fmt.Errorf("cannot parse type %v", t)
}

// Cast converts v to type t (numeric widening/narrowing, to string).
func Cast(v Value, t Type) (Value, error) {
	if v.Type == t {
		return v, nil
	}
	if v.Null {
		return NullValue(t), nil
	}
	if v.Type == Super && t != Super {
		// a scalar SUPER value converts through its JSON scalar
		return CastSuper(v, t)
	}
	if t.IsDecimal() {
		return castDecimal(v, t)
	}
	if v.Type.IsDecimal() {
		return castFromDecimal(v, t)
	}
	switch t {
	case Float64:
		if v.Type == Int64 || v.Type == Bool {
			return FloatValue(float64(v.I)), nil
		}
	case Int64:
		switch v.Type {
		case Float64:
			return IntValue(int64(v.F)), nil
		case Bool:
			return IntValue(v.I), nil
		}
	case String:
		return StringValue(v.String()), nil
	case Bool:
		if v.Type == Int64 {
			return BoolValue(v.I != 0), nil
		}
	case Date:
		if v.Type == Timestamp {
			return DateValue(floorDiv(v.I, MicrosPerDay)), nil
		}
	case Timestamp:
		if v.Type == Date {
			return TimestampValue(v.I * MicrosPerDay), nil
		}
	case Super:
		return SuperValue(SuperText(v)), nil
	}
	if v.Type == String {
		return ParseValue(t, v.S)
	}
	return Value{}, fmt.Errorf("cannot cast %v to %v", v.Type, t)
}

// Compare orders two values. Numeric types compare numerically; NULL sorts
// first.
func Compare(a, b Value) int {
	if a.Null || b.Null {
		switch {
		case a.Null && b.Null:
			return 0
		case a.Null:
			return -1
		default:
			return 1
		}
	}
	if a.Type.IsDecimal() || b.Type.IsDecimal() {
		return CompareDecimal(a, b)
	}
	if a.Type.Phys() == String || b.Type.Phys() == String {
		return strings.Compare(a.S, b.S)
	}
	if a.Type == Float64 || b.Type == Float64 {
		return CmpFloat(a.AsFloat(), b.AsFloat())
	}
	return CmpInt(a.I, b.I)
}

// OrderCompare orders a against b for ORDER BY: desc reverses the value
// order; nullsFirst puts NULLs before every value (otherwise after).
func OrderCompare(a, b Value, desc, nullsFirst bool) int {
	if a.Null || b.Null {
		switch {
		case a.Null && b.Null:
			return 0
		case a.Null == nullsFirst:
			return -1
		default:
			return 1
		}
	}
	c := Compare(a, b)
	if desc {
		return -c
	}
	return c
}

func CmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func CmpFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// ---- hashing (used for DISTKEY buckets, shuffles, joins, group-by) ----

var seed = maphash.MakeSeed()

// Mix is a 64-bit finalizer (splitmix64).
func Mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// HashInt hashes an int64 (Bool uses this too).
func HashInt(i int64) uint64 { return Mix(uint64(i) + 0x9e3779b97f4a7c15) }

// HashFloat hashes a float64; -0 and +0 hash alike.
func HashFloat(f float64) uint64 {
	if f == 0 {
		f = 0
	}
	return Mix(math.Float64bits(f) ^ 0x5bd1e995)
}

// HashBytes hashes a string's bytes with a process-independent function
// (FNV-1a + mix) so every node in a cluster agrees.
func HashBytes(b []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return Mix(h)
}

// HashNull is the hash of NULL.
const HashNull uint64 = 0x2545f4914f6cdd1d

// HashValue hashes v consistently with the vectorized hash kernels.
func HashValue(v Value) uint64 {
	if v.Null {
		return HashNull
	}
	switch v.Type.Phys() {
	case Float64:
		return HashFloat(v.F)
	case String:
		return HashBytes([]byte(v.S))
	default:
		return HashInt(v.I)
	}
}

// CombineHash folds a column hash into a running multi-column hash.
func CombineHash(h, k uint64) uint64 { return Mix(h*31 + k) }

// LocalHash hashes bytes with a per-process seed (only for in-memory maps).
func LocalHash(b []byte) uint64 { return maphash.Bytes(seed, b) }

// AppendKey appends a self-delimiting binary encoding of v (for hash keys).
func AppendKey(b []byte, v Value) []byte {
	if v.Null {
		return append(b, 0)
	}
	b = append(b, 1)
	switch v.Type.Phys() {
	case Float64:
		f := v.F
		if f == 0 {
			f = 0
		}
		return binary.LittleEndian.AppendUint64(b, math.Float64bits(f))
	case String:
		b = binary.LittleEndian.AppendUint32(b, uint32(len(v.S)))
		return append(b, v.S...)
	default:
		return binary.LittleEndian.AppendUint64(b, uint64(v.I))
	}
}

// ---- results ----

// Result is a materialized query result.
type Result struct {
	Columns []Column  `json:"columns"`
	Rows    [][]Value `json:"rows"`
	// Message is set for statements that return no rows (DDL/DML).
	Message string `json:"message,omitempty"`
}

// Names returns the column names.
func (r *Result) Names() []string {
	n := make([]string, len(r.Columns))
	for i, c := range r.Columns {
		n[i] = c.Name
	}
	return n
}

// SortRows orders rows lexicographically.
func SortRows(rows [][]Value) {
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		for k := range a {
			if c := Compare(a[k], b[k]); c != 0 {
				return c < 0
			}
		}
		return false
	})
}

// Equal compares two results row by row, allowing a relative tolerance on
// floats. Callers sort first when order is not significant.
func (r *Result) Equal(o *Result, relEps float64) error {
	if len(r.Columns) != len(o.Columns) {
		return fmt.Errorf("column count %d vs %d", len(r.Columns), len(o.Columns))
	}
	if len(r.Rows) != len(o.Rows) {
		return fmt.Errorf("row count %d vs %d", len(r.Rows), len(o.Rows))
	}
	for i := range r.Rows {
		for j := range r.Rows[i] {
			if err := ValuesClose(r.Rows[i][j], o.Rows[i][j], relEps); err != nil {
				return fmt.Errorf("row %d col %s: %w", i, r.Columns[j].Name, err)
			}
		}
	}
	return nil
}

// ValuesClose compares two values with float tolerance.
func ValuesClose(a, b Value, relEps float64) error {
	if a.Null != b.Null {
		return fmt.Errorf("%v vs %v", a, b)
	}
	if a.Null {
		return nil
	}
	if a.Type == Float64 || b.Type == Float64 {
		x, y := a.AsFloat(), b.AsFloat()
		if math.Abs(x-y) > relEps*math.Max(1, math.Max(math.Abs(x), math.Abs(y))) {
			return fmt.Errorf("%v vs %v", a, b)
		}
		return nil
	}
	if Compare(a, b) != 0 {
		return fmt.Errorf("%v vs %v", a, b)
	}
	return nil
}

// Format renders the result as an aligned text table.
func (r *Result) Format() string {
	if len(r.Columns) == 0 {
		if r.Message != "" {
			return r.Message + "\n"
		}
		return ""
	}
	w := make([]int, len(r.Columns))
	cells := make([][]string, len(r.Rows))
	for j, c := range r.Columns {
		w[j] = len(c.Name)
	}
	for i, row := range r.Rows {
		cells[i] = make([]string, len(row))
		for j, v := range row {
			s := v.String()
			if v.Type == Float64 && !v.Null {
				s = strconv.FormatFloat(v.F, 'f', 2, 64)
			}
			cells[i][j] = s
			w[j] = max(w[j], len(s))
		}
	}
	var sb strings.Builder
	line := func(vals []string) {
		for j, v := range vals {
			if j > 0 {
				sb.WriteString(" | ")
			}
			if j == len(vals)-1 {
				sb.WriteString(v)
			} else {
				fmt.Fprintf(&sb, "%-*s", w[j], v)
			}
		}
		sb.WriteByte('\n')
	}
	line(r.Names())
	for j := range w {
		if j > 0 {
			sb.WriteString("-+-")
		}
		sb.WriteString(strings.Repeat("-", w[j]))
	}
	sb.WriteByte('\n')
	for _, c := range cells {
		line(c)
	}
	fmt.Fprintf(&sb, "(%d rows)\n", len(r.Rows))
	return sb.String()
}
