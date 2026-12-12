package types

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

// Declared column types. A table column keeps the type it was declared
// with (Column.Decl, e.g. "smallint", "numeric(10,2)", "character
// varying(20)") besides its storage type: values written to the column are
// checked and conformed to it (integer ranges, numeric precision and
// scale, REAL precision, character lengths), and the catalog views and the
// wire protocol report it.

// Decl is a parsed declared type.
type Decl struct {
	Kind  string // smallint, integer, bigint, real, double, numeric, varchar, char, varbyte, other
	Prec  int    // numeric precision
	Scale int    // numeric scale
	Len   int    // character / varbyte length in bytes
	Name  string // canonical text
}

// Max lengths and defaults (Redshift).
const (
	MaxVarchar        = 65535
	DefaultVarchar    = 256
	DefaultChar       = 1
	DefaultNumPrec    = 18
	MaxNumPrec        = 38
	DefaultVarbyteLen = 64000
	MaxVarbyteLen     = 1024000
)

// DeclType resolves a declared type name with its modifiers (varchar(20),
// numeric(10,2)) to the storage type and the canonical declared type.
func DeclType(name string, mods []int) (Type, string, error) {
	n := strings.ToLower(strings.Join(strings.Fields(name), " "))
	mod := func(i, def int) int {
		if i < len(mods) {
			return mods[i]
		}
		return def
	}
	switch n {
	case "int2", "smallint":
		return Int64, "smallint", nil
	case "int", "int4", "integer":
		return Int64, "integer", nil
	case "int8", "bigint":
		return Int64, "bigint", nil
	case "float4", "real":
		return Float64, "real", nil
	case "float8", "double", "double precision":
		return Float64, "double precision", nil
	case "float":
		if len(mods) > 0 && mods[0] <= 24 {
			return Float64, "real", nil
		}
		return Float64, "double precision", nil
	case "numeric", "decimal":
		p, s := mod(0, DefaultNumPrec), mod(1, 0)
		if p < 1 || p > MaxNumPrec {
			return Unknown, "", fmt.Errorf("NUMERIC precision %d must be between 1 and %d", p, MaxNumPrec)
		}
		if s < 0 || s > p {
			return Unknown, "", fmt.Errorf("NUMERIC scale %d must be between 0 and precision %d", s, p)
		}
		return Float64, fmt.Sprintf("numeric(%d,%d)", p, s), nil
	case "varchar", "character varying", "nvarchar", "text", "string":
		l := mod(0, DefaultVarchar)
		if l < 1 || l > MaxVarchar {
			return Unknown, "", fmt.Errorf("length for type varchar cannot exceed %d", MaxVarchar)
		}
		return String, fmt.Sprintf("character varying(%d)", l), nil
	case "char", "character", "nchar", "bpchar":
		def := DefaultChar
		if n == "bpchar" {
			def = DefaultVarchar
		}
		l := mod(0, def)
		if l < 1 || l > 4096 {
			return Unknown, "", fmt.Errorf("length for type char cannot exceed 4096")
		}
		return String, fmt.Sprintf("character(%d)", l), nil
	case "varbyte", "varbinary", "binary varying", "bytea":
		l := mod(0, DefaultVarbyteLen)
		if l < 1 || l > MaxVarbyteLen {
			return Unknown, "", fmt.Errorf("length for type varbyte cannot exceed %d", MaxVarbyteLen)
		}
		return String, fmt.Sprintf("varbyte(%d)", l), nil
	case "bool", "boolean":
		return Bool, "boolean", nil
	case "date":
		return Date, "date", nil
	case "timestamp", "timestamp without time zone", "datetime":
		return Timestamp, "timestamp without time zone", nil
	case "timestamptz", "timestamp with time zone":
		return Timestamp, "timestamp with time zone", nil
	case "time", "time without time zone":
		return String, "time without time zone", nil
	case "timetz", "time with time zone":
		return String, "time with time zone", nil
	case "super", "json", "jsonb":
		return Super, "super", nil
	case "hllsketch", "geometry", "geography":
		return String, n, nil
	}
	t, err := ParseType(n)
	if err != nil {
		return Unknown, "", err
	}
	return t, "", nil
}

var declCache sync.Map // string -> Decl

// ParseDecl parses a canonical declared type ("" for none).
func ParseDecl(s string) Decl {
	if d, ok := declCache.Load(s); ok {
		return d.(Decl)
	}
	d := parseDecl(s)
	declCache.Store(s, d)
	return d
}

func parseDecl(s string) Decl {
	d := Decl{Name: s, Kind: "other"}
	base, args, _ := strings.Cut(s, "(")
	var mods []int
	for _, a := range strings.Split(strings.TrimSuffix(args, ")"), ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(a)); err == nil {
			mods = append(mods, n)
		}
	}
	switch strings.TrimSpace(base) {
	case "smallint", "integer", "bigint", "real":
		d.Kind = strings.TrimSpace(base)
	case "double precision":
		d.Kind = "double"
	case "numeric":
		d.Kind, d.Prec, d.Scale = "numeric", DefaultNumPrec, 0
		if len(mods) > 0 {
			d.Prec = mods[0]
		}
		if len(mods) > 1 {
			d.Scale = mods[1]
		}
	case "character varying":
		d.Kind, d.Len = "varchar", DefaultVarchar
		if len(mods) > 0 {
			d.Len = mods[0]
		}
	case "character":
		d.Kind, d.Len = "char", DefaultChar
		if len(mods) > 0 {
			d.Len = mods[0]
		}
	case "varbyte":
		d.Kind, d.Len = "varbyte", DefaultVarbyteLen
		if len(mods) > 0 {
			d.Len = mods[0]
		}
	}
	return d
}

// Active reports whether values need checking against d.
func (d Decl) Active() bool {
	switch d.Kind {
	case "smallint", "integer", "real", "numeric", "varchar", "char", "varbyte":
		return true
	}
	return false
}

// Conform checks v against the declared type and returns the stored value
// (numeric rounded to its scale, real to single precision, char without
// trailing blanks). truncate cuts strings that are too long (COPY
// TRUNCATECOLUMNS) instead of failing.
func (d Decl) Conform(v Value, truncate bool) (Value, error) {
	if v.Null {
		return v, nil
	}
	switch d.Kind {
	case "smallint":
		if v.I < math.MinInt16 || v.I > math.MaxInt16 {
			return v, fmt.Errorf("value %d is out of range for type smallint", v.I)
		}
	case "integer":
		if v.I < math.MinInt32 || v.I > math.MaxInt32 {
			return v, fmt.Errorf("value %d is out of range for type integer", v.I)
		}
	case "real":
		if !math.IsInf(v.F, 0) && !math.IsNaN(v.F) {
			f := float32(v.F)
			if math.IsInf(float64(f), 0) {
				return v, fmt.Errorf("value out of range: overflow for type real")
			}
			v.F = float64(f)
		}
	case "numeric":
		if math.IsNaN(v.F) || math.IsInf(v.F, 0) {
			return v, fmt.Errorf("numeric field overflow: cannot store %v in %s", v.F, d.Name)
		}
		p := math.Pow10(d.Scale)
		r := math.Round(v.F*p) / p
		if math.Abs(r) >= math.Pow10(d.Prec-d.Scale) {
			return v, fmt.Errorf("Numeric data overflow (result precision): %s cannot hold %s", d.Name, strconv.FormatFloat(v.F, 'f', -1, 64))
		}
		if r == 0 {
			r = 0 // no negative zero
		}
		v.F = r
	case "varchar", "varbyte", "char":
		s := v.S
		if d.Kind == "char" {
			s = strings.TrimRight(s, " ")
			if strings.IndexFunc(s, func(r rune) bool { return r >= utf8.RuneSelf }) >= 0 {
				return v, fmt.Errorf("value for domain character(%d) violated: CHAR columns accept only single-byte characters", d.Len)
			}
		}
		n := len(s)
		if d.Kind == "varbyte" {
			n = len(s) / 2 // stored as hexadecimal text
		}
		if n > d.Len {
			switch {
			case d.Kind == "varbyte":
				if !truncate {
					return v, fmt.Errorf("value too long for type %s", d.Name)
				}
				s = s[:2*d.Len]
			case strings.TrimRight(s[d.Len:], " ") == "":
				s = s[:d.Len] // only blanks over the length
			case truncate:
				s = s[:d.Len]
				for len(s) > 0 && !utf8.ValidString(s) {
					s = s[:len(s)-1]
				}
			default:
				return v, fmt.Errorf("value too long for type %s", d.Name)
			}
		}
		v.S = s
	}
	return v, nil
}

// SQLType is the type a column reports: its declared type, else the
// storage type's name.
func (c Column) SQLType() string {
	if c.Decl != "" {
		return c.Decl
	}
	return c.Type.SQLName()
}
