package pgwire

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Type OIDs the protocol layer understands.
const (
	oidUnknown     = 0
	oidBool        = 16
	oidBytea       = 17
	oidName        = 19
	oidInt8        = 20
	oidInt2        = 21
	oidInt4        = 23
	oidText        = 25
	oidOID         = 26
	oidFloat4      = 700
	oidFloat8      = 701
	oidUnknownLit  = 705
	oidBPChar      = 1042
	oidVarchar     = 1043
	oidDate        = 1082
	oidTimestamp   = 1114
	oidTimestampTZ = 1184
	oidNumeric     = 1700
)

// PostgreSQL binary date/time values count from 2000-01-01.
const (
	pgEpochDays   = 10957
	pgEpochMicros = pgEpochDays * 86400 * 1000000
)

// nullLiteral is the placeholder used to describe a statement before its
// parameters are known.
func nullLiteral(oid uint32) string {
	if t := sqlTypeName(oid); t != "" {
		return "CAST(NULL AS " + t + ")"
	}
	return "NULL"
}

// sqlTypeName is the engine type name for a parameter type OID.
func sqlTypeName(oid uint32) string {
	switch oid {
	case oidBool:
		return "boolean"
	case oidInt2, oidInt4, oidInt8, oidOID:
		return "bigint"
	case oidFloat4, oidFloat8:
		return "float8"
	case oidNumeric:
		return "numeric(38,10)"
	case oidText, oidVarchar, oidBPChar, oidName:
		return "varchar"
	case oidDate:
		return "date"
	case oidTimestamp, oidTimestampTZ:
		return "timestamp"
	}
	return ""
}

func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// paramLiteral renders a bound parameter as SQL text.
func paramLiteral(oid uint32, format int16, data []byte) (string, error) {
	if data == nil {
		return nullLiteral(oid), nil
	}
	bad := func(err error) error {
		return &pgError{Code: "22P02", Msg: fmt.Sprintf("invalid input for parameter of type %s: %v", expr.TypeNameByOID(int64(oid)), err)}
	}
	if format == 1 {
		v, err := decodeBinary(oid, data)
		if err != nil {
			return "", bad(err)
		}
		return valueLiteral(v), nil
	}
	s := string(data)
	switch oid {
	case oidBool:
		v, err := types.ParseValue(types.Bool, s)
		if err != nil {
			return "", bad(err)
		}
		return valueLiteral(v), nil
	case oidInt2, oidInt4, oidInt8, oidOID:
		i, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return "", bad(err)
		}
		return valueLiteral(types.IntValue(i)), nil
	case oidNumeric:
		v, err := types.NumberLiteral(strings.TrimSpace(s))
		if err != nil {
			return "", bad(err)
		}
		return valueLiteral(v), nil
	case oidFloat4, oidFloat8:
		f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return "", bad(err)
		}
		return valueLiteral(types.FloatValue(f)), nil
	case oidDate:
		d, err := types.ParseDate(s)
		if err != nil {
			return "", bad(err)
		}
		return valueLiteral(types.DateValue(d)), nil
	case oidTimestamp, oidTimestampTZ:
		us, err := types.ParseTimestamp(s)
		if err != nil {
			return "", bad(err)
		}
		return valueLiteral(types.TimestampValue(us)), nil
	}
	// text and untyped parameters: a string literal the binder casts as
	// the context requires.
	return quoteLiteral(s), nil
}

// valueLiteral renders a value as SQL that parses back to the same value.
func valueLiteral(v types.Value) string {
	if v.Null {
		return "NULL"
	}
	if v.Type.IsDecimal() {
		return fmt.Sprintf("(%s::numeric(%d,%d))", v.String(), v.Type.Prec(), v.Type.Scale())
	}
	switch v.Type {
	case types.Int64:
		if v.I < 0 {
			return "(" + strconv.FormatInt(v.I, 10) + ")"
		}
		return strconv.FormatInt(v.I, 10)
	case types.Float64:
		if math.IsNaN(v.F) || math.IsInf(v.F, 0) {
			return "CAST(" + quoteLiteral(textFloat(v.F)) + " AS float8)"
		}
		// a float literal (a plain 1.5 would be a NUMERIC)
		return "(" + strconv.FormatFloat(v.F, 'g', -1, 64) + "::float8)"
	case types.Bool:
		if v.I != 0 {
			return "TRUE"
		}
		return "FALSE"
	case types.Date:
		return "DATE " + quoteLiteral(types.FormatDate(v.I))
	case types.Timestamp:
		return "TIMESTAMP " + quoteLiteral(types.FormatTimestamp(v.I))
	}
	return quoteLiteral(v.S)
}

// decodeBinary decodes a binary-format parameter.
func decodeBinary(oid uint32, b []byte) (types.Value, error) {
	need := func(n int) error {
		if len(b) != n {
			return fmt.Errorf("expected %d bytes, got %d", n, len(b))
		}
		return nil
	}
	switch oid {
	case oidBool:
		if err := need(1); err != nil {
			return types.Value{}, err
		}
		return types.BoolValue(b[0] != 0), nil
	case oidInt2:
		if err := need(2); err != nil {
			return types.Value{}, err
		}
		return types.IntValue(int64(int16(binary.BigEndian.Uint16(b)))), nil
	case oidInt4:
		if err := need(4); err != nil {
			return types.Value{}, err
		}
		return types.IntValue(int64(int32(binary.BigEndian.Uint32(b)))), nil
	case oidOID:
		if err := need(4); err != nil {
			return types.Value{}, err
		}
		return types.IntValue(int64(binary.BigEndian.Uint32(b))), nil
	case oidInt8:
		if err := need(8); err != nil {
			return types.Value{}, err
		}
		return types.IntValue(int64(binary.BigEndian.Uint64(b))), nil
	case oidNumeric:
		return decodeNumeric(b)
	case oidFloat4:
		if err := need(4); err != nil {
			return types.Value{}, err
		}
		return types.FloatValue(float64(math.Float32frombits(binary.BigEndian.Uint32(b)))), nil
	case oidFloat8:
		if err := need(8); err != nil {
			return types.Value{}, err
		}
		return types.FloatValue(math.Float64frombits(binary.BigEndian.Uint64(b))), nil
	case oidDate:
		if err := need(4); err != nil {
			return types.Value{}, err
		}
		return types.DateValue(int64(int32(binary.BigEndian.Uint32(b))) + pgEpochDays), nil
	case oidTimestamp, oidTimestampTZ:
		if err := need(8); err != nil {
			return types.Value{}, err
		}
		return types.TimestampValue(int64(binary.BigEndian.Uint64(b)) + pgEpochMicros), nil
	case oidText, oidVarchar, oidBPChar, oidName, oidUnknown, oidUnknownLit:
		return types.StringValue(string(b)), nil
	}
	return types.Value{}, fmt.Errorf("binary format is not supported for type %s", expr.TypeNameByOID(int64(oid)))
}

// colOID is the type OID reported for a result column.
func colOID(t types.Type) uint32 { return uint32(expr.TypeOID(t)) }

// typeLen is pg_type.typlen for a result column.
func typeLen(t types.Type) int16 {
	switch t {
	case types.Int64, types.Float64, types.Timestamp:
		return 8
	case types.Bool:
		return 1
	case types.Date:
		return 4
	}
	return -1
}

// canBinary reports whether a result column can be sent in binary format.
func canBinary(t types.Type) bool {
	if t.IsDecimal() {
		return true
	}
	switch t {
	case types.Int64, types.Float64, types.Bool, types.Date, types.Timestamp, types.String, types.Unknown:
		return true
	}
	return false
}

func textFloat(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	case f == 0:
		if math.Signbit(f) {
			return "-0"
		}
		return "0"
	}
	// PostgreSQL prints the shortest exact representation, switching to
	// exponent form outside [1e-4, 1e15).
	exp := math.Floor(math.Log10(math.Abs(f)))
	if exp < -4 || exp >= 15 {
		return strconv.FormatFloat(f, 'e', -1, 64)
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

// appendText appends a value's text-format encoding.
func appendText(b []byte, v types.Value) []byte {
	if v.Type.IsDecimal() {
		return append(b, v.String()...)
	}
	switch v.Type {
	case types.Int64:
		return strconv.AppendInt(b, v.I, 10)
	case types.Float64:
		return append(b, textFloat(v.F)...)
	case types.Bool:
		if v.I != 0 {
			return append(b, 't')
		}
		return append(b, 'f')
	case types.Date:
		return append(b, types.FormatDate(v.I)...)
	case types.Timestamp:
		return append(b, types.FormatTimestamp(v.I)...)
	}
	return append(b, v.S...)
}

// appendBinary appends a value's binary-format encoding.
func appendBinary(b []byte, v types.Value) []byte {
	if v.Type.IsDecimal() {
		return appendNumeric(b, v.String(), v.Type.Scale())
	}
	switch v.Type {
	case types.Int64:
		return binary.BigEndian.AppendUint64(b, uint64(v.I))
	case types.Float64:
		return binary.BigEndian.AppendUint64(b, math.Float64bits(v.F))
	case types.Bool:
		if v.I != 0 {
			return append(b, 1)
		}
		return append(b, 0)
	case types.Date:
		return binary.BigEndian.AppendUint32(b, uint32(int32(v.I-pgEpochDays)))
	case types.Timestamp:
		return binary.BigEndian.AppendUint64(b, uint64(v.I-pgEpochMicros))
	}
	return append(b, v.S...)
}

// wireCol is how a result column goes over the wire: the declared type of
// a table column (int2, int4, float4, numeric(p,s), bpchar(n),
// timestamptz, ...) or else its storage type.
type wireCol struct {
	oid    uint32
	size   int16
	typmod int32
	kind   byte // 0: by storage type; h int2, i int4, f float4, n numeric, c bpchar, z timestamptz
	scale  int
	length int
}

func wireOf(c types.Column) wireCol {
	w := wireCol{oid: colOID(c.Type), size: typeLen(c.Type), typmod: -1}
	if c.Type.IsDecimal() {
		w.kind, w.scale = 'n', c.Type.Scale()
		w.typmod = int32(c.Type.Prec()<<16|c.Type.Scale()) + 4
		return w
	}
	if c.Decl == "" {
		return w
	}
	d := types.ParseDecl(c.Decl)
	switch {
	case d.Kind == "smallint" && c.Type == types.Int64:
		w.oid, w.size, w.kind = oidInt2, 2, 'h'
	case d.Kind == "integer" && c.Type == types.Int64:
		w.oid, w.size, w.kind = oidInt4, 4, 'i'
	case d.Kind == "real" && c.Type == types.Float64:
		w.oid, w.size, w.kind = oidFloat4, 4, 'f'
	case d.Kind == "numeric" && c.Type == types.Float64:
		w.oid, w.size, w.kind, w.scale = oidNumeric, -1, 'n', d.Scale
		w.typmod = int32(d.Prec<<16|d.Scale) + 4
	case d.Kind == "varchar" && c.Type == types.String:
		w.typmod = int32(d.Len) + 4
	case d.Kind == "char" && c.Type == types.String:
		w.oid, w.kind, w.length, w.typmod = oidBPChar, 'c', d.Len, int32(d.Len)+4
	case c.Decl == "timestamp with time zone" && c.Type == types.Timestamp:
		w.oid, w.kind = oidTimestampTZ, 'z'
	}
	return w
}

// appendTextAs encodes v in text format as column w.
func appendTextAs(b []byte, v types.Value, w wireCol) []byte {
	switch w.kind {
	case 'f':
		return append(b, textFloat32(float32(v.F))...)
	case 'n':
		if v.Type.IsDecimal() {
			return append(b, v.String()...)
		}
		return strconv.AppendFloat(b, v.F, 'f', w.scale, 64)
	case 'c':
		b = append(b, v.S...)
		for n := len(v.S); n < w.length; n++ {
			b = append(b, ' ')
		}
		return b
	case 'z':
		return append(append(b, types.FormatTimestamp(v.I)...), "+00"...)
	}
	return appendText(b, v)
}

// appendBinaryAs encodes v in binary format as column w.
func appendBinaryAs(b []byte, v types.Value, w wireCol) []byte {
	switch w.kind {
	case 'h':
		return binary.BigEndian.AppendUint16(b, uint16(int16(v.I)))
	case 'i':
		return binary.BigEndian.AppendUint32(b, uint32(int32(v.I)))
	case 'f':
		return binary.BigEndian.AppendUint32(b, math.Float32bits(float32(v.F)))
	case 'n':
		if v.Type.IsDecimal() {
			return appendNumeric(b, v.String(), w.scale)
		}
		return appendNumeric(b, strconv.FormatFloat(v.F, 'f', w.scale, 64), w.scale)
	case 'c':
		return appendTextAs(b, v, w)
	}
	return appendBinary(b, v)
}

func textFloat32(f float32) string {
	switch {
	case math.IsNaN(float64(f)):
		return "NaN"
	case math.IsInf(float64(f), 1):
		return "Infinity"
	case math.IsInf(float64(f), -1):
		return "-Infinity"
	}
	return strconv.FormatFloat(float64(f), 'g', -1, 32)
}

// appendNumeric encodes a decimal string ("-123.4500") in PostgreSQL's
// binary NUMERIC format: ndigits, weight, sign, dscale and base-10000
// digits.
func appendNumeric(b []byte, s string, dscale int) []byte {
	sign := uint16(0)
	if strings.HasPrefix(s, "-") {
		sign, s = 0x4000, s[1:]
	}
	intPart, frac, _ := strings.Cut(s, ".")
	intPart = strings.TrimLeft(intPart, "0")
	// pad the integer part to a multiple of 4 on the left, the fraction on
	// the right
	if r := len(intPart) % 4; r != 0 {
		intPart = strings.Repeat("0", 4-r) + intPart
	}
	if r := len(frac) % 4; r != 0 {
		frac += strings.Repeat("0", 4-r)
	}
	var digits []uint16
	for i := 0; i < len(intPart); i += 4 {
		n, _ := strconv.Atoi(intPart[i : i+4])
		digits = append(digits, uint16(n))
	}
	weight := len(digits) - 1
	for i := 0; i < len(frac); i += 4 {
		n, _ := strconv.Atoi(frac[i : i+4])
		digits = append(digits, uint16(n))
	}
	// strip leading and trailing zero groups
	for len(digits) > 0 && digits[0] == 0 {
		digits = digits[1:]
		weight--
	}
	for len(digits) > 0 && digits[len(digits)-1] == 0 {
		digits = digits[:len(digits)-1]
	}
	if len(digits) == 0 {
		weight, sign = 0, 0
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(digits)))
	b = binary.BigEndian.AppendUint16(b, uint16(int16(weight)))
	b = binary.BigEndian.AppendUint16(b, sign)
	b = binary.BigEndian.AppendUint16(b, uint16(dscale))
	for _, d := range digits {
		b = binary.BigEndian.AppendUint16(b, d)
	}
	return b
}

// decodeNumeric decodes PostgreSQL's binary NUMERIC: ndigits, weight, sign
// and display scale (int16 each), then base-10000 digits.
func decodeNumeric(b []byte) (types.Value, error) {
	if len(b) < 8 {
		return types.Value{}, fmt.Errorf("numeric: %d bytes", len(b))
	}
	nd := int(binary.BigEndian.Uint16(b))
	weight := int(int16(binary.BigEndian.Uint16(b[2:])))
	sign := binary.BigEndian.Uint16(b[4:])
	dscale := int(binary.BigEndian.Uint16(b[6:]))
	if len(b) != 8+2*nd {
		return types.Value{}, fmt.Errorf("numeric: %d bytes for %d digits", len(b), nd)
	}
	if sign == 0xC000 {
		return types.Value{}, fmt.Errorf("numeric: NaN is not supported")
	}
	// value = sum(d[i] * 10000^(weight-i)); build its unscaled integer at
	// dscale digits after the point
	x := new(big.Int)
	base := big.NewInt(10000)
	for i := 0; i < nd; i++ {
		x.Mul(x, base)
		x.Add(x, big.NewInt(int64(binary.BigEndian.Uint16(b[8+2*i:]))))
	}
	// x now has (nd-1-weight)*4 digits after the point
	frac := (nd - 1 - weight) * 4
	x = types.Rescale(x, frac, dscale)
	if sign == 0x4000 {
		x.Neg(x)
	}
	if dscale > types.MaxDecimalPrecision {
		return types.Value{}, fmt.Errorf("numeric: scale %d too large", dscale)
	}
	p := max(len(new(big.Int).Abs(x).String()), dscale+1, 1)
	return types.DecimalValue(types.Decimal(min(p, types.MaxDecimalPrecision), dscale), x)
}
