package pgwire

import (
	"encoding/binary"
	"fmt"
	"math"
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
	case oidFloat4, oidFloat8, oidNumeric:
		return "float8"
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
	case oidFloat4, oidFloat8, oidNumeric:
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
		s := strconv.FormatFloat(v.F, 'g', -1, 64)
		if !strings.ContainsAny(s, ".e") {
			s += ".0"
		}
		if v.F < 0 {
			return "(" + s + ")"
		}
		return s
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
