package engine

import (
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// colType is the catalog description of a column's type: its declared
// type when it has one.
type colType struct {
	full   string // format_type: character varying(20), numeric(10,2)
	base   string // information_schema data_type: character varying, numeric
	oid    int64
	typmod int64
	typlen int64
	maxLen types.Value // character_maximum_length
	prec   types.Value // numeric_precision
	scale  types.Value // numeric_scale
	radix  types.Value // numeric_precision_radix
	dtp    types.Value // datetime_precision
}

func describeCol(c types.Column) colType {
	ct := colType{oid: expr.TypeOID(c.Type), typmod: -1, typlen: typeLen(c.Type),
		maxLen: null(tInt), prec: null(tInt), scale: null(tInt), radix: null(tInt), dtp: null(tInt)}
	decl := c.Decl
	if decl == "" {
		decl = typeSQL(c.Type) // undeclared strings read as varchar(256)
	}
	ct.full = decl
	ct.base, _, _ = strings.Cut(decl, "(")
	d := types.ParseDecl(decl)
	switch d.Kind {
	case "smallint":
		ct.oid, ct.typlen, ct.prec, ct.scale, ct.radix = 21, 2, i(16), i(0), i(2)
	case "integer":
		ct.oid, ct.typlen, ct.prec, ct.scale, ct.radix = 23, 4, i(32), i(0), i(2)
	case "bigint":
		ct.oid, ct.typlen, ct.prec, ct.scale, ct.radix = 20, 8, i(64), i(0), i(2)
	case "real":
		ct.oid, ct.typlen, ct.prec, ct.radix = 700, 4, i(24), i(2)
	case "double":
		ct.oid, ct.typlen, ct.prec, ct.radix = 701, 8, i(53), i(2)
	case "numeric":
		ct.oid, ct.typlen, ct.typmod = 1700, -1, int64(d.Prec<<16|d.Scale)+4
		ct.prec, ct.scale, ct.radix = i(int64(d.Prec)), i(int64(d.Scale)), i(10)
	case "varchar":
		ct.oid, ct.typmod, ct.maxLen = 1043, int64(d.Len)+4, i(int64(d.Len))
	case "char":
		ct.oid, ct.typmod, ct.maxLen = 1042, int64(d.Len)+4, i(int64(d.Len))
	case "varbyte":
		ct.oid, ct.typmod, ct.maxLen = 6551, int64(d.Len)+4, i(int64(d.Len))
	default:
		switch decl {
		case "timestamp with time zone":
			ct.oid, ct.dtp = 1184, i(6)
		case "timestamp without time zone":
			ct.dtp = i(6)
		case "date":
			ct.dtp = i(0)
		case "time without time zone":
			ct.oid, ct.typlen, ct.dtp = 1083, 8, i(6)
		case "time with time zone":
			ct.oid, ct.typlen, ct.dtp = 1266, 12, i(6)
		case "geometry":
			ct.oid = 3000
		case "hllsketch":
			ct.oid = 2935
		}
	}
	return ct
}

// udtName is information_schema's udt_name of a type OID.
func udtName(oid int64) string {
	switch oid {
	case 16:
		return "bool"
	case 20:
		return "int8"
	case 21:
		return "int2"
	case 23:
		return "int4"
	case 700:
		return "float4"
	case 701:
		return "float8"
	case 1042:
		return "bpchar"
	case 1043:
		return "varchar"
	case 1082:
		return "date"
	case 1083:
		return "time"
	case 1114:
		return "timestamp"
	case 1184:
		return "timestamptz"
	case 1266:
		return "timetz"
	case 1700:
		return "numeric"
	case 4000:
		return "super"
	case 6551:
		return "varbyte"
	case 3000:
		return "geometry"
	case 2935:
		return "hllsketch"
	}
	return expr.TypeNameByOID(oid)
}
