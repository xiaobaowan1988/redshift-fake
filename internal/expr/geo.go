package expr

import (
	"encoding/hex"
	"math"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/geo"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Spatial functions over GEOMETRY values. A GEOMETRY is stored as
// hexadecimal EWKB text; the functions also accept WKT, EWKT and GeoJSON
// text wherever a geometry is expected, so 'POINT(1 2)'::geometry works.

func geomArg(v types.Value) *geo.Geom {
	g, err := geo.Parse(v.String())
	if err != nil {
		panic(RuntimeError(err.Error()))
	}
	return g
}

func geomOut(g *geo.Geom) types.Value { return types.StringValue(g.Hex()) }

func sameSRID(a, b *geo.Geom) {
	if a.SRID != b.SRID {
		panic(RuntimeError("geometries have different SRIDs"))
	}
}

func onePoint(g *geo.Geom, fn string) geo.Pt {
	if g.Kind != geo.Point {
		panic(RuntimeError(fn + ": the argument must be a point"))
	}
	if len(g.Pts) == 0 {
		panic(RuntimeError(fn + ": the point is empty"))
	}
	return g.Pts[0]
}

func floatOrNull(f float64) types.Value {
	if math.IsNaN(f) {
		return types.NullValue(types.Float64)
	}
	return types.FloatValue(f)
}

func regGeo(name string, min, max int, ret types.Type, f func(a []types.Value) types.Value) {
	funcs[name] = &fnDef{min: min, max: max,
		typ:  func([]*Expr) (types.Type, error) { return ret, nil },
		eval: func(_ *Expr, a []types.Value) types.Value { return f(a) }}
}

func init() {
	S, F, I, B := types.String, types.Float64, types.Int64, types.Bool
	// constructors and conversions
	fromText := func(a []types.Value) types.Value {
		g, err := geo.ParseWKT(a[0].String())
		if err != nil {
			panic(RuntimeError(err.Error()))
		}
		if len(a) > 1 {
			g.SRID = int(a[1].I)
		}
		return geomOut(g)
	}
	for _, n := range []string{"st_geomfromtext", "st_geometryfromtext", "st_geomfromewkt", "st_wkttosql"} {
		regGeo(n, 1, 2, S, fromText)
	}
	fromWKB := func(a []types.Value) types.Value {
		b, err := hex.DecodeString(strings.TrimPrefix(strings.TrimPrefix(a[0].String(), "\\x"), "0x"))
		if err != nil {
			panic(RuntimeError("invalid WKB: " + err.Error()))
		}
		g, err := geo.ParseWKB(b)
		if err != nil {
			panic(RuntimeError(err.Error()))
		}
		if len(a) > 1 {
			g.SRID = int(a[1].I)
		}
		return geomOut(g)
	}
	for _, n := range []string{"st_geomfromwkb", "st_geomfromewkb", "st_wkbtosql"} {
		regGeo(n, 1, 2, S, fromWKB)
	}
	regGeo("st_geomfromgeojson", 1, 1, S, func(a []types.Value) types.Value {
		g, err := geo.ParseGeoJSON(a[0].String())
		if err != nil {
			panic(RuntimeError(err.Error()))
		}
		return geomOut(g)
	})
	mkPoint := func(a []types.Value) types.Value {
		g := &geo.Geom{Kind: geo.Point, Pts: []geo.Pt{{X: a[0].AsFloat(), Y: a[1].AsFloat()}}}
		if len(a) > 2 {
			g.SRID = int(a[2].I)
		}
		return geomOut(g)
	}
	regGeo("st_point", 2, 3, S, mkPoint)
	regGeo("st_makepoint", 2, 2, S, mkPoint)
	regGeo("st_makeline", 2, 2, S, func(a []types.Value) types.Value {
		x, y := geomArg(a[0]), geomArg(a[1])
		sameSRID(x, y)
		return geomOut(&geo.Geom{Kind: geo.LineString, SRID: x.SRID, Pts: append(append([]geo.Pt{}, x.Points()...), y.Points()...)})
	})
	regGeo("st_makeenvelope", 4, 5, S, func(a []types.Value) types.Value {
		x0, y0, x1, y1 := a[0].AsFloat(), a[1].AsFloat(), a[2].AsFloat(), a[3].AsFloat()
		g := &geo.Geom{Kind: geo.Polygon, Rings: [][]geo.Pt{{{X: x0, Y: y0}, {X: x0, Y: y1}, {X: x1, Y: y1}, {X: x1, Y: y0}, {X: x0, Y: y0}}}}
		if len(a) > 4 {
			g.SRID = int(a[4].I)
		}
		return geomOut(g)
	})
	regGeo("st_makepolygon", 1, 1, S, func(a []types.Value) types.Value {
		g := geomArg(a[0])
		if g.Kind != geo.LineString || len(g.Pts) < 4 || g.Pts[0] != g.Pts[len(g.Pts)-1] {
			panic(RuntimeError("ST_MakePolygon: the argument must be a closed line string"))
		}
		return geomOut(&geo.Geom{Kind: geo.Polygon, SRID: g.SRID, Rings: [][]geo.Pt{g.Pts}})
	})
	regGeo("st_setsrid", 2, 2, S, func(a []types.Value) types.Value {
		g := geomArg(a[0])
		g.SRID = int(a[1].I)
		return geomOut(g)
	})
	regGeo("st_srid", 1, 1, I, func(a []types.Value) types.Value { return types.IntValue(int64(geomArg(a[0]).SRID)) })
	regGeo("st_astext", 1, 2, S, func(a []types.Value) types.Value { return types.StringValue(geomArg(a[0]).WKT(false)) })
	regGeo("st_asewkt", 1, 2, S, func(a []types.Value) types.Value { return types.StringValue(geomArg(a[0]).WKT(true)) })
	regGeo("st_asbinary", 1, 1, S, func(a []types.Value) types.Value {
		return types.StringValue(strings.ToUpper(hex.EncodeToString(geomArg(a[0]).WKB(false))))
	})
	regGeo("st_asewkb", 1, 1, S, func(a []types.Value) types.Value { return types.StringValue(geomArg(a[0]).Hex()) })
	regGeo("st_asgeojson", 1, 2, S, func(a []types.Value) types.Value { return types.StringValue(geomArg(a[0]).GeoJSON()) })
	// accessors
	regGeo("st_x", 1, 1, F, func(a []types.Value) types.Value { return types.FloatValue(onePoint(geomArg(a[0]), "ST_X").X) })
	regGeo("st_y", 1, 1, F, func(a []types.Value) types.Value { return types.FloatValue(onePoint(geomArg(a[0]), "ST_Y").Y) })
	regGeo("st_geometrytype", 1, 1, S, func(a []types.Value) types.Value { return types.StringValue("ST_" + geomArg(a[0]).Name()) })
	regGeo("geometrytype", 1, 1, S, func(a []types.Value) types.Value {
		return types.StringValue(strings.ToUpper(geomArg(a[0]).Name()))
	})
	npoints := func(a []types.Value) types.Value { return types.IntValue(int64(len(geomArg(a[0]).Points()))) }
	regGeo("st_npoints", 1, 1, I, npoints)
	regGeo("st_numpoints", 1, 1, I, func(a []types.Value) types.Value {
		g := geomArg(a[0])
		if g.Kind != geo.LineString {
			return types.NullValue(types.Int64)
		}
		return types.IntValue(int64(len(g.Pts)))
	})
	regGeo("st_numgeometries", 1, 1, I, func(a []types.Value) types.Value {
		g := geomArg(a[0])
		switch g.Kind {
		case geo.Point, geo.LineString, geo.Polygon:
			if g.IsEmpty() {
				return types.IntValue(0)
			}
			return types.IntValue(1)
		}
		return types.IntValue(int64(len(g.Parts)))
	})
	regGeo("st_geometryn", 2, 2, S, func(a []types.Value) types.Value {
		g, n := geomArg(a[0]), int(a[1].I)
		switch g.Kind {
		case geo.Point, geo.LineString, geo.Polygon:
			if n == 1 {
				return geomOut(g)
			}
		default:
			if n >= 1 && n <= len(g.Parts) {
				return geomOut(g.Parts[n-1])
			}
		}
		return types.NullValue(types.String)
	})
	regGeo("st_numinteriorrings", 1, 1, I, func(a []types.Value) types.Value {
		g := geomArg(a[0])
		if g.Kind != geo.Polygon {
			return types.NullValue(types.Int64)
		}
		return types.IntValue(int64(max(0, len(g.Rings)-1)))
	})
	regGeo("st_exteriorring", 1, 1, S, func(a []types.Value) types.Value {
		g := geomArg(a[0])
		if g.Kind != geo.Polygon || len(g.Rings) == 0 {
			return types.NullValue(types.String)
		}
		return geomOut(&geo.Geom{Kind: geo.LineString, SRID: g.SRID, Pts: g.Rings[0]})
	})
	lineEnd := func(first bool) func(a []types.Value) types.Value {
		return func(a []types.Value) types.Value {
			g := geomArg(a[0])
			if g.Kind != geo.LineString || len(g.Pts) == 0 {
				return types.NullValue(types.String)
			}
			p := g.Pts[len(g.Pts)-1]
			if first {
				p = g.Pts[0]
			}
			return geomOut(&geo.Geom{Kind: geo.Point, SRID: g.SRID, Pts: []geo.Pt{p}})
		}
	}
	regGeo("st_startpoint", 1, 1, S, lineEnd(true))
	regGeo("st_endpoint", 1, 1, S, lineEnd(false))
	regGeo("st_pointn", 2, 2, S, func(a []types.Value) types.Value {
		g, n := geomArg(a[0]), int(a[1].I)
		if g.Kind != geo.LineString {
			return types.NullValue(types.String)
		}
		if n < 0 {
			n = len(g.Pts) + n + 1
		}
		if n < 1 || n > len(g.Pts) {
			return types.NullValue(types.String)
		}
		return geomOut(&geo.Geom{Kind: geo.Point, SRID: g.SRID, Pts: []geo.Pt{g.Pts[n-1]}})
	})
	regGeo("st_isempty", 1, 1, B, func(a []types.Value) types.Value { return types.BoolValue(geomArg(a[0]).IsEmpty()) })
	regGeo("st_isclosed", 1, 1, B, func(a []types.Value) types.Value {
		g := geomArg(a[0])
		for _, c := range g.Simple() {
			if c.Kind == geo.LineString && c.Pts[0] != c.Pts[len(c.Pts)-1] {
				return types.BoolValue(false)
			}
		}
		return types.BoolValue(true)
	})
	regGeo("st_isvalid", 1, 1, B, func(a []types.Value) types.Value {
		_, err := geo.Parse(a[0].String())
		return types.BoolValue(err == nil)
	})
	regGeo("st_dimension", 1, 1, I, func(a []types.Value) types.Value { return types.IntValue(int64(geomArg(a[0]).Dimension())) })
	bound := func(f func(lo, hi geo.Pt) float64) func(a []types.Value) types.Value {
		return func(a []types.Value) types.Value {
			lo, hi, ok := geomArg(a[0]).Bounds()
			if !ok {
				return types.NullValue(types.Float64)
			}
			return types.FloatValue(f(lo, hi))
		}
	}
	regGeo("st_xmin", 1, 1, F, bound(func(lo, _ geo.Pt) float64 { return lo.X }))
	regGeo("st_ymin", 1, 1, F, bound(func(lo, _ geo.Pt) float64 { return lo.Y }))
	regGeo("st_xmax", 1, 1, F, bound(func(_, hi geo.Pt) float64 { return hi.X }))
	regGeo("st_ymax", 1, 1, F, bound(func(_, hi geo.Pt) float64 { return hi.Y }))
	// measures
	regGeo("st_area", 1, 1, F, func(a []types.Value) types.Value { return types.FloatValue(geomArg(a[0]).Area()) })
	regGeo("st_length", 1, 1, F, func(a []types.Value) types.Value { return types.FloatValue(geomArg(a[0]).Length()) })
	regGeo("st_perimeter", 1, 1, F, func(a []types.Value) types.Value { return types.FloatValue(geomArg(a[0]).Perimeter()) })
	unary := func(op string) func(a []types.Value) types.Value {
		return func(a []types.Value) types.Value {
			tol := 0.0
			if len(a) > 1 {
				tol = a[1].AsFloat()
			}
			g, err := geo.Unary(op, geomArg(a[0]), tol)
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return geomOut(g)
		}
	}
	regGeo("st_centroid", 1, 1, S, unary("centroid"))
	regGeo("st_pointonsurface", 1, 1, S, unary("pointonsurface"))
	regGeo("st_convexhull", 1, 1, S, unary("convexhull"))
	regGeo("st_boundary", 1, 1, S, unary("boundary"))
	regGeo("st_simplify", 2, 2, S, unary("simplify"))
	overlay := func(op string) func(a []types.Value) types.Value {
		return func(a []types.Value) types.Value {
			x, y := geomArg(a[0]), geomArg(a[1])
			sameSRID(x, y)
			g, err := geo.Overlay(op, x, y)
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return geomOut(g)
		}
	}
	for _, op := range []string{"union", "intersection", "difference", "symdifference"} {
		regGeo("st_"+op, 2, 2, S, overlay(op))
	}
	regGeo("st_buffer", 2, 3, S, func(a []types.Value) types.Value {
		q := 8
		if len(a) > 2 {
			q = int(a[2].AsFloat())
			if q < 1 {
				panic(RuntimeError("ST_Buffer: the number of segments per quarter circle must be positive"))
			}
		}
		g, err := geo.Buffer(geomArg(a[0]), a[1].AsFloat(), q)
		if err != nil {
			panic(RuntimeError(err.Error()))
		}
		return geomOut(g)
	})
	relate := func(a []types.Value) types.Value {
		x, y := geomArg(a[0]), geomArg(a[1])
		sameSRID(x, y)
		m, err := geo.Relate(x, y)
		if err != nil {
			panic(RuntimeError(err.Error()))
		}
		if len(a) > 2 {
			ok, err := geo.RelateMatches(m, a[2].String())
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.BoolValue(ok)
		}
		return types.StringValue(m)
	}
	funcs["st_relate"] = &fnDef{min: 2, max: 3,
		typ: func(a []*Expr) (types.Type, error) {
			if len(a) > 2 {
				return types.Bool, nil
			}
			return types.String, nil
		},
		eval: func(_ *Expr, a []types.Value) types.Value { return relate(a) }}
	regGeo("st_envelope", 1, 1, S, func(a []types.Value) types.Value { return geomOut(geomArg(a[0]).Envelope()) })
	regGeo("st_distance", 2, 2, F, func(a []types.Value) types.Value {
		x, y := geomArg(a[0]), geomArg(a[1])
		sameSRID(x, y)
		return floatOrNull(geo.Distance(x, y))
	})
	regGeo("st_dwithin", 3, 3, B, func(a []types.Value) types.Value {
		x, y := geomArg(a[0]), geomArg(a[1])
		sameSRID(x, y)
		d := geo.Distance(x, y)
		return types.BoolValue(!math.IsNaN(d) && d <= a[2].AsFloat())
	})
	regGeo("st_distancesphere", 2, 3, F, func(a []types.Value) types.Value {
		r := 6371008.7714
		if len(a) > 2 {
			r = a[2].AsFloat()
		}
		return types.FloatValue(geo.DistanceSphere(onePoint(geomArg(a[0]), "ST_DistanceSphere"), onePoint(geomArg(a[1]), "ST_DistanceSphere"), r))
	})
	// predicates
	pred := func(name string) func(a []types.Value) types.Value {
		return func(a []types.Value) types.Value {
			x, y := geomArg(a[0]), geomArg(a[1])
			sameSRID(x, y)
			ok, err := geo.Predicate(name, x, y)
			if err != nil {
				panic(RuntimeError(err.Error()))
			}
			return types.BoolValue(ok)
		}
	}
	for _, n := range []string{"intersects", "disjoint", "contains", "within", "covers", "coveredby", "equals", "touches", "crosses", "overlaps"} {
		regGeo("st_"+n, 2, 2, B, pred(n))
	}
}
