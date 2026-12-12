// Package geo implements the planar GEOMETRY values behind Redshift's
// spatial functions: parsing and writing WKT / EWKT, (E)WKB and GeoJSON,
// and the measures and predicates of the ST_ functions.
//
// Geometries are two-dimensional. Values are stored in the engine as
// hexadecimal EWKB, the form Redshift displays.
package geo

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Kind is a geometry type (its WKB code).
type Kind int

const (
	Point Kind = iota + 1
	LineString
	Polygon
	MultiPoint
	MultiLineString
	MultiPolygon
	Collection
)

var kindNames = map[Kind]string{Point: "POINT", LineString: "LINESTRING", Polygon: "POLYGON",
	MultiPoint: "MULTIPOINT", MultiLineString: "MULTILINESTRING", MultiPolygon: "MULTIPOLYGON", Collection: "GEOMETRYCOLLECTION"}

var geoJSONNames = map[Kind]string{Point: "Point", LineString: "LineString", Polygon: "Polygon",
	MultiPoint: "MultiPoint", MultiLineString: "MultiLineString", MultiPolygon: "MultiPolygon", Collection: "GeometryCollection"}

// Pt is a coordinate pair.
type Pt struct{ X, Y float64 }

// Geom is a geometry. Points use Pts (one point, none when empty), line
// strings Pts, polygons Rings (the first is the shell), and the multi
// kinds and collections Parts.
type Geom struct {
	Kind  Kind
	SRID  int
	Pts   []Pt
	Rings [][]Pt
	Parts []*Geom
}

// Name is the type name as ST_GeometryType gives it, without the ST_
// prefix (e.g. "Point").
func (g *Geom) Name() string { return geoJSONNames[g.Kind] }

// IsEmpty reports whether g has no points.
func (g *Geom) IsEmpty() bool { return len(g.Points()) == 0 }

// Points lists all vertices of g.
func (g *Geom) Points() []Pt {
	switch g.Kind {
	case Point, LineString:
		return g.Pts
	case Polygon:
		var out []Pt
		for _, r := range g.Rings {
			out = append(out, r...)
		}
		return out
	}
	var out []Pt
	for _, p := range g.Parts {
		out = append(out, p.Points()...)
	}
	return out
}

// Simple returns g's components: points, line strings and polygons.
func (g *Geom) Simple() []*Geom {
	switch g.Kind {
	case Point, LineString, Polygon:
		if g.IsEmpty() {
			return nil
		}
		return []*Geom{g}
	}
	var out []*Geom
	for _, p := range g.Parts {
		out = append(out, p.Simple()...)
	}
	return out
}

// Dimension is 0 for points, 1 for lines and 2 for areas (the largest
// over a collection's members).
func (g *Geom) Dimension() int {
	switch g.Kind {
	case Point, MultiPoint:
		return 0
	case LineString, MultiLineString:
		return 1
	case Polygon, MultiPolygon:
		return 2
	}
	d := 0
	for _, p := range g.Parts {
		d = max(d, p.Dimension())
	}
	return d
}

// ---- parsing ----

// Parse reads WKT, EWKT (SRID=n;WKT), hexadecimal (E)WKB or GeoJSON.
func Parse(s string) (*Geom, error) {
	t := strings.TrimSpace(s)
	switch {
	case t == "":
		return nil, fmt.Errorf("invalid geometry: empty input")
	case t[0] == '{':
		return ParseGeoJSON(t)
	case isHex(t):
		b, err := hex.DecodeString(t)
		if err != nil {
			return nil, err
		}
		return ParseWKB(b)
	}
	return ParseWKT(t)
}

func isHex(s string) bool {
	if len(s)%2 != 0 || len(s) < 10 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return false
		}
	}
	return true
}

type wktLexer struct {
	s   string
	pos int
}

func (l *wktLexer) skip() {
	for l.pos < len(l.s) && (l.s[l.pos] == ' ' || l.s[l.pos] == '\t' || l.s[l.pos] == '\n' || l.s[l.pos] == '\r') {
		l.pos++
	}
}

func (l *wktLexer) word() string {
	l.skip()
	st := l.pos
	for l.pos < len(l.s) && (l.s[l.pos] >= 'A' && l.s[l.pos] <= 'Z' || l.s[l.pos] >= 'a' && l.s[l.pos] <= 'z') {
		l.pos++
	}
	return strings.ToUpper(l.s[st:l.pos])
}

func (l *wktLexer) peek() byte {
	l.skip()
	if l.pos < len(l.s) {
		return l.s[l.pos]
	}
	return 0
}

func (l *wktLexer) expect(c byte) error {
	if l.peek() != c {
		return fmt.Errorf("invalid WKT: expected %q at position %d", c, l.pos)
	}
	l.pos++
	return nil
}

func (l *wktLexer) num() (float64, error) {
	l.skip()
	st := l.pos
	for l.pos < len(l.s) && strings.IndexByte("+-.0123456789eE", l.s[l.pos]) >= 0 {
		l.pos++
	}
	return strconv.ParseFloat(l.s[st:l.pos], 64)
}

// ParseWKT reads WKT or EWKT.
func ParseWKT(s string) (*Geom, error) {
	srid := 0
	if u := strings.ToUpper(s); strings.HasPrefix(u, "SRID=") {
		i := strings.IndexByte(s, ';')
		if i < 0 {
			return nil, fmt.Errorf("invalid EWKT")
		}
		n, err := strconv.Atoi(strings.TrimSpace(s[5:i]))
		if err != nil {
			return nil, fmt.Errorf("invalid EWKT SRID")
		}
		srid, s = n, s[i+1:]
	}
	l := &wktLexer{s: s}
	g, err := l.geom()
	if err != nil {
		return nil, err
	}
	if l.peek() != 0 {
		return nil, fmt.Errorf("invalid WKT: trailing text at position %d", l.pos)
	}
	g.setSRID(srid)
	return g, nil
}

func (g *Geom) setSRID(srid int) {
	g.SRID = srid
	for _, p := range g.Parts {
		p.setSRID(srid)
	}
}

func (l *wktLexer) geom() (*Geom, error) {
	w := l.word()
	var kind Kind
	for k, n := range kindNames {
		if n == w {
			kind = k
		}
	}
	if kind == 0 {
		return nil, fmt.Errorf("invalid WKT: unknown geometry type %q", w)
	}
	g := &Geom{Kind: kind}
	save := l.pos
	switch m := l.word(); m {
	case "EMPTY":
		return g, nil
	case "Z", "M", "ZM":
		return nil, fmt.Errorf("only two-dimensional geometries are supported")
	case "":
	default:
		l.pos = save
	}
	if err := l.expect('('); err != nil {
		return nil, err
	}
	var err error
	switch kind {
	case Point:
		var p []Pt
		if p, err = l.coords(1); err == nil {
			g.Pts = p
		}
	case LineString:
		g.Pts, err = l.coords(0)
	case Polygon:
		g.Rings, err = l.ringList()
	case MultiPoint:
		for {
			var p []Pt
			if l.peek() == '(' {
				l.pos++
				if p, err = l.coords(1); err != nil {
					return nil, err
				}
				if err = l.expect(')'); err != nil {
					return nil, err
				}
			} else if p, err = l.coords(1); err != nil {
				return nil, err
			}
			g.Parts = append(g.Parts, &Geom{Kind: Point, Pts: p})
			if l.peek() != ',' {
				break
			}
			l.pos++
		}
	case MultiLineString:
		var rs [][]Pt
		rs, err = l.ringList()
		for _, r := range rs {
			g.Parts = append(g.Parts, &Geom{Kind: LineString, Pts: r})
		}
	case MultiPolygon:
		for err == nil {
			if err = l.expect('('); err != nil {
				break
			}
			var rs [][]Pt
			if rs, err = l.rings(); err != nil {
				break
			}
			g.Parts = append(g.Parts, &Geom{Kind: Polygon, Rings: rs})
			if l.peek() != ',' {
				break
			}
			l.pos++
		}
	case Collection:
		for err == nil {
			var p *Geom
			if p, err = l.geom(); err != nil {
				break
			}
			g.Parts = append(g.Parts, p)
			if l.peek() != ',' {
				break
			}
			l.pos++
		}
	}
	if err != nil {
		return nil, err
	}
	if err := l.expect(')'); err != nil {
		return nil, err
	}
	return g, nil
}

// coords reads "x y, x y, ..." (n = 1: one pair).
func (l *wktLexer) coords(n int) ([]Pt, error) {
	var out []Pt
	for {
		x, err := l.num()
		if err != nil {
			return nil, fmt.Errorf("invalid WKT coordinate at position %d", l.pos)
		}
		y, err := l.num()
		if err != nil {
			return nil, fmt.Errorf("invalid WKT coordinate at position %d", l.pos)
		}
		out = append(out, Pt{x, y})
		if n == 1 || l.peek() != ',' {
			return out, nil
		}
		l.pos++
	}
}

// rings reads "(x y, ...), (x y, ...))" up to (not including) the ')'.
func (l *wktLexer) rings() ([][]Pt, error) {
	rs, err := l.ringList()
	if err != nil {
		return nil, err
	}
	return rs, l.expect(')')
}

func (l *wktLexer) ringList() ([][]Pt, error) {
	var out [][]Pt
	for {
		if err := l.expect('('); err != nil {
			return nil, err
		}
		r, err := l.coords(0)
		if err != nil {
			return nil, err
		}
		if err := l.expect(')'); err != nil {
			return nil, err
		}
		out = append(out, r)
		if l.peek() != ',' {
			return out, nil
		}
		l.pos++
	}
}

// ---- WKT output ----

// WKT is g's well-known text (EWKT with ewkt and a non-zero SRID).
func (g *Geom) WKT(ewkt bool) string {
	var sb strings.Builder
	if ewkt && g.SRID != 0 {
		fmt.Fprintf(&sb, "SRID=%d;", g.SRID)
	}
	g.writeWKT(&sb)
	return sb.String()
}

func fnum(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

func writePts(sb *strings.Builder, ps []Pt) {
	sb.WriteByte('(')
	for i, p := range ps {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(fnum(p.X) + " " + fnum(p.Y))
	}
	sb.WriteByte(')')
}

func writeRings(sb *strings.Builder, rs [][]Pt) {
	sb.WriteByte('(')
	for i, r := range rs {
		if i > 0 {
			sb.WriteByte(',')
		}
		writePts(sb, r)
	}
	sb.WriteByte(')')
}

func (g *Geom) writeWKT(sb *strings.Builder) {
	sb.WriteString(kindNames[g.Kind])
	if g.IsEmpty() && g.Kind != Collection || g.Kind == Collection && len(g.Parts) == 0 {
		sb.WriteString(" EMPTY")
		return
	}
	switch g.Kind {
	case Point, LineString:
		writePts(sb, g.Pts)
	case Polygon:
		writeRings(sb, g.Rings)
	case MultiPoint:
		sb.WriteByte('(')
		for i, p := range g.Parts {
			if i > 0 {
				sb.WriteByte(',')
			}
			writePts(sb, p.Pts)
		}
		sb.WriteByte(')')
	case MultiLineString:
		sb.WriteByte('(')
		for i, p := range g.Parts {
			if i > 0 {
				sb.WriteByte(',')
			}
			writePts(sb, p.Pts)
		}
		sb.WriteByte(')')
	case MultiPolygon:
		sb.WriteByte('(')
		for i, p := range g.Parts {
			if i > 0 {
				sb.WriteByte(',')
			}
			writeRings(sb, p.Rings)
		}
		sb.WriteByte(')')
	case Collection:
		sb.WriteByte('(')
		for i, p := range g.Parts {
			if i > 0 {
				sb.WriteByte(',')
			}
			p.writeWKT(sb)
		}
		sb.WriteByte(')')
	}
}

// ---- WKB ----

const sridFlag = 0x20000000

// WKB is g's well-known binary (EWKB, with its SRID, when ewkb), little
// endian.
func (g *Geom) WKB(ewkb bool) []byte {
	var b bytes.Buffer
	g.writeWKB(&b, ewkb)
	return b.Bytes()
}

// Hex is g's EWKB in upper-case hexadecimal, the engine's storage form.
func (g *Geom) Hex() string { return strings.ToUpper(hex.EncodeToString(g.WKB(true))) }

func (g *Geom) writeWKB(b *bytes.Buffer, ewkb bool) {
	b.WriteByte(1)
	code := uint32(g.Kind)
	if ewkb && g.SRID != 0 {
		code |= sridFlag
	}
	le := binary.LittleEndian
	b.Write(le.AppendUint32(nil, code))
	if ewkb && g.SRID != 0 {
		b.Write(le.AppendUint32(nil, uint32(g.SRID)))
	}
	pt := func(p Pt) {
		b.Write(le.AppendUint64(nil, math.Float64bits(p.X)))
		b.Write(le.AppendUint64(nil, math.Float64bits(p.Y)))
	}
	switch g.Kind {
	case Point:
		if len(g.Pts) == 0 {
			pt(Pt{math.NaN(), math.NaN()})
		} else {
			pt(g.Pts[0])
		}
	case LineString:
		b.Write(le.AppendUint32(nil, uint32(len(g.Pts))))
		for _, p := range g.Pts {
			pt(p)
		}
	case Polygon:
		b.Write(le.AppendUint32(nil, uint32(len(g.Rings))))
		for _, r := range g.Rings {
			b.Write(le.AppendUint32(nil, uint32(len(r))))
			for _, p := range r {
				pt(p)
			}
		}
	default:
		b.Write(le.AppendUint32(nil, uint32(len(g.Parts))))
		for _, p := range g.Parts {
			p.writeWKB(b, false)
		}
	}
}

type wkbReader struct {
	b   []byte
	pos int
	err error
}

func (r *wkbReader) u32(order binary.ByteOrder) uint32 {
	if r.pos+4 > len(r.b) {
		r.err = fmt.Errorf("invalid WKB: truncated")
		return 0
	}
	v := order.Uint32(r.b[r.pos:])
	r.pos += 4
	return v
}

func (r *wkbReader) f64(order binary.ByteOrder) float64 {
	if r.pos+8 > len(r.b) {
		r.err = fmt.Errorf("invalid WKB: truncated")
		return 0
	}
	v := math.Float64frombits(order.Uint64(r.b[r.pos:]))
	r.pos += 8
	return v
}

// ParseWKB reads WKB or EWKB.
func ParseWKB(b []byte) (*Geom, error) {
	r := &wkbReader{b: b}
	g := r.geom()
	if r.err != nil {
		return nil, r.err
	}
	if r.pos != len(b) {
		return nil, fmt.Errorf("invalid WKB: trailing bytes")
	}
	g.setSRID(g.SRID)
	return g, nil
}

func (r *wkbReader) geom() *Geom {
	if r.pos >= len(r.b) {
		r.err = fmt.Errorf("invalid WKB: truncated")
		return nil
	}
	var order binary.ByteOrder = binary.LittleEndian
	if r.b[r.pos] == 0 {
		order = binary.BigEndian
	}
	r.pos++
	code := r.u32(order)
	g := &Geom{}
	if code&sridFlag != 0 {
		g.SRID = int(r.u32(order))
	}
	if code&0xC0000000 != 0 || code&0xffff > 1000 {
		r.err = fmt.Errorf("only two-dimensional geometries are supported")
		return nil
	}
	g.Kind = Kind(code & 0xff)
	if g.Kind < Point || g.Kind > Collection {
		r.err = fmt.Errorf("invalid WKB: geometry type %d", code)
		return nil
	}
	pt := func() Pt { return Pt{r.f64(order), r.f64(order)} }
	switch g.Kind {
	case Point:
		p := pt()
		if !math.IsNaN(p.X) {
			g.Pts = []Pt{p}
		}
	case LineString:
		n := r.u32(order)
		for i := uint32(0); i < n && r.err == nil; i++ {
			g.Pts = append(g.Pts, pt())
		}
	case Polygon:
		n := r.u32(order)
		for i := uint32(0); i < n && r.err == nil; i++ {
			m := r.u32(order)
			var ring []Pt
			for j := uint32(0); j < m && r.err == nil; j++ {
				ring = append(ring, pt())
			}
			g.Rings = append(g.Rings, ring)
		}
	default:
		n := r.u32(order)
		for i := uint32(0); i < n && r.err == nil; i++ {
			if p := r.geom(); p != nil {
				g.Parts = append(g.Parts, p)
			}
		}
	}
	return g
}

// ---- GeoJSON ----

type geoJSON struct {
	Type        string          `json:"type"`
	Coordinates json.RawMessage `json:"coordinates,omitempty"`
	Geometries  []geoJSON       `json:"geometries,omitempty"`
}

// ParseGeoJSON reads a GeoJSON geometry object.
func ParseGeoJSON(s string) (*Geom, error) {
	var j geoJSON
	if err := json.Unmarshal([]byte(s), &j); err != nil {
		return nil, fmt.Errorf("invalid GeoJSON: %v", err)
	}
	return fromGeoJSON(j)
}

func fromGeoJSON(j geoJSON) (*Geom, error) {
	g := &Geom{}
	for k, n := range geoJSONNames {
		if n == j.Type {
			g.Kind = k
		}
	}
	if g.Kind == 0 {
		return nil, fmt.Errorf("invalid GeoJSON type %q", j.Type)
	}
	if g.Kind == Collection {
		for _, p := range j.Geometries {
			pg, err := fromGeoJSON(p)
			if err != nil {
				return nil, err
			}
			g.Parts = append(g.Parts, pg)
		}
		return g, nil
	}
	toPts := func(c [][]float64) []Pt {
		out := make([]Pt, 0, len(c))
		for _, p := range c {
			if len(p) >= 2 {
				out = append(out, Pt{p[0], p[1]})
			}
		}
		return out
	}
	var err error
	switch g.Kind {
	case Point:
		var c []float64
		if err = json.Unmarshal(j.Coordinates, &c); err == nil && len(c) >= 2 {
			g.Pts = []Pt{{c[0], c[1]}}
		}
	case LineString:
		var c [][]float64
		err = json.Unmarshal(j.Coordinates, &c)
		g.Pts = toPts(c)
	case MultiPoint:
		var c [][]float64
		err = json.Unmarshal(j.Coordinates, &c)
		for _, p := range toPts(c) {
			g.Parts = append(g.Parts, &Geom{Kind: Point, Pts: []Pt{p}})
		}
	case Polygon, MultiLineString:
		var c [][][]float64
		err = json.Unmarshal(j.Coordinates, &c)
		for _, r := range c {
			if g.Kind == Polygon {
				g.Rings = append(g.Rings, toPts(r))
			} else {
				g.Parts = append(g.Parts, &Geom{Kind: LineString, Pts: toPts(r)})
			}
		}
	case MultiPolygon:
		var c [][][][]float64
		err = json.Unmarshal(j.Coordinates, &c)
		for _, poly := range c {
			p := &Geom{Kind: Polygon}
			for _, r := range poly {
				p.Rings = append(p.Rings, toPts(r))
			}
			g.Parts = append(g.Parts, p)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("invalid GeoJSON coordinates: %v", err)
	}
	return g, nil
}

// GeoJSON is g as a GeoJSON geometry object.
func (g *Geom) GeoJSON() string {
	b, _ := json.Marshal(g.geoJSONValue())
	return string(b)
}

func (g *Geom) geoJSONValue() any {
	pts := func(ps []Pt) [][]float64 {
		out := make([][]float64, len(ps))
		for i, p := range ps {
			out[i] = []float64{p.X, p.Y}
		}
		return out
	}
	rings := func(rs [][]Pt) [][][]float64 {
		out := make([][][]float64, len(rs))
		for i, r := range rs {
			out[i] = pts(r)
		}
		return out
	}
	type obj struct {
		Type        string `json:"type"`
		Coordinates any    `json:"coordinates"`
	}
	switch g.Kind {
	case Point:
		if len(g.Pts) == 0 {
			return obj{"Point", []float64{}}
		}
		return obj{"Point", []float64{g.Pts[0].X, g.Pts[0].Y}}
	case LineString:
		return obj{"LineString", pts(g.Pts)}
	case Polygon:
		return obj{"Polygon", rings(g.Rings)}
	case MultiPoint:
		var ps []Pt
		for _, p := range g.Parts {
			ps = append(ps, p.Pts...)
		}
		return obj{"MultiPoint", pts(ps)}
	case MultiLineString:
		var rs [][]Pt
		for _, p := range g.Parts {
			rs = append(rs, p.Pts)
		}
		return obj{"MultiLineString", rings(rs)}
	case MultiPolygon:
		out := make([][][][]float64, len(g.Parts))
		for i, p := range g.Parts {
			out[i] = rings(p.Rings)
		}
		return obj{"MultiPolygon", out}
	}
	gs := make([]any, len(g.Parts))
	for i, p := range g.Parts {
		gs[i] = p.geoJSONValue()
	}
	return struct {
		Type       string `json:"type"`
		Geometries []any  `json:"geometries"`
	}{"GeometryCollection", gs}
}
