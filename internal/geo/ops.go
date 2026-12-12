package geo

import (
	"math"
)

// ---- measures ----

func ringLen(ps []Pt) float64 {
	l := 0.0
	for i := 1; i < len(ps); i++ {
		l += math.Hypot(ps[i].X-ps[i-1].X, ps[i].Y-ps[i-1].Y)
	}
	return l
}

// signed area of a ring (shoelace).
func ringArea(ps []Pt) float64 {
	a := 0.0
	for i := 0; i+1 < len(ps); i++ {
		a += ps[i].X*ps[i+1].Y - ps[i+1].X*ps[i].Y
	}
	if n := len(ps); n > 2 && ps[0] != ps[n-1] {
		a += ps[n-1].X*ps[0].Y - ps[0].X*ps[n-1].Y
	}
	return a / 2
}

// Length is the total length of g's line strings.
func (g *Geom) Length() float64 {
	l := 0.0
	for _, c := range g.Simple() {
		if c.Kind == LineString {
			l += ringLen(c.Pts)
		}
	}
	return l
}

// Perimeter is the total length of g's polygon rings.
func (g *Geom) Perimeter() float64 {
	l := 0.0
	for _, c := range g.Simple() {
		if c.Kind == Polygon {
			for _, r := range c.Rings {
				l += ringLen(r)
			}
		}
	}
	return l
}

func polyArea(p *Geom) float64 {
	a := 0.0
	for i, r := range p.Rings {
		if i == 0 {
			a += math.Abs(ringArea(r))
		} else {
			a -= math.Abs(ringArea(r))
		}
	}
	return a
}

// Area is the total area of g's polygons.
func (g *Geom) Area() float64 {
	a := 0.0
	for _, c := range g.Simple() {
		if c.Kind == Polygon {
			a += polyArea(c)
		}
	}
	return a
}

// Bounds is g's bounding box; ok is false for an empty geometry.
func (g *Geom) Bounds() (min, max Pt, ok bool) {
	ps := g.Points()
	if len(ps) == 0 {
		return Pt{}, Pt{}, false
	}
	min, max = ps[0], ps[0]
	for _, p := range ps[1:] {
		min.X, min.Y = math.Min(min.X, p.X), math.Min(min.Y, p.Y)
		max.X, max.Y = math.Max(max.X, p.X), math.Max(max.Y, p.Y)
	}
	return min, max, true
}

// Envelope is g's bounding box as a geometry (a point or line when the
// box is degenerate).
func (g *Geom) Envelope() *Geom {
	lo, hi, ok := g.Bounds()
	switch {
	case !ok:
		return &Geom{Kind: Polygon, SRID: g.SRID}
	case lo == hi:
		return &Geom{Kind: Point, SRID: g.SRID, Pts: []Pt{lo}}
	case lo.X == hi.X || lo.Y == hi.Y:
		return &Geom{Kind: LineString, SRID: g.SRID, Pts: []Pt{lo, hi}}
	}
	return &Geom{Kind: Polygon, SRID: g.SRID, Rings: [][]Pt{{lo, {lo.X, hi.Y}, hi, {hi.X, lo.Y}, lo}}}
}

// DistanceSphere is the great-circle distance in metres between two
// points given as (longitude, latitude) degrees.
func DistanceSphere(a, b Pt, radius float64) float64 {
	rad := math.Pi / 180
	la1, la2 := a.Y*rad, b.Y*rad
	dla, dlo := (b.Y-a.Y)*rad, (b.X-a.X)*rad
	h := math.Sin(dla/2)*math.Sin(dla/2) + math.Cos(la1)*math.Cos(la2)*math.Sin(dlo/2)*math.Sin(dlo/2)
	return 2 * radius * math.Asin(math.Min(1, math.Sqrt(h)))
}

func nan() float64 { return math.NaN() }
