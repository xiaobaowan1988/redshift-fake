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

// Centroid is g's centre of mass, weighted by area, length or count by
// the highest dimension present.
func (g *Geom) Centroid() *Geom {
	out := &Geom{Kind: Point, SRID: g.SRID}
	d := g.Dimension()
	var sx, sy, w float64
	for _, c := range g.Simple() {
		switch {
		case d == 2 && c.Kind == Polygon:
			for i, r := range c.Rings {
				var cx, cy float64
				a := ringArea(r)
				for k := 0; k+1 < len(r); k++ {
					f := r[k].X*r[k+1].Y - r[k+1].X*r[k].Y
					cx += (r[k].X + r[k+1].X) * f
					cy += (r[k].Y + r[k+1].Y) * f
				}
				if a == 0 {
					continue
				}
				cx, cy = cx/(6*a), cy/(6*a)
				aa := math.Abs(a)
				if i > 0 {
					aa = -aa
				}
				sx, sy, w = sx+cx*aa, sy+cy*aa, w+aa
			}
		case d == 1 && c.Kind == LineString:
			for k := 1; k < len(c.Pts); k++ {
				p, q := c.Pts[k-1], c.Pts[k]
				l := math.Hypot(q.X-p.X, q.Y-p.Y)
				sx, sy, w = sx+(p.X+q.X)/2*l, sy+(p.Y+q.Y)/2*l, w+l
			}
		case d == 0 && c.Kind == Point:
			sx, sy, w = sx+c.Pts[0].X, sy+c.Pts[0].Y, w+1
		}
	}
	if w == 0 {
		if ps := g.Points(); len(ps) > 0 {
			out.Pts = []Pt{ps[0]}
		}
		return out
	}
	out.Pts = []Pt{{sx / w, sy / w}}
	return out
}

// ---- distance ----

func segDist(p, a, b Pt) float64 {
	dx, dy := b.X-a.X, b.Y-a.Y
	if dx == 0 && dy == 0 {
		return math.Hypot(p.X-a.X, p.Y-a.Y)
	}
	t := ((p.X-a.X)*dx + (p.Y-a.Y)*dy) / (dx*dx + dy*dy)
	t = math.Max(0, math.Min(1, t))
	return math.Hypot(p.X-(a.X+t*dx), p.Y-(a.Y+t*dy))
}

func cross(o, a, b Pt) float64 { return (a.X-o.X)*(b.Y-o.Y) - (a.Y-o.Y)*(b.X-o.X) }

func onSeg(p, a, b Pt) bool {
	return cross(a, b, p) == 0 && math.Min(a.X, b.X) <= p.X && p.X <= math.Max(a.X, b.X) &&
		math.Min(a.Y, b.Y) <= p.Y && p.Y <= math.Max(a.Y, b.Y)
}

// segsIntersect reports whether segments ab and cd share a point.
func segsIntersect(a, b, c, d Pt) bool {
	d1, d2 := cross(c, d, a), cross(c, d, b)
	d3, d4 := cross(a, b, c), cross(a, b, d)
	if (d1 > 0 && d2 < 0 || d1 < 0 && d2 > 0) && (d3 > 0 && d4 < 0 || d3 < 0 && d4 > 0) {
		return true
	}
	return onSeg(a, c, d) || onSeg(b, c, d) || onSeg(c, a, b) || onSeg(d, a, b)
}

// segsCross reports whether ab and cd cross at a point interior to both.
func segsCross(a, b, c, d Pt) bool {
	d1, d2 := cross(c, d, a), cross(c, d, b)
	d3, d4 := cross(a, b, c), cross(a, b, d)
	return (d1 > 0 && d2 < 0 || d1 < 0 && d2 > 0) && (d3 > 0 && d4 < 0 || d3 < 0 && d4 > 0)
}

func segSegDist(a, b, c, d Pt) float64 {
	if segsIntersect(a, b, c, d) {
		return 0
	}
	return math.Min(math.Min(segDist(a, c, d), segDist(b, c, d)), math.Min(segDist(c, a, b), segDist(d, a, b)))
}

// segments of a simple geometry (points give a zero-length segment).
func segments(c *Geom) [][2]Pt {
	var out [][2]Pt
	add := func(ps []Pt) {
		if len(ps) == 1 {
			out = append(out, [2]Pt{ps[0], ps[0]})
		}
		for i := 1; i < len(ps); i++ {
			out = append(out, [2]Pt{ps[i-1], ps[i]})
		}
		if n := len(ps); c.Kind == Polygon && n > 2 && ps[0] != ps[n-1] {
			out = append(out, [2]Pt{ps[n-1], ps[0]})
		}
	}
	if c.Kind == Polygon {
		for _, r := range c.Rings {
			add(r)
		}
	} else {
		add(c.Pts)
	}
	return out
}

// pointInRing: 1 inside, 0 on the boundary, -1 outside.
func pointInRing(p Pt, r []Pt) int {
	in := false
	n := len(r)
	for i, j := 0, n-1; i < n; j, i = i, i+1 {
		a, b := r[j], r[i]
		if onSeg(p, a, b) {
			return 0
		}
		if (a.Y > p.Y) != (b.Y > p.Y) && p.X < (b.X-a.X)*(p.Y-a.Y)/(b.Y-a.Y)+a.X {
			in = !in
		}
	}
	if in {
		return 1
	}
	return -1
}

// pointInPolygon: 1 interior, 0 boundary, -1 exterior.
func pointInPolygon(p Pt, poly *Geom) int {
	if len(poly.Rings) == 0 {
		return -1
	}
	s := pointInRing(p, poly.Rings[0])
	if s <= 0 {
		return s
	}
	for _, h := range poly.Rings[1:] {
		switch pointInRing(p, h) {
		case 1:
			return -1
		case 0:
			return 0
		}
	}
	return 1
}

func simpleDist(a, b *Geom) float64 {
	if simpleIntersects(a, b) {
		return 0
	}
	d := math.Inf(1)
	for _, s := range segments(a) {
		for _, t := range segments(b) {
			d = math.Min(d, segSegDist(s[0], s[1], t[0], t[1]))
		}
	}
	return d
}

// Distance is the minimum planar distance between a and b (NaN when one
// is empty).
func Distance(a, b *Geom) float64 {
	d := math.NaN()
	for _, x := range a.Simple() {
		for _, y := range b.Simple() {
			if v := simpleDist(x, y); math.IsNaN(d) || v < d {
				d = v
			}
		}
	}
	return d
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

// ---- predicates ----

func simpleIntersects(a, b *Geom) bool {
	if a.Kind == Polygon {
		for _, p := range b.Points() {
			if pointInPolygon(p, a) >= 0 {
				return true
			}
		}
	}
	if b.Kind == Polygon {
		for _, p := range a.Points() {
			if pointInPolygon(p, b) >= 0 {
				return true
			}
		}
	}
	for _, s := range segments(a) {
		for _, t := range segments(b) {
			if segsIntersect(s[0], s[1], t[0], t[1]) {
				return true
			}
		}
	}
	return false
}

// Intersects reports whether a and b share a point.
func Intersects(a, b *Geom) bool {
	for _, x := range a.Simple() {
		for _, y := range b.Simple() {
			if simpleIntersects(x, y) {
				return true
			}
		}
	}
	return false
}

// coveredBySimple reports whether every point of b lies in a (a simple).
func coveredBySimple(b, a *Geom) bool {
	switch a.Kind {
	case Point:
		for _, p := range b.Points() {
			if p != a.Pts[0] {
				return false
			}
		}
		return true
	case LineString:
		for _, s := range segments(b) {
			if !segOnLine(s[0], s[1], a.Pts) {
				return false
			}
		}
		return b.Kind != Polygon
	}
	// polygon: all vertices covered, and no edge of b crosses a boundary
	// edge of a, and every edge's midpoint is covered.
	for _, p := range b.Points() {
		if pointInPolygon(p, a) < 0 {
			return false
		}
	}
	bound := segments(a)
	for _, s := range segments(b) {
		for _, t := range bound {
			if segsCross(s[0], s[1], t[0], t[1]) {
				return false
			}
		}
		mid := Pt{(s[0].X + s[1].X) / 2, (s[0].Y + s[1].Y) / 2}
		if pointInPolygon(mid, a) < 0 {
			return false
		}
	}
	return true
}

// segOnLine reports whether segment pq lies on the polyline ls (both ends
// and the midpoint on one of its segments, collinear).
func segOnLine(p, q Pt, ls []Pt) bool {
	for i := 1; i < len(ls); i++ {
		a, b := ls[i-1], ls[i]
		if onSeg(p, a, b) && onSeg(q, a, b) {
			return true
		}
	}
	if p == q {
		return false
	}
	// pq may span several collinear segments: check sample points
	for _, t := range []float64{0, 0.25, 0.5, 0.75, 1} {
		x := Pt{p.X + t*(q.X-p.X), p.Y + t*(q.Y-p.Y)}
		on := false
		for i := 1; i < len(ls); i++ {
			if segDist(x, ls[i-1], ls[i]) < 1e-12 {
				on = true
				break
			}
		}
		if !on {
			return false
		}
	}
	return true
}

// Covers reports whether no point of b lies outside a (each component of
// b must be covered by one component of a).
func Covers(a, b *Geom) bool {
	bs := b.Simple()
	if len(bs) == 0 || a.IsEmpty() {
		return false
	}
	for _, y := range bs {
		ok := false
		for _, x := range a.Simple() {
			if coveredBySimple(y, x) {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	return true
}

// Contains is Covers with at least one point of b in a's interior.
func Contains(a, b *Geom) bool {
	if !Covers(a, b) {
		return false
	}
	if a.Dimension() == 0 {
		return true
	}
	for _, x := range a.Simple() {
		for _, y := range b.Simple() {
			if x.Kind == Polygon {
				for _, p := range y.Points() {
					if pointInPolygon(p, x) > 0 {
						return true
					}
				}
				for _, s := range segments(y) {
					mid := Pt{(s[0].X + s[1].X) / 2, (s[0].Y + s[1].Y) / 2}
					if pointInPolygon(mid, x) > 0 {
						return true
					}
				}
			}
			if x.Kind == LineString {
				n := len(x.Pts)
				for _, p := range y.Points() {
					if n > 0 && p != x.Pts[0] && p != x.Pts[n-1] || n > 0 && x.Pts[0] == x.Pts[n-1] {
						return true
					}
				}
				if y.Kind == LineString {
					return true
				}
			}
		}
	}
	return false
}

// Equals reports whether a and b cover the same points.
func Equals(a, b *Geom) bool {
	if a.IsEmpty() || b.IsEmpty() {
		return a.IsEmpty() && b.IsEmpty()
	}
	return Covers(a, b) && Covers(b, a)
}

// Touches reports whether a and b meet only at their boundaries.
func Touches(a, b *Geom) bool {
	return Intersects(a, b) && !interiorsMeet(a, b)
}

func interiorsMeet(a, b *Geom) bool {
	for _, x := range a.Simple() {
		for _, y := range b.Simple() {
			if x.Kind == Polygon {
				for _, p := range y.Points() {
					if pointInPolygon(p, x) > 0 {
						return true
					}
				}
				for _, s := range segments(y) {
					if pointInPolygon(Pt{(s[0].X + s[1].X) / 2, (s[0].Y + s[1].Y) / 2}, x) > 0 {
						return true
					}
				}
			}
			if y.Kind == Polygon {
				for _, p := range x.Points() {
					if pointInPolygon(p, y) > 0 {
						return true
					}
				}
			}
			if x.Kind != Polygon && y.Kind != Polygon {
				for _, s := range segments(x) {
					for _, t := range segments(y) {
						if segsCross(s[0], s[1], t[0], t[1]) {
							return true
						}
					}
				}
			}
		}
	}
	return false
}
