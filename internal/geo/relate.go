package geo

import (
	"fmt"

	sf "github.com/peterstace/simplefeatures/geom"
)

// Spatial relationships and overlays are computed exactly (DE-9IM, noded
// overlay, JTS buffer) by the pure-Go simplefeatures library; this file
// converts between it and Geom through WKB.

// SF converts g to a simplefeatures geometry (without validation, so that
// predicates also work on geometries that are not OGC-valid).
func (g *Geom) SF() (sf.Geometry, error) {
	return sf.UnmarshalWKB(g.WKB(false), sf.NoValidate{})
}

// FromSF converts a simplefeatures geometry back, with the given SRID.
func FromSF(s sf.Geometry, srid int) (*Geom, error) {
	g, err := ParseWKB(s.Force2D().AsBinary())
	if err != nil {
		return nil, err
	}
	g.setSRID(srid)
	return g, nil
}

func pair(a, b *Geom) (sf.Geometry, sf.Geometry, error) {
	x, err := a.SF()
	if err != nil {
		return x, x, err
	}
	y, err := b.SF()
	return x, y, err
}

// Relate returns the DE-9IM matrix of a and b.
func Relate(a, b *Geom) (string, error) {
	x, y, err := pair(a, b)
	if err != nil {
		return "", err
	}
	return sf.Relate(x, y)
}

// RelateMatches reports whether a DE-9IM matrix matches a pattern of
// T, F, *, 0, 1, 2.
func RelateMatches(m, pattern string) (bool, error) {
	if len(m) != 9 || len(pattern) != 9 {
		return false, fmt.Errorf("invalid DE-9IM pattern %q", pattern)
	}
	for i := 0; i < 9; i++ {
		c, p := m[i], pattern[i]
		switch p {
		case '*':
		case 'T', 't':
			if c == 'F' {
				return false, nil
			}
		case 'F', 'f':
			if c != 'F' {
				return false, nil
			}
		case '0', '1', '2':
			if c != p {
				return false, nil
			}
		default:
			return false, fmt.Errorf("invalid DE-9IM pattern %q", pattern)
		}
	}
	return true, nil
}

// Predicate evaluates a named spatial predicate.
func Predicate(name string, a, b *Geom) (bool, error) {
	x, y, err := pair(a, b)
	if err != nil {
		return false, err
	}
	switch name {
	case "intersects":
		return sf.Intersects(x, y), nil
	case "disjoint":
		return !sf.Intersects(x, y), nil
	case "contains":
		return sf.Contains(x, y)
	case "within":
		return sf.Within(x, y)
	case "covers":
		return sf.Covers(x, y)
	case "coveredby":
		return sf.CoveredBy(x, y)
	case "equals":
		if x.IsEmpty() || y.IsEmpty() {
			return x.IsEmpty() && y.IsEmpty(), nil
		}
		return sf.Equals(x, y)
	case "touches":
		return sf.Touches(x, y)
	case "crosses":
		return sf.Crosses(x, y)
	case "overlaps":
		return sf.Overlaps(x, y)
	}
	return false, fmt.Errorf("unknown spatial predicate %s", name)
}

// Overlay computes union, intersection, difference or symdifference.
func Overlay(op string, a, b *Geom) (*Geom, error) {
	x, y, err := pair(a, b)
	if err != nil {
		return nil, err
	}
	var r sf.Geometry
	switch op {
	case "union":
		r, err = sf.Union(x, y)
	case "intersection":
		r, err = sf.Intersection(x, y)
	case "difference":
		r, err = sf.Difference(x, y)
	default:
		r, err = sf.SymmetricDifference(x, y)
	}
	if err != nil {
		return nil, err
	}
	return FromSF(r, a.SRID)
}

// Buffer is the set of points within distance d of g, with quarter
// circles approximated by quadSegs segments.
func Buffer(g *Geom, d float64, quadSegs int) (*Geom, error) {
	x, err := g.SF()
	if err != nil {
		return nil, err
	}
	r, err := sf.Buffer(x, d, sf.BufferQuadSegments(quadSegs))
	if err != nil {
		return nil, err
	}
	return FromSF(r, g.SRID)
}

// Unary applies convexhull, boundary or simplify (with tolerance).
func Unary(op string, g *Geom, tol float64) (*Geom, error) {
	x, err := g.SF()
	if err != nil {
		return nil, err
	}
	var r sf.Geometry
	switch op {
	case "convexhull":
		r = x.ConvexHull()
	case "boundary":
		r = x.Boundary()
	case "simplify":
		if r, err = x.Simplify(tol, sf.NoValidate{}); err != nil {
			return nil, err
		}
	case "centroid":
		r = x.Centroid().AsGeometry()
	case "pointonsurface":
		r = x.PointOnSurface().AsGeometry()
	default:
		return nil, fmt.Errorf("unknown operation %s", op)
	}
	return FromSF(r, g.SRID)
}

// Distance is the minimum planar distance between a and b (NaN when one
// is empty).
func Distance(a, b *Geom) float64 {
	x, y, err := pair(a, b)
	if err != nil {
		return nan()
	}
	d, ok := sf.Distance(x, y)
	if !ok {
		return nan()
	}
	return d
}
