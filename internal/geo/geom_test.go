package geo

import "testing"

func TestRoundTrip(t *testing.T) {
	for _, w := range []string{
		"POINT(1 2)", "POINT EMPTY", "LINESTRING(0 0,1 1,2 0)",
		"POLYGON((0 0,0 10,10 10,10 0,0 0),(2 2,2 4,4 4,4 2,2 2))",
		"MULTIPOINT((1 1),(2 2))", "MULTILINESTRING((0 0,1 1),(2 2,3 3))",
		"MULTIPOLYGON(((0 0,0 1,1 1,0 0)),((5 5,5 6,6 6,5 5)))",
		"GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 0,1 1))", "GEOMETRYCOLLECTION EMPTY",
	} {
		g, err := ParseWKT(w)
		if err != nil {
			t.Fatalf("%s: %v", w, err)
		}
		g.SRID = 4326
		h, err := Parse(g.Hex())
		if err != nil {
			t.Fatalf("%s: wkb: %v", w, err)
		}
		if got := h.WKT(true); got != "SRID=4326;"+w {
			t.Errorf("wkb round trip %s: %s", w, got)
		}
		j, err := Parse(g.GeoJSON())
		if err != nil {
			t.Fatalf("%s: geojson %s: %v", w, g.GeoJSON(), err)
		}
		if got := j.WKT(false); got != w {
			t.Errorf("geojson round trip %s: %s", w, got)
		}
	}
	if _, err := ParseWKT("POINT Z (1 2 3)"); err == nil {
		t.Error("3D accepted")
	}
}
