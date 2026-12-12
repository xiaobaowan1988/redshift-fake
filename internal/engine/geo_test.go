package engine

import "testing"

func TestGeometry(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	rsExec(t, s,
		`create table shapes (id int, g geometry) distkey(id)`,
		`insert into shapes values
  (1, st_geomfromtext('POLYGON((0 0,0 10,10 10,10 0,0 0),(2 2,2 4,4 4,4 2,2 2))')),
  (2, st_geomfromtext('LINESTRING(0 0,3 4,3 10)')),
  (3, st_point(5, 5)),
  (4, 'POINT(20 20)'),
  (5, st_geomfromtext('MULTIPOINT((1 1),(30 30))', 4326))`,
	)
	cases := []struct{ q, want string }{
		{`select st_astext(st_point(1, 2.5))`, "POINT(1 2.5)"},
		{`select st_point(1, 2)`, "0101000000000000000000F03F0000000000000040"},
		{`select st_asewkt(st_setsrid(st_point(1, 2), 4326)), st_srid(st_geomfromewkt('SRID=3857;POINT(0 0)'))`, "SRID=4326;POINT(1 2),3857"},
		{`select st_astext(st_geomfromwkb('0101000000000000000000F03F0000000000000040'))`, "POINT(1 2)"},
		{`select st_asgeojson(st_geomfromtext('LINESTRING(1 2,3 4)'))`, `{"type":"LineString","coordinates":[[1,2],[3,4]]}`},
		{`select st_astext(st_geomfromgeojson('{"type":"Point","coordinates":[7,8]}'))`, "POINT(7 8)"},
		{`select id, st_geometrytype(g), st_npoints(g) from shapes order by id`, "1,ST_Polygon,10;2,ST_LineString,3;3,ST_Point,1;4,ST_Point,1;5,ST_MultiPoint,2"},
		{`select st_area(g), st_perimeter(g) from shapes where id = 1`, "96,48"},
		{`select st_length(g), st_x(st_endpoint(g)), st_y(st_pointn(g, 2)) from shapes where id = 2`, "11,3,4"},
		{`select st_x(g), st_y(g) from shapes where id = 3`, "5,5"},
		{`select st_contains(a.g, b.g), st_within(b.g, a.g), st_intersects(a.g, b.g) from shapes a, shapes b where a.id = 1 and b.id = 3`, "true,true,true"},
		{`select st_contains(a.g, st_point(3, 3)), st_intersects(a.g, st_point(2, 3)), st_contains(a.g, st_point(2, 3))  from shapes a where a.id = 1`, "false,true,false"},
		{`select st_intersects(a.g, b.g), st_disjoint(a.g, b.g) from shapes a, shapes b where a.id = 1 and b.id = 4`, "false,true"},
		{`select st_distance(st_point(0, 0), st_point(3, 4)), st_distance(st_geomfromtext('LINESTRING(0 0,10 0)'), st_point(5, 2))`, "5,2"},
		{`select st_dwithin(st_point(0, 0), st_point(3, 4), 5), st_dwithin(st_point(0, 0), st_point(3, 4), 4.9)`, "true,false"},
		{`select round(st_distancesphere(st_point(-0.1278, 51.5074), st_point(2.3522, 48.8566)) / 1000)`, "344"},
		{`select st_astext(st_centroid(st_geomfromtext('POLYGON((0 0,0 2,2 2,2 0,0 0))'))), st_astext(st_envelope(st_geomfromtext('LINESTRING(1 5,4 2)')))`, "POINT(1 1),POLYGON((1 2,1 5,4 5,4 2,1 2))"},
		{`select st_xmin(g), st_ymax(g) from shapes where id = 2`, "0,10"},
		{`select st_equals(st_geomfromtext('LINESTRING(0 0,2 2)'), st_geomfromtext('LINESTRING(2 2,1 1,0 0)'))`, "true"},
		{`select st_touches(st_geomfromtext('POLYGON((0 0,0 1,1 1,1 0,0 0))'), st_geomfromtext('POLYGON((1 0,1 1,2 1,2 0,1 0))'))`, "true"},
		{`select st_numgeometries(g), st_srid(g), st_astext(st_geometryn(g, 2)) from shapes where id = 5`, "2,4326,POINT(30 30)"},
		{`select count(*) from shapes a, shapes b where a.id = 1 and st_intersects(a.g, st_makeenvelope(9, 9, 11, 11))`, "5"},
		{`select st_astext(st_makeline(st_point(0, 0), st_point(1, 1))), st_isclosed(st_geomfromtext('LINESTRING(0 0,1 1,0 0)'))`, "LINESTRING(0 0,1 1),true"},
	}
	more := []struct{ q, want string }{
		// a line across two touching squares is covered by their union only
		{`select st_covers(st_geomfromtext('MULTIPOLYGON(((0 0,0 1,1 1,1 0,0 0)),((1 0,1 1,2 1,2 0,1 0)))'), st_geomfromtext('LINESTRING(0.5 0.5,1.5 0.5)'))`, "true"},
		// a polygon around a hole is not contained
		{`select st_contains(st_geomfromtext('POLYGON((0 0,0 10,10 10,10 0,0 0),(4 4,4 6,6 6,6 4,4 4))'), st_geomfromtext('POLYGON((3 3,3 7,7 7,7 3,3 3))'))`, "false"},
		{`select st_contains(st_geomfromtext('POLYGON((0 0,0 10,10 10,10 0,0 0))'), st_geomfromtext('LINESTRING(0 0,10 0)'))`, "false"},
		{`select st_covers(st_geomfromtext('POLYGON((0 0,0 10,10 10,10 0,0 0))'), st_geomfromtext('LINESTRING(0 0,10 0)'))`, "true"},
		{`select st_contains(st_geomfromtext('POLYGON((0 0,0 10,10 10,10 0,0 0))'), st_geomfromtext('POLYGON((0 0,0 10,10 10,10 0,0 0))'))`, "true"},
		{`select st_crosses(st_geomfromtext('LINESTRING(0 0,2 2)'), st_geomfromtext('LINESTRING(0 2,2 0)')), st_overlaps(st_geomfromtext('POLYGON((0 0,0 2,2 2,2 0,0 0))'), st_geomfromtext('POLYGON((1 1,1 3,3 3,3 1,1 1))'))`, "true,true"},
		{`select st_relate(st_point(0, 0), st_geomfromtext('POLYGON((0 0,0 1,1 1,1 0,0 0))')), st_relate(st_point(0.5, 0.5), st_geomfromtext('POLYGON((0 0,0 1,1 1,1 0,0 0))'), 'T*F**F***')`, "F0FFFF212,true"},
		{`select st_area(st_intersection(st_geomfromtext('POLYGON((0 0,0 2,2 2,2 0,0 0))'), st_geomfromtext('POLYGON((1 1,1 3,3 3,3 1,1 1))'))), st_area(st_union(st_geomfromtext('POLYGON((0 0,0 2,2 2,2 0,0 0))'), st_geomfromtext('POLYGON((1 1,1 3,3 3,3 1,1 1))')))`, "1,7"},
		{`select st_area(st_difference(st_geomfromtext('POLYGON((0 0,0 2,2 2,2 0,0 0))'), st_geomfromtext('POLYGON((1 1,1 3,3 3,3 1,1 1))'))), st_area(st_symdifference(st_geomfromtext('POLYGON((0 0,0 2,2 2,2 0,0 0))'), st_geomfromtext('POLYGON((1 1,1 3,3 3,3 1,1 1))')))`, "3,6"},
		{`select round(st_area(st_buffer(st_point(0, 0), 1, 64)) * 1000), st_geometrytype(st_buffer(st_point(0, 0), 1))`, "3141,ST_Polygon"},
		{`select st_astext(st_convexhull(st_geomfromtext('MULTIPOINT((0 0),(1 1),(2 0),(1 0.5))')))`, "POLYGON((0 0,2 0,1 1,0 0))"},
		{`select st_astext(st_boundary(st_geomfromtext('LINESTRING(0 0,1 1,2 0)'))), st_npoints(st_simplify(st_geomfromtext('LINESTRING(0 0,1 0.01,2 0)'), 0.1))`, "MULTIPOINT((0 0),(2 0)),2"},
		{`select st_srid(st_union(st_setsrid(st_point(0, 0), 4326), st_setsrid(st_point(1, 1), 4326)))`, "4326"},
	}
	cases = append(cases, more...)
	for _, c := range cases {
		if got := rsRows(t, s, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	if _, err := s.Execute(t.Context(), `select st_distance(st_point(0, 0), st_setsrid(st_point(1, 1), 4326))`); err == nil {
		t.Fatal("mixed SRIDs accepted")
	}
}
