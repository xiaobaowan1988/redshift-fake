package engine

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSystemCatalog(t *testing.T) {
	f := newFixture(t, 2)
	ctx := context.Background()
	f.exec(`CREATE TABLE dim (id INT NOT NULL, name VARCHAR(20) DEFAULT 'x', PRIMARY KEY (id)) DISTSTYLE ALL`)
	f.exec(`CREATE TABLE fact (id BIGINT IDENTITY(1,1), dim_id INT REFERENCES dim(id), amount FLOAT, at TIMESTAMP) DISTKEY(dim_id) SORTKEY(at, id)`)
	f.exec(`CREATE VIEW v_fact AS SELECT dim_id, sum(amount) total FROM fact GROUP BY dim_id`)

	// psql \dt
	f.checkRows(`SELECT n.nspname AS "Schema", c.relname AS "Name",
		CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' END AS "Type", pg_catalog.pg_get_userbyid(c.relowner) AS "Owner"
		FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind IN ('r', 'v', '') AND n.nspname <> 'pg_catalog' AND n.nspname !~ '^pg_toast'
		AND n.nspname <> 'information_schema' AND pg_catalog.pg_table_is_visible(c.oid) AND c.relname IN ('dim', 'fact', 'v_fact', 'orders')
		ORDER BY 1, 2`,
		"public dim table admin\npublic fact table admin\npublic orders table admin\npublic v_fact view admin")
	// JDBC getColumns shape
	f.checkRows(`SELECT a.attnum, a.attname, t.typname, a.attnotnull, format_type(a.atttypid, a.atttypmod), a.atthasdef
		FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
		JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid JOIN pg_catalog.pg_type t ON a.atttypid = t.oid
		WHERE n.nspname = 'public' AND c.relname = 'fact' AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum`,
		"1 id int8 false bigint true\n2 dim_id int4 false integer false\n3 amount float8 false double precision false\n4 at timestamp false timestamp without time zone false")
	f.checkRows(`SELECT column_name, data_type, is_nullable, column_default FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'dim' ORDER BY ordinal_position`,
		"id integer NO NULL\nname character varying YES 'x'")
	f.checkRows(`SELECT table_name, table_type FROM information_schema.tables WHERE table_name LIKE '%fact%' ORDER BY 1`,
		"fact BASE TABLE\nv_fact VIEW")
	f.checkRows(`SELECT tc.constraint_type, kcu.column_name FROM information_schema.table_constraints tc
		JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name
		WHERE tc.table_name IN ('dim', 'fact') ORDER BY 1`, "FOREIGN KEY dim_id\nPRIMARY KEY id")
	f.checkRows(`SELECT contype, conkey, confkey FROM pg_constraint WHERE conrelid = (SELECT oid FROM pg_class WHERE relname = 'fact')`, "f {2} {1}")
	f.checkRows(`SELECT viewname, definition LIKE '%sum(amount)%' FROM pg_views WHERE schemaname = 'public'`, "v_fact true")
	// Redshift views
	f.checkRows(`SELECT "column", type, distkey, sortkey, notnull FROM pg_table_def WHERE tablename = 'fact' ORDER BY "column"`,
		"amount double precision false 0 false\nat timestamp without time zone false 1 false\ndim_id integer true 0 false\nid bigint false 2 false")
	f.checkRows(`SELECT "table", diststyle, sortkey1, sortkey_num, tbl_rows, skew_rows >= 1 FROM svv_table_info WHERE "table" IN ('orders', 'regions', 'fact') ORDER BY 1`,
		"fact KEY(dim_id) at 2 0 true\norders KEY(o_cust) o_day 1 12000 true\nregions ALL NULL 0 5 true")
	f.checkRows(`SELECT count(*) FROM svv_columns WHERE table_name = 'orders'`, "6")
	f.checkRows(`SELECT count(*) > 0 FROM pg_type WHERE typname IN ('int8', 'varchar', 'super')`, "true")
	f.checkRows(`SELECT datname FROM pg_database`, "dev")
	f.exec(`SET search_path TO public`)
	f.checkRows(`SELECT setting FROM pg_settings WHERE name = 'search_path'`, "public")
	// catalog queries are not cached and see new tables at once
	f.checkRows(`SELECT count(*) FROM pg_tables WHERE tablename = 'later'`, "0")
	f.exec(`CREATE TABLE later (x INT)`)
	f.checkRows(`SELECT count(*) FROM pg_tables WHERE tablename = 'later'`, "1")
	// joins between catalog and user tables
	f.checkRows(`SELECT t.tablename, count(*) FROM pg_tables t JOIN pg_table_def d ON d.tablename = t.tablename WHERE t.tablename IN ('regions', 'customers') GROUP BY 1 ORDER BY 1`,
		"customers 4\nregions 2")

	// STL_QUERY records history
	f.exec(`SELECT 42 AS marker_query`)
	f.checkRows(`SELECT count(*) > 0 FROM stl_query WHERE querytxt LIKE '%marker_query%'`, "true")

	// STL_LOAD_ERRORS and MAXERROR
	dir := t.TempDir()
	data := "1,a\nx,b\n3,c\n4\n"
	if err := os.WriteFile(filepath.Join(dir, "d.csv"), []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
	f.exec(`CREATE TABLE ld (n INT, s VARCHAR)`)
	_, err := f.s.Query(ctx, `COPY ld FROM '`+dir+`/d.csv' CSV`)
	if err == nil || !strings.Contains(err.Error(), "stl_load_errors") {
		t.Fatalf("COPY with bad rows: %v", err)
	}
	f.checkRows(`SELECT count(*) FROM ld`, "0")
	f.exec(`COPY ld FROM '` + dir + `/d.csv' CSV MAXERROR 5`)
	f.checkRows(`SELECT n FROM ld ORDER BY n`, "1\n3")
	f.checkRows(`SELECT line_number, colname, raw_field_value, err_code FROM stl_load_errors WHERE tbl = (SELECT oid FROM pg_class WHERE relname = 'ld') ORDER BY query, line_number`,
		"2 n x 1207\n2 n x 1207\n4   1214")
}
