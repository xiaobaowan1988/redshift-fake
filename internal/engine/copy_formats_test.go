package engine

import (
	"bytes"
	"encoding/binary"
	"hash/adler32"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	lzo "github.com/rasky/go-lzo"
	"github.com/scritchley/orc"

	"github.com/xiaobaowan1988/redshift-fake/internal/format"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// lzopFile builds an lzop file holding data in blocks of blockSize.
func lzopFile(data []byte, blockSize int) []byte {
	var b bytes.Buffer
	be32 := func(v uint32) { binary.Write(&b, binary.BigEndian, v) }
	be16 := func(v uint16) { binary.Write(&b, binary.BigEndian, v) }
	b.Write(lzopMagic)
	be16(0x1030) // version
	be16(0x2080) // library version
	be16(0x0940) // version needed
	b.WriteByte(1)
	b.WriteByte(5)
	be32(lzopAdler32D | lzopAdler32C)
	be32(0o100644)
	be32(0)
	be32(0)
	b.WriteByte(0) // no name
	be32(0)        // header checksum (not verified)
	for len(data) > 0 {
		n := min(blockSize, len(data))
		blk := data[:n]
		data = data[n:]
		c := lzo.Compress1X(blk)
		be32(uint32(n))
		if len(c) >= n {
			be32(uint32(n))
			be32(adler32.Checksum(blk))
			b.Write(blk)
			continue
		}
		be32(uint32(len(c)))
		be32(adler32.Checksum(blk))
		be32(adler32.Checksum(c))
		b.Write(c)
	}
	be32(0)
	return b.Bytes()
}

func TestCopyUnloadFormats(t *testing.T) {
	l, err := NewLocal(LocalOptions{Dir: t.TempDir(), Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := l.NewSession()
	dir := t.TempDir()
	rsExec(t, s,
		`create table src (id int, name varchar(20), price float8)`,
		`insert into src values (1, 'apple', 1.5), (2, 'pear', 2.25), (3, null, 3), (4, 'kiwi', null)`,
		`create table dst (id int, name varchar(20), price float8)`,
	)
	check := func(what string) {
		t.Helper()
		got := rsRows(t, s, `select id, name, price from dst order by id`)
		want := rsRows(t, s, `select id, name, price from src order by id`)
		if got != want {
			t.Errorf("%s:\n got %s\nwant %s", what, got, want)
		}
		rsExec(t, s, `truncate dst`)
	}

	// UNLOAD BZIP2 round trip
	rsExec(t, s, `unload ('select * from src') to '`+dir+`/bz_' bzip2 parallel off`)
	if _, err := os.Stat(filepath.Join(dir, "bz_000.bz2")); err != nil {
		t.Fatalf("bzip2 output: %v", err)
	}
	rsExec(t, s, `copy dst from '`+dir+`/bz_' bzip2 emptyasnull`)
	check("bzip2")

	// FIXEDWIDTH both ways
	rsExec(t, s, `unload ('select * from src order by id') to '`+dir+`/fw_' fixedwidth 'id:3,name:8,price:6' null as '' parallel off`)
	raw, err := os.ReadFile(filepath.Join(dir, "fw_000"))
	if err != nil {
		t.Fatal(err)
	}
	if lines := strings.Split(string(raw), "\n"); lines[0] != "1  apple   1.5   " {
		t.Errorf("fixed-width line %q", lines[0])
	}
	rsExec(t, s, `copy dst from '`+dir+`/fw_' fixedwidth 'id:3,name:8,price:6' trimblanks emptyasnull`)
	check("fixedwidth")
	if _, err := s.Execute(t.Context(), `unload ('select * from src') to '`+dir+`/fw2_' fixedwidth 'id:1,name:2,price:3'`); err == nil {
		t.Error("UNLOAD FIXEDWIDTH accepted a value wider than its column")
	}

	// LZOP
	var text bytes.Buffer
	for i := 0; i < 3000; i++ {
		text.WriteString("7|lzo row|0.5\n")
	}
	if err := os.WriteFile(filepath.Join(dir, "data.lzo"), lzopFile(text.Bytes(), 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	rsExec(t, s, `copy dst from '`+dir+`/data.lzo' lzop`)
	if got := rsRows(t, s, `select count(*), min(name), sum(price) from dst`); got != "3000,lzo row,1500" {
		t.Errorf("lzop: %s", got)
	}
	rsExec(t, s, `truncate dst`)

	// AVRO
	avro, err := format.WriteAvroData([]format.AvroField{{Name: "ID", Type: types.Int64}, {Name: "name", Type: types.String},
		{Name: "price", Type: types.Float64}}, [][]types.Value{
		{types.IntValue(1), types.StringValue("apple"), types.FloatValue(1.5)},
		{types.IntValue(2), types.StringValue("pear"), types.FloatValue(2.25)},
		{types.IntValue(3), types.NullValue(types.String), types.FloatValue(3)},
		{types.IntValue(4), types.StringValue("kiwi"), types.NullValue(types.Float64)},
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(dir, "data.avro"), avro, 0o644)
	rsExec(t, s, `copy dst from '`+dir+`/data.avro' format as avro 'auto ignorecase'`)
	check("avro")

	// ORC
	schema, err := orc.ParseSchema("struct<id:bigint,name:string,price:double,ts:timestamp>")
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(dir, "data.orc"))
	if err != nil {
		t.Fatal(err)
	}
	w, err := orc.NewWriter(f, orc.SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC)
	for _, r := range [][]any{{int64(1), "apple", 1.5, ts}, {int64(2), "pear", 2.25, ts}, {int64(3), nil, 3.0, ts}, {int64(4), "kiwi", nil, ts}} {
		if err := w.Write(r...); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	rsExec(t, s, `copy dst from '`+dir+`/data.orc' format as orc`)
	check("orc")
	ob, _ := os.ReadFile(filepath.Join(dir, "data.orc"))
	if err := storage.PutBytes(l.Objects, "lake/orc/part-0.orc", ob); err != nil {
		t.Fatal(err)
	}
	rsExec(t, s, `create external table ext_orc (id bigint, ts timestamp) stored as orc location 'lake/orc/'`)
	if got := rsRows(t, s, `select count(*), max(ts) from ext_orc where id > 1`); got != "3,2024-05-06 07:08:09" {
		t.Errorf("external ORC table: %s", got)
	}

	// NULL dates stay NULL (the ORC library's date reader ignores them).
	dschema, err := orc.ParseSchema("struct<id:bigint,d:date>")
	if err != nil {
		t.Fatal(err)
	}
	df, err := os.Create(filepath.Join(dir, "dates.orc"))
	if err != nil {
		t.Fatal(err)
	}
	dw, err := orc.NewWriter(df, orc.SetSchema(dschema))
	if err != nil {
		t.Fatal(err)
	}
	d1 := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, r := range [][]any{{int64(1), d1}, {int64(2), nil}, {int64(3), d1.AddDate(0, 0, 5)}, {int64(4), nil}, {int64(5), d1.AddDate(0, 0, 9)}} {
		if err := dw.Write(r...); err != nil {
			t.Fatal(err)
		}
	}
	if err := dw.Close(); err != nil {
		t.Fatal(err)
	}
	df.Close()
	rsExec(t, s, `create table dates (id int, d date)`)
	rsExec(t, s, `copy dates from '`+dir+`/dates.orc' format as orc`)
	if got := rsRows(t, s, `select id, coalesce(d::varchar, 'null') from dates order by id`); got != "1,2024-01-02;2,null;3,2024-01-07;4,null;5,2024-01-11" {
		t.Errorf("ORC null dates: %s", got)
	}
}
