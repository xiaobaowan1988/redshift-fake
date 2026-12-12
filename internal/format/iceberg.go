package format

import (
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// Apache Iceberg tables (read-only). An Iceberg table's data files are not
// found by listing a prefix: the current snapshot in the newest
// metadata/vN.metadata.json names a manifest list (Avro), whose manifests
// (Avro) name the live data and delete files. Data files are Parquet or
// Avro; columns are matched by Iceberg field id (so renamed columns still
// read their old files), falling back to names. Row-level deletes (format
// v2) are resolved into deleted row positions per data file: position
// delete files list (file, position) pairs, equality delete files list
// column values whose matching rows are deleted, each applying only to
// data files of an older sequence number.

func init() {
	Register("iceberg", openParquet)
}

type icebergField struct {
	ID   int             `json:"id"`
	Name string          `json:"name"`
	Type json.RawMessage `json:"type"`
}

type icebergSchema struct {
	SchemaID int            `json:"schema-id"`
	Fields   []icebergField `json:"fields"`
}

type icebergMeta struct {
	FormatVersion     int             `json:"format-version"`
	Location          string          `json:"location"`
	CurrentSchemaID   int             `json:"current-schema-id"`
	Schemas           []icebergSchema `json:"schemas"`
	Schema            *icebergSchema  `json:"schema"` // format v1
	CurrentSnapshotID *int64          `json:"current-snapshot-id"`
	Snapshots         []struct {
		SnapshotID   int64    `json:"snapshot-id"`
		ManifestList string   `json:"manifest-list"`
		Manifests    []string `json:"manifests"` // format v1 alternative
	} `json:"snapshots"`
}

func (md *icebergMeta) currentSchema() *icebergSchema {
	for i := range md.Schemas {
		if md.Schemas[i].SchemaID == md.CurrentSchemaID {
			return &md.Schemas[i]
		}
	}
	if md.Schema != nil {
		return md.Schema
	}
	if len(md.Schemas) > 0 {
		return &md.Schemas[len(md.Schemas)-1]
	}
	return &icebergSchema{}
}

// icebergType maps a primitive Iceberg type to a column type.
func icebergType(raw json.RawMessage) (types.Type, bool) {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return types.Unknown, false // nested type
	}
	switch {
	case s == "int" || s == "long" || s == "date" || s == "time" || strings.HasPrefix(s, "timestamp"):
		return types.Int64, true
	case strings.HasPrefix(s, "decimal("):
		// decimal(p, s)
		var p, sc int
		if _, err := fmt.Sscanf(strings.ReplaceAll(s, " ", ""), "decimal(%d,%d)", &p, &sc); err == nil && p >= 1 && p <= types.MaxDecimalPrecision {
			return types.Decimal(p, sc), true
		}
		return types.Float64, true
	case s == "float" || s == "double" || strings.HasPrefix(s, "decimal"):
		return types.Float64, true
	case s == "boolean":
		return types.Bool, true
	case s == "string" || s == "uuid":
		return types.String, true
	}
	return types.Unknown, false
}

// LakeFile is one data file of an external table to scan.
type LakeFile struct {
	Key      string
	Format   string // reader format name
	Size     int64
	Deleted  []int64 // sorted deleted row positions (Iceberg row-level deletes)
	FieldIDs []int   // per table column (Iceberg), nil to match by name
}

// ListLakeFiles lists the data files of an external table for scanning.
func ListLakeFiles(objs storage.ObjectStore, location, name string, schema *types.Schema) ([]LakeFile, error) {
	if strings.EqualFold(name, "iceberg") {
		return icebergTable(objs, location, schema)
	}
	fs, err := ListFiles(objs, location, name)
	if err != nil {
		return nil, err
	}
	out := make([]LakeFile, len(fs))
	for i, f := range fs {
		out[i] = LakeFile{Key: f.Key, Format: name, Size: f.Size}
	}
	return out, nil
}

// icebergFiles lists the live data files of the Iceberg table at location.
func icebergFiles(objs storage.ObjectStore, location string) ([]storage.ObjectInfo, error) {
	fs, err := icebergTable(objs, location, nil)
	if err != nil {
		return nil, err
	}
	out := make([]storage.ObjectInfo, len(fs))
	for i, f := range fs {
		out[i] = storage.ObjectInfo{Key: f.Key, Size: f.Size}
	}
	return out, nil
}

type icebergEntry struct {
	path    string // as recorded (URI)
	key     string // object key
	format  string
	content int64
	seq     int64
	size    int64
	eqIDs   []int
}

// icebergTable resolves the current snapshot of the Iceberg table at
// location: its data files with their deleted positions, and the field
// ids of schema's columns (when schema is given).
func icebergTable(objs storage.ObjectStore, location string, schema *types.Schema) ([]LakeFile, error) {
	root := strings.TrimSuffix(strings.TrimPrefix(location, "/"), "/")
	metaKey, err := icebergMetadataKey(objs, root)
	if err != nil {
		return nil, err
	}
	b, err := storage.Get(objs, metaKey)
	if err != nil {
		return nil, fmt.Errorf("iceberg: %s: %w", metaKey, err)
	}
	var md icebergMeta
	if err := json.Unmarshal(b, &md); err != nil {
		return nil, fmt.Errorf("iceberg: %s: %w", metaKey, err)
	}
	if md.FormatVersion > 2 {
		return nil, fmt.Errorf("iceberg: unsupported format version %d", md.FormatVersion)
	}
	cur := md.currentSchema()
	var ids []int
	if schema != nil {
		ids = make([]int, len(schema.Cols))
		for i, c := range schema.Cols {
			ids[i] = fieldIDByPath(cur.Fields, c.Name)
		}
	}
	if md.CurrentSnapshotID == nil || *md.CurrentSnapshotID == -1 {
		return nil, nil // table has no snapshot yet: empty
	}
	mapPath := func(p string) string { return icebergKey(p, md.Location, root) }
	type manifest struct {
		path string
		seq  int64
	}
	var manifests []manifest
	found := false
	for _, s := range md.Snapshots {
		if s.SnapshotID != *md.CurrentSnapshotID {
			continue
		}
		found = true
		if s.ManifestList == "" {
			for _, m := range s.Manifests {
				manifests = append(manifests, manifest{path: m})
			}
			break
		}
		ml, err := readAvroObject(objs, mapPath(s.ManifestList))
		if err != nil {
			return nil, err
		}
		for _, r := range ml {
			rec, _ := r.(map[string]any)
			p, _ := rec["manifest_path"].(string)
			seq, _ := rec["sequence_number"].(int64)
			manifests = append(manifests, manifest{path: p, seq: seq})
		}
	}
	if !found {
		return nil, fmt.Errorf("iceberg: current snapshot %d not found", *md.CurrentSnapshotID)
	}
	var data, posDel, eqDel []icebergEntry
	for _, mf := range manifests {
		entries, err := readAvroObject(objs, mapPath(mf.path))
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			rec, _ := e.(map[string]any)
			if st, _ := rec["status"].(int64); st == 2 { // DELETED
				continue
			}
			df, _ := rec["data_file"].(map[string]any)
			if df == nil {
				return nil, fmt.Errorf("iceberg: manifest %s: entry without data_file", mf.path)
			}
			ent := icebergEntry{seq: mf.seq}
			if s, ok := rec["sequence_number"].(int64); ok {
				ent.seq = s
			}
			ent.content, _ = df["content"].(int64)
			ent.path, _ = df["file_path"].(string)
			ent.key = mapPath(ent.path)
			ent.size, _ = df["file_size_in_bytes"].(int64)
			f, _ := df["file_format"].(string)
			switch strings.ToUpper(f) {
			case "", "PARQUET":
				ent.format = "parquet"
			case "AVRO":
				ent.format = "avro"
			default:
				return nil, fmt.Errorf("iceberg: %s data files are not supported (PARQUET and AVRO are)", f)
			}
			if eq, ok := df["equality_ids"].([]any); ok {
				for _, x := range eq {
					id, _ := x.(int64)
					ent.eqIDs = append(ent.eqIDs, int(id))
				}
			}
			switch ent.content {
			case 0:
				data = append(data, ent)
			case 1:
				posDel = append(posDel, ent)
			case 2:
				eqDel = append(eqDel, ent)
			default:
				return nil, fmt.Errorf("iceberg: unknown file content %d", ent.content)
			}
		}
	}
	deleted := make([]map[int64]bool, len(data))
	mark := func(i int, pos int64) {
		if deleted[i] == nil {
			deleted[i] = map[int64]bool{}
		}
		deleted[i][pos] = true
	}
	// Position deletes apply to data files with sequence number <= theirs.
	byPath := map[string][]int{}
	for i, d := range data {
		byPath[d.path] = append(byPath[d.path], i)
	}
	posSchema := &types.Schema{Cols: []types.Column{{Name: "file_path", Type: types.String}, {Name: "pos", Type: types.Int64}}}
	for _, pd := range posDel {
		err := scanAll(objs, pd.key, pd.format, posSchema, nil, func(_ int64, row []types.Value) {
			if row[0].Null || row[1].Null {
				return
			}
			for _, i := range byPath[row[0].S] {
				if data[i].seq <= pd.seq {
					mark(i, row[1].I)
				}
			}
		})
		if err != nil {
			return nil, err
		}
	}
	// Equality deletes apply to data files with a lower sequence number.
	for _, ed := range eqDel {
		if len(ed.eqIDs) == 0 {
			return nil, fmt.Errorf("iceberg: equality delete file %s without equality_ids", ed.path)
		}
		es := &types.Schema{}
		for _, id := range ed.eqIDs {
			var col *types.Column
			for _, f := range cur.Fields {
				if f.ID == id {
					t, ok := icebergType(f.Type)
					if !ok {
						return nil, fmt.Errorf("iceberg: equality delete on non-primitive field %s", f.Name)
					}
					col = &types.Column{Name: f.Name, Type: t}
				}
			}
			if col == nil {
				return nil, fmt.Errorf("iceberg: equality delete on unknown field id %d", id)
			}
			es.Cols = append(es.Cols, *col)
		}
		keys := map[string]bool{}
		err := scanAll(objs, ed.key, ed.format, es, ed.eqIDs, func(_ int64, row []types.Value) {
			keys[string(rowKey(row))] = true
		})
		if err != nil {
			return nil, err
		}
		if len(keys) == 0 {
			continue
		}
		for i, d := range data {
			if d.seq >= ed.seq {
				continue
			}
			err := scanAll(objs, d.key, d.format, es, ed.eqIDs, func(pos int64, row []types.Value) {
				if keys[string(rowKey(row))] {
					mark(i, pos)
				}
			})
			if err != nil {
				return nil, err
			}
		}
	}
	out := make([]LakeFile, len(data))
	for i, d := range data {
		out[i] = LakeFile{Key: d.key, Format: d.format, Size: d.size, FieldIDs: ids}
		for p := range deleted[i] {
			out[i].Deleted = append(out[i].Deleted, p)
		}
		sort.Slice(out[i].Deleted, func(a, b int) bool { return out[i].Deleted[a] < out[i].Deleted[b] })
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func rowKey(row []types.Value) []byte {
	var k []byte
	for _, v := range row {
		k = types.AppendKey(k, v)
	}
	return k
}

// scanAll reads every row of a file (with the given columns), calling fn
// with each row's position in the file.
func scanAll(objs storage.ObjectStore, key, fm string, schema *types.Schema, ids []int, fn func(pos int64, row []types.Value)) error {
	r, err := Open(objs, key, fm, schema, Options{FieldIDs: ids})
	if err != nil {
		return fmt.Errorf("iceberg: %w", err)
	}
	defer r.Close()
	var pos int64
	row := make([]types.Value, len(schema.Cols))
	for rg := 0; rg < r.NumRowGroups(); rg++ {
		vecs := make([]*vector.Vector, len(schema.Cols))
		for c := range vecs {
			if vecs[c], err = r.ReadColumn(rg, c); err != nil {
				return err
			}
		}
		for i := 0; i < r.RowGroupRows(rg); i++ {
			for c, v := range vecs {
				row[c] = v.Value(i)
			}
			fn(pos, row)
			pos++
		}
	}
	return nil
}

// icebergMetadataKey finds the current metadata file: the version named by
// metadata/version-hint.text, else the highest-numbered *.metadata.json.
func icebergMetadataKey(objs storage.ObjectStore, root string) (string, error) {
	dir := root + "/metadata/"
	if b, err := storage.Get(objs, dir+"version-hint.text"); err == nil {
		v := strings.TrimSpace(string(b))
		if _, err := strconv.Atoi(v); err == nil {
			return dir + "v" + v + ".metadata.json", nil
		}
	}
	list, err := objs.List(dir)
	if err != nil {
		return "", err
	}
	best, bestV := "", -1
	for _, o := range list {
		name := path.Base(o.Key)
		if !strings.HasSuffix(name, ".metadata.json") {
			continue
		}
		// vN.metadata.json or NNNNN-<uuid>.metadata.json
		num := strings.TrimPrefix(name, "v")
		if i := strings.IndexAny(num, "-."); i >= 0 {
			num = num[:i]
		}
		v, err := strconv.Atoi(num)
		if err != nil {
			continue
		}
		if v > bestV {
			best, bestV = o.Key, v
		}
	}
	if best == "" {
		return "", fmt.Errorf("iceberg: no metadata file under %s", dir)
	}
	return best, nil
}

// icebergKey maps a path recorded in Iceberg metadata (usually an absolute
// URI under the table's original location, e.g. s3://bucket/wh/t/data/x)
// to an object key under the external table's LOCATION.
func icebergKey(p, tableLoc, root string) string {
	tableLoc = strings.TrimSuffix(tableLoc, "/")
	if tableLoc != "" && strings.HasPrefix(p, tableLoc+"/") {
		return root + "/" + strings.TrimPrefix(p, tableLoc+"/")
	}
	if i := strings.Index(p, "://"); i >= 0 {
		rest := p[i+3:]
		if j := strings.IndexByte(rest, '/'); j >= 0 {
			p = rest[j:]
		} else {
			p = rest
		}
	}
	return strings.TrimPrefix(p, "/")
}

func readAvroObject(objs storage.ObjectStore, key string) ([]any, error) {
	b, err := storage.Get(objs, key)
	if err != nil {
		return nil, fmt.Errorf("iceberg: %s: %w", key, err)
	}
	recs, _, err := ReadAvroFile(b)
	if err != nil {
		return nil, fmt.Errorf("iceberg: %s: %w", key, err)
	}
	return recs, nil
}

// Avro schemas Iceberg uses for manifest lists and manifests (the subset
// of fields this engine reads and writes; format v2).
const (
	icebergManifestListSchema = `{"type":"record","name":"manifest_file","fields":[
{"name":"manifest_path","type":"string"},
{"name":"manifest_length","type":"long"},
{"name":"partition_spec_id","type":"int"},
{"name":"content","type":"int"},
{"name":"sequence_number","type":"long"},
{"name":"min_sequence_number","type":"long"},
{"name":"added_snapshot_id","type":"long"},
{"name":"added_files_count","type":"int"},
{"name":"existing_files_count","type":"int"},
{"name":"deleted_files_count","type":"int"},
{"name":"added_rows_count","type":"long"},
{"name":"existing_rows_count","type":"long"},
{"name":"deleted_rows_count","type":"long"}]}`
	icebergManifestSchema = `{"type":"record","name":"manifest_entry","fields":[
{"name":"status","type":"int"},
{"name":"snapshot_id","type":["null","long"]},
{"name":"sequence_number","type":["null","long"]},
{"name":"file_sequence_number","type":["null","long"]},
{"name":"data_file","type":{"type":"record","name":"r2","fields":[
 {"name":"content","type":"int"},
 {"name":"file_path","type":"string"},
 {"name":"file_format","type":"string"},
 {"name":"partition","type":{"type":"record","name":"r102","fields":[]}},
 {"name":"record_count","type":"long"},
 {"name":"file_size_in_bytes","type":"long"},
 {"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}]},
 {"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}
]}}]}`
)

var icebergTypes = map[types.Type]string{
	types.Bool: "boolean", types.Int64: "long", types.Float64: "double", types.String: "string",
}

// IcebergField is a column of an Iceberg schema.
type IcebergField struct {
	ID   int
	Name string
	Type types.Type
}

// IcebergFields numbers a schema's columns 1..n.
func IcebergFields(s *types.Schema) []IcebergField {
	out := make([]IcebergField, len(s.Cols))
	for i, c := range s.Cols {
		out[i] = IcebergField{ID: i + 1, Name: c.Name, Type: c.Type}
	}
	return out
}

// IcebergDataFile is one file of an Iceberg snapshot.
type IcebergDataFile struct {
	Path        string // full URI or path recorded in the manifest
	Rows        int64
	Bytes       int64
	Content     int    // 0 data, 1 position deletes, 2 equality deletes
	Format      string // PARQUET (default) or AVRO
	EqualityIDs []int  // equality deletes: the field ids compared
	Seq         int64  // data sequence number (0: the snapshot's)
}

// IcebergSnapshot describes a snapshot for WriteIcebergTable: all of its
// live data and delete files, files removed since the previous snapshot
// (written as DELETED manifest entries, which readers skip) and, when the
// schema changed, the new schema.
type IcebergSnapshot struct {
	Files   []IcebergDataFile
	Deleted []IcebergDataFile
	Schema  []IcebergField
}

// WriteIcebergTable writes Iceberg (format v2) metadata for a table whose
// data files already exist: one metadata version, manifest list and data /
// delete manifests per snapshot, the last snapshot current. tableLoc is the
// location URI recorded in metadata (paths in Files are under it); root is
// the object key prefix the metadata is stored under.
func WriteIcebergTable(objs storage.ObjectStore, root, tableLoc string, schema []IcebergField, snaps []IcebergSnapshot, deflate bool) error {
	root = strings.TrimSuffix(strings.TrimPrefix(root, "/"), "/")
	tableLoc = strings.TrimSuffix(tableLoc, "/")
	var schemas []any
	addSchema := func(fs []IcebergField) error {
		var fields []map[string]any
		for _, f := range fs {
			t, ok := icebergTypes[f.Type]
			if f.Type.IsDecimal() {
				t, ok = fmt.Sprintf("decimal(%d, %d)", f.Type.Prec(), f.Type.Scale()), true
			}
			if !ok {
				return fmt.Errorf("iceberg: no type for %s", f.Type)
			}
			fields = append(fields, map[string]any{"id": f.ID, "name": f.Name, "required": false, "type": t})
		}
		schemas = append(schemas, map[string]any{"type": "struct", "schema-id": len(schemas), "fields": fields})
		return nil
	}
	if err := addSchema(schema); err != nil {
		return err
	}
	lastID := 0
	var snapMeta []map[string]any
	for i, s := range snaps {
		if s.Schema != nil {
			if err := addSchema(s.Schema); err != nil {
				return err
			}
			schema = s.Schema
		}
		for _, f := range schema {
			lastID = max(lastID, f.ID)
		}
		id := int64(1000 + i)
		seq := int64(i + 1)
		var list []any
		for content, kind := range []string{"data", "deletes"} {
			var entries []any
			counts := [3]int64{}
			for _, st := range []struct {
				files  []IcebergDataFile
				status int64
			}{{s.Files, 1}, {s.Deleted, 2}} {
				for _, f := range st.files {
					if (f.Content != 0) != (content == 1) {
						continue
					}
					counts[st.status]++
					fseq := f.Seq
					if fseq == 0 {
						fseq = seq
					}
					fm := f.Format
					if fm == "" {
						fm = "PARQUET"
					}
					var eq any
					if len(f.EqualityIDs) > 0 {
						var l []any
						for _, x := range f.EqualityIDs {
							l = append(l, int64(x))
						}
						eq = l
					}
					entries = append(entries, map[string]any{
						"status": st.status, "snapshot_id": id, "sequence_number": fseq, "file_sequence_number": fseq,
						"data_file": map[string]any{
							"content": int64(f.Content), "file_path": f.Path, "file_format": fm,
							"partition": map[string]any{}, "record_count": f.Rows, "file_size_in_bytes": f.Bytes,
							"column_sizes": nil, "equality_ids": eq,
						},
					})
				}
			}
			if len(entries) == 0 {
				continue
			}
			man, err := WriteAvroFile(icebergManifestSchema, entries, map[string]string{"format-version": "2", "content": kind}, deflate)
			if err != nil {
				return err
			}
			manName := fmt.Sprintf("metadata/manifest-%d-%s.avro", id, kind)
			if err := storage.PutBytes(objs, root+"/"+manName, man); err != nil {
				return err
			}
			list = append(list, map[string]any{
				"manifest_path": tableLoc + "/" + manName, "manifest_length": int64(len(man)),
				"partition_spec_id": int64(0), "content": int64(content), "sequence_number": seq,
				"min_sequence_number": int64(1), "added_snapshot_id": id,
				"added_files_count": counts[1], "existing_files_count": int64(0),
				"deleted_files_count": counts[2], "added_rows_count": int64(0),
				"existing_rows_count": int64(0), "deleted_rows_count": int64(0),
			})
		}
		lb, err := WriteAvroFile(icebergManifestListSchema, list, map[string]string{"format-version": "2"}, deflate)
		if err != nil {
			return err
		}
		listName := fmt.Sprintf("metadata/snap-%d.avro", id)
		if err := storage.PutBytes(objs, root+"/"+listName, lb); err != nil {
			return err
		}
		snapMeta = append(snapMeta, map[string]any{
			"snapshot-id": id, "sequence-number": seq, "timestamp-ms": 1700000000000 + int64(i),
			"manifest-list": tableLoc + "/" + listName, "summary": map[string]string{"operation": "append"},
			"schema-id": len(schemas) - 1,
		})
		md := map[string]any{
			"format-version": 2, "table-uuid": "00000000-0000-0000-0000-000000000001",
			"location": tableLoc, "last-sequence-number": seq, "last-updated-ms": 1700000000000 + int64(i),
			"last-column-id": lastID, "current-schema-id": len(schemas) - 1, "schemas": schemas,
			"default-spec-id": 0, "partition-specs": []any{map[string]any{"spec-id": 0, "fields": []any{}}},
			"last-partition-id": 999, "default-sort-order-id": 0,
			"sort-orders":         []any{map[string]any{"order-id": 0, "fields": []any{}}},
			"current-snapshot-id": id, "snapshots": snapMeta,
		}
		b, err := json.MarshalIndent(md, "", "  ")
		if err != nil {
			return err
		}
		if err := storage.PutBytes(objs, fmt.Sprintf("%s/metadata/v%d.metadata.json", root, i+1), b); err != nil {
			return err
		}
	}
	return storage.PutBytes(objs, root+"/metadata/version-hint.text", []byte(strconv.Itoa(len(snaps))))
}

// fieldIDByPath finds the field id of a column: a top-level field, or for
// a dotted name a field of nested structs (0 if none).
func fieldIDByPath(fields []icebergField, name string) int {
	for _, f := range fields {
		if strings.EqualFold(f.Name, name) {
			return f.ID
		}
	}
	head, rest, ok := strings.Cut(name, ".")
	if !ok {
		return 0
	}
	for _, f := range fields {
		if !strings.EqualFold(f.Name, head) {
			continue
		}
		var st struct {
			Type   string         `json:"type"`
			Fields []icebergField `json:"fields"`
		}
		if json.Unmarshal(f.Type, &st) == nil && st.Type == "struct" {
			return fieldIDByPath(st.Fields, rest)
		}
	}
	return 0
}
