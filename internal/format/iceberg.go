package format

import (
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Apache Iceberg tables (read-only). An Iceberg table's data files are not
// found by listing a prefix: the current snapshot in the newest
// metadata/vN.metadata.json names a manifest list (Avro), whose manifests
// (Avro) name the live data files. Data files are Parquet and are read by
// the Parquet reader, mapping columns by name.

func init() {
	Register("iceberg", openParquet)
}

type icebergMeta struct {
	FormatVersion     int    `json:"format-version"`
	Location          string `json:"location"`
	CurrentSnapshotID *int64 `json:"current-snapshot-id"`
	Snapshots         []struct {
		SnapshotID   int64    `json:"snapshot-id"`
		ManifestList string   `json:"manifest-list"`
		Manifests    []string `json:"manifests"` // format v1 alternative
	} `json:"snapshots"`
}

// icebergFiles resolves the live data files of the Iceberg table at
// location.
func icebergFiles(objs storage.ObjectStore, location string) ([]storage.ObjectInfo, error) {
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
	if md.CurrentSnapshotID == nil || *md.CurrentSnapshotID == -1 {
		return nil, nil // table has no snapshot yet: empty
	}
	mapPath := func(p string) string { return icebergKey(p, md.Location, root) }
	var manifests []string
	found := false
	for _, s := range md.Snapshots {
		if s.SnapshotID != *md.CurrentSnapshotID {
			continue
		}
		found = true
		if s.ManifestList == "" {
			manifests = s.Manifests
			break
		}
		ml, err := readAvroObject(objs, mapPath(s.ManifestList))
		if err != nil {
			return nil, err
		}
		for _, r := range ml {
			rec, _ := r.(map[string]any)
			p, _ := rec["manifest_path"].(string)
			if c, _ := rec["content"].(int64); c != 0 {
				// Delete manifest: only allowed when it holds no live files.
				if n := liveCount(rec); n != 0 {
					return nil, errors.New("iceberg: row-level deletes (delete files) are not supported")
				}
				continue
			}
			manifests = append(manifests, p)
		}
	}
	if !found {
		return nil, fmt.Errorf("iceberg: current snapshot %d not found", *md.CurrentSnapshotID)
	}
	var out []storage.ObjectInfo
	for _, mp := range manifests {
		entries, err := readAvroObject(objs, mapPath(mp))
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
				return nil, fmt.Errorf("iceberg: manifest %s: entry without data_file", mp)
			}
			if c, _ := df["content"].(int64); c != 0 {
				return nil, errors.New("iceberg: row-level deletes (delete files) are not supported")
			}
			if f, _ := df["file_format"].(string); f != "" && !strings.EqualFold(f, "parquet") {
				return nil, fmt.Errorf("iceberg: data file format %s is not supported (only PARQUET)", f)
			}
			fp, _ := df["file_path"].(string)
			size, _ := df["file_size_in_bytes"].(int64)
			out = append(out, storage.ObjectInfo{Key: mapPath(fp), Size: size})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func liveCount(rec map[string]any) int64 {
	var n int64
	for _, k := range []string{"added_files_count", "existing_files_count", "added_data_files_count", "existing_data_files_count"} {
		if v, ok := rec[k].(int64); ok {
			n += v
		}
	}
	return n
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
 {"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}]}
]}}]}`
)

var icebergTypes = map[types.Type]string{
	types.Bool: "boolean", types.Int64: "long", types.Float64: "double", types.String: "string",
}

// IcebergDataFile is one Parquet data file of an Iceberg snapshot.
type IcebergDataFile struct {
	Path  string // full URI or path recorded in the manifest
	Rows  int64
	Bytes int64
}

// IcebergSnapshot describes a snapshot for WriteIcebergTable: all of its
// live data files, plus files removed since the previous snapshot (written
// as DELETED manifest entries, which readers skip).
type IcebergSnapshot struct {
	Files   []IcebergDataFile
	Deleted []IcebergDataFile
}

// WriteIcebergTable writes Iceberg (format v2) metadata for a table whose
// Parquet data files already exist: one metadata version, manifest list
// and manifest per snapshot, the last snapshot current. tableLoc is the
// location URI recorded in metadata (paths in Files are under it); root is
// the object key prefix the metadata is stored under.
func WriteIcebergTable(objs storage.ObjectStore, root, tableLoc string, schema *types.Schema, snaps []IcebergSnapshot, deflate bool) error {
	root = strings.TrimSuffix(strings.TrimPrefix(root, "/"), "/")
	tableLoc = strings.TrimSuffix(tableLoc, "/")
	var fields []map[string]any
	for i, c := range schema.Cols {
		t, ok := icebergTypes[c.Type]
		if !ok {
			return fmt.Errorf("iceberg: no type for %s", c.Type)
		}
		fields = append(fields, map[string]any{"id": i + 1, "name": c.Name, "required": false, "type": t})
	}
	var snapMeta []map[string]any
	for i, s := range snaps {
		id := int64(1000 + i)
		seq := int64(i + 1)
		var entries []any
		for _, st := range []struct {
			files  []IcebergDataFile
			status int64
		}{{s.Files, 1}, {s.Deleted, 2}} {
			for _, f := range st.files {
				entries = append(entries, map[string]any{
					"status": st.status, "snapshot_id": id, "sequence_number": seq, "file_sequence_number": seq,
					"data_file": map[string]any{
						"content": int64(0), "file_path": f.Path, "file_format": "PARQUET",
						"partition": map[string]any{}, "record_count": f.Rows, "file_size_in_bytes": f.Bytes,
						"column_sizes": nil,
					},
				})
			}
		}
		man, err := WriteAvroFile(icebergManifestSchema, entries, map[string]string{"format-version": "2", "content": "data"}, deflate)
		if err != nil {
			return err
		}
		manName := fmt.Sprintf("metadata/manifest-%d.avro", id)
		if err := storage.PutBytes(objs, root+"/"+manName, man); err != nil {
			return err
		}
		list, err := WriteAvroFile(icebergManifestListSchema, []any{map[string]any{
			"manifest_path": tableLoc + "/" + manName, "manifest_length": int64(len(man)),
			"partition_spec_id": int64(0), "content": int64(0), "sequence_number": seq,
			"min_sequence_number": seq, "added_snapshot_id": id,
			"added_files_count": int64(len(s.Files)), "existing_files_count": int64(0),
			"deleted_files_count": int64(len(s.Deleted)), "added_rows_count": int64(0),
			"existing_rows_count": int64(0), "deleted_rows_count": int64(0),
		}}, map[string]string{"format-version": "2"}, deflate)
		if err != nil {
			return err
		}
		listName := fmt.Sprintf("metadata/snap-%d.avro", id)
		if err := storage.PutBytes(objs, root+"/"+listName, list); err != nil {
			return err
		}
		snapMeta = append(snapMeta, map[string]any{
			"snapshot-id": id, "sequence-number": seq, "timestamp-ms": 1700000000000 + int64(i),
			"manifest-list": tableLoc + "/" + listName, "summary": map[string]string{"operation": "append"},
			"schema-id": 0,
		})
		md := map[string]any{
			"format-version": 2, "table-uuid": "00000000-0000-0000-0000-000000000001",
			"location": tableLoc, "last-sequence-number": seq, "last-updated-ms": 1700000000000 + int64(i),
			"last-column-id": len(schema.Cols), "current-schema-id": 0,
			"schemas":         []any{map[string]any{"type": "struct", "schema-id": 0, "fields": fields}},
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
