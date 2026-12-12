package engine

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/dsnet/compress/bzip2"
	"github.com/klauspost/compress/zstd"
	"github.com/xiaobaowan1988/redshift-fake/internal/format"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// unload runs a query and writes its result under a path prefix (an
// object store s3:// prefix or a local path), named as Redshift names
// them: <prefix>0000_part_00 (PARALLEL OFF: <prefix>000), with .parquet
// for Parquet and .gz / .bz2 / .zst for compressed output. With PARTITION
// BY, each partition goes to <prefix>col=value/... without the partition
// columns.
func (s *Session) unload(ctx context.Context, st *sql.Unload) (*types.Result, error) {
	saved := s.Settings.ResultCache
	s.Settings.ResultCache = false
	r, _, err := s.query(ctx, st.Query, false)
	s.Settings.ResultCache = saved
	if err != nil {
		return nil, err
	}
	cols := make([]types.Column, len(r.Columns))
	for i, c := range r.Columns {
		cols[i] = c
		if c.Type == types.Unknown {
			cols[i].Type = types.String
		}
	}
	cols = uniqueNames(cols)
	// partitions
	var pidx []int
	for _, p := range st.PartitionBy {
		k := -1
		for i, c := range cols {
			if strings.EqualFold(c.Name, p) {
				k = i
			}
		}
		if k < 0 {
			return nil, fmt.Errorf("UNLOAD: partition column %s is not in the query", p)
		}
		pidx = append(pidx, k)
	}
	type part struct {
		dir  string
		rows [][]types.Value
	}
	parts := map[string]*part{}
	var order []string
	keep := make([]int, 0, len(cols))
	for i := range cols {
		isP := false
		for _, k := range pidx {
			isP = isP || k == i
		}
		if !isP {
			keep = append(keep, i)
		}
	}
	for _, row := range r.Rows {
		dir := ""
		for n, k := range pidx {
			v := "__HIVE_DEFAULT_PARTITION__"
			if !row[k].Null {
				v = row[k].String()
			}
			dir += st.PartitionBy[n] + "=" + v + "/"
		}
		p := parts[dir]
		if p == nil {
			p = &part{dir: dir}
			parts[dir] = p
			order = append(order, dir)
		}
		out := make([]types.Value, len(keep))
		for j, k := range keep {
			out[j] = row[k]
		}
		p.rows = append(p.rows, out)
	}
	if len(order) == 0 {
		parts[""] = &part{}
		order = []string{""}
	}
	sort.Strings(order)
	outCols := make([]types.Column, len(keep))
	for j, k := range keep {
		outCols[j] = cols[k]
	}
	prefix := st.Path
	for _, dir := range order {
		data, err := encodeUnload(st, outCols, parts[dir].rows)
		if err != nil {
			return nil, err
		}
		name := "0000_part_00"
		if st.Single {
			name = "000"
		}
		if st.Format == "parquet" {
			name += ".parquet"
		}
		switch st.Compression {
		case "gzip":
			name += ".gz"
		case "bzip2":
			name += ".bz2"
		case "zstd":
			name += ".zst"
		}
		if err := s.writeUnloadFile(prefix, dir, name, data); err != nil {
			return nil, err
		}
	}
	return msg("UNLOAD %d", len(r.Rows)), nil
}

func (s *Session) writeUnloadFile(prefix, dir, name string, data []byte) error {
	if strings.HasPrefix(prefix, "s3://") {
		key := strings.TrimPrefix(strings.TrimPrefix(prefix, "s3://"), "/")
		if dir != "" {
			// partitions: <prefix>/col=v/<name> (the prefix's last part
			// stays a file name prefix)
			base := key
			if i := strings.LastIndex(key, "/"); i >= 0 {
				base = key[:i+1] + dir + key[i+1:]
			} else {
				base = dir + key
			}
			key = base
		}
		return storage.PutBytes(s.e.Cat.Objects, key+name, data)
	}
	p := strings.TrimPrefix(prefix, "file://")
	if fi, err := os.Stat(p); err == nil && fi.IsDir() && !strings.HasSuffix(p, "/") {
		p += "/"
	}
	d, base := filepath.Split(p)
	full := filepath.Join(d, dir, base+name)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return err
	}
	return os.WriteFile(full, data, 0o644)
}

func encodeUnload(st *sql.Unload, cols []types.Column, rows [][]types.Value) ([]byte, error) {
	var buf bytes.Buffer
	switch st.Format {
	case "parquet":
		if st.Compression != "" {
			return nil, fmt.Errorf("UNLOAD: PARQUET cannot be combined with %s", strings.ToUpper(st.Compression))
		}
		if err := format.WriteParquet(&buf, &types.Schema{Cols: cols}, rows, 1<<16); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	case "json":
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		for _, row := range rows {
			obj := make(map[string]any, len(cols))
			var keys []string
			for i, c := range cols {
				if row[i].Null {
					continue
				}
				keys = append(keys, c.Name)
				obj[c.Name] = jsonValue(row[i])
			}
			// keep column order
			var sb strings.Builder
			sb.WriteByte('{')
			for k, name := range keys {
				if k > 0 {
					sb.WriteByte(',')
				}
				kb, _ := json.Marshal(name)
				vb, _ := json.Marshal(obj[name])
				if raw, ok := obj[name].(json.RawMessage); ok {
					vb = raw
				}
				sb.Write(kb)
				sb.WriteByte(':')
				sb.Write(vb)
			}
			sb.WriteString("}\n")
			buf.WriteString(sb.String())
		}
		_ = enc
	case "csv":
		w := csv.NewWriter(&buf)
		w.Comma = []rune(st.Delimiter)[0]
		if st.Header {
			h := make([]string, len(cols))
			for i, c := range cols {
				h[i] = c.Name
			}
			_ = w.Write(h)
		}
		rec := make([]string, len(cols))
		for _, row := range rows {
			for i, v := range row {
				rec[i] = st.NullAs
				if !v.Null {
					rec[i] = v.String()
				}
			}
			_ = w.Write(rec)
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return nil, err
		}
	case "fixedwidth":
		widths, err := ParseFixedWidth(st.FixedWidth)
		if err != nil {
			return nil, err
		}
		if len(widths) != len(cols) {
			return nil, fmt.Errorf("UNLOAD: FIXEDWIDTH specification has %d columns, the query has %d", len(widths), len(cols))
		}
		for _, row := range rows {
			for i, v := range row {
				f := st.NullAs
				if !v.Null {
					f = v.String()
				}
				n := utf8.RuneCountInString(f)
				if n > widths[i] {
					return nil, fmt.Errorf("UNLOAD: value %q of column %s is wider than its FIXEDWIDTH width %d", f, cols[i].Name, widths[i])
				}
				buf.WriteString(f)
				buf.WriteString(strings.Repeat(" ", widths[i]-n))
			}
			buf.WriteByte('\n')
		}
	default: // delimited text
		d := st.Delimiter
		if st.Header {
			h := make([]string, len(cols))
			for i, c := range cols {
				h[i] = c.Name
			}
			buf.WriteString(strings.Join(h, d) + "\n")
		}
		for _, row := range rows {
			for i, v := range row {
				if i > 0 {
					buf.WriteString(d)
				}
				f := st.NullAs
				if !v.Null {
					f = v.String()
					if st.Escape {
						f = escapeText(f, d)
					}
				}
				if st.AddQuotes && !v.Null {
					f = `"` + strings.ReplaceAll(f, `"`, `""`) + `"`
				}
				buf.WriteString(f)
			}
			buf.WriteByte('\n')
		}
	}
	return compress(st.Compression, buf.Bytes())
}

func escapeText(f, delim string) string {
	var sb strings.Builder
	for _, r := range f {
		switch {
		case r == '\\', r == '\n', r == '\r', r == '"', r == '\'', strings.ContainsRune(delim, r):
			sb.WriteByte('\\')
		}
		sb.WriteRune(r)
	}
	return sb.String()
}

func jsonValue(v types.Value) any {
	if v.Type.IsDecimal() {
		return json.Number(v.String())
	}
	switch v.Type {
	case types.Int64:
		return v.I
	case types.Float64:
		return v.F
	case types.Bool:
		return v.I != 0
	case types.Super:
		return json.RawMessage(types.SuperText(v))
	}
	return v.String()
}

func compress(kind string, b []byte) ([]byte, error) {
	switch kind {
	case "":
		return b, nil
	case "gzip":
		var out bytes.Buffer
		w := gzip.NewWriter(&out)
		if _, err := w.Write(b); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		return out.Bytes(), nil
	case "bzip2":
		var out bytes.Buffer
		w, err := bzip2.NewWriter(&out, &bzip2.WriterConfig{Level: bzip2.DefaultCompression})
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(b); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		return out.Bytes(), nil
	case "zstd":
		w, err := zstd.NewWriter(nil)
		if err != nil {
			return nil, err
		}
		defer w.Close()
		return w.EncodeAll(b, nil), nil
	}
	return nil, fmt.Errorf("UNLOAD: %s compression is not supported (use GZIP, BZIP2 or ZSTD)", strings.ToUpper(kind))
}
