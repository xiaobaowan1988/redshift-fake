package engine

import (
	"bufio"
	"bytes"
	"compress/bzip2"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/klauspost/compress/zstd"
	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/format"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

const copyChunkRows = 1 << 16

// copyFrom runs COPY: delimited text (Redshift's default, '|'), CSV, JSON
// ('auto', 'auto ignorecase' or a JSONPaths file) and Parquet, from a local
// path or an object store prefix, optionally gzip-compressed, into all
// columns or a column list (the others get their DEFAULT).
func (s *Session) copyFrom(ctx context.Context, st *sql.Copy) (*types.Result, error) {
	return s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, st.Table)
		if err != nil {
			return nil, err
		}
		if err := writable(t.m); err != nil {
			return nil, err
		}
		pos, err := targetCols(t.m, st.Cols)
		if err != nil {
			return nil, err
		}
		opens, names, err := s.e.copySources(st.Path)
		if err != nil {
			return nil, err
		}
		errs := &loadErrorSink{e: s.e, table: st.Table, max: st.MaxError}
		var total int64
		var pending []*vector.Batch
		pendingRows := 0
		flush := func() error {
			if pendingRows == 0 {
				return nil
			}
			files, err := s.e.Cat.WriteFiles(t.m, pending, s.e.writeOpts())
			if err != nil {
				return err
			}
			pending, pendingRows = nil, 0
			return tx.addFiles(t, files)
		}
		add := func(b *vector.Batch) error {
			if b.Count() == 0 {
				return nil
			}
			pending = append(pending, b)
			pendingRows += b.Count()
			total += int64(b.Count())
			if pendingRows >= 1<<20 {
				return flush()
			}
			return nil
		}
		// rows over the target columns
		addRows := func(rows [][]types.Value) error {
			if len(rows) == 0 {
				return nil
			}
			p2, full, err := s.fillDefaults(ctx, t.m, pos, rows)
			if err != nil {
				return err
			}
			b, err := buildRows(t.m, p2, full)
			if err != nil {
				return err
			}
			return add(b)
		}
		var jp []string
		if st.Format == "json" || st.Format == "avro" {
			if jp, err = s.e.jsonPaths(st.JSONPaths); err != nil {
				return nil, err
			}
		}
		for i, open := range opens {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			comp := st.Compression
			if comp == "" {
				switch {
				case strings.HasSuffix(names[i], ".gz"):
					comp = "gzip"
				case strings.HasSuffix(names[i], ".bz2"):
					comp = "bzip2"
				case strings.HasSuffix(names[i], ".zst"):
					comp = "zstd"
				case strings.HasSuffix(names[i], ".lzo"):
					comp = "lzop"
				}
			}
			src := open
			if comp != "" {
				src = decompressing(open, comp)
			}
			switch st.Format {
			case "parquet", "col", "orc":
				if comp != "" {
					return nil, fmt.Errorf("COPY: %s cannot be combined with %s", strings.ToUpper(st.Format), strings.ToUpper(comp))
				}
				if len(st.Cols) == 0 {
					err = s.e.copyFormat(names[i], st.Format, &t.m.Schema, add)
				} else {
					sub := &types.Schema{}
					for _, p := range pos {
						sub.Cols = append(sub.Cols, t.m.Schema.Cols[p])
					}
					err = s.e.copyFormat(names[i], st.Format, sub, func(b *vector.Batch) error { return addRows(b.Rows()) })
				}
			case "json":
				err = copyJSON(src, names[i], t.m, pos, st, jp, errs, addRows)
			case "avro":
				if comp != "" {
					return nil, fmt.Errorf("COPY: AVRO cannot be combined with %s", strings.ToUpper(comp))
				}
				err = copyJSON(avroAsJSON(open), names[i], t.m, pos, st, jp, errs, addRows)
			default:
				err = copyDelimited(src, names[i], t.m, pos, st, errs, addRows)
			}
			if err != nil {
				return nil, fmt.Errorf("COPY %s: %w", names[i], err)
			}
		}
		if err := flush(); err != nil {
			return nil, err
		}
		return msg("COPY %d", total), nil
	})
}

// avroAsJSON reads an Avro data file as JSON lines, one record per line,
// for COPY's JSON loader ('auto', 'auto ignorecase' or JSONPaths).
func avroAsJSON(open func() (io.ReadCloser, error)) func() (io.ReadCloser, error) {
	return func() (io.ReadCloser, error) {
		rc, err := open()
		if err != nil {
			return nil, err
		}
		b, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			return nil, err
		}
		recs, err := format.ReadAvroRecords(b)
		if err != nil {
			return nil, fmt.Errorf("avro: %w", err)
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		for _, r := range recs {
			if err := enc.Encode(r); err != nil {
				return nil, err
			}
		}
		return io.NopCloser(&buf), nil
	}
}

func decompressing(open func() (io.ReadCloser, error), kind string) func() (io.ReadCloser, error) {
	return func() (io.ReadCloser, error) {
		rc, err := open()
		if err != nil {
			return nil, err
		}
		var zr io.Reader
		switch kind {
		case "gzip":
			g, err := gzip.NewReader(rc)
			if err != nil {
				rc.Close()
				return nil, err
			}
			zr = g
		case "bzip2":
			zr = bzip2.NewReader(rc)
		case "lzop":
			zr = newLzopReader(rc)
		case "zstd":
			d, err := zstd.NewReader(rc)
			if err != nil {
				rc.Close()
				return nil, err
			}
			zr = d.IOReadCloser()
		default:
			rc.Close()
			return nil, fmt.Errorf("%s compression is not supported (use GZIP, BZIP2, LZOP or ZSTD)", strings.ToUpper(kind))
		}
		return struct {
			io.Reader
			io.Closer
		}{zr, rc}, nil
	}
}

// conformCopy checks a loaded value against its column's declared type;
// TRUNCATECOLUMNS cuts strings to the declared length.
func conformCopy(st *sql.Copy, c types.Column, v types.Value) (types.Value, error) {
	if c.Decl == "" {
		return v, nil
	}
	d := types.ParseDecl(c.Decl)
	if !d.Active() {
		return v, nil
	}
	out, err := d.Conform(v, st.TruncateColumns)
	if err != nil && (d.Kind == "varchar" || d.Kind == "char") {
		return v, fmt.Errorf("String length exceeds DDL length")
	}
	return out, err
}

// copyErrCode is the STL_LOAD_ERRORS code of a value its column cannot
// hold.
func copyErrCode(c types.Column) int {
	switch types.ParseDecl(c.Decl).Kind {
	case "varchar", "char", "varbyte":
		return 1204
	}
	return 1216
}

// fieldValue converts one input field per COPY's NULL rules.
func fieldValue(st *sql.Copy, t types.Type, f string) (types.Value, error) {
	if st.Format == "fixedwidth" && t != types.String {
		f = strings.TrimSpace(f) // padding around numbers, dates, ...
	}
	if st.TrimBlanks {
		f = strings.TrimRight(f, " ")
	}
	null := `\N`
	if st.NullSet {
		null = st.NullAs
	}
	switch {
	case f == null,
		f == "" && (t != types.String || st.EmptyAsNull),
		st.BlanksAsNull && strings.TrimSpace(f) == "" && f != "":
		return types.NullValue(t), nil
	}
	return types.ParseValue(t, f)
}

// ParseFixedWidth parses a FIXEDWIDTH specification 'label:width,...'
// (labels are free text or numbers; columns are taken in order).
func ParseFixedWidth(spec string) ([]int, error) {
	var out []int
	for _, part := range strings.Split(spec, ",") {
		_, w, ok := strings.Cut(strings.TrimSpace(part), ":")
		n := 0
		if ok {
			_, err := fmt.Sscanf(strings.TrimSpace(w), "%d", &n)
			ok = err == nil && n > 0
		}
		if !ok {
			return nil, fmt.Errorf("invalid FIXEDWIDTH specification %q: expected 'label:width,...'", spec)
		}
		out = append(out, n)
	}
	return out, nil
}

// splitFixed cuts a line into fields of the given widths in characters;
// a short line yields only the fields it reaches.
func splitFixed(line string, widths []int) []string {
	r := []rune(line)
	var out []string
	p := 0
	for _, w := range widths {
		if p >= len(r) {
			break
		}
		end := min(p+w, len(r))
		out = append(out, string(r[p:end]))
		p = end
	}
	return out
}

// splitText splits a line of delimited text, with ESCAPE (backslash
// escapes) and REMOVEQUOTES.
func splitText(line, delim string, escape, removeQuotes bool) []string {
	var out []string
	var sb strings.Builder
	inQ := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case escape && c == '\\' && i+1 < len(line):
			i++
			sb.WriteByte(line[i])
		case removeQuotes && c == '"':
			inQ = !inQ
		case !inQ && strings.HasPrefix(line[i:], delim):
			out = append(out, sb.String())
			sb.Reset()
			i += len(delim) - 1
		default:
			sb.WriteByte(c)
		}
	}
	return append(out, sb.String())
}

func copyDelimited(open func() (io.ReadCloser, error), name string, m *catalog.Manifest, pos []int, st *sql.Copy, errs *loadErrorSink, addRows func([][]types.Value) error) error {
	rc, err := open()
	if err != nil {
		return err
	}
	defer rc.Close()
	var next func() ([]string, string, error)
	if st.Format == "fixedwidth" {
		widths, err := ParseFixedWidth(st.FixedWidth)
		if err != nil {
			return err
		}
		if len(widths) != len(pos) {
			return fmt.Errorf("FIXEDWIDTH specification has %d columns, the target has %d", len(widths), len(pos))
		}
		sc := bufio.NewScanner(rc)
		sc.Buffer(make([]byte, 1<<20), 64<<20)
		next = func() ([]string, string, error) {
			for sc.Scan() {
				line := strings.TrimSuffix(sc.Text(), "\r")
				if line == "" && st.IgnoreBlankLines {
					continue
				}
				return splitFixed(line, widths), line, nil
			}
			if err := sc.Err(); err != nil {
				return nil, "", err
			}
			return nil, "", io.EOF
		}
	} else if st.CSV {
		r := csv.NewReader(rc)
		r.FieldsPerRecord = -1
		r.LazyQuotes = true
		if st.Delimiter != "" {
			r.Comma = []rune(st.Delimiter)[0]
		}
		if st.Quote != "" && st.Quote != `"` {
			return fmt.Errorf("QUOTE AS %q is not supported (only '\"')", st.Quote)
		}
		next = func() ([]string, string, error) {
			rec, err := r.Read()
			return rec, strings.Join(rec, st.Delimiter), err
		}
	} else {
		sc := bufio.NewScanner(rc)
		sc.Buffer(make([]byte, 1<<20), 64<<20)
		next = func() ([]string, string, error) {
			for sc.Scan() {
				line := strings.TrimSuffix(sc.Text(), "\r")
				if line == "" && st.IgnoreBlankLines {
					continue
				}
				return splitText(line, st.Delimiter, st.Escape, st.RemoveQuotes), line, nil
			}
			if err := sc.Err(); err != nil {
				return nil, "", err
			}
			return nil, "", io.EOF
		}
	}
	line := 0
	if st.Header {
		line++
		if _, _, err := next(); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
	var rows [][]types.Value
	for {
		rec, raw, err := next()
		if err == io.EOF {
			break
		}
		line++
		if err != nil {
			if lerr := errs.add(LoadError{File: name, Line: line, Code: 1200, Reason: err.Error()}); lerr != nil {
				return lerr
			}
			continue
		}
		bad := func(col int, field string, reason string, code int) error {
			le := LoadError{File: name, Line: line, Code: code, Reason: reason, RawLine: raw, RawField: field}
			if col >= 0 {
				c := m.Schema.Cols[pos[col]]
				le.Column, le.Type, le.Position = c.Name, c.Type.SQLName(), col+1
			}
			return errs.add(le)
		}
		if len(rec) < len(pos) && st.FillRecord {
			for len(rec) < len(pos) {
				rec = append(rec, "")
			}
		}
		if len(rec) != len(pos) {
			if err := bad(-1, "", fmt.Sprintf("Delimiter not found: expected %d columns, found %d", len(pos), len(rec)), 1214); err != nil {
				return err
			}
			continue
		}
		row := make([]types.Value, len(pos))
		ok := true
		for i, f := range rec {
			c := m.Schema.Cols[pos[i]]
			v, err := fieldValue(st, c.Type, f)
			if err != nil {
				if err := bad(i, f, "Invalid digit, Value '"+f+"', Pos 0, Type: "+c.SQLType(), 1207); err != nil {
					return err
				}
				ok = false
				break
			}
			if v, err = conformCopy(st, c, v); err != nil {
				if err := bad(i, f, err.Error(), copyErrCode(c)); err != nil {
					return err
				}
				ok = false
				break
			}
			row[i] = v
		}
		if ok && len(pos) == len(m.Schema.Cols) {
			if err := checkNotNull(m, row); err != nil {
				if err := bad(-1, "", err.Error(), 1213); err != nil {
					return err
				}
				ok = false
			}
		}
		if !ok {
			continue
		}
		rows = append(rows, row)
		if len(rows) >= copyChunkRows {
			if err := addRows(rows); err != nil {
				return err
			}
			rows = nil
		}
	}
	return addRows(rows)
}

// jsonPaths reads a JSONPaths file ({"jsonpaths": ["$.a", "$['b']", ...]});
// 'auto' and 'auto ignorecase' (nil) map object keys to column names.
func (e *Engine) jsonPaths(spec string) ([]string, error) {
	switch strings.ToLower(strings.TrimSpace(spec)) {
	case "", "auto", "auto ignorecase", "noshred":
		return nil, nil
	}
	opens, _, err := e.copySources(spec)
	if err != nil {
		return nil, err
	}
	rc, err := opens[0]()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	var f struct {
		JSONPaths []string `json:"jsonpaths"`
	}
	if err := json.NewDecoder(rc).Decode(&f); err != nil {
		return nil, fmt.Errorf("invalid JSONPaths file: %v", err)
	}
	return f.JSONPaths, nil
}

// jsonPathGet evaluates a JSONPath of the form $.a.b, $['a']['b'], $.a[0].
func jsonPathGet(v any, path string) (any, bool) {
	p := strings.TrimPrefix(strings.TrimSpace(path), "$")
	for p != "" {
		switch {
		case strings.HasPrefix(p, "."):
			p = p[1:]
			end := strings.IndexAny(p, ".[")
			if end < 0 {
				end = len(p)
			}
			obj, ok := v.(map[string]any)
			if !ok {
				return nil, false
			}
			if v, ok = obj[p[:end]]; !ok {
				return nil, false
			}
			p = p[end:]
		case strings.HasPrefix(p, "['") || strings.HasPrefix(p, `["`):
			q := p[1]
			end := strings.IndexByte(p[2:], q)
			if end < 0 {
				return nil, false
			}
			obj, ok := v.(map[string]any)
			if !ok {
				return nil, false
			}
			if v, ok = obj[p[2:2+end]]; !ok {
				return nil, false
			}
			p = strings.TrimPrefix(p[2+end+1:], "]")
		case strings.HasPrefix(p, "["):
			end := strings.IndexByte(p, ']')
			if end < 0 {
				return nil, false
			}
			var n int
			if _, err := fmt.Sscanf(p[1:end], "%d", &n); err != nil {
				return nil, false
			}
			arr, ok := v.([]any)
			if !ok || n < 0 || n >= len(arr) {
				return nil, false
			}
			v, p = arr[n], p[end+1:]
		default:
			return nil, false
		}
	}
	return v, true
}

func copyJSON(open func() (io.ReadCloser, error), name string, m *catalog.Manifest, pos []int, st *sql.Copy, paths []string, errs *loadErrorSink, addRows func([][]types.Value) error) error {
	rc, err := open()
	if err != nil {
		return err
	}
	defer rc.Close()
	if paths != nil && len(paths) != len(pos) {
		return fmt.Errorf("the JSONPaths file has %d paths for %d columns", len(paths), len(pos))
	}
	dec := json.NewDecoder(bufio.NewReader(rc))
	dec.UseNumber()
	var rows [][]types.Value
	rec := 0
	for {
		var doc any
		if err := dec.Decode(&doc); err == io.EOF {
			break
		} else if err != nil {
			return errs.add(LoadError{File: name, Line: rec + 1, Code: 1224, Reason: "Invalid JSON: " + err.Error()})
		}
		rec++
		objs := []any{doc}
		if arr, ok := doc.([]any); ok && paths == nil {
			objs = arr // a top-level array of objects
		}
		for _, o := range objs {
			row := make([]types.Value, len(pos))
			ok := true
			for i, p := range pos {
				c := m.Schema.Cols[p]
				var v any
				var found bool
				if paths != nil {
					v, found = jsonPathGet(o, paths[i])
				} else if obj, isObj := o.(map[string]any); isObj {
					if v, found = obj[c.Name]; !found {
						for k, x := range obj {
							if strings.EqualFold(k, c.Name) {
								v, found = x, true
								break
							}
						}
					}
				}
				val, err := jsonToValue(v, found, c.Type)
				if err == nil {
					val, err = conformCopy(st, c, val)
				}
				if err != nil {
					if lerr := errs.add(LoadError{File: name, Line: rec, Code: 1207, Reason: err.Error(), Column: c.Name, Type: c.Type.SQLName(), Position: i + 1}); lerr != nil {
						return lerr
					}
					ok = false
					break
				}
				row[i] = val
			}
			if ok {
				rows = append(rows, row)
			}
		}
		if len(rows) >= copyChunkRows {
			if err := addRows(rows); err != nil {
				return err
			}
			rows = nil
		}
	}
	return addRows(rows)
}

func jsonToValue(v any, found bool, t types.Type) (types.Value, error) {
	if !found || v == nil {
		return types.NullValue(t), nil
	}
	if t == types.Super {
		b, _ := json.Marshal(v)
		return types.ParseValue(types.Super, string(b))
	}
	switch x := v.(type) {
	case string:
		return types.ParseValue(t, x)
	case json.Number:
		return types.ParseValue(t, x.String())
	case bool:
		if t == types.Bool {
			return types.BoolValue(x), nil
		}
		return types.ParseValue(t, fmt.Sprint(x))
	}
	b, _ := json.Marshal(v)
	if t == types.String {
		return types.StringValue(string(b)), nil
	}
	return types.Value{}, fmt.Errorf("cannot load %s into a %s column", string(b), t.SQLName())
}
