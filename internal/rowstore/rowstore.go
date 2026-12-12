// Package rowstore is step 0 ("the seed"): a table is one text file, one row
// per line, fields separated by '|'. Every query reads the whole file and
// parses every field of every row, even when it references only two
// columns. It exists as the I/O baseline and as a correctness oracle for the
// columnar engine.
//
// File layout:
//
//	name:type|name:type|...\n   (header)
//	v|v|...\n                   (one line per row, NULL written as \N)
package rowstore

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

const nullToken = `\N`

// Writer appends rows to a row-store file.
type Writer struct {
	f      *os.File
	w      *bufio.Writer
	schema *types.Schema
}

// Create writes the header and returns a Writer.
func Create(path string, s *types.Schema) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := &Writer{f: f, w: bufio.NewWriterSize(f, 1<<20), schema: s}
	for i, c := range s.Cols {
		if i > 0 {
			w.w.WriteByte('|')
		}
		fmt.Fprintf(w.w, "%s:%s", c.Name, c.Type)
	}
	w.w.WriteByte('\n')
	return w, nil
}

// Append writes one row. String values must not contain '|' or newlines.
func (w *Writer) Append(row []types.Value) error {
	if len(row) != len(w.schema.Cols) {
		return fmt.Errorf("row has %d values, schema has %d", len(row), len(w.schema.Cols))
	}
	for i, v := range row {
		if i > 0 {
			w.w.WriteByte('|')
		}
		if v.Null {
			w.w.WriteString(nullToken)
			continue
		}
		if v.Type == types.String && strings.ContainsAny(v.S, "|\n") {
			return fmt.Errorf("string %q contains a separator", v.S)
		}
		w.w.WriteString(v.String())
	}
	return w.w.WriteByte('\n')
}

func (w *Writer) Close() error {
	if err := w.w.Flush(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}

// ReadSchema reads only the header line.
func ReadSchema(path string) (*types.Schema, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	line, err := bufio.NewReader(f).ReadString('\n')
	if err != nil && err != io.EOF {
		return nil, err
	}
	return parseHeader(strings.TrimRight(line, "\n"))
}

func parseHeader(line string) (*types.Schema, error) {
	s := &types.Schema{}
	for _, f := range strings.Split(line, "|") {
		name, typ, ok := strings.Cut(f, ":")
		if !ok {
			return nil, fmt.Errorf("bad header field %q", f)
		}
		t, err := types.ParseType(typ)
		if err != nil {
			return nil, err
		}
		s.Cols = append(s.Cols, types.Column{Name: name, Type: t})
	}
	return s, nil
}

// ReadAll reads a row-store file: every field of every row is parsed.
func ReadAll(path string) (*Table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<26)
	if !sc.Scan() {
		return nil, fmt.Errorf("%s: missing header", path)
	}
	schema, err := parseHeader(sc.Text())
	if err != nil {
		return nil, err
	}
	t := &Table{Schema: *schema}
	line := 1
	for sc.Scan() {
		line++
		fields := strings.Split(sc.Text(), "|")
		if len(fields) != len(schema.Cols) {
			return nil, fmt.Errorf("%s:%d: expected %d fields, got %d", path, line, len(schema.Cols), len(fields))
		}
		row := make([]types.Value, len(fields))
		for i, fv := range fields {
			if fv == nullToken {
				row[i] = types.NullValue(schema.Cols[i].Type)
				continue
			}
			if row[i], err = types.ParseValue(schema.Cols[i].Type, fv); err != nil {
				return nil, fmt.Errorf("%s:%d: %w", path, line, err)
			}
		}
		t.Rows = append(t.Rows, row)
	}
	return t, sc.Err()
}
