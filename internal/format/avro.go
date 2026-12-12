package format

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
)

// A minimal Apache Avro object container file (OCF) codec: enough to read
// and write Iceberg manifest lists and manifests. Records decode to
// map[string]any, arrays to []any, maps to map[string]any, unions to the
// chosen branch's value, enums to their symbol, bytes/fixed to []byte.

var avroMagic = []byte{'O', 'b', 'j', 1}

// avroSchema is a parsed Avro schema node.
type avroSchema struct {
	Type    string // primitive or record/array/map/union/enum/fixed
	Name    string
	Fields  []avroField
	Items   *avroSchema // array
	Values  *avroSchema // map
	Union   []*avroSchema
	Symbols []string
	Size    int
}

type avroField struct {
	Name    string
	T       *avroSchema
	FieldID int // Iceberg "field-id" attribute (0 if absent)
}

func parseAvroSchema(raw json.RawMessage, named map[string]*avroSchema) (*avroSchema, error) {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		switch s {
		case "null", "boolean", "int", "long", "float", "double", "bytes", "string":
			return &avroSchema{Type: s}, nil
		}
		if n, ok := named[s]; ok {
			return n, nil
		}
		return nil, fmt.Errorf("avro: unknown type %q", s)
	}
	var arr []json.RawMessage
	if json.Unmarshal(raw, &arr) == nil {
		u := &avroSchema{Type: "union"}
		for _, b := range arr {
			t, err := parseAvroSchema(b, named)
			if err != nil {
				return nil, err
			}
			u.Union = append(u.Union, t)
		}
		return u, nil
	}
	var obj struct {
		Type   json.RawMessage `json:"type"`
		Name   string          `json:"name"`
		Fields []struct {
			Name    string          `json:"name"`
			Type    json.RawMessage `json:"type"`
			FieldID int             `json:"field-id"`
		} `json:"fields"`
		Items   json.RawMessage `json:"items"`
		Values  json.RawMessage `json:"values"`
		Symbols []string        `json:"symbols"`
		Size    int             `json:"size"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("avro: bad schema: %w", err)
	}
	var tn string
	if json.Unmarshal(obj.Type, &tn) != nil {
		// {"type": {...}} wraps a nested schema.
		return parseAvroSchema(obj.Type, named)
	}
	n := &avroSchema{Type: tn, Name: obj.Name, Symbols: obj.Symbols, Size: obj.Size}
	switch tn {
	case "record", "error":
		n.Type = "record"
		if obj.Name != "" {
			named[obj.Name] = n
		}
		for _, f := range obj.Fields {
			t, err := parseAvroSchema(f.Type, named)
			if err != nil {
				return nil, err
			}
			n.Fields = append(n.Fields, avroField{Name: f.Name, T: t, FieldID: f.FieldID})
		}
	case "array":
		t, err := parseAvroSchema(obj.Items, named)
		if err != nil {
			return nil, err
		}
		n.Items = t
	case "map":
		t, err := parseAvroSchema(obj.Values, named)
		if err != nil {
			return nil, err
		}
		n.Values = t
	case "enum", "fixed":
		if obj.Name != "" {
			named[obj.Name] = n
		}
	default:
		// Primitive with attributes (e.g. logicalType).
		return parseAvroSchema(obj.Type, named)
	}
	return n, nil
}

type avroDecoder struct {
	b   []byte
	pos int
}

var errAvroShort = errors.New("avro: truncated data")

func (d *avroDecoder) long() (int64, error) {
	v, n := binary.Uvarint(d.b[d.pos:])
	if n <= 0 {
		return 0, errAvroShort
	}
	d.pos += n
	return int64(v>>1) ^ -int64(v&1), nil
}

func (d *avroDecoder) bytes() ([]byte, error) {
	n, err := d.long()
	if err != nil {
		return nil, err
	}
	if n < 0 || d.pos+int(n) > len(d.b) {
		return nil, errAvroShort
	}
	out := d.b[d.pos : d.pos+int(n)]
	d.pos += int(n)
	return out, nil
}

func (d *avroDecoder) fixed(n int) ([]byte, error) {
	if d.pos+n > len(d.b) {
		return nil, errAvroShort
	}
	out := d.b[d.pos : d.pos+n]
	d.pos += n
	return out, nil
}

func (d *avroDecoder) value(s *avroSchema) (any, error) {
	switch s.Type {
	case "null":
		return nil, nil
	case "boolean":
		b, err := d.fixed(1)
		if err != nil {
			return nil, err
		}
		return b[0] != 0, nil
	case "int", "long":
		return d.long()
	case "float":
		b, err := d.fixed(4)
		if err != nil {
			return nil, err
		}
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(b))), nil
	case "double":
		b, err := d.fixed(8)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(b)), nil
	case "bytes":
		b, err := d.bytes()
		return append([]byte(nil), b...), err
	case "string":
		b, err := d.bytes()
		return string(b), err
	case "fixed":
		b, err := d.fixed(s.Size)
		return append([]byte(nil), b...), err
	case "enum":
		i, err := d.long()
		if err != nil {
			return nil, err
		}
		if i < 0 || int(i) >= len(s.Symbols) {
			return nil, fmt.Errorf("avro: enum index %d out of range", i)
		}
		return s.Symbols[i], nil
	case "union":
		i, err := d.long()
		if err != nil {
			return nil, err
		}
		if i < 0 || int(i) >= len(s.Union) {
			return nil, fmt.Errorf("avro: union index %d out of range", i)
		}
		return d.value(s.Union[i])
	case "record":
		m := make(map[string]any, len(s.Fields))
		for _, f := range s.Fields {
			v, err := d.value(f.T)
			if err != nil {
				return nil, err
			}
			m[f.Name] = v
		}
		return m, nil
	case "array", "map":
		var arr []any
		mp := map[string]any{}
		for {
			n, err := d.long()
			if err != nil {
				return nil, err
			}
			if n == 0 {
				break
			}
			if n < 0 { // block with byte size
				n = -n
				if _, err := d.long(); err != nil {
					return nil, err
				}
			}
			for i := int64(0); i < n; i++ {
				if s.Type == "map" {
					k, err := d.bytes()
					if err != nil {
						return nil, err
					}
					v, err := d.value(s.Values)
					if err != nil {
						return nil, err
					}
					mp[string(k)] = v
				} else {
					v, err := d.value(s.Items)
					if err != nil {
						return nil, err
					}
					arr = append(arr, v)
				}
			}
		}
		if s.Type == "map" {
			return mp, nil
		}
		return arr, nil
	}
	return nil, fmt.Errorf("avro: unsupported type %q", s.Type)
}

// ReadAvroFile decodes every record of an Avro object container file and
// returns them with the file's metadata.
func ReadAvroFile(b []byte) ([]any, map[string][]byte, error) {
	recs, meta, _, err := readAvro(b)
	return recs, meta, err
}

// readAvro also returns the writer schema.
func readAvro(b []byte) ([]any, map[string][]byte, *avroSchema, error) {
	if !bytes.HasPrefix(b, avroMagic) {
		return nil, nil, nil, errors.New("avro: not an object container file")
	}
	d := &avroDecoder{b: b, pos: 4}
	metaV, err := d.value(&avroSchema{Type: "map", Values: &avroSchema{Type: "bytes"}})
	if err != nil {
		return nil, nil, nil, err
	}
	meta := map[string][]byte{}
	for k, v := range metaV.(map[string]any) {
		meta[k] = v.([]byte)
	}
	sync, err := d.fixed(16)
	if err != nil {
		return nil, nil, nil, err
	}
	schema, err := parseAvroSchema(meta["avro.schema"], map[string]*avroSchema{})
	if err != nil {
		return nil, nil, nil, err
	}
	codec := string(meta["avro.codec"])
	var out []any
	for d.pos < len(b) {
		count, err := d.long()
		if err != nil {
			return nil, nil, nil, err
		}
		data, err := d.bytes()
		if err != nil {
			return nil, nil, nil, err
		}
		switch codec {
		case "", "null":
		case "deflate":
			data, err = io.ReadAll(flate.NewReader(bytes.NewReader(data)))
			if err != nil {
				return nil, nil, nil, fmt.Errorf("avro: deflate: %w", err)
			}
		default:
			return nil, nil, nil, fmt.Errorf("avro: unsupported codec %q", codec)
		}
		bd := &avroDecoder{b: data}
		for i := int64(0); i < count; i++ {
			v, err := bd.value(schema)
			if err != nil {
				return nil, nil, nil, err
			}
			out = append(out, v)
		}
		s, err := d.fixed(16)
		if err != nil {
			return nil, nil, nil, err
		}
		if !bytes.Equal(s, sync) {
			return nil, nil, nil, errors.New("avro: sync marker mismatch")
		}
	}
	return out, meta, schema, nil
}

type avroEncoder struct{ bytes.Buffer }

func (e *avroEncoder) long(v int64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], uint64((v<<1)^(v>>63)))
	e.Write(tmp[:n])
}

func (e *avroEncoder) bytes(b []byte) {
	e.long(int64(len(b)))
	e.Write(b)
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	}
	return 0, false
}

// avroMatches reports whether v can be encoded as s (for union branch
// selection).
func avroMatches(s *avroSchema, v any) bool {
	switch s.Type {
	case "null":
		return v == nil
	case "boolean":
		_, ok := v.(bool)
		return ok
	case "int", "long":
		_, ok := toInt64(v)
		return ok
	case "float", "double":
		_, ok := v.(float64)
		return ok
	case "string", "enum":
		_, ok := v.(string)
		return ok
	case "bytes", "fixed":
		_, ok := v.([]byte)
		return ok
	case "record", "map":
		_, ok := v.(map[string]any)
		return ok
	case "array":
		_, ok := v.([]any)
		return ok
	}
	return false
}

func (e *avroEncoder) value(s *avroSchema, v any) error {
	switch s.Type {
	case "null":
	case "boolean":
		if v.(bool) {
			e.WriteByte(1)
		} else {
			e.WriteByte(0)
		}
	case "int", "long":
		n, _ := toInt64(v)
		e.long(n)
	case "float":
		binary.Write(&e.Buffer, binary.LittleEndian, math.Float32bits(float32(v.(float64))))
	case "double":
		binary.Write(&e.Buffer, binary.LittleEndian, math.Float64bits(v.(float64)))
	case "bytes":
		e.bytes(v.([]byte))
	case "string":
		e.bytes([]byte(v.(string)))
	case "fixed":
		e.Write(v.([]byte))
	case "enum":
		for i, sym := range s.Symbols {
			if sym == v.(string) {
				e.long(int64(i))
				return nil
			}
		}
		return fmt.Errorf("avro: unknown enum symbol %v", v)
	case "union":
		for i, br := range s.Union {
			if avroMatches(br, v) {
				e.long(int64(i))
				return e.value(br, v)
			}
		}
		return fmt.Errorf("avro: no union branch for %T", v)
	case "record":
		m := v.(map[string]any)
		for _, f := range s.Fields {
			if err := e.value(f.T, m[f.Name]); err != nil {
				return fmt.Errorf("%s: %w", f.Name, err)
			}
		}
	case "array":
		arr := v.([]any)
		if len(arr) > 0 {
			e.long(int64(len(arr)))
			for _, x := range arr {
				if err := e.value(s.Items, x); err != nil {
					return err
				}
			}
		}
		e.long(0)
	case "map":
		m := v.(map[string]any)
		if len(m) > 0 {
			e.long(int64(len(m)))
			for k, x := range m {
				e.bytes([]byte(k))
				if err := e.value(s.Values, x); err != nil {
					return err
				}
			}
		}
		e.long(0)
	default:
		return fmt.Errorf("avro: unsupported type %q", s.Type)
	}
	return nil
}

// WriteAvroFile encodes records into an Avro object container file with
// the given JSON schema, compressing the data block when deflate is set.
func WriteAvroFile(schemaJSON string, records []any, meta map[string]string, deflate bool) ([]byte, error) {
	schema, err := parseAvroSchema(json.RawMessage(schemaJSON), map[string]*avroSchema{})
	if err != nil {
		return nil, err
	}
	var body avroEncoder
	for _, r := range records {
		if err := body.value(schema, r); err != nil {
			return nil, err
		}
	}
	codec := "null"
	data := body.Bytes()
	if deflate {
		codec = "deflate"
		var z bytes.Buffer
		w, _ := flate.NewWriter(&z, flate.DefaultCompression)
		w.Write(data)
		w.Close()
		data = z.Bytes()
	}
	var out avroEncoder
	out.Write(avroMagic)
	hdr := map[string]any{"avro.schema": []byte(schemaJSON), "avro.codec": []byte(codec)}
	for k, v := range meta {
		hdr[k] = []byte(v)
	}
	out.value(&avroSchema{Type: "map", Values: &avroSchema{Type: "bytes"}}, hdr)
	sync := []byte("rsf-avro-sync-01")
	out.Write(sync)
	if len(records) > 0 {
		out.long(int64(len(records)))
		out.bytes(data)
		out.Write(sync)
	}
	return out.Bytes(), nil
}
