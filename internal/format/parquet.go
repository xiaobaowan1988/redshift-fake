package format

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"math/big"
	"strings"
	"sync/atomic"

	"github.com/parquet-go/parquet-go"
	pqformat "github.com/parquet-go/parquet-go/format"

	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

func init() {
	Register("parquet", openParquet)
}

// parquetReader maps table columns to Parquet leaf columns by name.
// Parquet row groups are the scan's RowGroups and their footer statistics
// are its zone maps; only the column chunks a query needs are read.
type parquetReader struct {
	obj    storage.Object
	f      *parquet.File
	schema *types.Schema
	leaf   []int // table column -> leaf column index (-1 = missing: NULL)
	scale  []int // table column -> scale of a DECIMAL leaf (-1: not decimal)
	read   atomic.Int64
}

type countingReaderAt struct {
	r io.ReaderAt
	n *atomic.Int64
}

func (c countingReaderAt) ReadAt(b []byte, off int64) (int, error) {
	n, err := c.r.ReadAt(b, off)
	c.n.Add(int64(n))
	return n, err
}

func openParquet(obj storage.Object, schema *types.Schema, opts Options) (FileReader, error) {
	pr := &parquetReader{obj: obj, schema: schema}
	f, err := parquet.OpenFile(countingReaderAt{obj, &pr.read}, obj.Size(), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		return nil, err
	}
	pr.f = f
	byID := map[int]int{}     // field id -> leaf column index
	decScale := map[int]int{} // leaf column index -> DECIMAL scale
	var walk func(c *parquet.Column)
	walk = func(c *parquet.Column) {
		if c.Leaf() {
			if c.ID() > 0 {
				byID[c.ID()] = c.Index()
			}
			if lt := c.Type().LogicalType(); lt != nil && lt.Decimal != nil {
				decScale[c.Index()] = int(lt.Decimal.Scale)
			}
			return
		}
		for _, ch := range c.Columns() {
			walk(ch)
		}
	}
	walk(f.Root())
	for i, c := range schema.Cols {
		idx := -1
		// files written without field ids are matched by name
		if i < len(opts.FieldIDs) && opts.FieldIDs[i] > 0 && len(byID) > 0 {
			if l, ok := byID[opts.FieldIDs[i]]; ok {
				idx = l
			}
		} else {
			// a dotted name is a path into nested groups (struct fields)
			for _, path := range [][]string{{c.Name}, {strings.ToLower(c.Name)},
				strings.Split(c.Name, "."), strings.Split(strings.ToLower(c.Name), ".")} {
				if l, ok := f.Schema().Lookup(path...); ok {
					if l.MaxRepetitionLevel > 0 {
						return nil, fmt.Errorf("column %s: repeated (LIST/MAP) Parquet fields are not supported", c.Name)
					}
					idx = l.ColumnIndex
					break
				}
			}
		}
		pr.leaf = append(pr.leaf, idx)
		sc, ok := decScale[idx]
		if !ok {
			sc = -1
		}
		pr.scale = append(pr.scale, sc)
	}
	return pr, nil
}

func (p *parquetReader) NumRowGroups() int { return len(p.f.RowGroups()) }

func (p *parquetReader) RowGroupRows(rg int) int { return int(p.f.RowGroups()[rg].NumRows()) }

func (p *parquetReader) BytesRead() int64 { return p.read.Load() }

func (p *parquetReader) Close() error { return p.obj.Close() }

// decodeStat decodes a plain-encoded statistics value.
func decodeStat(b []byte, phys pqformat.Type, t types.Type, scale int) (types.Value, bool) {
	var v types.Value
	if scale >= 0 {
		var x *big.Int
		switch phys {
		case pqformat.Int32:
			if len(b) != 4 {
				return v, false
			}
			x = big.NewInt(int64(int32(binary.LittleEndian.Uint32(b))))
		case pqformat.Int64:
			if len(b) != 8 {
				return v, false
			}
			x = big.NewInt(int64(binary.LittleEndian.Uint64(b)))
		default:
			x = signedBigEndian(b)
		}
		c, err := types.Cast(decimalOf(x, scale), t)
		return c, err == nil
	}
	if phys == pqformat.ByteArray && t.IsDecimal() {
		c, err := types.Cast(types.StringValue(string(b)), t)
		return c, err == nil
	}
	switch phys {
	case pqformat.Int32:
		if len(b) != 4 {
			return v, false
		}
		v = types.IntValue(int64(int32(binary.LittleEndian.Uint32(b))))
	case pqformat.Int64:
		if len(b) != 8 {
			return v, false
		}
		v = types.IntValue(int64(binary.LittleEndian.Uint64(b)))
	case pqformat.Float:
		if len(b) != 4 {
			return v, false
		}
		v = types.FloatValue(float64(math.Float32frombits(binary.LittleEndian.Uint32(b))))
	case pqformat.Double:
		if len(b) != 8 {
			return v, false
		}
		v = types.FloatValue(math.Float64frombits(binary.LittleEndian.Uint64(b)))
	case pqformat.ByteArray:
		if t.Phys() != types.String {
			return v, false
		}
		v = types.Value{Type: t, S: string(b)}
	default:
		return v, false
	}
	if t.IsTemporal() && v.Type == types.Int64 {
		v.Type = t
	}
	c, err := types.Cast(v, t)
	return c, err == nil
}

func (p *parquetReader) ColumnStats(rg, col int) (types.Value, types.Value, int64, bool) {
	var none types.Value
	leaf := p.leaf[col]
	md := p.f.Metadata()
	if leaf < 0 || rg >= len(md.RowGroups) || leaf >= len(md.RowGroups[rg].Columns) {
		return none, none, 0, false
	}
	cm := md.RowGroups[rg].Columns[leaf].MetaData
	st := cm.Statistics
	lo, hi := st.MinValue, st.MaxValue
	if len(lo) == 0 && len(hi) == 0 {
		lo, hi = st.Min, st.Max // deprecated fields
	}
	if len(lo) == 0 || len(hi) == 0 {
		return none, none, st.NullCount, false
	}
	t := p.schema.Cols[col].Type
	l, ok1 := decodeStat(lo, cm.Type, t, p.scale[col])
	h, ok2 := decodeStat(hi, cm.Type, t, p.scale[col])
	return l, h, st.NullCount, ok1 && ok2
}

func (p *parquetReader) ReadColumn(rg, col int) (*vector.Vector, error) {
	t := p.schema.Cols[col].Type
	n := p.RowGroupRows(rg)
	leaf := p.leaf[col]
	if leaf < 0 {
		return vector.Const(types.NullValue(t), n), nil
	}
	chunk := p.f.RowGroups()[rg].ColumnChunks()[leaf]
	pages := chunk.Pages()
	defer pages.Close()
	b := vector.NewBuilder(t, n)
	buf := make([]parquet.Value, 4096)
	for {
		pg, err := pages.ReadPage()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		vr := pg.Values()
		for {
			k, err := vr.ReadValues(buf)
			for _, v := range buf[:k] {
				if err := appendParquet(b, v, t, p.scale[col]); err != nil {
					parquet.Release(pg)
					return nil, err
				}
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				parquet.Release(pg)
				return nil, err
			}
		}
		parquet.Release(pg)
	}
	if b.Len() != n {
		return nil, fmt.Errorf("parquet column %s: read %d values, expected %d (nested columns are not supported)", p.schema.Cols[col].Name, b.Len(), n)
	}
	return b.Build(), nil
}

// signedBigEndian decodes a big-endian two's complement integer.
func signedBigEndian(b []byte) *big.Int {
	x := new(big.Int).SetBytes(b)
	if len(b) > 0 && b[0]&0x80 != 0 {
		x.Sub(x, new(big.Int).Lsh(big.NewInt(1), uint(8*len(b))))
	}
	return x
}

// decimalOf is a DECIMAL value of the given scale (at full precision).
func decimalOf(x *big.Int, scale int) types.Value {
	return types.Value{Type: types.Decimal(types.MaxDecimalPrecision, scale), S: types.EncodeDecimal(x)}
}

func appendParquet(b *vector.Builder, v parquet.Value, t types.Type, scale int) error {
	if v.IsNull() {
		b.AppendNull()
		return nil
	}
	var x types.Value
	if scale >= 0 {
		// a DECIMAL logical column: the unscaled integer
		var u *big.Int
		switch v.Kind() {
		case parquet.Int32:
			u = big.NewInt(int64(v.Int32()))
		case parquet.Int64:
			u = big.NewInt(v.Int64())
		default:
			u = signedBigEndian(v.ByteArray())
		}
		c, err := types.Cast(decimalOf(u, scale), t)
		if err != nil {
			return err
		}
		b.Append(c)
		return nil
	}
	switch v.Kind() {
	case parquet.Boolean:
		x = types.BoolValue(v.Boolean())
	case parquet.Int32:
		x = types.IntValue(int64(v.Int32()))
	case parquet.Int64:
		x = types.IntValue(v.Int64())
	case parquet.Float:
		x = types.FloatValue(float64(v.Float()))
	case parquet.Double:
		x = types.FloatValue(v.Double())
	case parquet.ByteArray, parquet.FixedLenByteArray:
		x = types.StringValue(string(v.ByteArray()))
	default:
		return fmt.Errorf("unsupported parquet kind %v", v.Kind())
	}
	if t.IsTemporal() && x.Type == types.Int64 {
		// DATE columns hold days, TIMESTAMP columns microseconds
		x.Type = t
	}
	c, err := types.Cast(x, t)
	if err != nil {
		return err
	}
	b.Append(c)
	return nil
}

// WriteParquet writes rows as a Parquet file with optional (nullable)
// columns and the given number of rows per row group (data lake export,
// tests).
func WriteParquet(w io.Writer, schema *types.Schema, rows [][]types.Value, rowGroupRows int) error {
	return WriteParquetIDs(w, schema, nil, rows, rowGroupRows)
}

// WriteParquetIDs is WriteParquet with a field id per column (Iceberg
// data files); ids may be nil.
func WriteParquetIDs(w io.Writer, schema *types.Schema, ids []int, rows [][]types.Value, rowGroupRows int) error {
	// Dotted column names become nested optional groups (struct fields).
	type tree struct {
		leaf  parquet.Node
		group map[string]*tree
	}
	top := &tree{group: map[string]*tree{}}
	for ci, c := range schema.Cols {
		var node parquet.Node
		switch c.Type {
		case types.Date:
			node = parquet.Date()
		case types.Timestamp:
			node = parquet.Timestamp(parquet.Microsecond)
		}
		switch {
		case c.Type.IsDecimal():
			// DECIMAL(p,s) over a 16-byte two's complement integer
			node = parquet.Decimal(c.Type.Scale(), c.Type.Prec(), parquet.FixedLenByteArrayType(16))
		case c.Type.Phys() == types.Int64:
			if node == nil {
				node = parquet.Int(64)
			}
		case c.Type.Phys() == types.Float64:
			node = parquet.Leaf(parquet.DoubleType)
		case c.Type.Phys() == types.Bool:
			node = parquet.Leaf(parquet.BooleanType)
		default:
			node = parquet.String()
		}
		node = parquet.Optional(node)
		if ci < len(ids) && ids[ci] > 0 {
			node = parquet.FieldID(node, ids[ci])
		}
		parts := strings.Split(c.Name, ".")
		t := top
		for _, p := range parts[:len(parts)-1] {
			if t.group[p] == nil {
				t.group[p] = &tree{group: map[string]*tree{}}
			}
			t = t.group[p]
		}
		t.group[parts[len(parts)-1]] = &tree{leaf: node}
	}
	var build func(t *tree) parquet.Group
	build = func(t *tree) parquet.Group {
		g := parquet.Group{}
		for k, ch := range t.group {
			if ch.leaf != nil {
				g[k] = ch.leaf
			} else {
				g[k] = parquet.Optional(build(ch))
			}
		}
		return g
	}
	ps := parquet.NewSchema("table", build(top))
	idx := make([]int, len(schema.Cols))
	def := make([]int, len(schema.Cols)) // definition level of a present value
	for i, c := range schema.Cols {
		parts := strings.Split(c.Name, ".")
		l, ok := ps.Lookup(parts...)
		if !ok {
			return fmt.Errorf("parquet: duplicate or conflicting column %s", c.Name)
		}
		idx[i], def[i] = l.ColumnIndex, len(parts)
	}
	pw := parquet.NewWriter(w, ps, parquet.PageBufferSize(1<<20))
	if rowGroupRows <= 0 {
		rowGroupRows = 1 << 16
	}
	for start := 0; start < len(rows); start += rowGroupRows {
		end := min(start+rowGroupRows, len(rows))
		batch := make([]parquet.Row, 0, end-start)
		for _, r := range rows[start:end] {
			pr := make(parquet.Row, len(r))
			for i, v := range r {
				var pv parquet.Value
				switch {
				case v.Null:
					pv = parquet.NullValue().Level(0, def[i]-1, idx[i])
				case v.Type == types.Date:
					pv = parquet.Int32Value(int32(v.I)).Level(0, def[i], idx[i])
				case v.Type == types.Int64 || v.Type == types.Timestamp:
					pv = parquet.Int64Value(v.I).Level(0, def[i], idx[i])
				case v.Type.IsDecimal():
					raw, _ := hex.DecodeString(v.S)
					if len(raw) == 16 {
						raw[0] ^= 0x80 // the order-preserving encoding's sign bit
					}
					pv = parquet.FixedLenByteArrayValue(raw).Level(0, def[i], idx[i])
				case v.Type == types.Float64:
					pv = parquet.DoubleValue(v.F).Level(0, def[i], idx[i])
				case v.Type == types.Bool:
					pv = parquet.BooleanValue(v.I != 0).Level(0, def[i], idx[i])
				default:
					pv = parquet.ByteArrayValue([]byte(v.S)).Level(0, def[i], idx[i])
				}
				pr[idx[i]] = pv
			}
			batch = append(batch, pr)
		}
		if _, err := pw.WriteRows(batch); err != nil {
			return err
		}
		if err := pw.Flush(); err != nil {
			return err
		}
	}
	return pw.Close()
}
