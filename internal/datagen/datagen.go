// Package datagen produces a deterministic synthetic `orders` table with 50
// columns. The same rows are written as a step-0 row file (.tbl) and loaded
// into the columnar engine, so the two can be compared on identical data.
package datagen

import (
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/rowstore"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

var (
	regions  = []string{"north", "south", "east", "west", "central", "apac", "emea", "latam"}
	statuses = []string{"pending", "paid", "shipped", "returned"}
)

// OrdersSchema has 10 meaningful columns and 40 filler columns, so a typical
// query touches ~4% of each row.
func OrdersSchema() *types.Schema {
	s := &types.Schema{Cols: []types.Column{
		{Name: "order_id", Type: types.Int64},
		{Name: "year", Type: types.Int64},
		{Name: "month", Type: types.Int64},
		{Name: "day", Type: types.Int64},
		{Name: "customer_id", Type: types.Int64},
		{Name: "region", Type: types.String},
		{Name: "status", Type: types.String},
		{Name: "amount", Type: types.Float64},
		{Name: "quantity", Type: types.Int64},
		{Name: "discount", Type: types.Float64},
	}}
	for i := 1; len(s.Cols) < 50; i++ {
		t := types.Int64
		if i%2 == 0 {
			t = types.String
		}
		s.Cols = append(s.Cols, types.Column{Name: fmt.Sprintf("f%02d", i), Type: t})
	}
	return s
}

// Row generates row i of the table for the given seed.
func Row(rng *rand.Rand, schema *types.Schema, i int) []types.Value {
	row := make([]types.Value, len(schema.Cols))
	row[0] = types.IntValue(int64(i))
	row[1] = types.IntValue(int64(2018 + rng.IntN(9))) // 2018..2026
	row[2] = types.IntValue(int64(1 + rng.IntN(12)))
	row[3] = types.IntValue(int64(1 + rng.IntN(28)))
	row[4] = types.IntValue(int64(rng.IntN(100_000)))
	row[5] = types.StringValue(regions[rng.IntN(len(regions))])
	if rng.IntN(100) == 0 {
		row[6] = types.NullValue(types.String)
	} else {
		row[6] = types.StringValue(statuses[rng.IntN(len(statuses))])
	}
	if rng.IntN(200) == 0 {
		row[7] = types.NullValue(types.Float64)
	} else {
		row[7] = types.FloatValue(math.Round(rng.Float64()*100000) / 100) // 0..1000.00
	}
	row[8] = types.IntValue(int64(1 + rng.IntN(20)))
	row[9] = types.FloatValue(float64(rng.IntN(31)) / 100)
	for c := 10; c < len(schema.Cols); c++ {
		if schema.Cols[c].Type == types.Int64 {
			row[c] = types.IntValue(rng.Int64N(1_000_000))
		} else {
			row[c] = types.StringValue(fmt.Sprintf("x%06d", rng.IntN(1_000_000)))
		}
	}
	return row
}

// Options controls generation.
type Options struct {
	Rows  int
	Seed  uint64
	Chunk int // rows per callback (default 100000)
}

// Generate produces the rows in chunks and calls fn for each chunk.
func Generate(opts Options, fn func(rows [][]types.Value) error) error {
	schema := OrdersSchema()
	if opts.Chunk <= 0 {
		opts.Chunk = 100_000
	}
	rng := rand.New(rand.NewPCG(opts.Seed, opts.Seed^0x9e3779b97f4a7c15))
	buf := make([][]types.Value, 0, opts.Chunk)
	for i := 0; i < opts.Rows; i++ {
		buf = append(buf, Row(rng, schema, i))
		if len(buf) == opts.Chunk {
			if err := fn(buf); err != nil {
				return err
			}
			buf = make([][]types.Value, 0, opts.Chunk)
		}
	}
	if len(buf) > 0 {
		return fn(buf)
	}
	return nil
}

// WriteRowStore writes the step-0 row file <dir>/orders.tbl.
func WriteRowStore(dir string, opts Options) error {
	w, err := rowstore.Create(filepath.Join(dir, "orders.tbl"), OrdersSchema())
	if err != nil {
		return err
	}
	err = Generate(opts, func(rows [][]types.Value) error {
		for _, r := range rows {
			if err := w.Append(r); err != nil {
				return err
			}
		}
		return nil
	})
	if cerr := w.Close(); err == nil {
		err = cerr
	}
	return err
}

// CreateTableSQL is the DDL of the orders table.
func CreateTableSQL(sortKey []string, distKey string) string {
	var cols []string
	for _, c := range OrdersSchema().Cols {
		cols = append(cols, c.Name+" "+c.Type.String())
	}
	ddl := "CREATE TABLE orders (" + strings.Join(cols, ", ") + ")"
	if distKey != "" {
		ddl += " DISTKEY(" + distKey + ")"
	}
	if len(sortKey) > 0 {
		ddl += " SORTKEY(" + strings.Join(sortKey, ", ") + ")"
	}
	return ddl
}
