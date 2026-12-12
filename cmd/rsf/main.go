// Command rsf is the command-line front end for the engine.
//
//	rsf gen     -dir data -rows 1000000          generate orders.tbl and orders.col
//	rsf query   -dir data [-engine col|row] SQL  run one query
//	rsf bench   -dir data SQL                    run on both engines, compare
//	rsf inspect -dir data [-table orders]        dump the .col footer / zone maps
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/colfile"
	"github.com/xiaobaowan1988/redshift-fake/internal/datagen"
	"github.com/xiaobaowan1988/redshift-fake/internal/exec"
	"github.com/xiaobaowan1988/redshift-fake/internal/rowstore"
	"github.com/xiaobaowan1988/redshift-fake/internal/sqlparse"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "gen":
		err = cmdGen(os.Args[2:])
	case "query":
		err = cmdQuery(os.Args[2:])
	case "bench":
		err = cmdBench(os.Args[2:])
	case "inspect":
		err = cmdInspect(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "rsf:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage:
  rsf gen     -dir DIR [-rows N] [-seed S] [-rowgroup N] [-sortkey col,...]
  rsf query   -dir DIR [-engine col|row] [-workers N] [-no-zonemap] [-no-late] "SQL"
  rsf bench   -dir DIR [-workers N] "SQL"
  rsf inspect -dir DIR [-table orders] [-cols year,amount]
`)
	os.Exit(2)
}

func cmdGen(args []string) error {
	fs := flag.NewFlagSet("gen", flag.ExitOnError)
	dir := fs.String("dir", "data", "output directory")
	rows := fs.Int("rows", 1_000_000, "number of rows")
	seed := fs.Uint64("seed", 1, "random seed")
	rg := fs.Int("rowgroup", colfile.DefaultRowGroupSize, "rows per RowGroup")
	sk := fs.String("sortkey", "year,month", "SORTKEY columns (comma separated, empty for none)")
	fs.Parse(args)
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return err
	}
	var sortKey []string
	if *sk != "" {
		sortKey = strings.Split(*sk, ",")
	}
	t0 := time.Now()
	if err := datagen.Generate(*dir, datagen.Options{Rows: *rows, Seed: *seed, RowGroupSize: *rg, SortKey: sortKey}); err != nil {
		return err
	}
	for _, f := range []string{"orders.tbl", "orders.col"} {
		st, err := os.Stat(filepath.Join(*dir, f))
		if err != nil {
			return err
		}
		fmt.Printf("%-12s %s\n", f, human(st.Size()))
	}
	fmt.Printf("generated %d rows in %v\n", *rows, time.Since(t0).Round(time.Millisecond))
	return nil
}

type queryFlags struct {
	dir     *string
	workers *int
	noZone  *bool
	noLate  *bool
}

func addQueryFlags(fs *flag.FlagSet) queryFlags {
	return queryFlags{
		dir:     fs.String("dir", "data", "data directory"),
		workers: fs.Int("workers", 0, "worker threads (0 = NumCPU)"),
		noZone:  fs.Bool("no-zonemap", false, "disable zone-map pruning"),
		noLate:  fs.Bool("no-late", false, "disable late materialization"),
	}
}

func (q queryFlags) opts() exec.Options {
	return exec.Options{Workers: *q.workers, DisableZoneMaps: *q.noZone, DisableLateMaterialization: *q.noLate}
}

func parseSQL(fs *flag.FlagSet) (*types.Query, error) {
	if fs.NArg() == 0 {
		return nil, fmt.Errorf("missing SQL")
	}
	return sqlparse.Parse(strings.Join(fs.Args(), " "))
}

func cmdQuery(args []string) error {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	qf := addQueryFlags(fs)
	engine := fs.String("engine", "col", "col (vectorized columnar) or row (step-0 row store)")
	fs.Parse(args)
	q, err := parseSQL(fs)
	if err != nil {
		return err
	}
	t0 := time.Now()
	switch *engine {
	case "col":
		res, st, err := exec.ExecuteFile(filepath.Join(*qf.dir, q.Table+".col"), q, qf.opts())
		if err != nil {
			return err
		}
		fmt.Print(res.Format())
		printColStats(st, time.Since(t0))
	case "row":
		res, st, err := rowstore.Execute(filepath.Join(*qf.dir, q.Table+".tbl"), q)
		if err != nil {
			return err
		}
		fmt.Print(res.Format())
		fmt.Printf("\nrow engine: %v, read %s, scanned %d rows, selected %d\n",
			time.Since(t0).Round(time.Microsecond), human(st.BytesRead), st.RowsScanned, st.RowsSelected)
	default:
		return fmt.Errorf("unknown engine %q", *engine)
	}
	return nil
}

func printColStats(st exec.Stats, d time.Duration) {
	fmt.Printf("\ncol engine: %v, read %s of %s (%.1f%%)\n", d.Round(time.Microsecond),
		human(st.BytesRead), human(st.FileSize), 100*float64(st.BytesRead)/float64(st.FileSize))
	fmt.Printf("  rowgroups: %d total, %d pruned by zone map, %d pruned after filter (late materialization)\n",
		st.RowGroups, st.ZoneMapPruned, st.LatePruned)
	fmt.Printf("  rows: %d filtered, %d selected\n", st.RowsScanned, st.RowsSelected)
}

func cmdBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	qf := addQueryFlags(fs)
	fs.Parse(args)
	q, err := parseSQL(fs)
	if err != nil {
		return err
	}

	t0 := time.Now()
	rres, rst, err := rowstore.Execute(filepath.Join(*qf.dir, q.Table+".tbl"), q)
	if err != nil {
		return err
	}
	rowTime := time.Since(t0)

	type variant struct {
		name string
		opts exec.Options
	}
	base := qf.opts()
	variants := []variant{
		{"col: full scan (no zone map, no late mat.)", exec.Options{Workers: base.Workers, DisableZoneMaps: true, DisableLateMaterialization: true}},
		{"col: + zone maps", exec.Options{Workers: base.Workers, DisableLateMaterialization: true}},
		{"col: + late materialization", exec.Options{Workers: base.Workers}},
		{"col: same, 1 worker", exec.Options{Workers: 1}},
	}

	fmt.Print(rres.Format())
	fmt.Printf("\n%-46s %12s %12s %10s\n", "engine", "time", "bytes read", "speedup")
	fmt.Printf("%-46s %12v %12s %10s\n", "row store (step 0)", rowTime.Round(time.Microsecond), human(rst.BytesRead), "1.0x")
	for _, v := range variants {
		t := time.Now()
		cres, cst, err := exec.ExecuteFile(filepath.Join(*qf.dir, q.Table+".col"), q, v.opts)
		if err != nil {
			return err
		}
		d := time.Since(t)
		if err := cres.Equal(rres, 1e-9); err != nil {
			return fmt.Errorf("%s: result differs from row store: %w", v.name, err)
		}
		fmt.Printf("%-46s %12v %12s %9.1fx\n", v.name, d.Round(time.Microsecond), human(cst.BytesRead),
			float64(rowTime)/float64(d))
	}
	fmt.Println("\nall columnar results match the row store")
	return nil
}

func cmdInspect(args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ExitOnError)
	dir := fs.String("dir", "data", "data directory")
	table := fs.String("table", "orders", "table name")
	cols := fs.String("cols", "", "columns to show zone maps for (default: sort key)")
	fs.Parse(args)
	r, err := colfile.Open(filepath.Join(*dir, *table+".col"))
	if err != nil {
		return err
	}
	defer r.Close()
	f := r.Footer
	fmt.Printf("%s.col: %s, %d rows, %d rowgroups, %d columns, footer+trailer read: %s\n",
		*table, human(r.Size()), f.NumRows(), len(f.RowGroups), len(f.Schema.Cols), human(r.BytesRead()))
	var sk []string
	for _, k := range f.SortKey {
		sk = append(sk, f.Schema.Cols[k].Name)
	}
	fmt.Printf("SORTKEY (%s)\n\n", strings.Join(sk, ", "))

	var show []int
	if *cols == "" {
		show = f.SortKey
	} else {
		for _, c := range strings.Split(*cols, ",") {
			i := f.Schema.Index(c)
			if i < 0 {
				return fmt.Errorf("unknown column %q", c)
			}
			show = append(show, i)
		}
	}
	res := &types.Result{Columns: []string{"rowgroup", "rows"}}
	for _, c := range show {
		n := f.Schema.Cols[c].Name
		res.Columns = append(res.Columns, n+" min", n+" max", n+" nulls")
	}
	for i, rg := range f.RowGroups {
		row := []types.Value{types.IntValue(int64(i)), types.IntValue(int64(rg.NumRows))}
		for _, c := range show {
			ch := rg.Chunks[c]
			if ch.HasStats {
				row = append(row, ch.Min, ch.Max)
			} else {
				row = append(row, types.NullValue(types.String), types.NullValue(types.String))
			}
			row = append(row, types.IntValue(int64(ch.NullCount)))
		}
		res.Rows = append(res.Rows, row)
	}
	fmt.Print(res.Format())
	return nil
}

func human(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.2f GiB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.2f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}
