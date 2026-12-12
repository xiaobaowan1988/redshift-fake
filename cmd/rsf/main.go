// Command rsf is the command-line front end of the engine.
//
// Single process (embedded metastore, local object store, in-process workers):
//
//	rsf gen     -dir data -rows 1000000          create and load the orders table (+ orders.tbl)
//	rsf sql     -dir data [-workers N] [-e SQL]  run SQL (interactive without -e)
//	rsf bench   -dir data SQL                    step-0 row store vs. the columnar MPP engine
//	rsf inspect -dir data [-table orders]        files, buckets and zone maps of a table
//	rsf serve   -dir data [-listen :5439]        serve PostgreSQL clients (psql, JDBC, pgx, ...)
//
// Cluster (step 3): see `rsf meta`, `rsf worker`, `rsf coordinator`.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/colfile"
	"github.com/xiaobaowan1988/redshift-fake/internal/datagen"
	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
	"github.com/xiaobaowan1988/redshift-fake/internal/rowstore"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

var commands = map[string]func([]string) error{
	"gen":     cmdGen,
	"sql":     cmdSQL,
	"bench":   cmdBench,
	"inspect": cmdInspect,
	"serve":   cmdServe,
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, ok := commands[os.Args[1]]
	if !ok {
		usage()
	}
	if err := cmd(os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "rsf:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage:
  rsf gen         -dir DIR [-rows N] [-seed S] [-sortkey year,month] [-distkey customer_id] [-rowgroup N]
  rsf sql         -dir DIR [-workers N] [-threads N] [-e "SQL; SQL"]
  rsf bench       -dir DIR [-workers N] "SQL"
  rsf inspect     -dir DIR [-table orders] [-cols year,amount]
  rsf serve       -dir DIR [-listen 127.0.0.1:5439] [-auth trust|password|md5|scram-sha-256 -users u:p,...]
  rsf meta        -addr :7000 [-data meta.json]
  rsf worker      -meta HOST:PORT -objects DIR [-addr :0] [-cache DIR -cache-size BYTES]
  rsf coordinator -meta HOST:PORT -objects DIR [-ns dev] [-e "SQL" | -listen ADDR]
`)
	os.Exit(2)
}

type localFlags struct {
	dir     *string
	workers *int
	threads *int
	rg      *int
}

func addLocalFlags(fs *flag.FlagSet) *localFlags {
	return &localFlags{
		dir:     fs.String("dir", "data", "data directory"),
		workers: fs.Int("workers", 4, "simulated MPP workers"),
		threads: fs.Int("threads", 0, "threads per worker (0 = all CPUs)"),
		rg:      fs.Int("rowgroup", 0, "rows per RowGroup for new files (0 = default)"),
	}
}

func (lf *localFlags) open() (*engine.Local, error) {
	l, err := engine.NewLocal(engine.LocalOptions{Dir: *lf.dir, Workers: *lf.workers, Threads: *lf.threads,
		Config: engine.Config{RowGroupSize: *lf.rg}})
	if err != nil {
		return nil, err
	}
	l.Codegen = newCodegen(filepath.Join(*lf.dir, "tmp"))
	return l, nil
}

func cmdGen(args []string) error {
	fs := flag.NewFlagSet("gen", flag.ExitOnError)
	lf := addLocalFlags(fs)
	rows := fs.Int("rows", 1_000_000, "number of rows")
	seed := fs.Uint64("seed", 1, "random seed")
	sk := fs.String("sortkey", "year,month", "SORTKEY columns (empty for none)")
	dk := fs.String("distkey", "customer_id", "DISTKEY column (empty for EVEN)")
	noTbl := fs.Bool("no-tbl", false, "do not write the step-0 orders.tbl")
	fs.Parse(args)
	if err := os.MkdirAll(*lf.dir, 0o755); err != nil {
		return err
	}
	l, err := lf.open()
	if err != nil {
		return err
	}
	defer l.Close()
	ctx := context.Background()
	s := l.NewSession()
	if _, err := s.Execute(ctx, "DROP TABLE IF EXISTS orders"); err != nil {
		return err
	}
	var sortKey []string
	if *sk != "" {
		sortKey = strings.Split(*sk, ",")
	}
	if _, err := s.Execute(ctx, datagen.CreateTableSQL(sortKey, *dk)); err != nil {
		return err
	}
	opts := datagen.Options{Rows: *rows, Seed: *seed, Chunk: 1 << 20}
	t0 := time.Now()
	if err := datagen.Generate(opts, func(r [][]types.Value) error { return l.Load(ctx, "orders", r) }); err != nil {
		return err
	}
	fmt.Printf("loaded %d rows into orders in %v\n", *rows, time.Since(t0).Round(time.Millisecond))
	if !*noTbl {
		t0 = time.Now()
		if err := datagen.WriteRowStore(*lf.dir, opts); err != nil {
			return err
		}
		st, _ := os.Stat(filepath.Join(*lf.dir, "orders.tbl"))
		fmt.Printf("wrote orders.tbl (%s) in %v\n", human(st.Size()), time.Since(t0).Round(time.Millisecond))
	}
	if _, err := s.Execute(ctx, "ANALYZE orders"); err != nil {
		return err
	}
	r, err := s.Query(ctx, "SHOW tables")
	if err != nil {
		return err
	}
	fmt.Print(r.Format())
	return nil
}

func cmdSQL(args []string) error {
	fs := flag.NewFlagSet("sql", flag.ExitOnError)
	lf := addLocalFlags(fs)
	script := fs.String("e", "", "SQL to execute (interactive if empty)")
	timing := fs.Bool("timing", true, "print elapsed time")
	fs.Parse(args)
	l, err := lf.open()
	if err != nil {
		return err
	}
	defer l.Close()
	return runSQL(l.NewSession(), *script, *timing)
}

// runSQL executes a script, or reads statements from stdin.
func runSQL(s *engine.Session, script string, timing bool) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	s.OnNotice = func(level, msg string) { fmt.Fprintf(os.Stderr, "%s:  %s\n", level, msg) }
	s.OnResult = func(r *types.Result, d time.Duration) {
		fmt.Print(r.Format())
		if timing {
			fmt.Printf("Time: %v\n", d.Round(time.Microsecond))
		}
	}
	run := func(text string) error {
		_, err := s.Execute(ctx, text)
		return err
	}
	if script != "" {
		return run(script)
	}
	in := bufio.NewReader(os.Stdin)
	var buf strings.Builder
	for {
		if buf.Len() == 0 {
			fmt.Print("rsf> ")
		} else {
			fmt.Print("...> ")
		}
		line, err := in.ReadString('\n')
		buf.WriteString(line)
		text := strings.TrimSpace(buf.String())
		if strings.HasSuffix(text, ";") || (errors.Is(err, io.EOF) && text != "") {
			if text == `\q;` || text == "quit;" || text == "exit;" {
				return nil
			}
			if rerr := run(text); rerr != nil {
				fmt.Println("ERROR:", rerr)
			}
			buf.Reset()
		}
		if err != nil {
			fmt.Println()
			return nil
		}
	}
}

func cmdBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	lf := addLocalFlags(fs)
	fs.Parse(args)
	if fs.NArg() != 1 {
		return errors.New("bench needs one SQL query")
	}
	q := fs.Arg(0)
	sel, err := sql.ParseSelect(q)
	if err != nil {
		return err
	}
	ctx := context.Background()

	// Step 0: read and parse every field of every row, then evaluate.
	t0 := time.Now()
	tables := map[string]*rowstore.Table{}
	var rowBytes int64
	for _, f := range sel.From {
		path := filepath.Join(*lf.dir, f.Table+".tbl")
		t, err := rowstore.ReadAll(path)
		if err != nil {
			return fmt.Errorf("step 0 needs %s (run rsf gen): %w", path, err)
		}
		st, _ := os.Stat(path)
		rowBytes += st.Size()
		tables[f.Table] = t
	}
	want, err := rowstore.Eval(ctx, tables, sel)
	if err != nil {
		return err
	}
	rowTime := time.Since(t0)

	l, err := lf.open()
	if err != nil {
		return err
	}
	defer l.Close()
	s := l.NewSession()
	s.Settings.ResultCache = false
	t0 = time.Now()
	got, err := s.Query(ctx, q)
	if err != nil {
		return err
	}
	colTime := time.Since(t0)
	qi := s.Last
	cmp := func(r *types.Result) *types.Result {
		c := *r
		c.Rows = append([][]types.Value(nil), r.Rows...)
		if len(sel.OrderBy) == 0 {
			types.SortRows(c.Rows)
		}
		return &c
	}
	if err := cmp(got).Equal(cmp(want), 1e-9); err != nil {
		return fmt.Errorf("result differs from the step-0 reference: %w", err)
	}
	fmt.Print(got.Format())
	fmt.Printf("\n%-34s %12s %12s %10s\n", "engine", "time", "bytes read", "speedup")
	fmt.Printf("%-34s %12v %12s %10s\n", "step 0 row store", rowTime.Round(time.Microsecond), human(rowBytes), "1.0x")
	fmt.Printf("%-34s %12v %12s %9.1fx\n", fmt.Sprintf("columnar MPP (%d workers)", qi.Workers), colTime.Round(time.Microsecond),
		human(qi.Stats.BytesScanned), float64(rowTime)/float64(colTime))
	x := qi.Stats
	fmt.Printf("\nrowgroups=%d zone-map pruned=%d late pruned=%d rows scanned=%d exchange=%s spilled=%s\n",
		x.RowGroups, x.ZoneMapPruned, x.LatePruned, x.RowsScanned, human(x.ExchangeBytes), human(x.SpilledBytes))
	fmt.Println("results match the step-0 reference")
	return nil
}

func cmdInspect(args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ExitOnError)
	lf := addLocalFlags(fs)
	table := fs.String("table", "orders", "table name")
	cols := fs.String("cols", "", "columns to show zone maps for (default: SORTKEY)")
	files := fs.Int("files", 2, "files to show zone maps for")
	fs.Parse(args)
	l, err := lf.open()
	if err != nil {
		return err
	}
	defer l.Close()
	ctx := context.Background()
	sn, err := l.Cat.Snapshot(ctx)
	if err != nil {
		return err
	}
	m, key, err := sn.Table(ctx, *table)
	if err != nil {
		return err
	}
	fmt.Printf("table %s  manifest %s  (catalog revision %d)\n", m.Name, key, sn.Rev)
	fmt.Printf("DISTSTYLE %s %s  SORTKEY (%s)  live rows %d  files %d\n\n", m.DistStyle, m.DistKey, strings.Join(m.SortKey, ", "), m.LiveRows(), len(m.Files))
	show := m.SortKeyIndexes()
	if *cols != "" {
		show = nil
		for _, c := range strings.Split(*cols, ",") {
			i := m.Schema.Index(c)
			if i < 0 {
				return fmt.Errorf("unknown column %q", c)
			}
			show = append(show, i)
		}
	}
	fr := &types.Result{Columns: []types.Column{{Name: "bucket", Type: types.Int64}, {Name: "rows", Type: types.Int64},
		{Name: "deleted", Type: types.Int64}, {Name: "size", Type: types.String}, {Name: "key", Type: types.String}}}
	for _, f := range m.Files {
		fr.Rows = append(fr.Rows, []types.Value{types.IntValue(int64(f.Bucket)), types.IntValue(f.Rows), types.IntValue(f.Deleted),
			types.StringValue(human(f.Bytes)), types.StringValue(f.Key)})
	}
	fmt.Print(fr.Format())
	for i, f := range m.Files {
		if i >= *files {
			break
		}
		obj, err := l.Objects.Open(f.Key)
		if err != nil {
			return err
		}
		r, err := colfile.NewReader(obj)
		if err != nil {
			obj.Close()
			return err
		}
		ft := r.Footer
		fmt.Printf("\n%s: %d rowgroups, footer read %s\n", f.Key, len(ft.RowGroups), human(r.BytesRead()))
		res := &types.Result{Columns: []types.Column{{Name: "rowgroup", Type: types.Int64}, {Name: "rows", Type: types.Int64}}}
		for _, c := range show {
			n := ft.Schema.Cols[c].Name
			res.Columns = append(res.Columns, types.Column{Name: n + " min", Type: types.String}, types.Column{Name: n + " max", Type: types.String},
				types.Column{Name: n + " nulls", Type: types.Int64})
		}
		for g, rg := range ft.RowGroups {
			row := []types.Value{types.IntValue(int64(g)), types.IntValue(int64(rg.NumRows))}
			for _, c := range show {
				ch := rg.Chunks[c]
				if ch.HasStats {
					row = append(row, types.StringValue(ch.Min.String()), types.StringValue(ch.Max.String()))
				} else {
					row = append(row, types.NullValue(types.String), types.NullValue(types.String))
				}
				row = append(row, types.IntValue(int64(ch.NullCount)))
			}
			res.Rows = append(res.Rows, row)
		}
		fmt.Print(res.Format())
		r.Close()
	}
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
