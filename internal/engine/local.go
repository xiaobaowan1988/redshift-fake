package engine

import (
	"context"
	"os"
	"path/filepath"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/meta"
	"github.com/xiaobaowan1988/redshift-fake/internal/storage"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// LocalOptions configure a single-process engine.
type LocalOptions struct {
	Dir       string // data directory: objects/, meta.json, tmp/
	Namespace string // default "dev"
	Workers   int    // simulated workers (default 2)
	Threads   int    // threads per worker
	Config    Config
}

// Local is an engine with an embedded metastore, a local-directory object
// store and in-process workers.
type Local struct {
	*Engine
	Meta    *meta.Mem
	Objects *storage.LocalStore
}

// NewLocal opens (or creates) a single-process engine in opts.Dir.
func NewLocal(opts LocalOptions) (*Local, error) {
	if opts.Namespace == "" {
		opts.Namespace = "dev"
	}
	if opts.Workers <= 0 {
		opts.Workers = 2
	}
	objs, err := storage.NewLocalStore(filepath.Join(opts.Dir, "objects"))
	if err != nil {
		return nil, err
	}
	mt, err := meta.NewMem(filepath.Join(opts.Dir, "meta.json"))
	if err != nil {
		return nil, err
	}
	tmp := filepath.Join(opts.Dir, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		return nil, err
	}
	cat := catalog.New(opts.Namespace, mt, objs)
	cfg := opts.Config
	if cfg.TempDir == "" {
		cfg.TempDir = tmp
	}
	runner := &LocalRunner{N: opts.Workers, Catalog: cat, Objects: objs, SpillDir: tmp, Threads: opts.Threads}
	return &Local{Engine: New(cat, runner, cfg), Meta: mt, Objects: objs}, nil
}

// Close shuts the engine down and persists the metastore.
func (l *Local) Close() {
	l.Engine.Close()
	l.Meta.Close()
}

// Load bulk-appends rows to an existing table in one commit (used by data
// generators and tests; equivalent to COPY).
func (e *Engine) Load(ctx context.Context, table string, rows [][]types.Value) error {
	s := e.NewSession()
	_, err := s.withTx(ctx, func(tx *txState) (*types.Result, error) {
		t, err := tx.table(ctx, table)
		if err != nil {
			return nil, err
		}
		if err := writable(t.m); err != nil {
			return nil, err
		}
		pos, _ := targetCols(t.m, nil)
		b, err := buildRows(t.m, pos, rows)
		if err != nil {
			return nil, err
		}
		files, err := e.Cat.WriteFiles(t.m, vector.Split(b, 1<<16), e.writeOpts())
		if err != nil {
			return nil, err
		}
		return nil, tx.addFiles(t, files)
	})
	return err
}
