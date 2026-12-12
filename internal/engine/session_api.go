package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// TxStatus reports the session's transaction state as the PostgreSQL
// ReadyForQuery indicator: 'I' idle, 'T' in a transaction block, 'E' in a
// failed transaction block.
func (s *Session) TxStatus() byte {
	switch {
	case s.tx == nil:
		return 'I'
	case s.tx.failed:
		return 'E'
	}
	return 'T'
}

// Run executes one parsed statement. A failure inside a transaction block
// aborts the block, as with Execute.
func (s *Session) Run(ctx context.Context, st sql.Stmt) (*types.Result, error) {
	r, err := s.exec(ctx, st)
	if err != nil && s.tx != nil {
		s.tx.failed = true
	}
	return r, err
}

// ReturnsRows reports whether a statement may produce a row set
// (EXECUTE does when its prepared statement does).
func ReturnsRows(st sql.Stmt) bool {
	switch st.(type) {
	case *sql.Select, *sql.Show, *sql.Explain, *sql.ExecutePrepared, *sql.AnalyzeCompression, *sql.Call:
		return true
	}
	return false
}

// DescribeSelect plans a SELECT without running it and returns its
// output columns.
func (s *Session) DescribeSelect(ctx context.Context, sel *sql.Select) ([]types.Column, error) {
	if len(sel.Recursive) > 0 && s.cteTabs == nil {
		defer func() { s.cteTabs = nil }()
		if err := s.materializeRecursive(ctx, sel.Recursive); err != nil {
			return nil, err
		}
	}
	res, err := s.resolver(ctx)
	if err != nil {
		return nil, err
	}
	root, _, err := plan.BuildSelect(ctx, res, sel, plan.Options{Workers: 1,
		Subquery: func(ctx context.Context, sub *sql.Select) (types.Value, error) {
			return s.scalarSubquery(ctx, res, sub)
		}})
	if err != nil {
		return nil, err
	}
	cols := make([]types.Column, len(root.Out))
	for i, c := range root.Out {
		cols[i] = types.Column{Name: c.Name, Type: c.Type, Decl: c.Decl}
	}
	return cols, nil
}

// substitute replaces a prepared statement's $n placeholders.
func substitute(p *sql.Prepare, args []string) (string, error) {
	refs := sql.ScanParams(p.Query)
	n := len(p.Types)
	for _, r := range refs {
		n = max(n, r.N)
	}
	if args == nil {
		args = make([]string, n)
		for i := range args {
			args[i] = "NULL"
		}
	}
	if len(args) != n {
		return "", fmt.Errorf("wrong number of parameters for prepared statement %q: expected %d, got %d", p.Name, n, len(args))
	}
	lits := make([]string, n)
	for i, a := range args {
		lits[i] = "(" + a + ")"
		if i < len(p.Types) && p.Types[i] != "" {
			lits[i] = "CAST(" + a + " AS " + p.Types[i] + ")"
		}
	}
	return sql.SubstituteParams(p.Query, refs, lits)
}

func (s *Session) prepare(p *sql.Prepare) (*types.Result, error) {
	if _, ok := s.prepared[p.Name]; ok {
		return nil, fmt.Errorf("prepared statement %q already exists", p.Name)
	}
	q, err := substitute(p, nil)
	if err != nil {
		return nil, err
	}
	stmts, err := sql.ParseMulti(q)
	if err != nil {
		return nil, err
	}
	if len(stmts) != 1 {
		return nil, fmt.Errorf("PREPARE takes exactly one statement")
	}
	switch stmts[0].(type) {
	case *sql.Prepare, *sql.ExecutePrepared, *sql.Deallocate:
		return nil, fmt.Errorf("cannot PREPARE a %s statement", strings.ToUpper(strings.Fields(q)[0]))
	}
	if s.prepared == nil {
		s.prepared = map[string]*sql.Prepare{}
	}
	s.prepared[p.Name] = p
	return msg("PREPARE"), nil
}

func (s *Session) executePrepared(ctx context.Context, ex *sql.ExecutePrepared) (*types.Result, error) {
	p, ok := s.prepared[ex.Name]
	if !ok {
		return nil, fmt.Errorf("prepared statement %q does not exist", ex.Name)
	}
	args := ex.Args
	if args == nil {
		args = []string{}
	}
	q, err := substitute(p, args)
	if err != nil {
		return nil, err
	}
	st, err := sql.Parse(q)
	if err != nil {
		return nil, err
	}
	return s.exec(ctx, st)
}

func (s *Session) deallocate(d *sql.Deallocate) (*types.Result, error) {
	if d.All {
		s.prepared = nil
		return msg("DEALLOCATE ALL"), nil
	}
	if _, ok := s.prepared[d.Name]; !ok {
		return nil, fmt.Errorf("prepared statement %q does not exist", d.Name)
	}
	delete(s.prepared, d.Name)
	return msg("DEALLOCATE"), nil
}
