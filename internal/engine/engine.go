package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/exec"
	"github.com/xiaobaowan1988/redshift-fake/internal/plan"
	"github.com/xiaobaowan1988/redshift-fake/internal/sql"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
	"github.com/xiaobaowan1988/redshift-fake/internal/vector"
)

// Config configures an Engine.
type Config struct {
	TempDir      string        // staging and spill directory
	RowGroupSize int           // rows per RowGroup in new files
	GCGrace      time.Duration // age before unreferenced objects are deleted
	Threads      int           // threads per worker (0 = NumCPU)
	// AutoVacuum, if > 0, runs VACUUM on tables with many deleted rows or
	// fragments in the background at this interval.
	AutoVacuum time.Duration
}

// Engine is a coordinator. It is stateless apart from caches: all durable
// state is in the catalog (metastore + object store), so any number of
// coordinators can serve the same namespace.
type Engine struct {
	Cat      *catalog.Service
	Runner   Runner
	Config   Config
	WLM      *WLM
	Codegen  exec.CodegenRunner
	ident    identities
	loadErrs loadErrors

	cache   *resultCache
	queryID atomic.Int64
	prefix  string

	statsMu sync.Mutex
	history []QueryInfo

	stopBG chan struct{}
	bgDone chan struct{}
}

// QueryInfo records one executed query (SHOW QUERIES / EXPLAIN ANALYZE).
type QueryInfo struct {
	ID        string
	SQL       string
	Queue     string
	Cluster   string
	Workers   int
	Queued    time.Duration
	Elapsed   time.Duration
	Rows      int
	CacheHit  bool
	MVRewrite string
	Stats     exec.StatsSnapshot
	EstRows   float64
	MemBudget int64
	Retries   int
	Codegen   bool
	Error     string
	Started   time.Time
	PlanText  string
	User      string // the session user that ran it
}

// New creates an engine.
func New(cat *catalog.Service, runner Runner, cfg Config) *Engine {
	if cfg.TempDir == "" {
		cfg.TempDir = os.TempDir()
	}
	if cfg.GCGrace == 0 {
		cfg.GCGrace = 10 * time.Minute
	}
	e := &Engine{Cat: cat, Runner: runner, Config: cfg, cache: newResultCache(256), prefix: catalog.NewID()[:6]}
	e.WLM = NewWLM(DefaultQueues())
	if cfg.AutoVacuum > 0 {
		e.stopBG, e.bgDone = make(chan struct{}), make(chan struct{})
		go e.autoVacuum(cfg.AutoVacuum)
	}
	return e
}

// Close stops background work.
func (e *Engine) Close() {
	if e.stopBG != nil {
		close(e.stopBG)
		<-e.bgDone
	}
	e.WLM.Close()
	flushCodegen(e.Codegen)
}

// codegenFlushTimeout bounds how long closing waits for native kernels
// still compiling in the background.
const codegenFlushTimeout = 10 * time.Second

// flushCodegen lets compilations in progress finish so that their kernels
// reach the on-disk cache: without it, a process that ran one query and
// exited (rsf sql -e) never cached anything and recompiled every run.
func flushCodegen(c exec.CodegenRunner) {
	if f, ok := c.(interface{ Flush(time.Duration) bool }); ok {
		f.Flush(codegenFlushTimeout)
	}
}

func (e *Engine) newQueryID() string {
	return fmt.Sprintf("q%s-%d", e.prefix, e.queryID.Add(1))
}

func (e *Engine) record(qi QueryInfo) {
	e.statsMu.Lock()
	defer e.statsMu.Unlock()
	e.history = append(e.history, qi)
	if len(e.history) > 200 {
		e.history = e.history[len(e.history)-200:]
	}
}

// History returns recent queries.
func (e *Engine) History() []QueryInfo {
	e.statsMu.Lock()
	defer e.statsMu.Unlock()
	return append([]QueryInfo(nil), e.history...)
}

// Settings are per-session options (SET name = value).
type Settings struct {
	JoinReorder bool
	Codegen     bool
	ResultCache bool
	MVRewrite   bool
	Queue       string // force a WLM queue
	MemBudget   int64  // override per-operator memory budget (bytes)
	Threads     int
}

// Session is a client session with its own transaction state.
type Session struct {
	e        *Engine
	Settings Settings
	tx       *txState
	Last     *QueryInfo
	// Params holds run-time parameters set with SET that the engine does
	// not interpret (search_path, datestyle, application_name, ...).
	Params map[string]string
	// prepared holds PREPARE'd statements.
	prepared map[string]*sql.Prepare
	// OnResult, if set, is called after each statement of a script.
	OnResult func(r *types.Result, elapsed time.Duration)
	// cteTabs are the WITH RECURSIVE tables of the running statement.
	cteTabs map[string]*catalog.Manifest
	// OnNotice, if set, receives RAISE INFO / NOTICE / ... messages of
	// stored procedures; otherwise they are kept in Notices.
	OnNotice func(level, msg string)
	Notices  []string
	// user is the logged-in user ("" = the bootstrap superuser).
	user string
	// login is the user the session logged in as; loginSuper marks a
	// superuser login (SET SESSION AUTHORIZATION is allowed).
	login      string
	loginSuper bool
	// pendingSets are set_config calls of the running statement, applied
	// once it succeeds (a statement is planned more than once).
	pendingSets []pendingSet
	// dynTokens name the statement's rsf_set_config callbacks; dynMu
	// guards pendingSets while executors call them.
	dynTokens []string
	dynMu     sync.Mutex
	// stored procedure state: call nesting, and whether COMMIT is allowed
	callDepth int
	callCanTx bool
}

func (s *Session) notice(level, msg string) {
	if s.OnNotice != nil {
		s.OnNotice(level, msg)
		return
	}
	s.Notices = append(s.Notices, level+": "+msg)
}

// NewSession opens a session with default settings.
func (e *Engine) NewSession() *Session {
	return &Session{e: e, Settings: Settings{JoinReorder: true, Codegen: e.Codegen != nil, ResultCache: true, MVRewrite: true},
		Params: defaultParams()}
}

// defaultParams are the run-time parameters a fresh session reports.
func defaultParams() map[string]string {
	return map[string]string{
		"server_version": "8.0.2", "server_encoding": "UTF8", "client_encoding": "UTF8",
		"datestyle": "ISO, MDY", "timezone": "UTC", "search_path": "$user, public",
		"standard_conforming_strings": "on", "integer_datetimes": "on", "intervalstyle": "postgres",
		"is_superuser": "on", "application_name": "", "extra_float_digits": "0",
		"max_identifier_length": "127", "statement_timeout": "0",
	}
}

// Execute runs a script of one or more statements.
func (s *Session) Execute(ctx context.Context, text string) ([]*types.Result, error) {
	stmts, err := sql.ParseMulti(text)
	if err != nil {
		return nil, err
	}
	var out []*types.Result
	for _, st := range stmts {
		t0 := time.Now()
		r, err := s.exec(ctx, st)
		if err == nil && s.OnResult != nil {
			s.OnResult(r, time.Since(t0))
		}
		if err != nil {
			if s.tx != nil {
				s.tx.failed = true
			}
			return out, err
		}
		out = append(out, r)
	}
	return out, nil
}

// Query runs a single statement and returns its result.
func (s *Session) Query(ctx context.Context, text string) (*types.Result, error) {
	rs, err := s.Execute(ctx, text)
	if err != nil {
		return nil, err
	}
	if len(rs) == 0 {
		return &types.Result{}, nil
	}
	return rs[len(rs)-1], nil
}

func msg(format string, args ...any) *types.Result {
	return &types.Result{Message: fmt.Sprintf(format, args...)}
}

func (s *Session) exec(ctx context.Context, st sql.Stmt) (*types.Result, error) {
	r, err := s.execStmt(ctx, st)
	s.applyPendingSets(err == nil)
	return r, err
}

func (s *Session) execStmt(ctx context.Context, st sql.Stmt) (*types.Result, error) {
	if s.tx != nil && s.tx.failed {
		switch st.(type) {
		case *sql.Rollback, *sql.Commit:
		default:
			return nil, errors.New("current transaction is aborted, commands ignored until end of transaction block")
		}
	}
	if err := s.authorize(ctx, st); err != nil {
		return nil, err
	}
	switch st := st.(type) {
	case *sql.Select:
		r, _, err := s.query(ctx, st, false)
		return r, err
	case *sql.UserStmt:
		return s.userStmt(ctx, st)
	case *sql.GrantStmt:
		return s.grant(ctx, st)
	case *sql.DefaultPrivsStmt:
		return s.defaultPrivs(ctx, st)
	case *sql.AlterOwner:
		return s.alterOwner(ctx, st)
	case *sql.SessionAuth:
		return s.sessionAuth(ctx, st)
	case *sql.Explain:
		return s.explain(ctx, st)
	case *sql.CreateTable:
		return s.createTable(ctx, st)
	case *sql.CreateExternalTable:
		return s.createExternal(ctx, st)
	case *sql.Drop:
		switch st.What {
		case "schema":
			return s.dropSchemas(ctx, st)
		case "function", "procedure":
			return s.dropFunctions(ctx, st)
		}
		return s.drop(ctx, st)
	case *sql.CreateSchema:
		return s.createSchema(ctx, st)
	case *sql.Merge:
		return s.merge(ctx, st)
	case *sql.Call:
		return s.call(ctx, st)
	case *sql.AlterTable:
		return s.alterTable(ctx, st)
	case *sql.Truncate:
		return s.truncate(ctx, st)
	case *sql.Comment:
		return s.comment(ctx, st)
	case *sql.CreateFunction:
		return s.createFunction(ctx, st)
	case *sql.AnalyzeCompression:
		return s.analyzeCompression(ctx, st)
	case *sql.Insert:
		return s.insert(ctx, st)
	case *sql.Copy:
		return s.copyFrom(ctx, st)
	case *sql.Delete:
		return s.delete(ctx, st)
	case *sql.Update:
		return s.update(ctx, st)
	case *sql.RenameSchema:
		return s.renameSchema(ctx, st)
	case *sql.Vacuum:
		return s.vacuum(ctx, st)
	case *sql.Analyze:
		return s.analyze(ctx, st)
	case *sql.Begin:
		return s.begin(ctx)
	case *sql.Commit:
		return s.commit(ctx)
	case *sql.Rollback:
		return s.rollback()
	case *sql.CreateMaterializedView:
		return s.createMV(ctx, st)
	case *sql.RefreshMaterializedView:
		return s.refreshMV(ctx, st.Name)
	case *sql.Show:
		return s.show(ctx, st.What)
	case *sql.ShowObject:
		return s.showObject(ctx, st)
	case *sql.Set:
		return s.set(st)
	case *sql.Noop:
		return msg("%s", st.What), nil
	case *sql.Prepare:
		return s.prepare(st)
	case *sql.ExecutePrepared:
		return s.executePrepared(ctx, st)
	case *sql.Deallocate:
		return s.deallocate(st)
	case *sql.CreateView:
		return s.createView(ctx, st)
	case *sql.Unload:
		return s.unload(ctx, st)
	case *sql.CreateDatashare:
		if err := s.e.Cat.CreateDatashare(ctx, st.Name); err != nil {
			return nil, err
		}
		return msg("CREATE DATASHARE"), nil
	case *sql.AlterDatashare:
		sn, err := s.e.Cat.Snapshot(ctx)
		if err != nil {
			return nil, err
		}
		if _, _, err := sn.Table(ctx, st.Table); err != nil {
			return nil, err
		}
		if err := s.e.Cat.AddToDatashare(ctx, st.Name, st.Table); err != nil {
			return nil, err
		}
		return msg("ALTER DATASHARE"), nil
	case *sql.CreateDatabaseFromShare:
		if _, err := s.e.Cat.CommitWith(ctx, nil, map[string]*catalog.Mount{st.Database: {Share: st.Share}}); err != nil {
			return nil, err
		}
		return msg("CREATE DATABASE"), nil
	}
	return nil, fmt.Errorf("unsupported statement %T", st)
}

func parseBool(v string) (bool, error) {
	switch v {
	case "on", "true", "1", "yes":
		return true, nil
	case "off", "false", "0", "no":
		return false, nil
	}
	return false, fmt.Errorf("expected on/off, got %q", v)
}

func (s *Session) set(st *sql.Set) (*types.Result, error) {
	var err error
	switch st.Name {
	case "join_reorder", "enable_join_reorder":
		s.Settings.JoinReorder, err = parseBool(st.Value)
	case "codegen", "enable_codegen":
		s.Settings.Codegen, err = parseBool(st.Value)
		if s.Settings.Codegen && s.e.Codegen == nil {
			return nil, errors.New("code generation is not available (no C compiler)")
		}
	case "enable_result_cache_for_session", "result_cache":
		s.Settings.ResultCache, err = parseBool(st.Value)
	case "mv_rewrite", "enable_mv_rewrite":
		s.Settings.MVRewrite, err = parseBool(st.Value)
	case "query_group", "wlm_queue":
		known := st.Value == "default" || s.e.WLM.queue(st.Value) != nil
		if !known && st.Name == "wlm_queue" {
			return nil, fmt.Errorf("unknown WLM queue %q", st.Value)
		}
		// Like Redshift, a query group that matches no queue runs in the
		// default queue.
		s.Settings.Queue = st.Value
		if !known || st.Value == "default" {
			s.Settings.Queue = ""
		}
	case "query_memory", "work_mem":
		s.Settings.MemBudget, err = strconv.ParseInt(st.Value, 10, 64)
	case "threads":
		s.Settings.Threads, err = strconv.Atoi(st.Value)
	default:
		// Parameters the engine does not interpret are kept for SHOW and
		// current_setting(), so drivers and tools can set them freely.
		if st.Value == "default" {
			if v, ok := defaultParams()[st.Name]; ok {
				s.Params[st.Name] = v
			} else {
				delete(s.Params, st.Name)
			}
		} else {
			s.Params[st.Name] = st.Value
		}
	}
	if err != nil {
		return nil, err
	}
	return msg("SET"), nil
}

// resolver returns the table resolver for this statement: the session's
// transaction view, or a fresh catalog snapshot.
func (s *Session) resolver(ctx context.Context) (*txView, error) {
	if s.tx != nil {
		v := s.tx.view()
		v.s = s
		return v, nil
	}
	sn, err := s.e.Cat.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	return &txView{snap: sn, s: s}, nil
}

// query plans and runs a SELECT.
func (s *Session) query(ctx context.Context, sel *sql.Select, explainOnly bool) (*types.Result, *QueryInfo, error) {
	if len(sel.Recursive) > 0 && s.cteTabs == nil {
		defer func() { s.cteTabs = nil }()
		if err := s.materializeRecursive(ctx, sel.Recursive); err != nil {
			return nil, nil, err
		}
	}
	start := time.Now()
	qi := &QueryInfo{ID: s.e.newQueryID(), SQL: sel.Text, Started: start, User: s.User()}
	defer func() {
		qi.Elapsed = time.Since(start)
		s.Last = qi
		if !explainOnly {
			s.e.record(*qi)
		}
	}()
	res, err := s.resolver(ctx)
	if err != nil {
		return nil, qi, err
	}
	if s.Settings.MVRewrite && (s.tx == nil || len(s.tx.tables) == 0) {
		if rw, name := s.e.rewriteWithMV(ctx, res, sel); rw != nil {
			sel, qi.MVRewrite = rw, name
		}
	}
	cacheable := s.Settings.ResultCache && !explainOnly && (s.tx == nil || len(s.tx.tables) == 0 && len(s.tx.funcs) == 0) && !volatileSQL(sel.Text)
	var key string
	if cacheable {
		if key, err = cacheKey(ctx, res, sel); err == nil {
			if r, ok := s.e.cache.get(key); ok {
				qi.CacheHit = true
				qi.Rows = len(r.Rows)
				return r, qi, nil
			}
		} else {
			cacheable = false
		}
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		qi.Retries = attempt
		r, err := s.runOnce(ctx, res, sel, qi, explainOnly)
		if err == nil {
			if cacheable {
				s.e.cache.put(key, r)
			}
			return r, qi, nil
		}
		lastErr = err
		if !errors.Is(err, ErrWorkerSetChanged) && !isWorkerFailure(err) {
			break
		}
		// A worker died or the worker set changed: abort and re-run the
		// whole query on the current set of healthy workers.
		time.Sleep(time.Duration(50*(attempt+1)) * time.Millisecond)
	}
	qi.Error = lastErr.Error()
	return nil, qi, lastErr
}

// volatileSQL reports whether a query calls a function whose result
// changes between executions (its result must not be cached).
func volatileSQL(text string) bool {
	t := strings.ToLower(text)
	for _, f := range []string{"getdate", "sysdate", "now(", "current_date", "current_timestamp", "localtimestamp", "random(", "timeofday",
		"set_config", "current_setting", "slice_num"} {
		if strings.Contains(t, f) {
			return true
		}
	}
	return false
}

// isWorkerFailure is overridden by the cluster runner to recognize
// retryable worker failures.
var isWorkerFailure = func(err error) bool {
	var wf interface{ WorkerFailure() bool }
	return errors.As(err, &wf) && wf.WorkerFailure()
}

func (s *Session) runOnce(ctx context.Context, res *txView, sel *sql.Select, qi *QueryInfo, explainOnly bool) (*types.Result, error) {
	runner := s.e.Runner
	// WLM admission (may route to a concurrency-scaling cluster).
	var slot *Slot
	if !explainOnly && ctx.Value(inSubqueryKey{}) == nil {
		est := 0.0
		if root, _, err := plan.BuildSelect(ctx, res, sel, plan.Options{Workers: 1, JoinReorder: s.Settings.JoinReorder, Estimate: true}); err == nil {
			root.Walk(func(n *plan.Node) {
				if n.Kind == plan.KScan {
					est += n.EstRows
				}
			})
		} else {
			return nil, err
		}
		qi.EstRows = est
		var err error
		slot, err = s.e.WLM.Admit(ctx, est, s.Settings.Queue)
		if err != nil {
			return nil, err
		}
		defer slot.Release()
		qi.Queue, qi.Queued = slot.Queue, slot.Waited
		if slot.Scaling != nil {
			runner = slot.Scaling
		}
	}
	workers, err := runner.Workers(ctx)
	if err != nil {
		return nil, err
	}
	if workers == 0 {
		return nil, errors.New("no healthy workers available")
	}
	qi.Workers, qi.Cluster = workers, runner.Name()
	root, err := plan.Plan(ctx, res, sel, plan.Options{Workers: workers, JoinReorder: s.Settings.JoinReorder, Codegen: s.Settings.Codegen,
		Subquery: func(ctx context.Context, sub *sql.Select) (types.Value, error) {
			return s.scalarSubquery(ctx, res, sub)
		}})
	if err != nil {
		return nil, err
	}
	qi.PlanText = plan.WithGather(root).Explain()
	root.Walk(func(n *plan.Node) { qi.Codegen = qi.Codegen || n.Codegen })
	cols := root.Out
	if explainOnly {
		return &types.Result{Columns: cols}, nil
	}
	frags := plan.Fragments(root, workers)
	opts := RunOptions{Threads: s.Settings.Threads}
	if slot != nil {
		opts.MemBudget = slot.MemBudget
	}
	if s.Settings.MemBudget > 0 {
		opts.MemBudget = s.Settings.MemBudget
		if slot != nil && slot.Scaling != nil {
			// A session setting may lower, not raise, the share of the
			// scaling clusters' memory.
			opts.MemBudget = min(opts.MemBudget, slot.MemBudget)
		}
	}
	qi.MemBudget = opts.MemBudget
	if s.Settings.Codegen {
		opts.Codegen = s.e.Codegen
	}
	// Each attempt gets its own id: a failed attempt's exchanges stay
	// canceled on every node.
	col, st, err := runner.Run(ctx, fmt.Sprintf("%s.%d", qi.ID, qi.Retries), workers, frags, opts)
	qi.Stats = st
	if err != nil {
		return nil, err
	}
	out := &types.Result{Columns: cols}
	for _, b := range col.Batches {
		out.Rows = append(out.Rows, b.Rows()...)
	}
	qi.Rows = len(out.Rows)
	return out, nil
}

type inSubqueryKey struct{}

// scalarSubquery evaluates an uncorrelated scalar subquery for the planner
// (in the calling query's snapshot).
func (s *Session) scalarSubquery(ctx context.Context, res *txView, sub *sql.Select) (types.Value, error) {
	qi := &QueryInfo{ID: s.e.newQueryID(), SQL: sub.Text, User: s.User()}
	// The enclosing query already holds a WLM slot.
	r, err := s.runOnce(context.WithValue(ctx, inSubqueryKey{}, true), res, sub, qi, false)
	if err != nil {
		return types.Value{}, err
	}
	if len(r.Columns) != 1 {
		return types.Value{}, fmt.Errorf("subquery must return only one column")
	}
	switch len(r.Rows) {
	case 0:
		return types.NullValue(r.Columns[0].Type), nil
	case 1:
		return r.Rows[0][0], nil
	}
	return types.Value{}, fmt.Errorf("more than one row returned by a subquery used as an expression")
}

// runSelectBatches runs a query and returns its result as batches (for
// INSERT ... SELECT, CTAS and materialized views).
func (s *Session) runSelectBatches(ctx context.Context, sel *sql.Select) ([]*vector.Batch, []types.Column, error) {
	saved := s.Settings.ResultCache
	s.Settings.ResultCache = false
	defer func() { s.Settings.ResultCache = saved }()
	r, _, err := s.query(ctx, sel, false)
	if err != nil {
		return nil, nil, err
	}
	ts := make([]types.Type, len(r.Columns))
	for i, c := range r.Columns {
		ts[i] = c.Type
	}
	return vector.Split(vector.FromRows(ts, r.Rows), 1<<16), r.Columns, nil
}

func (s *Session) explain(ctx context.Context, st *sql.Explain) (*types.Result, error) {
	sel, ok := st.Stmt.(*sql.Select)
	if !ok {
		return nil, errors.New("EXPLAIN supports SELECT only")
	}
	var qi *QueryInfo
	var err error
	if st.Analyze {
		_, qi, err = s.query(ctx, sel, false)
	} else {
		_, qi, err = s.query(ctx, sel, true)
	}
	if err != nil {
		return nil, err
	}
	lines := strings.Split(strings.TrimRight(qi.PlanText, "\n"), "\n")
	if qi.MVRewrite != "" {
		lines = append([]string{fmt.Sprintf("(rewritten to use materialized view %s)", qi.MVRewrite)}, lines...)
	}
	if qi.CacheHit {
		lines = append([]string{"(served from result cache)"}, lines...)
	}
	if st.Analyze {
		x := qi.Stats
		lines = append(lines, "",
			fmt.Sprintf("cluster=%s workers=%d queue=%s queued=%v elapsed=%v rows=%d retries=%d", qi.Cluster, qi.Workers, qi.Queue, qi.Queued.Round(time.Microsecond), qi.Elapsed.Round(time.Microsecond), qi.Rows, qi.Retries),
			fmt.Sprintf("rowgroups=%d zonemap_pruned=%d late_pruned=%d rows_scanned=%d bytes_scanned=%d files=%d", x.RowGroups, x.ZoneMapPruned, x.LatePruned, x.RowsScanned, x.BytesScanned, x.FilesScanned),
			fmt.Sprintf("exchange_rows=%d exchange_bytes=%d spilled_bytes=%d spill_events=%d peak_operator_memory=%d mem_budget=%d", x.ExchangeRows, x.ExchangeBytes, x.SpilledBytes, x.SpillEvents, x.PeakMemory, qi.MemBudget),
			fmt.Sprintf("codegen_planned=%v codegen_used=%v codegen_rowgroups=%d", qi.Codegen, x.CodegenUsed, x.CodegenBatches),
		)
	}
	r := &types.Result{Columns: []types.Column{{Name: "QUERY PLAN", Type: types.String}}}
	for _, l := range lines {
		r.Rows = append(r.Rows, []types.Value{types.StringValue(l)})
	}
	return r, nil
}

func (s *Session) show(ctx context.Context, what string) (*types.Result, error) {
	switch what {
	case "tables":
		res, err := s.resolver(ctx)
		if err != nil {
			return nil, err
		}
		r := &types.Result{Columns: []types.Column{{Name: "table", Type: types.String}, {Name: "kind", Type: types.String},
			{Name: "diststyle", Type: types.String}, {Name: "rows", Type: types.Int64}, {Name: "files", Type: types.Int64}, {Name: "deleted", Type: types.Int64}}}
		for _, name := range res.names() {
			m, _, err := res.Table(ctx, name)
			if err != nil {
				return nil, err
			}
			kind := "table"
			switch {
			case m.External != nil:
				kind = "external " + m.External.Format
			case m.MV != nil:
				kind = "materialized view"
			case m.View != nil:
				kind = "view"
			}
			var del int64
			for _, f := range m.Files {
				del += f.Deleted
			}
			ds := m.DistStyle
			if m.DistKey != "" {
				ds += "(" + m.DistKey + ")"
			}
			r.Rows = append(r.Rows, []types.Value{types.StringValue(name), types.StringValue(kind), types.StringValue(ds),
				types.IntValue(m.LiveRows()), types.IntValue(int64(len(m.Files))), types.IntValue(del)})
		}
		return r, nil
	case "queues":
		return s.e.WLM.show(), nil
	case "queries":
		r := &types.Result{Columns: []types.Column{{Name: "id", Type: types.String}, {Name: "queue", Type: types.String},
			{Name: "cluster", Type: types.String}, {Name: "elapsed_ms", Type: types.Float64}, {Name: "rows", Type: types.Int64},
			{Name: "cache", Type: types.Bool}, {Name: "sql", Type: types.String}}}
		for _, q := range s.e.History() {
			r.Rows = append(r.Rows, []types.Value{types.StringValue(q.ID), types.StringValue(q.Queue), types.StringValue(q.Cluster),
				types.FloatValue(float64(q.Elapsed.Microseconds()) / 1000), types.IntValue(int64(q.Rows)), types.BoolValue(q.CacheHit), types.StringValue(q.SQL)})
		}
		return r, nil
	case "workers":
		n, err := s.e.Runner.Workers(ctx)
		if err != nil {
			return nil, err
		}
		r := &types.Result{Columns: []types.Column{{Name: "cluster", Type: types.String}, {Name: "workers", Type: types.Int64}}}
		r.Rows = append(r.Rows, []types.Value{types.StringValue(s.e.Runner.Name()), types.IntValue(int64(n))})
		if sc := s.e.WLM.ScalingInfo(); sc != "" {
			r.Rows = append(r.Rows, []types.Value{types.StringValue("concurrency-scaling"), types.StringValue(sc)})
		}
		return r, nil
	case "settings":
		st := s.Settings
		r := &types.Result{Columns: []types.Column{{Name: "name", Type: types.String}, {Name: "value", Type: types.String}}}
		add := func(k string, v any) {
			r.Rows = append(r.Rows, []types.Value{types.StringValue(k), types.StringValue(fmt.Sprint(v))})
		}
		add("join_reorder", st.JoinReorder)
		add("codegen", st.Codegen)
		add("result_cache", st.ResultCache)
		add("mv_rewrite", st.MVRewrite)
		add("wlm_queue", st.Queue)
		add("query_memory", st.MemBudget)
		return r, nil
	}
	if what == "all" {
		r := &types.Result{Columns: []types.Column{{Name: "name", Type: types.String}, {Name: "setting", Type: types.String}}}
		names := make([]string, 0, len(s.Params))
		for k := range s.Params {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			r.Rows = append(r.Rows, []types.Value{types.StringValue(k), types.StringValue(s.Params[k])})
		}
		return r, nil
	}
	if v, ok := s.Params[what]; ok {
		return &types.Result{Columns: []types.Column{{Name: what, Type: types.String}}, Rows: [][]types.Value{{types.StringValue(v)}}}, nil
	}
	return nil, fmt.Errorf("unrecognized configuration parameter %q (try tables, queues, queries, workers, settings, all)", what)
}

// ---- result cache ----

type resultCache struct {
	mu    sync.Mutex
	cap   int
	items map[string]*types.Result
	order []string
}

func newResultCache(n int) *resultCache {
	return &resultCache{cap: n, items: map[string]*types.Result{}}
}

func (c *resultCache) get(k string) (*types.Result, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.items[k]
	return r, ok
}

func (c *resultCache) put(k string, r *types.Result) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.items[k]; ok {
		return
	}
	c.items[k] = r
	c.order = append(c.order, k)
	for len(c.order) > c.cap {
		delete(c.items, c.order[0])
		c.order = c.order[1:]
	}
}

// cacheKey identifies a query result: the SQL text plus the manifest
// version of every table it reads. Any commit to those tables produces new
// manifest keys, so stale entries are never served.
func cacheKey(ctx context.Context, res *txView, sel *sql.Select) (string, error) {
	if strings.TrimSpace(sel.Text) == "" {
		// a query the engine built itself has no text to key it by
		return "", errors.New("query without text")
	}
	var parts []string
	seen := map[string]bool{}
	for _, name := range sel.Tables() {
		if seen[name] {
			continue
		}
		seen[name] = true
		f := sql.FromItem{Table: name}
		m, key, err := res.Table(ctx, f.Table)
		if err != nil {
			return "", err
		}
		if m.External != nil {
			return "", errors.New("external tables are not cached")
		}
		if m.View != nil || m.Virtual {
			return "", errors.New("queries over views and system tables are not cached")
		}
		parts = append(parts, f.Table+"@"+key)
	}
	// SQL functions are inlined, so their definitions are part of the key.
	for k, f := range res.snap.Cat.Functions {
		if f != nil && strings.Contains(sel.Text, f.Name) {
			parts = append(parts, "fn:"+k+"="+f.Ret+":"+f.Body)
		}
	}
	sort.Strings(parts)
	// session-dependent values (CURRENT_USER, current_schema, privileges)
	if res.s != nil {
		parts = append(parts, "user="+res.s.User(), "path="+res.s.Params["search_path"])
	}
	return strings.Join(strings.Fields(sel.Text), " ") + "|" + strings.Join(parts, ","), nil
}
