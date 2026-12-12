// Package plan binds SQL to a logical plan, optimizes it with a cost-based
// optimizer (step 6), makes it distributed by inserting Exchanges (step 3)
// and cuts it into fragments that run on workers and the coordinator.
package plan

import (
	"fmt"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/catalog"
	"github.com/xiaobaowan1988/redshift-fake/internal/expr"
	"github.com/xiaobaowan1988/redshift-fake/internal/types"
)

// Kind is a plan node kind.
type Kind string

const (
	KScan     Kind = "Scan"
	KValues   Kind = "Values"
	KFilter   Kind = "Filter"
	KProject  Kind = "Project"
	KJoin     Kind = "HashJoin"
	KAgg      Kind = "HashAgg"
	KSort     Kind = "Sort"
	KLimit    Kind = "Limit"
	KUnion    Kind = "UnionAll"
	KWindow   Kind = "Window"
	KExchange Kind = "Exchange" // only before fragmenting
	KRecv     Kind = "ExchangeSource"
)

// JoinType is the logical join type. The probe side (Inputs[0]) is the
// preserved side of LEFT joins and the tested side of semi/anti/mark joins.
type JoinType string

const (
	JoinInner JoinType = ""
	JoinLeft  JoinType = "left"
	JoinFull  JoinType = "full"
	JoinSemi  JoinType = "semi"
	JoinAnti  JoinType = "anti"
	JoinMark  JoinType = "mark" // probe columns + a boolean "matched" column (3-valued)
)

// OutputsBuild reports whether the join's output includes build columns.
func (t JoinType) OutputsBuild() bool { return t == JoinInner || t == JoinLeft || t == JoinFull }

// AggMode says what an aggregation consumes and produces.
type AggMode string

const (
	AggComplete AggMode = "complete" // raw rows -> final values
	AggPartial  AggMode = "partial"  // raw rows -> state columns
	AggFinal    AggMode = "final"    // state columns -> final values
	AggMerge    AggMode = "merge"    // state columns -> state columns
)

// ExchangeKind is a data redistribution strategy.
type ExchangeKind string

const (
	ExHash      ExchangeKind = "HashPartition"
	ExBroadcast ExchangeKind = "Broadcast"
	ExGather    ExchangeKind = "Gather"
)

// AggCall is one aggregate.
type AggCall struct {
	Func     string     `json:"func"` // sum count min max avg
	Arg      *expr.Expr `json:"arg,omitempty"`
	T        types.Type `json:"t"`    // final type
	InT      types.Type `json:"in_t"` // argument type
	Distinct bool       `json:"distinct,omitempty"`
	// Collecting aggregates (LISTAGG, MEDIAN, PERCENTILE_CONT/DISC) keep
	// every input value with its WITHIN GROUP order keys.
	Order []SortKey `json:"order,omitempty"`
	Delim string    `json:"delim,omitempty"`
	Frac  float64   `json:"frac,omitempty"`
	Dedup bool      `json:"dedup,omitempty"` // LISTAGG(DISTINCT ...)
}

// WinCall is one window function evaluated by a Window node.
type WinCall struct {
	Func string       `json:"func"` // row_number rank dense_rank percent_rank cume_dist ntile lag lead first_value last_value sum count avg min max
	Args []*expr.Expr `json:"args,omitempty"`
	Star bool         `json:"star,omitempty"` // count(*)
	T    types.Type   `json:"t"`
	// Frame (aggregates and first/last_value). Rows=false means RANGE
	// (peer rows share the frame end).
	Rows   bool   `json:"rows,omitempty"`
	Start  string `json:"start"`
	StartN int64  `json:"start_n,omitempty"`
	End    string `json:"end"`
	EndN   int64  `json:"end_n,omitempty"`
	Name   string `json:"name,omitempty"`
	// IgnoreNulls skips NULL values (FIRST_VALUE, LAST_VALUE, NTH_VALUE,
	// LAG, LEAD); FromLast counts NTH_VALUE from the frame's end.
	IgnoreNulls bool `json:"ignore_nulls,omitempty"`
	FromLast    bool `json:"from_last,omitempty"`
	// Collect is a collecting aggregate (LISTAGG, MEDIAN, PERCENTILE_*)
	// over the frame: Args are its value then its WITHIN GROUP keys.
	Collect *AggCall `json:"collect,omitempty"`
}

// StateTypes returns the partial-state column types of an aggregate.
func (a AggCall) StateTypes() []types.Type {
	if a.IsCollect() {
		return []types.Type{types.String} // encoded item list
	}
	if a.Distinct {
		// one distinct value per state row (compiled kernels' output)
		return []types.Type{a.InT}
	}
	switch a.Func {
	case "count":
		return []types.Type{types.Int64}
	case "sum", "avg":
		if a.InT.IsDecimal() {
			return []types.Type{a.T, types.Int64} // the exact sum
		}
		if a.InT == types.Float64 || a.T == types.Float64 {
			return []types.Type{types.Float64, types.Int64}
		}
		return []types.Type{types.Int64, types.Int64}
	default: // min, max
		return []types.Type{a.InT}
	}
}

func (a AggCall) String() string {
	if a.Arg == nil {
		return a.Func + "(*)"
	}
	if a.Distinct {
		return fmt.Sprintf("%s(DISTINCT %s)", a.Func, a.Arg)
	}
	return fmt.Sprintf("%s(%s)", a.Func, a.Arg)
}

// SortKey is one ORDER BY key.
type SortKey struct {
	Expr       *expr.Expr `json:"expr"`
	Desc       bool       `json:"desc,omitempty"`
	NullsFirst bool       `json:"nulls_first,omitempty"`
}

func (k SortKey) String() string {
	s := k.Expr.String()
	if k.Desc {
		s += " DESC"
	}
	if k.NullsFirst != k.Desc {
		if k.NullsFirst {
			s += " NULLS FIRST"
		} else {
			s += " NULLS LAST"
		}
	}
	return s
}

// DistKind describes how a node's output is spread over workers.
type DistKind string

const (
	DistAny        DistKind = "any"        // arbitrary partitioning
	DistHash       DistKind = "hash"       // co-partitioned on Keys
	DistReplicated DistKind = "replicated" // every worker has every row
	DistSingle     DistKind = "single"     // one stream (coordinator)
)

// Dist is a distribution property.
type Dist struct {
	Kind DistKind `json:"kind"`
	Keys []int    `json:"keys,omitempty"` // column ids (or positions after Finalize)
}

// Node is a plan node. It is a plain struct so fragments can be shipped to
// workers as JSON.
type Node struct {
	Kind   Kind           `json:"kind"`
	Inputs []*Node        `json:"inputs,omitempty"`
	Out    []types.Column `json:"out"`
	// OutIDs are the column ids of Out during planning (cleared by Finalize).
	OutIDs []int `json:"-"`

	// Scan
	Table       string            `json:"table,omitempty"`
	ManifestKey string            `json:"manifest,omitempty"`
	ScanCols    []int             `json:"scan_cols,omitempty"`
	Filter      *expr.Expr        `json:"filter,omitempty"`
	External    *catalog.External `json:"external,omitempty"`
	Replicated  bool              `json:"replicated,omitempty"`
	Shared      bool              `json:"shared,omitempty"` // datashare: resolve via ManifestKey only

	// Values
	Rows [][]types.Value `json:"rows,omitempty"`

	// Filter
	Pred *expr.Expr `json:"pred,omitempty"`

	// Project
	Exprs []*expr.Expr `json:"exprs,omitempty"`

	// Join: Inputs[0] probe side, Inputs[1] build side
	ProbeKeys []*expr.Expr `json:"probe_keys,omitempty"`
	BuildKeys []*expr.Expr `json:"build_keys,omitempty"`
	Residual  *expr.Expr   `json:"residual,omitempty"`
	JoinDist  string       `json:"join_dist,omitempty"`
	JoinType  JoinType     `json:"join_type,omitempty"`
	NullAware bool         `json:"null_aware,omitempty"` // mark join: NOT IN semantics
	MarkCond  *expr.Expr   `json:"mark_cond,omitempty"`  // mark join: 3-valued match condition

	// Agg
	Groups  []*expr.Expr `json:"groups,omitempty"`
	Aggs    []AggCall    `json:"aggs,omitempty"`
	AggMode AggMode      `json:"agg_mode,omitempty"`

	// Window: rows are sorted by WinPartition then Keys
	WinPartition []*expr.Expr `json:"win_partition,omitempty"`
	WinFuncs     []WinCall    `json:"win_funcs,omitempty"`

	// Sort (Limit >= 0 makes it a top-N) / Limit
	Keys   []SortKey `json:"keys,omitempty"`
	Limit  int       `json:"limit"`
	Offset int       `json:"offset,omitempty"` // Limit: rows skipped first

	// Exchange / Recv
	ExKind  ExchangeKind `json:"ex_kind,omitempty"`
	ExKeys  []*expr.Expr `json:"ex_keys,omitempty"`
	ExID    int          `json:"ex_id,omitempty"`
	Senders int          `json:"senders,omitempty"` // Recv: streams to wait for

	// Estimates and properties
	EstRows float64 `json:"est_rows,omitempty"`
	Dist    Dist    `json:"dist"`
	Codegen bool    `json:"codegen,omitempty"`

	// domSrc: this node computes a correlation domain over a copy of
	// domSrc (planning only).
	domSrc *Node
}

// Types returns the output column types.
func (n *Node) Types() []types.Type {
	t := make([]types.Type, len(n.Out))
	for i, c := range n.Out {
		t[i] = c.Type
	}
	return t
}

// Walk visits n and its inputs (pre-order).
func (n *Node) Walk(f func(*Node)) {
	f(n)
	for _, in := range n.Inputs {
		in.Walk(f)
	}
}

// Explain renders the plan tree.
func (n *Node) Explain() string {
	var sb strings.Builder
	n.explain(&sb, 0)
	return sb.String()
}

func exprList(es []*expr.Expr) string {
	s := make([]string, len(es))
	for i, e := range es {
		s[i] = e.String()
	}
	return strings.Join(s, ", ")
}

func (n *Node) explain(sb *strings.Builder, depth int) {
	sb.WriteString(strings.Repeat("  ", depth))
	sb.WriteString("-> ")
	switch n.Kind {
	case KScan:
		src := n.Table
		if n.External != nil {
			src += fmt.Sprintf(" [external %s %s]", n.External.Format, n.External.Location)
		}
		fmt.Fprintf(sb, "Scan %s", src)
		cols := make([]string, len(n.Out))
		for i, c := range n.Out {
			cols[i] = c.Name
		}
		fmt.Fprintf(sb, " cols=[%s]", strings.Join(cols, ", "))
		if n.Filter != nil {
			fmt.Fprintf(sb, " filter=%s", n.Filter)
		}
		if n.Replicated {
			sb.WriteString(" (replicated)")
		}
	case KValues:
		fmt.Fprintf(sb, "Values rows=%d", len(n.Rows))
	case KFilter:
		fmt.Fprintf(sb, "Filter %s", n.Pred)
	case KProject:
		fmt.Fprintf(sb, "Project %s", exprList(n.Exprs))
	case KJoin:
		keys := make([]string, len(n.ProbeKeys))
		for i := range n.ProbeKeys {
			keys[i] = fmt.Sprintf("%s = %s", n.ProbeKeys[i], n.BuildKeys[i])
		}
		jt := "HashJoin"
		if n.JoinType != JoinInner {
			jt = "HashJoin " + strings.ToUpper(string(n.JoinType))
			if n.NullAware {
				jt += " (null-aware)"
			}
		}
		fmt.Fprintf(sb, "%s [%s] on %s", jt, n.JoinDist, strings.Join(keys, " AND "))
		if n.Residual != nil {
			fmt.Fprintf(sb, " residual=%s", n.Residual)
		}
		if n.MarkCond != nil {
			fmt.Fprintf(sb, " mark=%s", n.MarkCond)
		}
	case KAgg:
		aggs := make([]string, len(n.Aggs))
		for i, a := range n.Aggs {
			aggs[i] = a.String()
		}
		fmt.Fprintf(sb, "HashAgg (%s) group=[%s] aggs=[%s]", n.AggMode, exprList(n.Groups), strings.Join(aggs, ", "))
		if n.Codegen {
			sb.WriteString(" [codegen]")
		}
	case KWindow:
		fs := make([]string, len(n.WinFuncs))
		for i, w := range n.WinFuncs {
			fs[i] = w.Name
		}
		keys := make([]string, len(n.Keys))
		for i, k := range n.Keys {
			keys[i] = k.String()
		}
		fmt.Fprintf(sb, "Window partition=[%s] order=[%s] funcs=[%s]", exprList(n.WinPartition), strings.Join(keys, ", "), strings.Join(fs, ", "))
	case KSort:
		keys := make([]string, len(n.Keys))
		for i, k := range n.Keys {
			keys[i] = k.String()
		}
		fmt.Fprintf(sb, "Sort [%s]", strings.Join(keys, ", "))
		if n.Limit >= 0 {
			fmt.Fprintf(sb, " top=%d", n.Limit)
		}
	case KLimit:
		if n.Limit >= 0 {
			fmt.Fprintf(sb, "Limit %d", n.Limit)
		} else {
			sb.WriteString("Limit ALL")
		}
		if n.Offset > 0 {
			fmt.Fprintf(sb, " offset=%d", n.Offset)
		}
	case KUnion:
		sb.WriteString("UnionAll")
	case KExchange:
		fmt.Fprintf(sb, "Exchange %s", n.ExKind)
		if len(n.ExKeys) > 0 {
			fmt.Fprintf(sb, " keys=[%s]", exprList(n.ExKeys))
		}
	case KRecv:
		fmt.Fprintf(sb, "ExchangeSource #%d (%s, %d senders)", n.ExID, n.ExKind, n.Senders)
	}
	if n.EstRows > 0 {
		fmt.Fprintf(sb, "  (est rows=%.0f)", n.EstRows)
	}
	sb.WriteByte('\n')
	for _, in := range n.Inputs {
		in.explain(sb, depth+1)
	}
}
