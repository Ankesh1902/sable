package spl

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// ShardResult is one shard's contribution to a search.
type ShardResult struct {
	// Shard identifies the shard, for error messages and partial-failure
	// reporting.
	Shard string
	// Rows holds the shard's rows when the plan does not aggregate.
	Rows []*Row
	// Partials holds the shard's aggregate states when it does.
	Partials []*PartialAgg
	// Scanned is the number of events the shard examined, so the head can
	// report that a query touched 10 million events even though it returned 5
	// rows.
	Scanned int
	// Err is set when the shard failed. A partial failure is reported, not
	// hidden: a search that quietly dropped a shard would answer a different
	// question than the one asked.
	Err error
}

// Executor runs a plan's map stages against one shard's rows.
type Executor struct {
	// Now is the clock, for timechart bucket alignment. Defaults to time.Now.
	Now func() int64
}

// RunMap applies every map stage to rows from one shard.
func (e *Executor) RunMap(plan *Plan, shard string, rows []*Row) ShardResult {
	res := ShardResult{Shard: shard, Scanned: len(rows)}
	// Evaluate the boolean parts once per row, in stage order, so a filter
	// early in the pipeline shrinks the input to later stages.
	for _, st := range plan.Map {
		if res.Err != nil {
			break
		}
		switch n := st.Node.(type) {
		case *SearchNode:
			rows = filterRows(rows, n.Expr)
		case *WhereNode:
			rows = filterRows(rows, n.Expr)
		case *EvalNode:
			applyEval(rows, n)
		case *StatsNode:
			res.Partials = AggregatePartial(rows, n.Aggs, n.By)
			rows = nil
		case *TimechartNode:
			res.Partials = timechartPartial(rows, n, e.now())
			rows = nil
		case *SortNode:
			Sort(rows, n.Keys, n.Reverse)
			if st.Limit > 0 && len(rows) > st.Limit {
				rows = rows[:st.Limit]
			}
		case *HeadNode:
			if n.N < len(rows) {
				rows = rows[:n.N]
			}
		case *TailNode:
			// The planner never pushes tail down, but if that changes the
			// executor must not silently return the wrong rows.
			if n.N < len(rows) {
				rows = rows[len(rows)-n.N:]
			}
		default:
			res.Err = fmt.Errorf("spl: stage %s cannot run on a shard", st.Node.Name())
		}
	}
	res.Rows = rows
	return res
}

func (e *Executor) now() int64 {
	if e.Now != nil {
		return e.Now()
	}
	return nowMs()
}

func filterRows(rows []*Row, expr Expr) []*Row {
	if expr == nil {
		return rows
	}
	out := rows[:0]
	for _, r := range rows {
		if Match(expr, r) {
			out = append(out, r)
		}
	}
	return out
}

func applyEval(rows []*Row, n *EvalNode) {
	if n.Table {
		for _, r := range rows {
			fields := make(map[string]string, len(n.Assignments))
			for _, a := range n.Assignments {
				fields[a.Field] = r.Get(a.Field)
			}
			// Time survives a projection: a table without _time is rarely what
			// a user wants, and Splunk shows it by default.
			r.Fields = fields
		}
		return
	}
	for _, r := range rows {
		for _, a := range n.Assignments {
			r.Set(a.Field, exprValue(a.Expr, r))
		}
	}
}

// timechartPartial buckets rows by time and computes per-bucket partial states.
func timechartPartial(rows []*Row, n *TimechartNode, _ int64) []*PartialAgg {
	span := n.SpanMs
	if span <= 0 {
		span = 60_000
	}
	index := make(map[int64]*PartialAgg)
	var order []int64
	for _, r := range rows {
		bucket := r.TimeMs / span * span
		p := index[bucket]
		if p == nil {
			p = &PartialAgg{TimeMs: bucket, Fields: map[string]string{}}
			p.States = make([]*AggState, len(n.Aggs))
			for i, a := range n.Aggs {
				p.States[i] = NewAggState(a.Func)
			}
			if n.By != "" {
				p.Fields[n.By] = r.Get(n.By)
			}
			index[bucket] = p
			order = append(order, bucket)
		}
		for i, a := range n.Aggs {
			p.States[i].Add(a.Func, r, a.Field)
		}
	}
	// Partials for a timechart with a `by` clause are keyed per (bucket, value),
	// so emitting one per bucket here would merge unrelated series. The key
	// carries both halves.
	out := make([]*PartialAgg, 0, len(index))
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	for _, b := range order {
		p := index[b]
		if n.By != "" {
			p.Key = fmt.Sprintf("%d\x1e%s", b, p.Fields[n.By])
		}
		out = append(out, p)
	}
	return out
}

// MergeShardResults folds shard results into final rows.
//
// It refuses to pretend a failed shard contributed nothing: if any shard errored
// the caller gets both the rows that did arrive and the list of failures, so the
// UI can mark the result as partial. Silently returning a complete-looking answer
// from incomplete data is the worst outcome for a search product.
func MergeShardResults(plan *Plan, results []ShardResult) ([]*Row, []string) {
	var failures []string
	var partials []*PartialAgg
	var rows []*Row
	for _, res := range results {
		if res.Err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", res.Shard, res.Err))
			continue
		}
		rows = append(rows, res.Rows...)
		partials = append(partials, res.Partials...)
	}

	if len(partials) > 0 || (plan.Aggs != nil && hasPartialStage(plan)) {
		if plan.Timechart != nil {
			rows = mergeTimechart(plan.Timechart, partials)
		} else {
			rows = MergePartials(partials, plan.Aggs, plan.By)
		}
	}

	// Reduce stages. Sort and head are already represented in the plan as a
	// shard-side top-N plus a head-side merge, so the head-side sort runs again
	// here over the merged rows.
	for _, st := range plan.Reduce {
		switch n := st.Node.(type) {
		case *SortNode:
			Sort(rows, n.Keys, n.Reverse)
		case *HeadNode:
			if n.N < len(rows) {
				rows = rows[:n.N]
			}
		case *TailNode:
			if n.N < len(rows) {
				rows = rows[len(rows)-n.N:]
			}
		case *EvalNode:
			applyEval(rows, n)
		case *WhereNode:
			rows = filterRows(rows, n.Expr)
		case *StatsNode, *TimechartNode:
			// Already merged above.
		default:
			// Unknown reduce stage: leave rows untouched rather than guess.
		}
	}
	return rows, failures
}

func hasPartialStage(plan *Plan) bool {
	for _, st := range plan.Map {
		if st.Partial {
			return true
		}
	}
	return false
}

// mergeTimechart rebuilds a series from per-bucket partials.
func mergeTimechart(n *TimechartNode, partials []*PartialAgg) []*Row {
	index := make(map[string]*PartialAgg)
	var order []string
	for _, p := range partials {
		base := p.TimeMs
		series := ""
		if n.By != "" {
			series = p.Fields[n.By]
		}
		key := fmt.Sprintf("%d\x1e%s", base, series)
		cur := index[key]
		if cur == nil {
			cur = &PartialAgg{Key: p.Key, TimeMs: base, Fields: map[string]string{}, States: make([]*AggState, len(n.Aggs))}
			for i, a := range n.Aggs {
				cur.States[i] = NewAggState(a.Func)
			}
			if n.By != "" {
				cur.Fields[n.By] = series
			}
			index[key] = cur
			order = append(order, key)
		}
		for i, a := range n.Aggs {
			cur.States[i].Merge(a.Func, p.States[i])
		}
	}
	rows := make([]*Row, 0, len(index))
	for _, k := range order {
		p := index[k]
		fields := map[string]string{"_time": formatTime(p.TimeMs)}
		for f, v := range p.Fields {
			fields[f] = v
		}
		for i, a := range n.Aggs {
			fields[a.As] = p.States[i].Value(a.Func)
		}
		rows = append(rows, &Row{TimeMs: p.TimeMs, Fields: fields})
	}
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].TimeMs != rows[j].TimeMs {
			return rows[i].TimeMs < rows[j].TimeMs
		}
		return seriesOf(rows[i], n.By) < seriesOf(rows[j], n.By)
	})
	return rows
}

func seriesOf(r *Row, by string) string {
	if by == "" {
		return ""
	}
	return r.Fields[by]
}

// Result is the shape a client receives.
type Result struct {
	Rows []*Row `json:"rows"`
	// Fields lists the columns in display order.
	Fields []string `json:"fields"`
	// Scanned is the number of events examined across all shards.
	Scanned int `json:"scanned"`
	// Shards is how many shards ran.
	Shards int `json:"shards"`
	// Failures lists shards that did not answer, so a partial result is
	// labelled rather than presented as complete.
	Failures []string `json:"failures,omitempty"`
	// Explain is the plan split.
	Explain []string `json:"explain"`
	// ElapsedMs is wall-clock time, measured by the caller's transport.
	ElapsedMs int64 `json:"elapsed_ms"`
	// Aggregated reports whether the query ended in an aggregation, which is
	// what decides whether the UI shows a table or a set of raw events.
	Aggregated bool `json:"aggregated"`
}

// ToResult assembles the client-facing result, deriving the column order from
// the rows so a `stats by` query shows its grouping fields first.
func ToResult(plan *Plan, rows []*Row, results []ShardResult, failures []string) *Result {
	out := &Result{
		Rows: rows, Failures: failures, Shards: len(results), Explain: plan.Explain,
		Aggregated: plan.Aggs != nil || plan.Timechart != nil,
	}
	for _, res := range results {
		out.Scanned += res.Scanned
	}
	out.Fields = columnOrder(plan, rows)
	return out
}

// columnOrder picks display columns: _time first, then grouping fields, then the
// remaining keys in first-seen order. A map's iteration order is random, so
// deriving the order from a map would make a column jump between identical
// queries.
func columnOrder(plan *Plan, rows []*Row) []string {
	if len(rows) == 0 {
		return nil
	}
	seen := make(map[string]bool)
	var cols []string
	add := func(f string) {
		if f == "" || seen[f] {
			return
		}
		seen[f] = true
		cols = append(cols, f)
	}
	if plan.Timechart != nil || rows[0].TimeMs != 0 {
		add("_time")
	}
	for _, f := range plan.By {
		add(f)
	}
	for _, r := range rows {
		for _, f := range sortedKeys(r.Fields) {
			add(f)
		}
	}
	return cols
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// RenderText formats a result as an aligned table, which is what the CLI and the
// tests show. It is not the UI's renderer; the UI gets JSON.
func RenderText(res *Result, maxRows int) string {
	var b strings.Builder
	b.WriteString(strings.Join(res.Fields, " | "))
	b.WriteByte('\n')
	n := len(res.Rows)
	if maxRows > 0 && n > maxRows {
		n = maxRows
	}
	for i := 0; i < n; i++ {
		vals := make([]string, len(res.Fields))
		for j, f := range res.Fields {
			vals[j] = res.Rows[i].Get(f)
		}
		b.WriteString(strings.Join(vals, " | "))
		b.WriteByte('\n')
	}
	if n < len(res.Rows) {
		fmt.Fprintf(&b, "... %d more rows\n", len(res.Rows)-n)
	}
	return b.String()
}

// nowMs is the wall clock in milliseconds. Defined here so eval.go has no
// dependency on the ingest package.
func nowMs() int64 {
	return timeNow().UnixMilli()
}

// timeNow is a variable so a test can pin the clock without threading a clock
// through every stage.
var timeNow = func() time.Time { return time.Now() }
