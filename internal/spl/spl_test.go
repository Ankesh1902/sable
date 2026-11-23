package spl

import (
	"math"
	"strconv"
	"strings"
	"testing"
)

func row(fields map[string]string) *Row {
	if fields == nil {
		fields = map[string]string{}
	}
	return &Row{Fields: fields}
}

func TestParseBasicPipeline(t *testing.T) {
	q, err := Parse(`index=main error status>=500 | stats count, avg(latency_ms) AS avg_latency by host | sort - avg_latency | head 5`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if len(q.Stages) != 4 {
		t.Fatalf("got %d stages, want 4: %v", len(q.Stages), q.Stages)
	}
	sn, ok := q.Stages[0].(*SearchNode)
	if !ok {
		t.Fatalf("stage 0 is %T, want *SearchNode", q.Stages[0])
	}
	if sn.Index != "main" {
		t.Fatalf("index = %q, want main", sn.Index)
	}
	st, ok := q.Stages[1].(*StatsNode)
	if !ok {
		t.Fatalf("stage 1 is %T, want *StatsNode", q.Stages[1])
	}
	if len(st.Aggs) != 2 || st.Aggs[0].Func != "count" || st.Aggs[1].As != "avg_latency" {
		t.Fatalf("unexpected aggs: %+v", st.Aggs)
	}
	if len(st.By) != 1 || st.By[0] != "host" {
		t.Fatalf("unexpected by: %v", st.By)
	}
	so, ok := q.Stages[2].(*SortNode)
	if !ok || len(so.Keys) != 1 || !so.Keys[0].Desc {
		t.Fatalf("unexpected sort: %+v", q.Stages[2])
	}
	if h, ok := q.Stages[3].(*HeadNode); !ok || h.N != 5 {
		t.Fatalf("unexpected head: %+v", q.Stages[3])
	}
}

func TestParseRejectsUnknownCommand(t *testing.T) {
	_, err := Parse(`index=main | transapform count`)
	if err == nil {
		t.Fatal("expected an error for an unknown command")
	}
	if !strings.Contains(err.Error(), "unknown command") {
		t.Fatalf("error = %v, want 'unknown command'", err)
	}
}

func TestParseRejectsTrailingGarbage(t *testing.T) {
	if _, err := Parse(`index=main | head 5 )`); err == nil {
		t.Fatal("expected an error for trailing garbage")
	}
}

func TestPlanSplitsStatsIntoPartialAndMerge(t *testing.T) {
	plan, err := Compile(`index=main status>=500 | stats count, sum(bytes) by host`)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if plan.Index != "main" {
		t.Fatalf("index = %q", plan.Index)
	}
	var sawPartial bool
	for _, st := range plan.Map {
		if st.Partial {
			sawPartial = true
		}
	}
	if !sawPartial {
		t.Fatal("stats was not planned as a map-side partial")
	}
	if len(plan.Reduce) == 0 {
		t.Fatal("no reduce stages: the head would have nothing to merge")
	}
	joined := strings.Join(plan.Explain, "\n")
	if !strings.Contains(joined, "partial") {
		t.Fatalf("explain does not mention the partial:\n%s", joined)
	}
}

func TestPlanPushesSortIntoTopN(t *testing.T) {
	plan, err := Compile(`index=main | sort - bytes | head 3`)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	pushed := false
	for _, st := range plan.Map {
		if _, ok := st.Node.(*SortNode); ok && st.Limit == 3 {
			pushed = true
		}
	}
	if !pushed {
		t.Fatalf("sort was not rewritten to a shard-side top-3: %v", plan.Explain)
	}
}

func TestPlanDoesNotPushDownTail(t *testing.T) {
	plan, err := Compile(`index=main | tail 2`)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	for _, st := range plan.Map {
		if _, ok := st.Node.(*TailNode); ok {
			t.Fatalf("tail was pushed to the shard, which loses rows: %v", plan.Explain)
		}
	}
}

func TestAggregateIsExactAcrossPartials(t *testing.T) {
	// Two shards, deliberately unbalanced, so a mean-of-means would differ from
	// the true mean.
	shardA := []*Row{
		row(map[string]string{"host": "a", "bytes": "10"}),
		row(map[string]string{"host": "a", "bytes": "20"}),
	}
	shardB := []*Row{
		row(map[string]string{"host": "a", "bytes": "1000"}),
	}
	aggs := []Agg{
		{Func: "count", As: "count"},
		{Func: "sum", Field: "bytes", As: "sum(bytes)"},
		{Func: "avg", Field: "bytes", As: "avg(bytes)"},
	}
	by := []string{"host"}
	var partials []*PartialAgg
	partials = append(partials, AggregatePartial(shardA, aggs, by)...)
	partials = append(partials, AggregatePartial(shardB, aggs, by)...)
	merged := MergePartials(partials, aggs, by)

	if len(merged) != 1 {
		t.Fatalf("got %d rows, want 1", len(merged))
	}
	if got := merged[0].Get("count"); got != "3" {
		t.Fatalf("count = %s, want 3", got)
	}
	if got := merged[0].Get("sum(bytes)"); got != "1030" {
		t.Fatalf("sum = %s, want 1030", got)
	}
	wantAvg := (10.0 + 20.0 + 1000.0) / 3
	gotAvg, err := parseF(merged[0].Get("avg(bytes)"))
	if err != nil {
		t.Fatalf("avg is not numeric: %v", err)
	}
	if math.Abs(gotAvg-wantAvg) > 1e-9 {
		t.Fatalf("avg = %v, want %v (weighted, not mean-of-means)", gotAvg, wantAvg)
	}
}

func parseF(s string) (float64, error) {
	return strconv.ParseFloat(s, 64)
}

func TestAggregateDistinctCountMergesSets(t *testing.T) {
	aggs := []Agg{{Func: "dc", Field: "user", As: "dc(user)"}}
	partials := []*PartialAgg{}
	partials = append(partials, AggregatePartial([]*Row{
		row(map[string]string{"user": "alice"}),
		row(map[string]string{"user": "bob"}),
	}, aggs, nil)...)
	partials = append(partials, AggregatePartial([]*Row{
		row(map[string]string{"user": "bob"}),
		row(map[string]string{"user": "carol"}),
	}, aggs, nil)...)
	merged := MergePartials(partials, aggs, nil)
	if got := merged[0].Get("dc(user)"); got != "3" {
		t.Fatalf("dc = %s, want 3 (bob counted once)", got)
	}
}

func TestSortIsNumericWhenValuesAreNumeric(t *testing.T) {
	rows := []*Row{
		row(map[string]string{"n": "100"}),
		row(map[string]string{"n": "9"}),
		row(map[string]string{"n": "20"}),
	}
	Sort(rows, []SortKey{{Field: "n"}}, false)
	got := []string{rows[0].Get("n"), rows[1].Get("n"), rows[2].Get("n")}
	want := []string{"9", "20", "100"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}
}

func TestMatchComparisonsAndTerms(t *testing.T) {
	r := row(map[string]string{"_raw": "GET /item/261 500 error", "status": "500", "host": "web-1"})
	cases := []struct {
		expr Expr
		want bool
	}{
		{&TermExpr{Text: "error"}, true},
		{&TermExpr{Text: "missing"}, false},
		{&CompareExpr{Field: "status", Op: ">=", Value: &NumberExpr{Value: 500}}, true},
		{&CompareExpr{Field: "status", Op: ">", Value: &NumberExpr{Value: 500}}, false},
		{&CompareExpr{Field: "host", Op: "=", Value: &TermExpr{Text: "web-*"}}, true},
		{&NotExpr{Inner: &TermExpr{Text: "error"}}, false},
	}
	for i, c := range cases {
		if got := Match(c.expr, r); got != c.want {
			t.Fatalf("case %d: Match = %v, want %v", i, got, c.want)
		}
	}
}

func TestCompileTermIsRe2AndSafe(t *testing.T) {
	// A pattern with a catastrophic-backtracking shape must not hang, because
	// RE2 does not backtrack. The test asserts it returns at all.
	re, err := CompileTerm("(a+)+$")
	if err != nil {
		t.Fatalf("CompileTerm: %v", err)
	}
	start := make(chan struct{})
	done := make(chan bool, 1)
	go func() {
		close(start)
		done <- re.MatchString(strings.Repeat("a", 200) + "b")
	}()
	<-start
	if <-done {
		t.Fatal("pattern matched a string it should not")
	}
}

func TestTimechartBucketsBySpan(t *testing.T) {
	aggs := []Agg{{Func: "count", As: "count"}}
	n := &TimechartNode{SpanMs: 60_000, Aggs: aggs}
	rows := []*Row{
		{TimeMs: 1_000, Fields: map[string]string{}},
		{TimeMs: 30_000, Fields: map[string]string{}},
		{TimeMs: 61_000, Fields: map[string]string{}},
	}
	parts := timechartPartial(rows, n, 0)
	if len(parts) != 2 {
		t.Fatalf("got %d buckets, want 2: %+v", len(parts), parts)
	}
	out := mergeTimechart(n, parts)
	if len(out) != 2 {
		t.Fatalf("merged to %d rows, want 2", len(out))
	}
	if out[0].Get("count") != "2" || out[1].Get("count") != "1" {
		t.Fatalf("bucket counts = %s/%s, want 2/1", out[0].Get("count"), out[1].Get("count"))
	}
	// Buckets are aligned to the epoch, so ts=1000 and ts=30000 both fall in
	// the bucket starting at 0 and ts=61000 starts one at 60000.
	if out[0].TimeMs != 0 || out[1].TimeMs != 60_000 {
		t.Fatalf("bucket times = %d/%d, want 0/60000", out[0].TimeMs, out[1].TimeMs)
	}
}

func TestEvalArithmetic(t *testing.T) {
	rows := []*Row{row(map[string]string{"a": "6", "b": "3"})}
	applyEval(rows, &EvalNode{Assignments: []Assignment{
		{Field: "q", Expr: &ArithExpr{Op: "/", Left: &FieldExpr{Name: "a"}, Right: &FieldExpr{Name: "b"}}},
	}})
	if got := rows[0].Get("q"); got != "2" {
		t.Fatalf("q = %q, want 2", got)
	}
}

func TestTopExpandsIntoDistributedStats(t *testing.T) {
	plan, err := Compile(`index=main | top limit=3 host`)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if plan.Aggs == nil || len(plan.Aggs) != 1 || plan.Aggs[0].Func != "count" {
		t.Fatalf("top did not produce a count aggregation: %+v", plan.Aggs)
	}
	if len(plan.By) != 1 || plan.By[0] != "host" {
		t.Fatalf("top grouping = %v, want [host]", plan.By)
	}
	// The limit must reach the plan as a head. It does not need a per-shard
	// top-N here because the rows being sorted are already aggregates — one per
	// group — so the shards are cheap to merge.
	if plan.Limit != 3 {
		t.Fatalf("plan limit = %d, want 3", plan.Limit)
	}
	sawReduceHead := false
	for _, st := range plan.Reduce {
		if _, ok := st.Node.(*HeadNode); ok {
			sawReduceHead = true
		}
	}
	if !sawReduceHead {
		t.Fatalf("top's limit never reached the head side: %v", plan.Explain)
	}
	// The aggregation itself must be distributed, which is the property that
	// makes `top` scale.
	partial := false
	for _, st := range plan.Map {
		if st.Partial {
			partial = true
		}
	}
	if !partial {
		t.Fatalf("top did not plan a shard-side partial: %v", plan.Explain)
	}
}

func TestTopWithByFields(t *testing.T) {
	plan, err := Compile(`index=main | top limit=5 sourcetype by host`)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if len(plan.By) != 2 || plan.By[0] != "sourcetype" || plan.By[1] != "host" {
		t.Fatalf("grouping = %v, want [sourcetype host]", plan.By)
	}
}
