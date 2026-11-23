package searchhead

import (
	"strings"
	"testing"

	"github.com/sable-oss/sable/internal/spl"
)

func TestMaskTemplateMasksVariablesNotShape(t *testing.T) {
	cases := []struct{ in, want string }{
		{"GET /api/orders status=500 duration_ms=317 user=alice",
			"GET /api/orders status=<*> duration_ms=<*> user=<*>"},
		{`{"level":"error","code":42,"user":"bob"}`, `{level:<*>,code:<*>,user:<*>}`},
		{"2026-11-22T13:00:01Z WARN connection reset from 10.0.0.7:443",
			"<*>WARN connection reset from <*>"},
		{"request 550e8400e29b41d4 completed", "request <*> completed"},
	}
	for _, c := range cases {
		if got := MaskTemplate(c.in); got != c.want {
			t.Errorf("MaskTemplate(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
	}
}

func TestMaskTemplateGroupsSameShape(t *testing.T) {
	a := MaskTemplate("GET /item/1 status=200 duration_ms=12")
	b := MaskTemplate("GET /item/999 status=503 duration_ms=3201")
	if a != b {
		t.Fatalf("same-shaped events produced different templates:\n %q\n %q", a, b)
	}
	c := MaskTemplate("POST /item/1 payload=big")
	if c == a {
		t.Fatal("different-shaped events collapsed into one template")
	}
}

func TestAnalyseHistogramCoversTheWindow(t *testing.T) {
	base := int64(1_700_000_000_000)
	var rows []*spl.Row
	for i := 0; i < 100; i++ {
		rows = append(rows, &spl.Row{TimeMs: base + int64(i)*60_000, Fields: map[string]string{"host": "h1"}})
	}
	a := Analyse(rows, false)
	if len(a.Histogram) == 0 {
		t.Fatal("no histogram produced")
	}
	total := 0
	for _, b := range a.Histogram {
		if b.Count < 0 {
			t.Fatalf("negative count in bucket %+v", b)
		}
		total += b.Count
	}
	if total != 100 {
		t.Fatalf("histogram counted %d events, want 100", total)
	}
	if a.Histogram[0].StartMs%60_000 != 0 {
		t.Fatalf("buckets are not aligned to a round span: %d", a.Histogram[0].StartMs)
	}
}

func TestAnalyseFieldsRankByCoverageAndKeepTopTen(t *testing.T) {
	rows := make([]*spl.Row, 0, 40)
	for i := 0; i < 40; i++ {
		fields := map[string]string{"host": "h1", "rare": ""}
		if i < 4 {
			fields["rare"] = "x"
		}
		if i < 20 {
			fields["common"] = "yes"
		}
		if i < 15 {
			fields["status"] = []string{"200", "404", "500"}[i%3]
		}
		rows = append(rows, &spl.Row{TimeMs: int64(i), Fields: fields})
	}
	a := Analyse(rows, false)
	byName := map[string]FieldStat{}
	for _, f := range a.Fields {
		byName[f.Name] = f
	}
	if byName["host"].Count != 40 || byName["host"].Distinct != 1 {
		t.Fatalf("host stats = %+v", byName["host"])
	}
	if !byName["host"].Selected {
		t.Fatal("host should be a selected field")
	}
	if byName["status"].Distinct != 3 {
		t.Fatalf("status distinct = %d, want 3", byName["status"].Distinct)
	}
	if byName["status"].Coverage < 0.37 || byName["status"].Coverage > 0.38 {
		t.Fatalf("status coverage = %v, want 15/40", byName["status"].Coverage)
	}
	// Empty values are not occurrences.
	if byName["rare"].Count != 4 {
		t.Fatalf("rare count = %d, want 4 (empty values skipped)", byName["rare"].Count)
	}
	// Ranked by coverage: host first, then common, then status.
	if a.Fields[0].Name != "host" {
		t.Fatalf("first field = %q, want host", a.Fields[0].Name)
	}
	if len(byName["status"].Top) != 3 {
		t.Fatalf("top values = %d, want 3", len(byName["status"].Top))
	}
	// Percentages are per-field, so they sum to 100 across the top list.
	sum := 0.0
	for _, v := range byName["status"].Top {
		sum += v.Percent
	}
	if sum < 99 || sum > 101 {
		t.Fatalf("percentages sum to %v, want 100", sum)
	}
}

func TestAnalyseMarksBookkeepingFieldsInternal(t *testing.T) {
	// bucket_id and doc_id are on every row and would otherwise own the top of
	// the field list purely because they are always populated.
	rows := make([]*spl.Row, 0, 10)
	for i := 0; i < 10; i++ {
		rows = append(rows, &spl.Row{TimeMs: int64(i) * 1000, Fields: map[string]string{
			"bucket_id": "b1", "doc_id": "7", "host": "h1",
		}})
	}
	a := Analyse(rows, false)
	byName := map[string]FieldStat{}
	for _, f := range a.Fields {
		byName[f.Name] = f
	}
	for _, name := range []string{"bucket_id", "doc_id"} {
		if !byName[name].Internal {
			t.Fatalf("%s should be marked internal", name)
		}
	}
	if byName["host"].Internal {
		t.Fatal("host is user data, not bookkeeping")
	}
	if a.Fields[0].Internal {
		t.Fatalf("an internal field sorted first: %q", a.Fields[0].Name)
	}
}

func TestAnalysePatternsGroupByTemplate(t *testing.T) {
	rows := []*spl.Row{
		{Fields: map[string]string{"_raw": "GET /a status=200 user=x"}},
		{Fields: map[string]string{"_raw": "GET /a status=500 user=y"}},
		{Fields: map[string]string{"_raw": "GET /a status=404 user=z"}},
		{Fields: map[string]string{"_raw": "POST /b payload=large"}},
	}
	a := Analyse(rows, false)
	if len(a.Patterns) != 2 {
		t.Fatalf("got %d patterns, want 2: %+v", len(a.Patterns), a.Patterns)
	}
	top := a.Patterns[0]
	if top.Count != 3 {
		t.Fatalf("top pattern count = %d, want 3", top.Count)
	}
	if top.Ratio < 0.74 || top.Ratio > 0.76 {
		t.Fatalf("ratio = %v, want 0.75", top.Ratio)
	}
	if top.Sample == "" {
		t.Fatal("pattern has no sample line")
	}
}

func TestAnalyseEmptyResultIsZeroValue(t *testing.T) {
	a := Analyse(nil, false)
	if a.Histogram != nil || a.Fields != nil || a.Patterns != nil {
		t.Fatalf("empty analysis should be zero, got %+v", a)
	}
	if a.RowsAnalysed != 0 {
		t.Fatalf("rows analysed = %d, want 0", a.RowsAnalysed)
	}
}

func TestAnalyseSamplesBigResultsWithoutPrefixBias(t *testing.T) {
	rows := make([]*spl.Row, 0, analysisRowLimit+1000)
	for i := 0; i < analysisRowLimit+1000; i++ {
		rows = append(rows, &spl.Row{TimeMs: int64(i) * 1000, Fields: map[string]string{"n": "x"}})
	}
	a := Analyse(rows, false)
	if !a.Truncated {
		t.Fatal("a result above the row limit should be marked truncated")
	}
	if a.RowsAnalysed > analysisRowLimit {
		t.Fatalf("analysed %d rows, above the limit", a.RowsAnalysed)
	}
	if a.Sampled <= 0 || a.Sampled > 1 {
		t.Fatalf("sampled = %v, want a fraction", a.Sampled)
	}
	// A stride keeps the last event in view; a prefix would not.
	last := int64((len(rows) - 1) * 1000)
	if a.Histogram[len(a.Histogram)-1].StartMs+a.Histogram[len(a.Histogram)-1].EndMs < last/2 {
		t.Fatal("histogram stops well short of the newest event: the sample is a prefix")
	}
}

func TestNiceSpanUsesHumanUnits(t *testing.T) {
	for _, c := range []struct{ in, want int64 }{
		{1, 1}, {900, 1_000}, {11_000, 15_000}, {61_000, 300_000}, {700_000, 900_000}, {4_000_000, 10_800_000},
	} {
		if got := niceSpan(c.in); got != c.want {
			t.Errorf("niceSpan(%d) = %d, want %d", c.in, got, c.want)
		}
	}
}

func TestMaskTemplateIsBoundedOnAwkwardInput(t *testing.T) {
	// No panic and no runaway output on shapes that broke an earlier version.
	for _, s := range []string{"", "=", "\"", "'", "0x", "::::", "999999999999999999999", strings.Repeat("a", 5000)} {
		_ = MaskTemplate(s)
	}
}
