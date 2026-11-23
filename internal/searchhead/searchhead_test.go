package searchhead

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/writer"
	"github.com/sable-oss/sable/internal/spl"
)

// stubSearcher answers from a fixed map, so fan-out and reduce can be tested
// without touching storage.
type stubSearcher struct {
	rows    map[string][]*spl.Row
	partial map[string][]*spl.PartialAgg
	errs    map[string]error
	delays  map[string]time.Duration
	// seen records which shards were asked. It needs a mutex because the head
	// fans out concurrently; the map is the stub's only shared state.
	mu   sync.Mutex
	seen map[string]bool
}

func (s *stubSearcher) Search(ctx context.Context, shard Shard, plan *spl.Plan) (spl.ShardResult, error) {
	s.mu.Lock()
	if s.seen == nil {
		s.seen = map[string]bool{}
	}
	s.seen[shard.ID] = true
	s.mu.Unlock()
	if d := s.delays[shard.ID]; d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return spl.ShardResult{Shard: shard.ID}, ctx.Err()
		}
	}
	if err := s.errs[shard.ID]; err != nil {
		return spl.ShardResult{Shard: shard.ID}, err
	}
	res := spl.ShardResult{Shard: shard.ID, Scanned: 10}
	res.Rows = s.rows[shard.ID]
	res.Partials = s.partial[shard.ID]
	return res, nil
}

func testHead(t *testing.T, shards []Shard, s Searcher) *Head {
	t.Helper()
	h, err := New(Config{Discovery: StaticDiscovery{Shards_: shards}, Searcher: s, MaxConcurrent: 4})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return h
}

func TestSearchMergesShardRowsAndSorts(t *testing.T) {
	shards := []Shard{
		{ID: "b1", Index: "main", MinMs: 1000, MaxMs: 2000, DocCount: 5},
		{ID: "b2", Index: "main", MinMs: 2000, MaxMs: 3000, DocCount: 9},
	}
	rows := map[string][]*spl.Row{
		"b1": {{Fields: map[string]string{"_raw": "a", "n": "1"}}},
		"b2": {{Fields: map[string]string{"_raw": "b", "n": "2"}}},
	}
	h := testHead(t, shards, &stubSearcher{rows: rows})
	res, err := h.Search(context.Background(), SearchRequest{Query: `index=main | sort - n`})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("got %d rows, want 2", len(res.Rows))
	}
	if res.Rows[0].Get("n") != "2" || res.Rows[1].Get("n") != "1" {
		t.Fatalf("rows are not sorted descending: %v, %v", res.Rows[0].Get("n"), res.Rows[1].Get("n"))
	}
	if res.Scanned != 20 {
		t.Fatalf("scanned = %d, want 20", res.Scanned)
	}
}

func TestSearchReportsPartialFailure(t *testing.T) {
	shards := []Shard{
		{ID: "b1", Index: "main", DocCount: 5},
		{ID: "b2", Index: "main", DocCount: 5},
		{ID: "b3", Index: "main", DocCount: 5},
	}
	s := &stubSearcher{
		rows: map[string][]*spl.Row{
			"b1": {{Fields: map[string]string{"_raw": "a"}}},
			"b3": {{Fields: map[string]string{"_raw": "c"}}},
		},
		errs: map[string]error{"b2": errors.New("node unreachable")},
	}
	h := testHead(t, shards, s)
	res, err := h.Search(context.Background(), SearchRequest{Query: `index=main`})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("got %d rows, want the 2 from healthy shards", len(res.Rows))
	}
	if len(res.Failures) != 1 || !strings.Contains(res.Failures[0], "b2") {
		t.Fatalf("failures = %v, want one naming b2", res.Failures)
	}
}

func TestSearchErrorsWhenEveryShardFails(t *testing.T) {
	shards := []Shard{{ID: "b1", Index: "main"}, {ID: "b2", Index: "main"}}
	s := &stubSearcher{errs: map[string]error{"b1": errors.New("boom"), "b2": errors.New("boom")}}
	h := testHead(t, shards, s)
	if _, err := h.Search(context.Background(), SearchRequest{Query: `index=main`}); err == nil {
		t.Fatal("expected an error when every shard failed")
	}
}

func TestSearchPrunesShardsByTimeRange(t *testing.T) {
	shards := []Shard{
		{ID: "old", Index: "main", MinMs: 1000, MaxMs: 2000},
		{ID: "new", Index: "main", MinMs: 5000, MaxMs: 6000},
	}
	s := &stubSearcher{rows: map[string][]*spl.Row{}}
	h := testHead(t, shards, s)
	if _, err := h.Search(context.Background(), SearchRequest{
		Query: `index=main`, Range: TimeRange{EarliestMs: 5500, LatestMs: 7000},
	}); err != nil {
		t.Fatalf("Search: %v", err)
	}
	s.mu.Lock()
	sawOld := s.seen["old"]
	sawNew := s.seen["new"]
	s.mu.Unlock()
	if sawOld {
		t.Fatal("searched a shard that cannot contain the range")
	}
	if !sawNew {
		t.Fatal("did not search the shard in range")
	}
	if false {
	}
}

func TestSearchReturnsEmptyRatherThanErrorForNonOverlappingRange(t *testing.T) {
	shards := []Shard{{ID: "old", Index: "main", MinMs: 1000, MaxMs: 2000}}
	h := testHead(t, shards, &stubSearcher{})
	res, err := h.Search(context.Background(), SearchRequest{
		Query: `index=main`, Range: TimeRange{EarliestMs: 90000, LatestMs: 99000},
	})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("got %d rows, want none", len(res.Rows))
	}
}

func TestSearchMergesPartialsFromShards(t *testing.T) {
	shards := []Shard{{ID: "b1", Index: "main", DocCount: 3}, {ID: "b2", Index: "main", DocCount: 2}}
	aggs := []spl.Agg{{Func: "count", As: "count"}}
	s := &stubSearcher{partial: map[string][]*spl.PartialAgg{
		"b1": spl.AggregatePartial([]*spl.Row{
			{Fields: map[string]string{"host": "a"}}, {Fields: map[string]string{"host": "a"}},
			{Fields: map[string]string{"host": "b"}},
		}, aggs, []string{"host"}),
		"b2": spl.AggregatePartial([]*spl.Row{
			{Fields: map[string]string{"host": "a"}},
		}, aggs, []string{"host"}),
	}}
	h := testHead(t, shards, s)
	res, err := h.Search(context.Background(), SearchRequest{Query: `index=main | stats count by host`})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("got %d groups, want 2", len(res.Rows))
	}
	if res.Rows[0].Get("host") != "a" || res.Rows[0].Get("count") != "3" {
		t.Fatalf("group a = %v, want count 3", res.Rows[0].Fields)
	}
	if res.Rows[1].Get("host") != "b" || res.Rows[1].Get("count") != "1" {
		t.Fatalf("group b = %v, want count 1", res.Rows[1].Fields)
	}
}

func TestSearchConcurrencyIsBounded(t *testing.T) {
	var shards []Shard
	for i := 0; i < 12; i++ {
		shards = append(shards, Shard{ID: fmt.Sprintf("b%d", i), Index: "main"})
	}
	s := &stubSearcher{delays: map[string]time.Duration{}}
	for i := 0; i < 12; i++ {
		s.delays[fmt.Sprintf("b%d", i)] = 30 * time.Millisecond
	}
	h, err := New(Config{Discovery: StaticDiscovery{Shards_: shards}, Searcher: s, MaxConcurrent: 2})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	started := time.Now()
	if _, err := h.Search(context.Background(), SearchRequest{Query: `index=main`}); err != nil {
		t.Fatalf("Search: %v", err)
	}
	// 12 shards at 30ms with 2 in flight needs at least 6 rounds, ~180ms. A
	// fully parallel run would be ~30ms; 120ms distinguishes them.
	if elapsed := time.Since(started); elapsed < 120*time.Millisecond {
		t.Fatalf("finished in %v: MaxConcurrent was not enforced", elapsed)
	}
}

// TestEndToEndMultiBucketSPL writes real buckets and queries them through the
// real fan-out, which is the only test that proves the plan's map half runs
// against stored bytes rather than against a stub.
func TestEndToEndMultiBucketSPL(t *testing.T) {
	root := t.TempDir()
	type bucketSpec struct {
		id     string
		minMs  int64
		events []journal.RawEvent
	}
	specs := []bucketSpec{
		{
			id: "b_main_20250301T000000Z", minMs: 1_740_787_200_000,
			events: []journal.RawEvent{
				{TsMs: 1_740_787_200_000, Host: "web-1", Source: "s", Sourcetype: "access_combined", Raw: []byte(`GET /item/1 200 user=alice`)},
				{TsMs: 1_740_787_201_000, Host: "web-1", Source: "s", Sourcetype: "access_combined", Raw: []byte(`GET /item/2 500 user=bob`)},
				{TsMs: 1_740_787_202_000, Host: "web-1", Source: "s", Sourcetype: "access_combined", Raw: []byte(`GET /item/3 500 user=carol`)},
			},
		},
		{
			id: "b_main_20250301T010000Z", minMs: 1_740_790_800_000,
			events: []journal.RawEvent{
				{TsMs: 1_740_790_800_000, Host: "web-2", Source: "s", Sourcetype: "access_combined", Raw: []byte(`GET /item/4 500 user=alice`)},
				{TsMs: 1_740_790_801_000, Host: "web-2", Source: "s", Sourcetype: "access_combined", Raw: []byte(`GET /item/5 200 user=dave`)},
			},
		},
	}

	var shards []Shard
	for _, spec := range specs {
		dir := filepath.Join(root, spec.id)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		h, err := writer.Open(writer.Options{
			Dir: dir, BucketID: spec.id, Index: "main", Tenant: "t_default", SyncEnabled: false,
		})
		if err != nil {
			t.Fatalf("writer.Open: %v", err)
		}
		if err := h.Append(spec.events); err != nil {
			t.Fatalf("Append: %v", err)
		}
		res, err := h.Seal(writer.SealOptions{})
		if err != nil {
			t.Fatalf("Seal: %v", err)
		}
		shards = append(shards, Shard{
			ID: spec.id, Bucket: spec.id, Index: "main", Dir: dir,
			MinMs: res.Manifest.TimeRange.MinMs, MaxMs: res.Manifest.TimeRange.MaxMs,
			DocCount: res.Manifest.DocCount,
		})
	}

	h, err := New(Config{
		Discovery: StaticDiscovery{Shards_: shards},
		Searcher:  &LocalSearcher{},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	t.Run("filter and count", func(t *testing.T) {
		res, err := h.Search(context.Background(), SearchRequest{Query: `index=main 500 | stats count`})
		if err != nil {
			t.Fatalf("Search: %v", err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(res.Rows))
		}
		if got := res.Rows[0].Get("count"); got != "3" {
			t.Fatalf("count = %s, want 3", got)
		}
	})

	t.Run("stats by field across buckets", func(t *testing.T) {
		res, err := h.Search(context.Background(), SearchRequest{Query: `index=main | stats count by host | sort host`})
		if err != nil {
			t.Fatalf("Search: %v", err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("got %d groups, want 2: %+v", len(res.Rows), res.Fields)
		}
		if res.Rows[0].Get("host") != "web-1" || res.Rows[0].Get("count") != "3" {
			t.Fatalf("web-1 = %v", res.Rows[0].Fields)
		}
		if res.Rows[1].Get("host") != "web-2" || res.Rows[1].Get("count") != "2" {
			t.Fatalf("web-2 = %v", res.Rows[1].Fields)
		}
	})

	t.Run("sort and head", func(t *testing.T) {
		res, err := h.Search(context.Background(), SearchRequest{Query: `index=main | sort user | head 2`})
		if err != nil {
			t.Fatalf("Search: %v", err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("got %d rows, want 2", len(res.Rows))
		}
		// _raw is not a field unless extracted, so the row carries the raw
		// text and the metadata the reader supplies.
		if !strings.Contains(res.Rows[0].Get("_raw"), "user=alice") {
			t.Fatalf("first row = %q, want alice's event", res.Rows[0].Get("_raw"))
		}
	})

	t.Run("timechart", func(t *testing.T) {
		res, err := h.Search(context.Background(), SearchRequest{Query: `index=main | timechart span=1h count`})
		if err != nil {
			t.Fatalf("Search: %v", err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("got %d buckets, want 2", len(res.Rows))
		}
	})
}

// TestShardHandlerOverHTTP proves the wire path: the handler answers a real HTTP
// request for a real bucket, and the remote searcher decodes it.
func TestShardHandlerOverHTTP(t *testing.T) {
	root := t.TempDir()
	id := "b_main_20250301T000000Z"
	dir := filepath.Join(root, id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	h, err := writer.Open(writer.Options{Dir: dir, BucketID: id, Index: "main", Tenant: "t", SyncEnabled: false})
	if err != nil {
		t.Fatalf("writer.Open: %v", err)
	}
	if err := h.Append([]journal.RawEvent{
		{TsMs: 1_740_787_200_000, Host: "h1", Source: "s", Sourcetype: "t", Raw: []byte("alpha beta")},
		{TsMs: 1_740_787_201_000, Host: "h2", Source: "s", Sourcetype: "t", Raw: []byte("alpha gamma")},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := h.Seal(writer.SealOptions{}); err != nil {
		t.Fatalf("Seal: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("/v1/search/shard", &ShardHandler{
		Resolve: func(bucketID string) (string, string, bool) {
			if bucketID != id {
				return "", "", false
			}
			return dir, "main", true
		},
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	remote := &RemoteSearcher{}
	host := strings.TrimPrefix(srv.URL, "http://")
	plan, err := spl.Compile(`index=main alpha | stats count`)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := remote.Search(context.Background(), Shard{ID: id, Bucket: id, Indexer: host, Index: "main"}, plan)
	if err != nil {
		t.Fatalf("remote Search: %v", err)
	}
	if res.Scanned != 2 {
		t.Fatalf("scanned = %d, want 2", res.Scanned)
	}
	if len(res.Partials) != 1 {
		t.Fatalf("got %d partials, want 1", len(res.Partials))
	}
	if got := res.Partials[0].States[0].Value("count"); got != "2" {
		t.Fatalf("count = %s, want 2", got)
	}

	// A bucket the handler does not know must be an error, not an empty
	// answer: the head would otherwise report a complete result from a shard
	// that never ran.
	if _, err := remote.Search(context.Background(), Shard{ID: "missing", Bucket: "missing", Indexer: host}, plan); err == nil {
		t.Fatal("expected an error for an unknown bucket")
	}
}

func TestClusterStatusSummarises(t *testing.T) {
	shards := []Shard{
		{ID: "b1", Index: "main", Indexer: "i1", DocCount: 10, MinMs: 100, MaxMs: 200},
		{ID: "b2", Index: "main", Indexer: "i2", DocCount: 5, MinMs: 150, MaxMs: 400},
		{ID: "b3", Index: "security", Indexer: "i1", DocCount: 3, MinMs: 300, MaxMs: 300},
	}
	h := testHead(t, shards, &stubSearcher{})
	st, err := h.ClusterStatus(context.Background())
	if err != nil {
		t.Fatalf("ClusterStatus: %v", err)
	}
	if st.Shards != 3 || st.Docs != 18 {
		t.Fatalf("status = %+v, want 3 shards and 18 docs", st)
	}
	if len(st.Indexes) != 2 {
		t.Fatalf("got %d indexes, want 2", len(st.Indexes))
	}
	var mainStatus IndexStatus
	for _, ix := range st.Indexes {
		if ix.Index == "main" {
			mainStatus = ix
		}
	}
	if mainStatus.Shards != 2 || mainStatus.Docs != 15 || mainStatus.MinMs != 100 || mainStatus.MaxMs != 400 {
		t.Fatalf("main status = %+v", mainStatus)
	}
	if len(st.ByNode) != 2 {
		t.Fatalf("got %d nodes, want 2", len(st.ByNode))
	}
}
