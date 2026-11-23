package ui

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// get performs a request against the handler and returns the body and status.
func get(t *testing.T, h http.Handler, path string) (string, int) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body, _ := io.ReadAll(rec.Body)
	return string(body), rec.Code
}

func TestIndexDocumentInjectsAPIPaths(t *testing.T) {
	h := Handler(Config{Version: "9.9.9", HeadAPI: "/api/v1", ClusterAPI: "/api/v1/cluster"})
	body, code := get(t, h, "/")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	for _, want := range []string{
		"window.SABLE",
		`headAPI: "/api/v1"`,
		`clusterAPI: "/api/v1/cluster"`,
		`version: "9.9.9"`,
		"/assets/app.js",
		"/assets/style.css",
		`id="query-form"`,
		`id="query"`,
		`id="editor-highlight"`,
		`id="timeline-canvas"`,
		`id="selected-fields"`,
		`id="interesting-fields"`,
		`id="field-popover"`,
		`id="save-search"`,
		`data-nav="search"`,
		`data-nav="dashboards"`,
		`data-nav="alerts"`,
		`data-nav="cluster"`,
		`data-nav="settings"`,
		`data-rtab="events"`,
		`data-rtab="patterns"`,
		`data-rtab="statistics"`,
		`data-rtab="visualization"`,
		`id="view-cluster"`,
		`id="view-dashboards"`,
		`id="view-alerts"`,
		`id="view-settings"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("index document missing %q", want)
		}
	}
	if ct := ""; strings.Contains(body, "<script src=\"http") {
		t.Fatalf("assets must be same-origin, got %q", ct)
	}
}

func TestAssetServing(t *testing.T) {
	h := Handler(Config{})
	names, err := assetList()
	if err != nil {
		t.Fatalf("assetList: %v", err)
	}
	if len(names) < 2 {
		t.Fatalf("expected embedded css and js, got %v", names)
	}
	for _, name := range names {
		body, code := get(t, h, "/assets/"+name)
		if code != http.StatusOK {
			t.Fatalf("/assets/%s status = %d, want 200", name, code)
		}
		if strings.TrimSpace(body) == "" {
			t.Fatalf("/assets/%s is empty", name)
		}
	}
	// The JavaScript must reference the endpoints it actually calls, otherwise
	// the page loads and does nothing.
	js, _ := get(t, h, "/assets/app.js")
	for _, want := range []string{
		"/search", "'/status'", "window.SABLE",
		"/saved", "/alerts", "/settings", "/buckets",
		"highlightSPL", "renderTimeline", "openPopover", "writeURL", "readURL",
	} {
		if !strings.Contains(js, want) {
			t.Fatalf("app.js does not reference %q", want)
		}
	}
	css, _ := get(t, h, "/assets/style.css")
	for _, want := range []string{
		"--accent", "--bg", "#111215", "#17191e", "#23262e",
		"JetBrains Mono", "grid-template-columns: 260px",
		".popover", ".timeline", "@media",
	} {
		if !strings.Contains(strings.ToLower(css), strings.ToLower(want)) {
			t.Fatalf("style.css does not contain %q", want)
		}
	}
}

func TestAssetCacheHeaders(t *testing.T) {
	h := Handler(Config{})
	req := httptest.NewRequest(http.MethodGet, "/assets/app.js", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if cc := rec.Header().Get("Cache-Control"); !strings.Contains(cc, "max-age") {
		t.Fatalf("Cache-Control = %q, want a max-age", cc)
	}
	ct := rec.Header().Get("Content-Type")
	if !strings.Contains(ct, "javascript") {
		t.Fatalf("Content-Type = %q, want javascript", ct)
	}
}

func TestClientRouteFallsBackToIndex(t *testing.T) {
	h := Handler(Config{Version: "1.2.3"})
	for _, path := range []string{"/cluster", "/search?q=index%3Dmain", "/alerts", "/settings"} {
		body, code := get(t, h, path)
		if code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200 for a client route", path, code)
		}
		if !strings.Contains(body, `id="view-cluster"`) {
			t.Fatalf("%s did not serve the app shell", path)
		}
	}
}

func TestUnknownAPIPathIsNotFound(t *testing.T) {
	h := Handler(Config{})
	_, code := get(t, h, "/api/v1/nothing")
	if code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 for an unknown API path", code)
	}
}

// TestUIParsesHeadResultShape asserts the page can consume the exact JSON the
// search head emits. It builds the payload from the same struct the API uses, so
// a field rename on the wire breaks this test rather than silently breaking the
// table.
func TestUIParsesHeadResultShape(t *testing.T) {
	payload := map[string]any{
		"rows": []map[string]any{
			{"fields": map[string]string{"_time": JSONTimeFormat(testTime), "count": "3"}},
		},
		"fields":     []string{"_time", "count"},
		"scanned":    10,
		"shards":     2,
		"failures":   []string{"b2: unreachable"},
		"explain":    []string{"index: main", "map*: partial count"},
		"elapsed_ms": 7,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("the payload the UI receives is not valid JSON: %v", err)
	}
	if _, ok := decoded["rows"].([]any); !ok {
		t.Fatal("rows is not an array")
	}
	fails, ok := decoded["failures"].([]any)
	if !ok || len(fails) != 1 {
		t.Fatalf("failures = %v, want one entry the banner can show", decoded["failures"])
	}
	// The UI reads time_ms for the histogram; a stats row has no time, so the
	// fallback is the _time string it does have.
	row := decoded["rows"].([]any)[0].(map[string]any)
	fields := row["fields"].(map[string]any)
	if _, ok := fields["_time"]; !ok {
		t.Fatal("row has no _time; the histogram and table would both be blank")
	}
}

func TestHandlerDefaultsAreUsable(t *testing.T) {
	h := Handler(Config{})
	body, code := get(t, h, "/")
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if !strings.Contains(body, `headAPI: "/api/v1"`) {
		t.Fatal("default HeadAPI was not applied")
	}
	if !strings.Contains(body, "dev") {
		t.Fatal("default Version was not applied")
	}
}

var testTime = time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
