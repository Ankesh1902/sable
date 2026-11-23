package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sable-oss/sable/internal/workspace"
)

// workspaceServer mounts the workspace routes over a store in a temp dir and
// returns the handler plus the store so a test can assert both the wire response
// and the persisted state.
func workspaceServer(t *testing.T) (http.Handler, *workspace.Store) {
	t.Helper()
	store, err := workspace.Open(filepath.Join(t.TempDir(), "workspace.json"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mux := http.NewServeMux()
	pass := func(h http.Handler) http.Handler { return h }
	mountWorkspace(mux, store, nil, pass, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return mux, store
}

func do(t *testing.T, h http.Handler, method, path, body string) (map[string]any, int) {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, rdr)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	out := map[string]any{}
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return out, rec.Code
}

func TestSavedSearchAPICreateListGetDelete(t *testing.T) {
	h, store := workspaceServer(t)

	res, code := do(t, h, http.MethodPost, "/api/v1/saved", `{"name":"errors","query":"index=main status>=500","earliest_ms":3600000}`)
	if code != http.StatusOK {
		t.Fatalf("create status = %d: %v", code, res)
	}
	if res["name"] != "errors" {
		t.Fatalf("create response = %v", res)
	}

	res, code = do(t, h, http.MethodGet, "/api/v1/saved", "")
	if code != http.StatusOK {
		t.Fatalf("list status = %d", code)
	}
	list, _ := res["saved_searches"].([]any)
	if len(list) != 1 {
		t.Fatalf("list = %v, want one entry", res["saved_searches"])
	}

	res, code = do(t, h, http.MethodGet, "/api/v1/saved/errors", "")
	if code != http.StatusOK || res["query"] != "index=main status>=500" {
		t.Fatalf("get = %d %v", code, res)
	}

	// A PUT to a named path may omit the name: the path is the identity.
	if _, code := do(t, h, http.MethodPut, "/api/v1/saved/errors", `{"query":"index=main status>=502"}`); code != http.StatusOK {
		t.Fatalf("update status = %d", code)
	}
	got, err := store.GetSearch("errors")
	if err != nil || got.Query != "index=main status>=502" {
		t.Fatalf("store after update = %v, %v", got, err)
	}

	if _, code := do(t, h, http.MethodDelete, "/api/v1/saved/errors", ""); code != http.StatusOK {
		t.Fatalf("delete status = %d", code)
	}
	if _, code := do(t, h, http.MethodGet, "/api/v1/saved/errors", ""); code != http.StatusNotFound {
		t.Fatalf("get after delete status = %d, want 404", code)
	}
	if _, code := do(t, h, http.MethodDelete, "/api/v1/saved/errors", ""); code != http.StatusNotFound {
		t.Fatalf("second delete status = %d, want 404", code)
	}
}

func TestSavedSearchAPIRejectsBadInput(t *testing.T) {
	h, _ := workspaceServer(t)
	if res, code := do(t, h, http.MethodPost, "/api/v1/saved", `{"name":"x"}`); code != http.StatusBadRequest {
		t.Fatalf("empty query status = %d, want 400: %v", code, res)
	}
	if _, code := do(t, h, http.MethodPost, "/api/v1/saved", `{not json`); code != http.StatusBadRequest {
		t.Fatalf("malformed body status = %d, want 400", code)
	}
	if _, code := do(t, h, http.MethodDelete, "/api/v1/saved/", ""); code != http.StatusBadRequest {
		t.Fatalf("delete without a name status = %d, want 400", code)
	}
}

func TestAlertAPIValidatesAndKeepsServerState(t *testing.T) {
	h, store := workspaceServer(t)

	if res, code := do(t, h, http.MethodPost, "/api/v1/alerts", `{"name":"fast","query":"index=main","interval_ms":1000}`); code != http.StatusBadRequest {
		t.Fatalf("sub-minute interval status = %d, want 400: %v", code, res)
	}

	res, code := do(t, h, http.MethodPost, "/api/v1/alerts", `{"name":"errors","query":"index=main | stats count","interval_ms":300000,"threshold":3,"comparator":">"}`)
	if code != http.StatusOK {
		t.Fatalf("create status = %d: %v", code, res)
	}
	if res["state"] != string(workspace.AlertUnknown) {
		t.Fatalf("new alert state = %v, want unknown", res["state"])
	}
	if res["enabled"] != true {
		t.Fatalf("alert should default to enabled: %v", res)
	}

	// The scheduler records an evaluation; a client must not be able to post a
	// definition that overwrites it.
	if _, err := store.RecordEvaluation("errors", 9, nil); err != nil {
		t.Fatalf("RecordEvaluation: %v", err)
	}
	res, code = do(t, h, http.MethodPut, "/api/v1/alerts/errors", `{"query":"index=main","interval_ms":300000,"threshold":3,"comparator":">","state":"ok","last_value":0}`)
	if code != http.StatusOK {
		t.Fatalf("update status = %d: %v", code, res)
	}
	if res["last_value"] != float64(9) {
		t.Fatalf("a client overwrote the evaluation: last_value = %v", res["last_value"])
	}
	if res["state"] != string(workspace.AlertFiring) {
		t.Fatalf("state = %v, want firing from the server's own evaluation", res["state"])
	}
}

func TestSettingsAPIRoundTripsAndNormalises(t *testing.T) {
	h, _ := workspaceServer(t)

	res, code := do(t, h, http.MethodGet, "/api/v1/settings", "")
	if code != http.StatusOK || res["theme"] != "dark" {
		t.Fatalf("defaults = %d %v", code, res)
	}

	res, code = do(t, h, http.MethodPut, "/api/v1/settings",
		`{"theme":"neon","default_time_range_ms":0,"max_result_rows":0,"pinned_fields":["host"," host ","","source"]}`)
	if code != http.StatusOK {
		t.Fatalf("put status = %d: %v", code, res)
	}
	if res["theme"] != "dark" {
		t.Fatalf("theme = %v, want the normalised dark", res["theme"])
	}
	fields, _ := res["pinned_fields"].([]any)
	if len(fields) != 2 {
		t.Fatalf("pinned fields = %v, want deduped", res["pinned_fields"])
	}

	// And the value the UI reads back is the stored one.
	res, _ = do(t, h, http.MethodGet, "/api/v1/settings", "")
	if res["max_result_rows"] != float64(1000) {
		t.Fatalf("max rows = %v", res["max_result_rows"])
	}
}

func TestWorkspaceAPIsRejectUnknownMethods(t *testing.T) {
	h, _ := workspaceServer(t)
	for _, path := range []string{"/api/v1/saved", "/api/v1/alerts"} {
		if _, code := do(t, h, http.MethodPatch, path, `{}`); code != http.StatusMethodNotAllowed {
			t.Fatalf("%s PATCH status = %d, want 405", path, code)
		}
	}
	if _, code := do(t, h, http.MethodDelete, "/api/v1/settings", ""); code != http.StatusMethodNotAllowed {
		t.Fatalf("settings DELETE status = %d, want 405", code)
	}
}

func TestFiresThresholdLogicThroughTheAPI(t *testing.T) {
	h, store := workspaceServer(t)
	for _, c := range []struct {
		name  string
		body  string
		value int
		want  bool
	}{
		{"a", `{"name":"a","query":"index=main","interval_ms":60000,"threshold":2,"comparator":">="}`, 2, true},
		{"b", `{"name":"b","query":"index=main","interval_ms":60000,"threshold":2,"comparator":">"}`, 2, false},
		{"c", `{"name":"c","query":"index=main","interval_ms":60000,"threshold":5,"comparator":"<"}`, 4, true},
	} {
		if res, code := do(t, h, http.MethodPost, "/api/v1/alerts", c.body); code != http.StatusOK {
			t.Fatalf("%s: create status = %d: %v", c.name, code, res)
		}
		a, err := store.GetAlert(c.name)
		if err != nil {
			t.Fatalf("%s: GetAlert: %v", c.name, err)
		}
		if got := workspace.Fires(a, c.value); got != c.want {
			t.Errorf("%s: Fires(value=%d) = %v, want %v", c.name, c.value, got, c.want)
		}
	}
}

// TestLocalModeReportsTheStoreNotAnUpstream covers the monitoring console in the
// single-process deployment: with a bucket root and no indexer, reporting the
// configured upstream as unreachable would misdescribe a head that is answering
// queries perfectly well.
func TestLocalModeReportsTheStoreNotAnUpstream(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "main", "warm", "b_x")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	sc := newStatusCollector([]string{"127.0.0.1:59999"}, "").withLocalRoot(dir)
	nodes := sc.snapshot(context.Background())
	if len(nodes) != 1 {
		t.Fatalf("got %d nodes, want the single local store", len(nodes))
	}
	if !nodes[0].Healthy {
		t.Fatalf("local store reported unhealthy: %+v", nodes[0])
	}
	if !strings.Contains(nodes[0].Indexer, "local bucket store") {
		t.Fatalf("node name = %q, want it to say what it is", nodes[0].Indexer)
	}

	// An empty root is a genuine problem and must be reported as one, not
	// silently healthy.
	empty := t.TempDir()
	sc2 := newStatusCollector(nil, "").withLocalRoot(empty)
	nodes = sc2.snapshot(context.Background())
	if nodes[0].Healthy || nodes[0].Error == "" {
		t.Fatalf("empty root should be unhealthy with a reason: %+v", nodes[0])
	}
}
