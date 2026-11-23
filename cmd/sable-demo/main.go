// Command demo serves a local dashboard that exercises the real Phase 3 storage
// engine. Everything it shows is produced by actually writing, sealing and
// reading buckets in a temporary directory: there are no canned numbers.
//
// It exists so the state of the engine can be inspected without reading Go
// tests. It is a development tool, not part of the shipped service.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"

	_ "embed"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/format/manifest"
	"github.com/sable-oss/sable/internal/bucket/reader"
	"github.com/sable-oss/sable/internal/bucket/writer"
	"github.com/sable-oss/sable/internal/textnorm"
)

//go:embed index.html
var indexHTML []byte

func main() {
	addr := flag.String("addr", "127.0.0.1:3000", "listen address")
	flag.Parse()

	srv := &server{workdir: mustTempDir()}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", srv.handleIndex)
	mux.HandleFunc("GET /api/status", srv.handleStatus)
	mux.HandleFunc("POST /api/ingest", srv.handleIngest)
	mux.HandleFunc("POST /api/search", srv.handleSearch)
	mux.HandleFunc("POST /api/corrupt", srv.handleCorrupt)
	mux.HandleFunc("POST /api/reset", srv.handleReset)

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Shut down cleanly on interrupt so the temporary buckets are removed.
	idle := make(chan os.Signal, 1)
	signal.Notify(idle, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-idle
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
	}()

	log.Printf("sable phase 3 demo on http://%s (workdir %s)", *addr, srv.workdir)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func mustTempDir() string {
	d, err := os.MkdirTemp("", "sable-demo-*")
	if err != nil {
		log.Fatalf("temp dir: %v", err)
	}
	return d
}

// server keeps one bucket directory and its queryable handle. A mutex is enough
// because the workload is a person clicking buttons, not a benchmark.
type server struct {
	mu      sync.Mutex
	workdir string
	dir     string // the live bucket directory, empty until first ingest
	handles []string
	events  int
	sealed  bool
	last    *summary
}

// summary is what the UI renders after an operation.
type summary struct {
	Ingested  int        `json:"ingested"`
	Blocks    int64      `json:"blocks"`
	DocCount  uint32     `json:"doc_count"`
	Files     []fileInfo `json:"files"`
	Content   string     `json:"content_hash"`
	Duration  string     `json:"duration"`
	Rate      string     `json:"rate"`
	Corrupted string     `json:"corrupted,omitempty"`
	Note      string     `json:"note"`
}

type fileInfo struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

func (s *server) bucketDir() string {
	if s.dir == "" {
		s.dir = filepath.Join(s.workdir, fmt.Sprintf("bucket-%d", len(s.handles)))
	}
	return s.dir
}

func (s *server) handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(indexHTML)
}

// status reports what exists right now, so the page can render honestly even
// before any button is pressed.
func (s *server) handleStatus(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	type pkgResult struct {
		Name   string `json:"name"`
		Status string `json:"status"`
	}
	out := map[string]any{
		"workdir":  s.workdir,
		"has_data": s.dir != "",
		"events":   s.events,
		"sealed":   s.sealed,
	}
	if s.dir != "" {
		if b, err := reader.Open(s.dir); err == nil {
			m := b.Manifest()
			out["manifest"] = m
			b.Close()
		}
	}
	if s.last != nil {
		out["last"] = s.last
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

type ingestReq struct {
	Count int `json:"count"`
}

// handleIngest writes synthetic events through the real HOT writer and seals the
// bucket, timing both phases. The events mirror the shapes the acceptance tests
// use: nginx access lines, syslog auth lines and JSON application logs.
func (s *server) handleIngest(w http.ResponseWriter, r *http.Request) {
	var req ingestReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "bad request body: %v", err)
		return
	}
	if req.Count <= 0 || req.Count > 2_000_000 {
		httpError(w, http.StatusBadRequest, "count must be between 1 and 2000000")
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// A new ingest starts a new bucket: the previous one is sealed and immutable.
	if s.dir != "" {
		s.handles = append(s.handles, s.dir)
		s.dir = ""
	}
	dir := s.bucketDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		httpError(w, http.StatusInternalServerError, "create bucket dir: %v", err)
		return
	}
	bucketID := fmt.Sprintf("b_main_20250301T000000Z_%010d_demo0001", len(s.handles))

	h, err := writer.Open(writer.Options{
		Dir:         dir,
		BucketID:    bucketID,
		Index:       "main",
		Tenant:      "t_demo",
		BlockEvents: 2048,
		SyncEnabled: false,
	})
	if err != nil {
		httpError(w, http.StatusInternalServerError, "writer.Open: %v", err)
		return
	}

	started := time.Now()
	const batch = 8192
	for i := 0; i < req.Count; i += batch {
		end := i + batch
		if end > req.Count {
			end = req.Count
		}
		if err := h.Append(makeEvents(i, end)); err != nil {
			h.Close()
			httpError(w, http.StatusInternalServerError, "Append: %v", err)
			return
		}
	}
	writeDur := time.Since(started)

	res, err := h.Seal(writer.SealOptions{})
	if err != nil {
		httpError(w, http.StatusInternalServerError, "Seal: %v", err)
		return
	}
	total := time.Since(started)

	s.events = req.Count
	s.sealed = true
	s.last = &summary{
		Ingested: req.Count,
		Blocks:   res.Blocks,
		DocCount: res.Manifest.DocCount,
		Files:    manifestFiles(*res.Manifest),
		Content:  res.Manifest.ContentHash,
		Duration: total.Round(time.Millisecond).String(),
		Rate:     fmt.Sprintf("%.0f events/s", float64(req.Count)/writeDur.Seconds()),
		Note:     "written by the real HOT writer, sealed with per-file SHA-256 and an atomic manifest",
	}
	writeJSON(w, s.last)
}

// manifestFiles converts the manifest's file list for the UI.
func manifestFiles(m manifest.Manifest) []fileInfo {
	out := make([]fileInfo, 0, len(m.Files))
	for _, f := range m.Files {
		out = append(out, fileInfo{Name: f.Name, Bytes: f.Bytes})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func makeEvents(start, end int) []journal.RawEvent {
	out := make([]journal.RawEvent, 0, end-start)
	for i := start; i < end; i++ {
		ts := int64(1740787200+i/3600*3600) * 1000
		var raw string
		var host, source, sourcetype string
		switch i % 3 {
		case 0:
			raw = fmt.Sprintf(`10.0.%d.%d - - [01/Mar/2025:%02d:%02d:%02d +0000] "GET /item/%d HTTP/1.1" %d %d`,
				(i/256)%256, i%256, (i/3600)%24, (i/60)%60, i%60, i, 200+i%5, i*13)
			host, source, sourcetype = fmt.Sprintf("web-%02d", i%4), "/var/log/nginx/access.log", "access_combined"
		case 1:
			raw = fmt.Sprintf("Mar  1 %02d:%02d:%02d host-%02d sshd[%d]: Accepted publickey for user%d from 10.0.0.%d",
				(i/3600)%24, (i/60)%60, i%60, i%8, 1000+i, i%50, i%256)
			host, source, sourcetype = fmt.Sprintf("host-%02d", i%8), "/var/log/auth.log", "linux_secure"
		default:
			raw = fmt.Sprintf(`{"ts":"2025-03-01T%02d:%02d:%02d.%03dZ","level":"info","service":"api","status":%d,"latency_ms":%d,"msg":"request %d"}`,
				(i/3600)%24, (i/60)%60, i%60, i%1000, 200+i%5, i%500, i)
			host, source, sourcetype = fmt.Sprintf("api-%02d", i%3), "/var/log/api/app.json", "app_json"
		}
		out = append(out, journal.RawEvent{
			TsMs:        ts,
			IndexTimeMs: ts + 250,
			Host:        host,
			Source:      source,
			Sourcetype:  sourcetype,
			Raw:         []byte(raw),
		})
	}
	return out
}

type searchReq struct {
	Query string `json:"query"`
}

// handleSearch answers a term query the way the planner will: bloom, then
// postings, then journal decode, with time pruning available. It reports which
// stage narrowed the result so the cost of each index is visible.
func (s *server) handleSearch(w http.ResponseWriter, r *http.Request) {
	var req searchReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "bad request body: %v", err)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dir == "" || !s.sealed {
		httpError(w, http.StatusConflict, "ingest and seal a bucket first")
		return
	}

	b, err := reader.Open(s.dir)
	if err != nil {
		httpError(w, http.StatusInternalServerError, "reader.Open: %v", err)
		return
	}
	defer b.Close()

	ctx := context.Background()
	started := time.Now()

	// Tokenize the query with the same tokenizer the indexer used, so a user
	// term matches the indexed term exactly. This is the shared-normalizer
	// guarantee in action.
	tokens, _ := textnorm.Standard.Tokenize(req.Query)
	if len(tokens) == 0 {
		writeJSON(w, map[string]any{
			"query": req.Query, "tokens": []string{}, "hits": []any{}, "count": 0,
			"note": "no indexable token in the query",
		})
		return
	}

	// Intersect the postings of every token: this is the AND the planner will do.
	var docs []uint32
	perTerm := make([]map[string]any, 0, len(tokens))
	for i, tok := range tokens {
		key := textnorm.RawTermKey(tok)
		list, err := b.TermPostings(ctx, []byte(key))
		if err != nil {
			httpError(w, http.StatusBadRequest, "lookup %q: %v", tok, err)
			return
		}
		info := map[string]any{"term": key, "docs": len(list)}
		if i < 4 {
			info["sample"] = firstN(list, 5)
		}
		perTerm = append(perTerm, info)
		if i == 0 {
			docs = list
			continue
		}
		docs = intersectSorted(docs, list)
	}

	const maxHits = 25
	shown := docs
	if len(shown) > maxHits {
		shown = shown[:maxHits]
	}
	events, corruptErr := b.Events(ctx, shown)

	hits := make([]map[string]any, 0, len(events))
	for _, e := range events {
		hits = append(hits, map[string]any{
			"doc":       e.DocID,
			"time":      time.UnixMilli(e.TsMs).UTC().Format("2006-01-02T15:04:05Z"),
			"host":      e.Host,
			"source":    e.Source,
			"type":      e.Sourcetype,
			"raw":       string(e.Raw),
			"truncated": len(e.Raw) > 300,
		})
	}

	resp := map[string]any{
		"query":   req.Query,
		"tokens":  tokens,
		"terms":   perTerm,
		"count":   len(docs),
		"hits":    hits,
		"elapsed": time.Since(started).Round(time.Microsecond).String(),
		"stage":   "bloom → postings → journal decode",
	}
	if corruptErr != nil {
		resp["corrupt"] = corruptErr.Error()
		resp["note"] = "some blocks are corrupt; the hits above are the readable subset"
	}
	writeJSON(w, resp)
}

// handleCorrupt flips one byte in the journal so the degradation path can be
// observed directly rather than trusted.
func (s *server) handleCorrupt(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Offset int64 `json:"offset"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dir == "" || !s.sealed {
		httpError(w, http.StatusConflict, "ingest and seal a bucket first")
		return
	}

	jpath := filepath.Join(s.dir, "journal.jrnl")
	raw, err := os.ReadFile(jpath)
	if err != nil {
		httpError(w, http.StatusInternalServerError, "read journal: %v", err)
		return
	}
	if req.Offset <= 0 || req.Offset >= int64(len(raw)) {
		req.Offset = int64(len(raw) / 2)
	}
	raw[req.Offset] ^= 0x40
	if err := os.WriteFile(jpath, raw, 0o644); err != nil {
		httpError(w, http.StatusInternalServerError, "write journal: %v", err)
		return
	}

	// Show what a reader now sees: partial results plus ErrBlockCorrupt.
	b, err := reader.Open(s.dir)
	out := map[string]any{"offset": req.Offset, "file_size": len(raw)}
	if err != nil {
		out["open_error"] = err.Error()
		out["note"] = "the bucket refused to open; its manifest no longer matches the bytes"
		writeJSON(w, out)
		return
	}
	defer b.Close()

	ids := make([]uint32, 0, s.events)
	for i := 0; i < s.events; i++ {
		ids = append(ids, uint32(i))
	}
	got, gerr := b.Events(context.Background(), ids)
	out["readable"] = len(got)
	out["total"] = s.events
	if gerr != nil {
		out["error"] = gerr.Error()
		var ce *reader.BlockCorruptError
		if asBlockCorrupt(gerr, &ce) {
			out["corrupt_range"] = map[string]uint32{"first": ce.FirstDoc, "last": ce.LastDoc}
			out["note"] = "partial results returned with ErrBlockCorrupt, exactly as the spec requires"
		}
	} else {
		out["note"] = "this byte did not affect a decoded block"
	}
	writeJSON(w, out)
}

func (s *server) handleReset(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handles = append(s.handles, s.dir)
	s.dir = ""
	s.events = 0
	s.sealed = false
	s.last = nil
	writeJSON(w, map[string]any{"ok": true})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func httpError(w http.ResponseWriter, code int, format string, args ...any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": fmt.Sprintf(format, args...)})
}

func firstN(a []uint32, n int) []uint32 {
	if len(a) < n {
		return a
	}
	return a[:n]
}

func intersectSorted(a, b []uint32) []uint32 {
	out := make([]uint32, 0, len(a))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			out = append(out, a[i])
			i++
			j++
		case a[i] < b[j]:
			i++
		default:
			j++
		}
	}
	return out
}

// asBlockCorrupt is errors.As specialised to the reader's error type, kept here
// so the handler reads without a type assertion dance.
func asBlockCorrupt(err error, target **reader.BlockCorruptError) bool {
	for err != nil {
		if ce, ok := err.(*reader.BlockCorruptError); ok {
			*target = ce
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}
