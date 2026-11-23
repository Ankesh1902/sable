// Command sable-search-head runs distributed SPL.
//
// It discovers shards, fans a query out to the indexers that hold them, merges
// the partial answers, and serves the result as JSON for the UI and as text for a
// terminal. It owns no data: an indexer that is down is a partial result, and the
// head says so rather than pretending the missing rows did not exist.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/sable-oss/sable/internal/applog"
	"github.com/sable-oss/sable/internal/bucket/lifecycle"
	"github.com/sable-oss/sable/internal/searchhead"
	"github.com/sable-oss/sable/internal/spl"
	"github.com/sable-oss/sable/internal/ui"
	"github.com/sable-oss/sable/internal/workspace"
)

const version = "0.6.0"

// startedAt is process start, reported so the UI can show uptime.
var startedAt = time.Now()

type config struct {
	addr        string
	indexers    string
	indexes     string
	root        string
	etcd        string
	token       string
	upstreamTok string
	logLevel    string
	maxShard    int
	shardTimout time.Duration
	serveUI     bool
	workspace   string
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "sable-search-head: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", "0.0.0.0:9001", "HTTP listen address")
	flag.StringVar(&cfg.indexers, "indexers", "127.0.0.1:9100", "comma-separated indexer endpoints")
	flag.StringVar(&cfg.indexes, "indexes", "main,security,_internal", "comma-separated indexes to serve")
	flag.StringVar(&cfg.root, "root", "", "bucket root for local shards; empty means remote only")
	flag.StringVar(&cfg.etcd, "etcd", "", "comma-separated etcd endpoints for discovery")
	flag.StringVar(&cfg.token, "auth-token", "", "require this bearer token for search")
	flag.StringVar(&cfg.upstreamTok, "upstream-token", "", "bearer token sent to indexers")
	flag.StringVar(&cfg.logLevel, "log-level", "info", "debug, info, warn or error")
	flag.IntVar(&cfg.maxShard, "max-concurrent-shards", 8, "maximum in-flight shard searches")
	flag.DurationVar(&cfg.shardTimout, "shard-timeout", 30*time.Second, "per-shard deadline")
	flag.BoolVar(&cfg.serveUI, "ui", true, "serve the web UI at /")
	flag.StringVar(&cfg.workspace, "workspace", "./data/workspace.json", "path to the saved searches, alerts and settings store")
	flag.Parse()

	logger, err := applog.NewLogger(os.Stderr, cfg.logLevel)
	if err != nil {
		return err
	}
	logger = applog.WithComponent(logger, "search-head", version)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	endpoints := splitList(cfg.indexers)
	if len(endpoints) == 0 {
		return errors.New("no indexer endpoints configured")
	}

	discovery, localSearcher, err := buildDiscovery(cfg, endpoints, logger)
	if err != nil {
		return err
	}
	searcher := searchhead.Searcher(&searchhead.RemoteSearcher{
		Scheme:   "http",
		Token:    cfg.upstreamTok,
		Fallback: endpoints[0],
	})
	if localSearcher != nil {
		// Local shards are read in-process; the shard's Dir names the bucket,
		// which the local searcher reads directly. A shard with no Dir falls
		// back to the remote path, so one head can serve a mixed deployment.
		searcher = &hybridSearcher{remote: searcher.(*searchhead.RemoteSearcher), local: localSearcher}
	}

	head, err := searchhead.New(searchhead.Config{
		Discovery:     discovery,
		Searcher:      searcher,
		MaxConcurrent: cfg.maxShard,
		ShardTimeout:  cfg.shardTimout,
	})
	if err != nil {
		return err
	}

	status := newStatusCollector(endpoints, cfg.upstreamTok).withLocalRoot(cfg.root)
	mux := http.NewServeMux()
	auth := bearerAuth(cfg.token)

	// The workspace is where analyst-owned objects live. It is opened even
	// when the UI is off, because the API is the product and the UI is one
	// client of it.
	store, err := workspace.Open(cfg.workspace)
	if err != nil {
		return err
	}
	mountWorkspace(mux, store, head, auth, logger)
	go runAlertScheduler(ctx, store, head, logger)
	mux.Handle("/api/v1/search", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleSearch(head, logger, w, r)
	})))
	mux.Handle("/api/v1/parse", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Parsing without running is what the UI's query inspector uses to
		// show the map/reduce split as the user types.
		q := r.URL.Query().Get("q")
		plan, err := spl.Compile(q)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"explain": plan.Explain, "index": plan.Index})
	})))
	mux.Handle("/api/v1/cluster/status", auth(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		st, err := head.ClusterStatus(context.Background())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"head": map[string]any{
				"version": version, "addr": cfg.addr, "role": "search head",
				"upstreams": endpoints, "started": startedAt.UTC().Format(time.RFC3339),
			},
			"indexes": st.Indexes,
			"shards":  st.Shards,
			"docs":    st.Docs,
			"bytes":   st.Bytes,
			"nodes":   status.snapshot(context.Background()),
			"routes":  st.ByNode,
		})
	})))
	mux.Handle("/api/v1/buckets", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The bucket table is the index-management view. It lists what the
		// head can actually search, which is the honest set: a bucket the
		// catalog knows but no node serves is not shown as available.
		index := r.URL.Query().Get("index")
		limit := atoiDefault(r.URL.Query().Get("limit"), 500)
		shards, err := discovery.Shards(r.Context(), index)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		sort.Slice(shards, func(i, j int) bool { return shards[i].MaxMs > shards[j].MaxMs })
		total := len(shards)
		if limit > 0 && len(shards) > limit {
			shards = shards[:limit]
		}
		type bucketRow struct {
			ID       string `json:"id"`
			Index    string `json:"index"`
			Indexer  string `json:"indexer"`
			State    string `json:"state"`
			Docs     uint32 `json:"docs"`
			Bytes    int64  `json:"bytes"`
			MinMs    int64  `json:"min_ms"`
			MaxMs    int64  `json:"max_ms"`
			Searched bool   `json:"searchable"`
		}
		out := make([]bucketRow, 0, len(shards))
		for _, sh := range shards {
			out = append(out, bucketRow{
				ID: sh.ID, Index: sh.Index, Indexer: sh.Indexer, State: sh.State,
				Docs: sh.DocCount, Bytes: sh.Bytes, MinMs: sh.MinMs, MaxMs: sh.MaxMs,
				Searched: sh.Dir != "" || sh.Indexer != "",
			})
		}
		writeJSON(w, http.StatusOK, map[string]any{"buckets": out, "total": total})
	})))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "version": version, "component": "search-head"})
	})
	if cfg.serveUI {
		// The UI is served from the same origin as the API it calls, so the
		// browser needs no CORS configuration and the auth token can live in
		// the page rather than in a cross-site header.
		mux.Handle("/", ui.Handler(ui.Config{
			Version:    version,
			HeadAPI:    "/api/v1",
			ClusterAPI: "/api/v1/cluster",
		}))
	}

	srv := &http.Server{Addr: cfg.addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	errCh := make(chan error, 1)
	go func() {
		logger.Info("search head listening", "addr", cfg.addr, "indexers", endpoints, "ui", cfg.serveUI)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	select {
	case <-ctx.Done():
	case err := <-errCh:
		return err
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

// handleSearch accepts a query by GET (q=) or POST (JSON body).
func handleSearch(head *searchhead.Head, logger *slog.Logger, w http.ResponseWriter, r *http.Request) {
	var req searchhead.SearchRequest
	switch r.Method {
	case http.MethodGet:
		req.Query = r.URL.Query().Get("q")
		req.Index = r.URL.Query().Get("index")
		req.MaxRows = atoiDefault(r.URL.Query().Get("max_rows"), 1000)
		req.Range.EarliestMs = int64(atoiDefault(r.URL.Query().Get("earliest_ms"), 0))
		req.Range.LatestMs = int64(atoiDefault(r.URL.Query().Get("latest_ms"), 0))
	case http.MethodPost:
		body := struct {
			Query      string `json:"q"`
			Index      string `json:"index"`
			EarliestMs int64  `json:"earliest_ms"`
			LatestMs   int64  `json:"latest_ms"`
			MaxRows    int    `json:"max_rows"`
		}{}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request: " + err.Error()})
			return
		}
		req = searchhead.SearchRequest{
			Query: body.Query, Index: body.Index, MaxRows: body.MaxRows,
			Range: searchhead.TimeRange{EarliestMs: body.EarliestMs, LatestMs: body.LatestMs},
		}
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "use GET or POST"})
		return
	}
	if strings.TrimSpace(req.Query) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "q is required"})
		return
	}
	if req.MaxRows <= 0 {
		req.MaxRows = 1000
	}

	plan, planErr := spl.Compile(req.Query)

	started := time.Now()
	res, err := head.Search(r.Context(), req)
	if err != nil {
		// A syntax error is the client's fault and should read like one.
		code := http.StatusInternalServerError
		if strings.HasPrefix(err.Error(), "spl:") {
			code = http.StatusBadRequest
		}
		logger.Warn("search failed", "query", req.Query, "error", err)
		writeJSON(w, code, map[string]any{"error": err.Error()})
		return
	}
	res.ElapsedMs = time.Since(started).Milliseconds()

	// The analysis drives the timeline, the field sidebar and the pattern tab.
	// It is computed from the same rows the response carries, so the numbers
	// cannot disagree with the table below them.
	timeSeries := planErr == nil && plan != nil && plan.Timechart != nil
	analysis := searchhead.Analyse(res.Rows, timeSeries)
	writeJSON(w, http.StatusOK, struct {
		*spl.Result
		Analysis *searchhead.Analysis `json:"analysis"`
	}{Result: res, Analysis: &analysis})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func bearerAuth(token string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if token == "" {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			// A query parameter fallback exists so a browser can load a saved
			// search URL; it is not a substitute for a header on a hostile
			// network, which is why a deployment that cares uses TLS.
			if got == "" {
				got = r.URL.Query().Get("token")
			}
			if got != token {
				writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthenticated"})
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func atoiDefault(s string, def int) int {
	if s == "" {
		return def
	}
	var v int
	if _, err := fmt.Sscanf(s, "%d", &v); err != nil {
		return def
	}
	return v
}

// hybridSearcher reads local buckets in-process and remote ones over HTTP.
type hybridSearcher struct {
	remote *searchhead.RemoteSearcher
	local  *searchhead.LocalSearcher
}

func (h *hybridSearcher) Search(ctx context.Context, shard searchhead.Shard, plan *spl.Plan) (spl.ShardResult, error) {
	if shard.Dir != "" {
		return h.local.Search(ctx, shard, plan)
	}
	return h.remote.Search(ctx, shard, plan)
}

// buildDiscovery returns the shard source and, when a root is configured, a
// local searcher over the same catalog.
func buildDiscovery(cfg config, endpoints []string, logger *slog.Logger) (searchhead.Discovery, *searchhead.LocalSearcher, error) {
	if cfg.root == "" {
		logger.Info("discovery: node granularity from -indexers", "indexers", endpoints)
		return nodeDiscovery{endpoints: endpoints, indexes: splitList(cfg.indexes)}, nil, nil
	}
	// Adopt registers every complete bucket on disk, which is what lets a head
	// started after a restart search history without waiting for an indexer.
	cat := lifecycle.NewMemoryCatalog()
	adopted, err := lifecycle.Adopt(context.Background(), cfg.root, cat)
	if err != nil {
		return nil, nil, fmt.Errorf("adopt local buckets: %w", err)
	}
	// Adoption deliberately does not make a bucket visible (registration and
	// activation are separate so a merge cannot expose a child early), so a
	// head must activate what it adopted. Without this the catalog is
	// populated but every query returns nothing — which is exactly the bug
	// that made the preview show an empty console.
	active := 0
	for _, rec := range cat.All() {
		if rec.ParentOf != "" {
			continue
		}
		if err := cat.AddActive(context.Background(), rec.BucketID); err != nil {
			logger.Warn("activate adopted bucket", "bucket", rec.BucketID, "error", err)
			continue
		}
		active++
	}
	logger.Info("discovery: catalog over local buckets", "root", cfg.root, "adopted", len(adopted), "active", active)
	return searchhead.CatalogDiscovery{Catalog: cat, Endpoint: func(string) string { return "" }}, &searchhead.LocalSearcher{}, nil
}

// nodeDiscovery reports one shard per (indexer, index): the coarse mode used when
// the head does not own the bucket catalog. Each indexer then answers for all of
// its buckets, which is correct but transfers more rows than bucket-granular
// discovery.
type nodeDiscovery struct {
	endpoints []string
	indexes   []string
}

func (n nodeDiscovery) Shards(_ context.Context, index string) ([]searchhead.Shard, error) {
	indexes := n.indexes
	if index != "" {
		indexes = []string{index}
	}
	var out []searchhead.Shard
	for _, endpoint := range n.endpoints {
		for _, idx := range indexes {
			out = append(out, searchhead.Shard{
				ID:      endpoint + "/" + idx,
				Indexer: endpoint,
				Index:   idx,
				// No Bucket: the indexer resolves its own buckets.
			})
		}
	}
	return out, nil
}
