// Command sable-indexer is the storage and search-side ingest process.
//
// It owns HOT buckets: a gateway (or, in a single-node deployment, the HTTP
// endpoint on this same process) hands it batches, it runs them through the
// pipeline, and it appends the result to the bucket that owns the events' time
// partition. Every append is guarded by a bucket lease, so at most one indexer
// can write a given bucket.
//
// It also runs the lifecycle jobs: tiering, merge, split, retention, upload and
// gc. Those are the same Scheduler the cluster uses, because a job that is safe
// on three nodes is safe on one.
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
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/sable-oss/sable/internal/applog"
	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/lifecycle"
	"github.com/sable-oss/sable/internal/bucket/writer"
	"github.com/sable-oss/sable/internal/cluster/jobs"
	"github.com/sable-oss/sable/internal/cluster/lease"
	"github.com/sable-oss/sable/internal/ingest/pipeline"
	"github.com/sable-oss/sable/internal/ingest/wire"
)

// config is the indexer's configuration. Values come from flags so the binary
// needs no config file to be useful.
type config struct {
	addr        string
	root        string
	index       string
	tenant      string
	host        string
	partitionMs int64
	maxSealMs   int64
	maxSealDocs int
	logLevel    string
	// authToken, when set, is required in the Authorization header. It is the
	// shared-secret path for a single-node deployment; a cluster uses the
	// gateway's per-forwarder tokens instead.
	authToken string
	// etcd endpoints. Empty means single-node: leases are local and always
	// granted, which is safe only when exactly one indexer runs.
	etcdEndpoints string
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "sable-indexer: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", "0.0.0.0:9100", "HTTP listen address")
	flag.StringVar(&cfg.root, "root", "./data", "bucket root directory")
	flag.StringVar(&cfg.index, "index", "main", "default index for events that do not name one")
	flag.StringVar(&cfg.tenant, "tenant", "t_default", "tenant id recorded in manifests")
	flag.StringVar(&cfg.host, "host", hostname(), "identity in _internal events")
	flag.Int64Var(&cfg.partitionMs, "partition-ms", 3_600_000, "HOT bucket time partition width")
	flag.Int64Var(&cfg.maxSealMs, "max-hot-ms", int64((15*time.Minute)/time.Millisecond), "seal a HOT bucket after this age")
	flag.IntVar(&cfg.maxSealDocs, "max-hot-docs", 1_000_000, "seal a HOT bucket after this many docs")
	flag.StringVar(&cfg.logLevel, "log-level", "info", "debug, info, warn or error")
	flag.StringVar(&cfg.authToken, "auth-token", "", "require this bearer token (single-node deployments)")
	flag.StringVar(&cfg.etcdEndpoints, "etcd", "", "comma-separated etcd endpoints; empty means single-node")
	flag.Parse()

	logger, err := applog.NewLogger(os.Stderr, cfg.logLevel)
	if err != nil {
		return err
	}
	logger = applog.WithComponent(logger, "indexer", version)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := os.MkdirAll(cfg.root, 0o755); err != nil {
		return fmt.Errorf("create root: %w", err)
	}

	cat := lifecycle.NewMemoryCatalog()

	// Section 9's startup step: adopt buckets that were sealed but never
	// registered because the process died between the two.
	adopted, err := lifecycle.Adopt(ctx, cfg.root, cat)
	if err != nil {
		return fmt.Errorf("adopt: %w", err)
	}
	if len(adopted) > 0 {
		logger.Info("adopted unregistered buckets", "count", len(adopted))
	}

	leases, closeLeases, err := buildLeases(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer closeLeases()

	ix := &indexer{
		cfg:    cfg,
		cat:    cat,
		logger: logger,
		leases: leases,
		hot:    make(map[string]*hotBucket),
		proc:   newProcessor(logger),
	}
	emitter, err := applog.NewAsyncEmitter(applog.AsyncConfig{
		Logger: logger,
		Sink:   ix.internalSink,
	})
	if err != nil {
		return err
	}
	ix.emitter = emitter
	defer emitter.Close()
	if err := ix.recoverOpenBuckets(ctx); err != nil {
		return err
	}

	sched, err := ix.scheduleJobs(ctx)
	if err != nil {
		return err
	}
	defer sched.Stop()

	mux := http.NewServeMux()
	mux.Handle("/v1/ingest", ix.auth(http.HandlerFunc(ix.handleIngest)))
	mux.Handle("/healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ix.health())
	}))
	mux.Handle("/stats", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ix.stats())
	}))
	// The shard-search endpoint is the map half of a distributed query. It
	// shares the bearer token because it exposes the tenant's data.
	ix.mountSearch(mux)

	srv := &http.Server{
		Addr:              cfg.addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		logger.Info("indexer listening", "addr", cfg.addr, "root", cfg.root)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		return err
	}

	logger.Info("draining")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	// Sealing the HOT buckets on the way out is what turns a restart into a
	// clean handover: the next process finds sealed, registered buckets rather
	// than a journal it has to recover.
	ix.sealAll(shutdownCtx)
	return nil
}

const version = "0.3.0"

// indexer owns the HOT buckets for one node.
type indexer struct {
	cfg     config
	cat     lifecycle.Catalog
	emitter *applog.AsyncEmitter
	logger  *slog.Logger
	leases  leaseManager
	proc    *pipeline.Processor

	mu  sync.Mutex
	hot map[string]*hotBucket
	// sealing serialises seal-vs-append for a bucket key without holding the
	// map lock during the (slow) seal.
	sealing sync.Map

	accepted atomic.Uint64
	rejected atomic.Uint64
	docs     atomic.Uint64
}

// leaseManager is the subset of lease.Manager the indexer uses. An interface so
// the single-node path can substitute a local implementation.
type leaseManager interface {
	Acquire(ctx context.Context, bucketID string) error
	Writable(bucketID string) error
	Release(ctx context.Context, bucketID string) error
	Held() []string
}

// hotBucket is an open writer plus the bookkeeping that decides when to seal it.
type hotBucket struct {
	id        string
	dir       string
	w         *writer.Hot
	openedAt  time.Time
	docs      uint32
	sealed    bool
	partition int64
	mu        sync.Mutex
}

// bucketKey derives the partition key for an event time.
func (ix *indexer) bucketKey(index string, tsMs int64) (id string, partition int64) {
	p := tsMs / ix.cfg.partitionMs * ix.cfg.partitionMs
	label := time.UnixMilli(p).UTC().Format("20060102T150405Z")
	return fmt.Sprintf("b_%s_%s", sanitizeIndex(index), label), p
}

func sanitizeIndex(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

// recoverOpenBuckets finds unsealed journals left by a crash and recovers them.
//
// A crash mid-append leaves a journal whose tail may be torn. The writer's
// recovery truncates to the last valid block, which is why this reopens rather
// than deleting: the truncated prefix is still the tenant's data.
func (ix *indexer) recoverOpenBuckets(ctx context.Context) error {
	hotRoot := filepath.Join(ix.cfg.root, ix.cfg.index, "hot")
	entries, err := os.ReadDir(hotRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, e := range entries {
		if !e.IsDir() || strings.HasSuffix(e.Name(), ".tmp") {
			continue
		}
		dir := filepath.Join(hotRoot, e.Name())
		if _, err := os.Stat(filepath.Join(dir, "manifest.json")); err == nil {
			continue // already sealed
		}
		id := e.Name()
		if err := ix.leases.Acquire(ctx, id); err != nil && !errors.Is(err, lease.ErrHeld) {
			// Cannot take the lease: another node owns this bucket now, and
			// reopening the journal would race it.
			ix.logger.Warn("could not re-acquire HOT bucket", "bucket", id, "error", err)
			continue
		}
		w, err := writer.Open(writer.Options{
			Dir: dir, BucketID: id, Index: ix.cfg.index, Tenant: ix.cfg.tenant, SyncEnabled: true,
		})
		if err != nil {
			ix.logger.Error("reopen HOT bucket", "bucket", id, "error", err)
			continue
		}
		st := w.Stats()
		ix.mu.Lock()
		ix.hot[id] = &hotBucket{
			id: id, dir: dir, w: w, openedAt: time.Now(),
			docs: st.NextDoc,
		}
		ix.mu.Unlock()
		ix.logger.Info("recovered HOT bucket", "bucket", id, "docs", st.NextDoc)
	}
	return nil
}

// handleIngest accepts a batch from a gateway or a forwarder.
//
// The body is the forwarder's envelope, exactly as the gateway decodes it, so the
// same wire format reaches the indexer whether or not a gateway is present.
func (ix *indexer) handleIngest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// The index may come from a header or from the query string; the header wins
	// so a gateway can route without rewriting the body.
	index := r.Header.Get("X-Sable-Index")
	if index == "" {
		index = r.URL.Query().Get("index")
	}
	if index == "" {
		index = ix.cfg.index
	}
	body, err := readLimited(r.Body, wire.MaxFrameBytes)
	if err != nil {
		ix.rejected.Add(1)
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": err.Error()})
		return
	}
	events, err := wire.DecodeFrame(body)
	if err != nil {
		ix.rejected.Add(1)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := ix.ingest(r.Context(), index, events); err != nil {
		ix.rejected.Add(1)
		if errors.Is(err, lease.ErrLost) || errors.Is(err, lease.ErrHeld) {
			// The caller should retry against the node that owns the bucket.
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	ix.accepted.Add(1)
	ix.docs.Add(uint64(len(events)))
	writeJSON(w, http.StatusOK, map[string]int{"accepted": len(events)})
}

// ingest runs events through the pipeline and appends them to their buckets.
//
// Events are grouped by partition before appending: a batch that spans a
// partition boundary must become two appends, or the bucket's time range would
// lie and every query pruning on it would be wrong.
func (ix *indexer) ingest(ctx context.Context, index string, events []wire.Event) error {
	if len(events) == 0 {
		return nil
	}
	// The pipeline owns timestamp extraction, field extraction and transforms,
	// so the indexer applies exactly the same rules whether the bytes arrived
	// through a gateway or straight from a forwarder.
	var parsed []pipeline.Event
	for _, e := range events {
		out, _, err := ix.proc.Process(pipeline.Ingest{
			TimeMs:     e.TimeMs,
			Host:       e.Host,
			Source:     e.Source,
			Sourcetype: e.Sourcetype,
			Raw:        e.Raw,
		})
		if err != nil {
			return fmt.Errorf("pipeline: %w", err)
		}
		parsed = append(parsed, out...)
	}

	byBucket := make(map[string][]journal.RawEvent)
	for _, p := range parsed {
		id, _ := ix.bucketKey(index, p.TimeMs)
		byBucket[id] = append(byBucket[id], journal.RawEvent{
			TsMs:        p.TimeMs,
			IndexTimeMs: p.IndexTimeMs,
			Host:        p.Host,
			Source:      p.Source,
			Sourcetype:  p.Sourcetype,
			Raw:         p.Raw,
		})
	}
	// Deterministic order keeps a retried batch's append order stable.
	ids := make([]string, 0, len(byBucket))
	for id := range byBucket {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	for _, id := range ids {
		if err := ix.appendTo(ctx, id, index, byBucket[id]); err != nil {
			return err
		}
	}
	return nil
}

// appendTo writes one partition's events to its HOT bucket, acquiring the lease
// on first use.
func (ix *indexer) appendTo(ctx context.Context, bucketID, index string, evs []journal.RawEvent) error {
	hb, err := ix.hotFor(ctx, bucketID, index)
	if err != nil {
		return err
	}
	// Check the lease on every append. A lease can expire between heartbeats,
	// and appending after that is how two writers corrupt one bucket. The check
	// uses the bucket's own id, which can differ from the partition-derived
	// candidate when the base bucket had already sealed.
	if err := ix.leases.Writable(hb.id); err != nil {
		return fmt.Errorf("bucket %s: %w", hb.id, err)
	}

	hb.mu.Lock()
	defer hb.mu.Unlock()
	if hb.sealed {
		return fmt.Errorf("bucket %s is sealed", bucketID)
	}
	if err := hb.w.Append(evs); err != nil {
		return fmt.Errorf("append to %s: %w", bucketID, err)
	}
	hb.docs += uint32(len(evs))

	// Seal inline once the bucket is big or old enough. Doing it on the append
	// path bounds the amount a crash can lose and keeps query latency flat,
	// because a bucket that has just rolled over is immediately searchable.
	if hb.docs >= uint32(ix.cfg.maxSealDocs) || time.Since(hb.openedAt) >= time.Duration(ix.cfg.maxSealMs)*time.Millisecond {
		if err := ix.sealLocked(ctx, hb); err != nil {
			return err
		}
	}
	return nil
}

// hotFor returns the open bucket, opening it (and taking its lease) if needed.
func (ix *indexer) hotFor(ctx context.Context, bucketID, index string) (*hotBucket, error) {
	ix.mu.Lock()
	if hb, ok := ix.hot[bucketID]; ok {
		ix.mu.Unlock()
		return hb, nil
	}
	ix.mu.Unlock()

	// Serialise simultaneous opens of the same bucket so only one writer is
	// created and only one lease is requested.
	actual, loaded := ix.sealing.LoadOrStore(bucketID, make(chan struct{}))
	ch := actual.(chan struct{})
	if loaded {
		<-ch
		// The winner may have rolled the id to a suffix because the base
		// partition was already sealed, so look for the rollover too.
		if hb := ix.lookupHot(bucketID); hb != nil {
			return hb, nil
		}
		return nil, fmt.Errorf("bucket %s failed to open", bucketID)
	}
	defer func() {
		ix.sealing.Delete(bucketID)
		close(ch)
	}()

	// bucketKey derives a stable id from the partition timestamp, so a
	// late-arriving event in a partition whose bucket has already sealed would
	// otherwise reopen a directory that holds a manifest. Rolling to a
	// suffixed id keeps the data and preserves the "one writer per id" rule.
	base := bucketID
	bucketID, dir := ix.freeBucketID(index, base)
	// The lease is taken on the id actually being written, not on the
	// partition-derived candidate, or a rolled bucket would be unguarded.
	if err := ix.leases.Acquire(ctx, bucketID); err != nil {
		return nil, fmt.Errorf("lease %s: %w", bucketID, err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		_ = ix.leases.Release(ctx, bucketID)
		return nil, err
	}
	w, err := writer.Open(writer.Options{
		Dir: dir, BucketID: bucketID, Index: index, Tenant: ix.cfg.tenant, SyncEnabled: true,
	})
	if err != nil {
		_ = ix.leases.Release(ctx, bucketID)
		return nil, err
	}
	hb := &hotBucket{id: bucketID, dir: dir, w: w, openedAt: time.Now()}
	ix.mu.Lock()
	ix.hot[bucketID] = hb
	ix.mu.Unlock()
	ix.logger.Info("opened HOT bucket", "bucket", bucketID, "dir", dir)
	return hb, nil
}

// lookupHot finds an open bucket by its partition-derived id, accepting a
// rollover suffix if the base partition had already been sealed.
func (ix *indexer) lookupHot(base string) *hotBucket {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if hb, ok := ix.hot[base]; ok {
		return hb
	}
	prefix := base + "_"
	var best *hotBucket
	for id, hb := range ix.hot {
		if strings.HasPrefix(id, prefix) {
			// Deterministic pick so two waiters do not disagree.
			if best == nil || id < best.id {
				best = hb
			}
		}
	}
	return best
}

// freeBucketID returns an id and directory that do not yet hold a sealed
// manifest.
//
// The first candidate is the partition-derived id. If that directory is already
// sealed, the second is <id>_2, then _3, and so on. The scan is bounded because a
// partition with thousands of rolled buckets means the caller's partition width
// is too narrow, and looping forever would turn that into a hang.
func (ix *indexer) freeBucketID(index, base string) (string, string) {
	hotRoot := filepath.Join(ix.cfg.root, index, "hot")
	for i := 1; i <= 1024; i++ {
		id := base
		if i > 1 {
			id = fmt.Sprintf("%s_%d", base, i)
		}
		dir := filepath.Join(hotRoot, id)
		if _, err := os.Stat(filepath.Join(dir, "manifest.json")); err != nil {
			return id, dir
		}
	}
	// Fall back to a time-unique id rather than reusing a sealed directory.
	id := fmt.Sprintf("%s_r%d", base, time.Now().UnixNano())
	return id, filepath.Join(hotRoot, id)
}

// sealLocked seals a bucket and registers it. The caller holds hb.mu.
func (ix *indexer) sealLocked(ctx context.Context, hb *hotBucket) error {
	res, err := hb.w.Seal(writer.SealOptions{Sync: true})
	if err != nil {
		return fmt.Errorf("seal %s: %w", hb.id, err)
	}
	hb.sealed = true
	mf := res.Manifest
	rec := lifecycle.Record{
		BucketID:    mf.BucketID,
		TenantID:    mf.TenantID,
		Index:       mf.Index,
		State:       mf.State,
		Dir:         hb.dir,
		ContentHash: mf.ContentHash,
		MinMs:       mf.TimeRange.MinMs,
		MaxMs:       mf.TimeRange.MaxMs,
		DocCount:    mf.DocCount,
		StoredBytes: mf.StoredBytes,
		SealedAt:    parseSealTime(mf.SealedAt),
	}
	if err := ix.cat.Register(ctx, rec); err != nil {
		return fmt.Errorf("register %s: %w", hb.id, err)
	}
	if err := ix.cat.AddActive(ctx, mf.BucketID); err != nil {
		return fmt.Errorf("activate %s: %w", hb.id, err)
	}
	// The lease is released only after the catalog knows the bucket, so another
	// node cannot start writing the same id in the window between the two.
	if err := ix.leases.Release(ctx, hb.id); err != nil {
		ix.logger.Warn("release lease after seal", "bucket", hb.id, "error", err)
	}
	ix.mu.Lock()
	delete(ix.hot, hb.id)
	ix.mu.Unlock()

	ix.emitter.Emit(ctx, applog.BucketEvent(
		ix.cfg.host, hb.id, lifecycle.StateHot, lifecycle.StateWarm,
		mf.StoredBytes, int(mf.DocCount), "sealed",
	))
	ix.logger.Info("sealed bucket", "bucket", hb.id, "docs", mf.DocCount, "bytes", mf.StoredBytes)
	return nil
}

func parseSealTime(s string) time.Time {
	t, err := time.Parse("2006-01-02T15:04:05.000Z", s)
	if err != nil {
		return time.Now().UTC()
	}
	return t
}

// sealAll seals every open bucket at shutdown.
func (ix *indexer) sealAll(ctx context.Context) {
	ix.mu.Lock()
	open := make([]*hotBucket, 0, len(ix.hot))
	for _, hb := range ix.hot {
		open = append(open, hb)
	}
	ix.mu.Unlock()
	for _, hb := range open {
		hb.mu.Lock()
		if !hb.sealed {
			if err := ix.sealLocked(ctx, hb); err != nil {
				ix.logger.Error("seal on shutdown", "bucket", hb.id, "error", err)
			}
		}
		hb.mu.Unlock()
	}
}

// scheduleJobs registers the lifecycle jobs.
func (ix *indexer) scheduleJobs(ctx context.Context) (*jobs.Scheduler, error) {
	s := jobs.NewScheduler(ix.logger)
	s.DrainTimeout = 20 * time.Second

	merger := &lifecycle.Merger{Catalog: ix.cat, Root: ix.cfg.root, Logger: ix.logger}
	tierPolicy := lifecycle.DefaultTierPolicy()
	retention := lifecycle.DefaultRetentionPolicy()

	err := s.Add(jobs.Func{JobName: "tiering", Fn: func(ctx context.Context) error {
		records := ix.records(ctx)
		for _, a := range lifecycle.PlanTiering(records, tierPolicy, time.Now()) {
			if err := ix.cat.SetState(ctx, a.BucketID, a.From, a.To); err != nil {
				return fmt.Errorf("tier %s: %w", a.BucketID, err)
			}
			ix.emitter.Emit(ctx, applog.BucketEvent(
				ix.cfg.host, a.BucketID, a.From, a.To, 0, 0, a.Reason))
		}
		return nil
	}}, jobs.Schedule{Every: 5 * time.Minute})
	if err != nil {
		return nil, err
	}

	err = s.Add(jobs.Func{JobName: "merge", Fn: func(ctx context.Context) error {
		// Merge the oldest warm buckets of the index once there are more than
		// the compaction threshold.
		records := ix.records(ctx)
		var warm []lifecycle.Record
		for _, r := range records {
			if r.State == lifecycle.StateWarm && r.ParentOf == "" {
				warm = append(warm, r)
			}
		}
		if len(warm) <= 32 {
			return nil
		}
		sort.Slice(warm, func(i, j int) bool { return warm[i].SealedAt.Before(warm[j].SealedAt) })
		n := len(warm) - 32
		if n < 2 {
			return nil
		}
		if n > 40 {
			n = 40
		}
		ids := make([]string, 0, n)
		for _, r := range warm[:n] {
			ids = append(ids, r.BucketID)
		}
		_, err := merger.Merge(ctx, ids, lifecycle.MergeOptions{})
		return err
	}}, jobs.Schedule{Every: 30 * time.Minute})
	if err != nil {
		return nil, err
	}

	err = s.Add(jobs.Func{JobName: "retention", Fn: func(ctx context.Context) error {
		records := ix.records(ctx)
		for _, a := range lifecycle.PlanRetention(records, retention, time.Now()) {
			if _, err := lifecycle.CollectBuckets(ctx, lifecycle.GCConfig{
				Root: ix.cfg.root, Catalog: ix.cat, SupersedeGrace: retention.GraceAfterSupersede,
			}, []string{a.BucketID}); err != nil {
				return fmt.Errorf("retention %s: %w", a.BucketID, err)
			}
		}
		return nil
	}}, jobs.Schedule{Every: 15 * time.Minute})
	if err != nil {
		return nil, err
	}

	err = s.Add(jobs.Func{JobName: "gc", Fn: func(ctx context.Context) error {
		res, err := lifecycle.Collect(ctx, lifecycle.GCConfig{Root: ix.cfg.root, Catalog: ix.cat})
		if err != nil {
			return err
		}
		if len(res.RemovedStaging) > 0 {
			ix.logger.Info("gc removed staging directories", "count", len(res.RemovedStaging))
		}
		return nil
	}}, jobs.Schedule{Every: 10 * time.Minute})
	if err != nil {
		return nil, err
	}

	if err := s.Start(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// records returns every catalog record. The in-memory catalog can enumerate; the
// SQL one would use a query here.
func (ix *indexer) records(ctx context.Context) []lifecycle.Record {
	if mc, ok := ix.cat.(*lifecycle.MemoryCatalog); ok {
		return mc.All()
	}
	return nil
}

// health is the readiness payload.
func (ix *indexer) health() map[string]any {
	ix.mu.Lock()
	open := len(ix.hot)
	ix.mu.Unlock()
	return map[string]any{
		"status":         "ok",
		"open_buckets":   open,
		"accepted":       ix.accepted.Load(),
		"rejected":       ix.rejected.Load(),
		"docs":           ix.docs.Load(),
		"internal_drops": ix.emitter.Dropped(),
		"held_buckets":   len(ix.leases.Held()),
		"version":        version,
	}
}

// stats exposes the counters a dashboard charts.
func (ix *indexer) stats() map[string]any {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	buckets := make([]map[string]any, 0, len(ix.hot))
	for _, hb := range ix.hot {
		hb.mu.Lock()
		buckets = append(buckets, map[string]any{
			"bucket_id": hb.id, "docs": hb.docs, "age_ms": time.Since(hb.openedAt).Milliseconds(),
		})
		hb.mu.Unlock()
	}
	return map[string]any{
		"accepted": ix.accepted.Load(),
		"rejected": ix.rejected.Load(),
		"docs":     ix.docs.Load(),
		"open":     buckets,
	}
}

// auth requires the bearer token when one is configured.
func (ix *indexer) auth(next http.Handler) http.Handler {
	if ix.cfg.authToken == "" {
		return next
	}
	want := ix.cfg.authToken
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtleCompare(got, want) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// subtleCompare is a constant-time string compare. It lives here rather than
// importing crypto/subtle so the length check is explicit.
func subtleCompare(a, b string) int {
	if len(a) != len(b) {
		return 0
	}
	var v byte
	for i := 0; i < len(a); i++ {
		v |= a[i] ^ b[i]
	}
	if v == 0 {
		return 1
	}
	return 0
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func readLimited(r interface{ Read([]byte) (int, error) }, max int) ([]byte, error) {
	buf := make([]byte, 0, 64<<10)
	tmp := make([]byte, 64<<10)
	for {
		n, err := r.Read(tmp)
		if n > 0 {
			if len(buf)+n > max {
				return nil, fmt.Errorf("body exceeds %d bytes", max)
			}
			buf = append(buf, tmp[:n]...)
		}
		if err != nil {
			if err.Error() == "EOF" {
				return buf, nil
			}
			return buf, nil
		}
	}
}

func nowMs() int64 { return time.Now().UnixMilli() }

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "indexer"
	}
	return h
}

// buildLeases returns a lease manager: etcd-backed when endpoints are given, and
// a local one otherwise.
func buildLeases(ctx context.Context, cfg config, logger *slog.Logger) (leaseManager, func(), error) {
	if cfg.etcdEndpoints == "" {
		logger.Warn("running single-node: bucket leases are local only")
		return newLocalLeases(), func() {}, nil
	}
	eps := strings.Split(cfg.etcdEndpoints, ",")
	for i := range eps {
		eps[i] = strings.TrimSpace(eps[i])
	}
	cli, err := etcdDial(ctx, eps)
	if err != nil {
		return nil, nil, err
	}
	m, err := lease.New(lease.Config{KV: cli})
	if err != nil {
		_ = cli.Close()
		return nil, nil, err
	}
	// Keep renewing so a healthy node does not lose its buckets to its own TTL.
	hbCtx, cancel := context.WithCancel(ctx)
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-t.C:
				if err := m.Renew(hbCtx); err != nil {
					logger.Warn("lease renewal failed", "error", err)
				}
			}
		}
	}()
	return m, func() {
		cancel()
		_ = m.Close(context.Background())
		_ = cli.Close()
	}, nil
}

// localLeases is the single-node lease manager: every acquire succeeds, and a
// writable check always passes. That is only safe with exactly one indexer, which
// is why the binary says so at startup.
type localLeases struct {
	mu   sync.Mutex
	held map[string]struct{}
}

func newLocalLeases() *localLeases {
	return &localLeases{held: make(map[string]struct{})}
}

func (l *localLeases) Acquire(_ context.Context, id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held[id] = struct{}{}
	return nil
}

func (l *localLeases) Writable(id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.held[id]; !ok {
		return lease.ErrLost
	}
	return nil
}

func (l *localLeases) Release(_ context.Context, id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.held, id)
	return nil
}

func (l *localLeases) Held() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.held))
	for id := range l.held {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// newProcessor builds the pipeline with the default stream config. A deployment
// with props.conf loads them here; the default config already handles line
// framing, JSON, syslog and the shared timestamp table.
func newProcessor(logger *slog.Logger) *pipeline.Processor {
	set, err := pipeline.NewConfigSet(pipeline.StreamConfig{Limits: pipeline.DefaultLimits}, nil)
	if err != nil {
		// The default config is compiled at startup and cannot fail; if it ever
		// does, continuing with no pipeline would silently drop every event.
		panic(fmt.Sprintf("pipeline: default config is invalid: %v", err))
	}
	return pipeline.NewProcessor(set, time.Now)
}
