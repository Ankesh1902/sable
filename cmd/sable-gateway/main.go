// Command sable-gateway is the ingest front end.
//
// It accepts the forwarder's wire format over HTTP, authenticates the forwarder,
// enforces the tenant's rate budget, routes the batch to the indexer that owns the
// target shard, and returns an ack the forwarder can act on. It never touches a
// bucket: storage and lifecycle belong to the indexer.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sable-oss/sable/internal/applog"
	"github.com/sable-oss/sable/internal/ingest/gateway"
	"github.com/sable-oss/sable/internal/ingest/pipeline"
	"github.com/sable-oss/sable/internal/ingest/wire"
)

const version = "0.3.0"

type config struct {
	addr          string
	indexers      string
	indexes       string
	rf            int
	sf            int
	tenantRate    float64
	tenantBurst   float64
	fwdBurst      float64
	logLevel      string
	certFile      string
	keyFile       string
	clientCAFile  string
	requireMTLS   bool
	maxStreams    int
	drainGrace    time.Duration
	upstreamTLS   bool
	upstreamToken string
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "sable-gateway: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", "0.0.0.0:9000", "HTTP listen address")
	flag.StringVar(&cfg.indexers, "indexers", "127.0.0.1:9100", "comma-separated indexer endpoints")
	flag.StringVar(&cfg.indexes, "indexes", "main,security,_internal", "comma-separated indexes to serve")
	flag.IntVar(&cfg.rf, "rf", 1, "replication factor recorded in the shard map")
	flag.IntVar(&cfg.sf, "sf", 1, "search factor recorded in the shard map")
	flag.Float64Var(&cfg.tenantRate, "tenant-rate", 200_000, "per-tenant events per second")
	flag.Float64Var(&cfg.tenantBurst, "tenant-burst", 400_000, "per-tenant burst in events")
	flag.Float64Var(&cfg.fwdBurst, "forwarder-burst", 20_000, "per-forwarder burst in events")
	flag.StringVar(&cfg.logLevel, "log-level", "info", "debug, info, warn or error")
	flag.StringVar(&cfg.certFile, "tls-cert", "", "server certificate (enables TLS)")
	flag.StringVar(&cfg.keyFile, "tls-key", "", "server key")
	flag.StringVar(&cfg.clientCAFile, "client-ca", "", "CA bundle for forwarder client certs")
	flag.BoolVar(&cfg.requireMTLS, "require-mtls", false, "require a verified forwarder client certificate")
	flag.IntVar(&cfg.maxStreams, "max-streams", 4000, "maximum concurrent ingest requests")
	flag.DurationVar(&cfg.drainGrace, "drain-grace", 20*time.Second, "how long to drain on shutdown")
	flag.BoolVar(&cfg.upstreamTLS, "upstream-tls", false, "use https to indexers")
	flag.StringVar(&cfg.upstreamToken, "upstream-token", "", "bearer token sent to indexers")
	flag.Parse()

	logger, err := applog.NewLogger(os.Stderr, cfg.logLevel)
	if err != nil {
		return err
	}
	logger = applog.WithComponent(logger, "gateway", version)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.sf > cfg.rf {
		return fmt.Errorf("sf %d exceeds rf %d", cfg.sf, cfg.rf)
	}

	router := gateway.NewRouter()
	endpoints := splitList(cfg.indexers)
	if len(endpoints) == 0 {
		return errors.New("no indexer endpoints configured")
	}
	// One shard per index on a small deployment. A larger one registers shards
	// from the cluster manager's placement; the gateway only needs the map.
	for _, idx := range splitList(cfg.indexes) {
		if err := router.SetShards(idx, []gateway.Shard{{
			Index:     idx,
			ID:        0,
			Primaries: endpoints,
			RF:        cfg.rf,
			SF:        cfg.sf,
		}}); err != nil {
			return err
		}
	}

	limiter, err := gateway.NewLimiter(gateway.LimiterConfig{
		TenantRate: cfg.tenantRate, TenantBurst: cfg.tenantBurst, FwdBurst: cfg.fwdBurst,
	})
	if err != nil {
		return err
	}

	auth := gateway.NewMemoryAuthenticator()
	// The demo and single-node path accept one shared token per tenant. A
	// cluster loads the same records from PostgreSQL.
	if tok := os.Getenv("SABLE_FORWARDER_TOKEN"); tok != "" {
		indexes := splitList(cfg.indexes)
		if err := auth.Add(tok, gateway.Token{
			ForwarderID: "fwd-local",
			TenantID:    "t_default",
			Indexes:     indexes,
			RateLimit:   cfg.tenantRate,
		}); err != nil {
			return err
		}
		logger.Info("registered forwarder token from SABLE_FORWARDER_TOKEN", "indexes", indexes)
	} else {
		logger.Warn("no SABLE_FORWARDER_TOKEN set: every ingest will be rejected")
	}

	up := &httpUpstream{
		client:   &http.Client{Timeout: 30 * time.Second},
		scheme:   "http",
		token:    cfg.upstreamToken,
		fallback: endpoints[0],
	}
	if cfg.upstreamTLS {
		up.scheme = "https"
	}

	emitter, err := applog.NewAsyncEmitter(applog.AsyncConfig{
		Logger: logger,
		Sink:   internalSink(up),
	})
	if err != nil {
		return err
	}
	defer emitter.Close()

	srv, err := gateway.NewServer(gateway.Config{
		Host:                 hostname(),
		Auth:                 auth,
		Router:               router,
		Limiter:              limiter,
		Upstream:             up,
		Emitter:              emitter,
		Logger:               logger,
		MaxConcurrentStreams: cfg.maxStreams,
	})
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/ingest", func(w http.ResponseWriter, r *http.Request) {
		handleIngest(srv, logger, w, r)
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "version": version})
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, _ *http.Request) {
		st := srv.Stats()
		writeJSON(w, http.StatusOK, map[string]any{
			"accepted_batches": st.Accepted,
			"rejected_batches": st.Rejected,
			"forwarded_events": st.Forwarded,
			"active_streams":   st.Streams,
			"indexes":          router.Indexes(),
		})
	})

	httpSrv := &http.Server{
		Addr:              cfg.addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	if cfg.certFile != "" {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if cfg.clientCAFile != "" {
			pool, err := loadCA(cfg.clientCAFile)
			if err != nil {
				return err
			}
			tlsCfg.ClientCAs = pool
			if cfg.requireMTLS {
				tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
			} else {
				tlsCfg.ClientAuth = tls.VerifyClientCertIfGiven
			}
		} else if cfg.requireMTLS {
			// Requiring a client certificate without a CA to verify it against
			// accepts nothing, which is a configuration error worth failing on
			// rather than an outage that looks like a forwarder bug.
			return errors.New("-require-mtls needs -client-ca")
		}
		httpSrv.TLSConfig = tlsCfg
	} else if cfg.requireMTLS {
		return errors.New("-require-mtls needs -tls-cert and -tls-key")
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("gateway listening", "addr", cfg.addr, "indexers", endpoints, "tls", cfg.certFile != "")
		var err error
		if cfg.certFile != "" {
			err = httpSrv.ListenAndServeTLS(cfg.certFile, cfg.keyFile)
		} else {
			err = httpSrv.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		return err
	}

	logger.Info("draining", "grace", cfg.drainGrace)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.drainGrace)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("shutdown", "error", err)
	}
	return nil
}

// handleIngest adapts one HTTP request to Server.Admit.
func handleIngest(srv *gateway.Server, logger *slog.Logger, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	release, err := srv.AcquireStream()
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	defer release()

	body, err := io.ReadAll(io.LimitReader(r.Body, int64(wire.MaxFrameBytes)+1024))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	index := r.Header.Get("X-Sable-Index")
	if index == "" {
		index = r.URL.Query().Get("index")
	}

	// The forwarder's per-record partition width is carried in a header when the
	// gateway's shard map is coarser than the index's partitions.
	var partitionMs int64
	if v := r.Header.Get("X-Sable-Partition-Ms"); v != "" {
		_, _ = fmt.Sscanf(v, "%d", &partitionMs)
	}

	resp, err := srv.Admit(r.Context(), gateway.IngestRequest{
		Token: token, Index: index, PartitionMs: partitionMs,
		Frame: body, ReceivedAt: time.Now(),
	})
	if err != nil {
		outcome, wait := gateway.Classify(err)
		code := http.StatusInternalServerError
		switch outcome {
		case gateway.OutcomeHalt:
			code = http.StatusBadRequest
		case gateway.OutcomeThrottle:
			code = http.StatusTooManyRequests
			if wait > 0 {
				w.Header().Set("Retry-After", fmt.Sprintf("%.3f", wait.Seconds()))
			}
		case gateway.OutcomeUnavailable:
			code = http.StatusServiceUnavailable
			if wait > 0 {
				w.Header().Set("Retry-After", fmt.Sprintf("%.3f", wait.Seconds()))
			}
		case gateway.OutcomeRetry:
			code = http.StatusServiceUnavailable
		}
		if outcome == gateway.OutcomeHalt {
			logger.Warn("ingest rejected", "code", code, "error", err)
		}
		writeJSON(w, code, map[string]any{"error": err.Error(), "retry": outcome != gateway.OutcomeHalt})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"accepted": resp.Accepted, "events": resp.Events, "ack_ms": resp.ACKMs,
	})
}

// httpUpstream forwards a decoded batch to an indexer over HTTP.
type httpUpstream struct {
	client *http.Client
	scheme string
	token  string
	// fallback is the endpoint used when a caller does not name one. The
	// _internal sink is such a caller: telemetry does not have a shard, and
	// routing it through the same node that serves data would make gateway
	// charts disappear exactly when a data shard is unavailable.
	fallback string
}

// Forward implements gateway.Upstream by re-encoding the events into the
// forwarder wire format. The indexer decodes them with the same code path it uses
// for a direct forwarder connection.
func (u *httpUpstream) Forward(ctx context.Context, endpoint, index string, events []pipeline.Event) error {
	wireEvents := make([]wire.Event, len(events))
	for i, e := range events {
		wireEvents[i] = wire.Event{
			TimeMs:     e.TimeMs,
			Host:       e.Host,
			Source:     e.Source,
			Sourcetype: e.Sourcetype,
			Raw:        e.Raw,
		}
	}
	if endpoint == "" {
		endpoint = u.fallback
	}
	frame, err := wire.EncodeFrame(wireEvents)
	if err != nil {
		return err
	}
	body := wire.EncodeEnvelope(frame)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.scheme+"://"+endpoint+"/v1/ingest", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-Sable-Index", index)
	if u.token != "" {
		req.Header.Set("Authorization", "Bearer "+u.token)
	}
	resp, err := u.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		// Drain so the connection is reusable rather than closed per batch.
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("indexer %s returned %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(msg)))
}

func loadCA(path string) (*x509CertPool, error) {
	return loadCertPool(path)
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

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "gateway"
	}
	return h
}
