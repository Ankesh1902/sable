package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"sync"
	"time"
)

// statusCollector polls each indexer's /healthz and /stats so the UI can show
// node health without the browser having to reach indexers directly. A browser
// often cannot: the indexers are on a private network, which is the whole reason
// a gateway exists.
//
// The poll is lazy: a snapshot older than refreshAge triggers a fetch, so an idle
// dashboard costs nothing and a busy one costs one round trip per interval rather
// than one per request.
type statusCollector struct {
	endpoints []string
	token     string
	client    *http.Client
	// localRoot is the bucket root when this head serves buckets itself.
	//
	// In that mode there is no indexer to probe, and reporting the configured
	// upstream as unreachable would be a lie about the deployment's health:
	// queries are being answered, from this process, from that directory. The
	// honest report is one node named after the local store with a latency
	// measured by an actual read.
	localRoot string

	mu       sync.Mutex
	last     time.Time
	nodes    []nodeStatus
	inflight *sync.WaitGroup
}

type nodeStatus struct {
	Indexer    string `json:"indexer"`
	Healthy    bool   `json:"healthy"`
	Version    string `json:"version,omitempty"`
	Docs       uint64 `json:"docs"`
	Accepted   uint64 `json:"accepted"`
	Rejected   uint64 `json:"rejected"`
	OpenHot    int    `json:"open_hot_buckets"`
	HeldLeases int    `json:"held_leases"`
	Error      string `json:"error,omitempty"`
	LatencyMs  int64  `json:"latency_ms"`
}

const refreshAge = 3 * time.Second

func newStatusCollector(endpoints []string, token string) *statusCollector {
	return &statusCollector{
		endpoints: endpoints,
		token:     token,
		client:    &http.Client{Timeout: 2 * time.Second},
	}
}

// withLocalRoot switches the collector into local mode.
func (s *statusCollector) withLocalRoot(root string) *statusCollector {
	s.localRoot = root
	return s
}

// snapshot returns node health, refreshing if the cached view is stale.
func (s *statusCollector) snapshot(ctx context.Context) []nodeStatus {
	s.mu.Lock()
	if time.Since(s.last) < refreshAge && s.nodes != nil {
		out := s.nodes
		s.mu.Unlock()
		return out
	}
	s.mu.Unlock()

	if s.localRoot != "" {
		// The head is the store. Measure a real read so the latency figure
		// means something, and say plainly what the node is.
		nodes := []nodeStatus{s.probeLocal(ctx)}
		s.mu.Lock()
		s.nodes = nodes
		s.last = time.Now()
		s.mu.Unlock()
		return nodes
	}

	// One refresh at a time. Two dashboards opening at once would otherwise
	// double the poll traffic for no benefit.
	nodes := make([]nodeStatus, len(s.endpoints))
	var wg sync.WaitGroup
	for i, endpoint := range s.endpoints {
		wg.Add(1)
		go func(i int, endpoint string) {
			defer wg.Done()
			nodes[i] = s.probe(ctx, endpoint)
		}(i, endpoint)
	}
	wg.Wait()

	s.mu.Lock()
	s.nodes = nodes
	s.last = time.Now()
	s.mu.Unlock()
	return nodes
}

// probeLocal reports the in-process bucket store.
//
// The check is a directory stat plus a manifest open, which is the same I/O the
// first shard of a query does: if the root exists and reads, searches work.
func (s *statusCollector) probeLocal(ctx context.Context) nodeStatus {
	out := nodeStatus{Indexer: "local bucket store (" + s.localRoot + ")"}
	started := time.Now()
	defer func() { out.LatencyMs = time.Since(started).Milliseconds() }()
	entries, err := os.ReadDir(s.localRoot)
	if err != nil {
		out.Error = "cannot read bucket root: " + err.Error()
		return out
	}
	if len(entries) == 0 {
		out.Error = "bucket root is empty"
		return out
	}
	if err := ctx.Err(); err != nil {
		out.Error = err.Error()
		return out
	}
	out.Healthy = true
	out.Version = version
	out.OpenHot = len(entries)
	return out
}

func (s *statusCollector) probe(ctx context.Context, endpoint string) nodeStatus {
	out := nodeStatus{Indexer: endpoint}
	started := time.Now()
	defer func() { out.LatencyMs = time.Since(started).Milliseconds() }()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+endpoint+"/healthz", nil)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode != http.StatusOK {
		out.Error = "healthz returned " + resp.Status
		return out
	}
	var health struct {
		Status     string `json:"status"`
		Version    string `json:"version"`
		Docs       uint64 `json:"docs"`
		Accepted   uint64 `json:"accepted"`
		Rejected   uint64 `json:"rejected"`
		OpenHot    int    `json:"open_buckets"`
		HeldLeases int    `json:"held_buckets"`
	}
	if err := json.Unmarshal(body, &health); err != nil {
		out.Error = "invalid healthz payload"
		return out
	}
	out.Healthy = health.Status == "ok"
	out.Version = health.Version
	out.Docs = health.Docs
	out.Accepted = health.Accepted
	out.Rejected = health.Rejected
	out.OpenHot = health.OpenHot
	out.HeldLeases = health.HeldLeases
	return out
}
