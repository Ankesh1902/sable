// Package searchhead coordinates a query across shards.
//
// It owns three things the indexer does not: discovery of which shards exist,
// fan-out with partial-failure accounting, and the reduce half of the plan. The
// indexer runs the map half next to the data; the head merges what comes back.
//
// Discovery is an interface rather than an etcd dependency, so the head can be
// tested with a fixed shard list and deployed against a registry. The same
// interface serves both because the only operation a query planner needs is
// "which shards hold rows for this index and time range".
package searchhead

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/sable-oss/sable/internal/bucket/lifecycle"
	"github.com/sable-oss/sable/internal/spl"
)

// Shard is one unit of search work: an indexer endpoint and the buckets it holds.
type Shard struct {
	// ID is the shard's identity for error messages and deduplication. For a
	// bucket-backed shard it is the bucket id; for a node-backed one it is a
	// composite like "endpoint/index", which is unique but is not a bucket name.
	ID string
	// Bucket is the bucket this shard is responsible for, empty when the shard
	// is a whole node. The two differ only in coarse mode, and confusing them
	// would make an indexer look up a directory named after an endpoint.
	Bucket string
	// Indexer is the node serving the shard, used to choose a replica and to
	// group work by node so one node is not asked twice for the same batch.
	Indexer string
	// Index is the index the shard belongs to.
	Index string
	// MinMs and MaxMs bound the shard's time range. A query whose time range
	// does not intersect is not sent, which is the cheapest possible filter.
	MinMs int64
	MaxMs int64
	// DocCount estimates the work, largest first so a fan-out queue is
	// scheduled longest-job-first.
	DocCount uint32
	// Bytes is the stored size, for the cluster view.
	Bytes int64
	// State is the bucket's lifecycle state: hot, warm, cold or frozen. The
	// monitoring view colours by it, and an unexpected state is a real signal,
	// so it is carried rather than inferred from the directory name.
	State string
	// Dir is the local directory for a bucket-backed shard. Empty for a remote
	// shard that resolves its own storage.
	Dir string
}

// Discovery lists shards. Implementations may read the catalog, etcd, or a
// static config.
type Discovery interface {
	// Shards returns the shards for an index. An empty index means every index.
	Shards(ctx context.Context, index string) ([]Shard, error)
}

// StaticDiscovery is a fixed shard list: the single-node case and the test case.
type StaticDiscovery struct {
	Shards_ []Shard
}

// Shards implements Discovery.
func (s StaticDiscovery) Shards(_ context.Context, index string) ([]Shard, error) {
	if index == "" {
		return s.Shards_, nil
	}
	out := make([]Shard, 0, len(s.Shards_))
	for _, sh := range s.Shards_ {
		if sh.Index == index {
			out = append(out, sh)
		}
	}
	return out, nil
}

// CatalogDiscovery lists buckets from the lifecycle catalog. Only active buckets
// are searched: a merged parent is still readable through the catalog but is no
// longer part of the answer, so including it would double-count rows.
type CatalogDiscovery struct {
	Catalog lifecycle.Catalog
	// Endpoint returns the indexer address that serves a bucket. It is a
	// function because placement lives in a different subsystem with a
	// different lifetime than the catalog.
	Endpoint func(bucketID string) string
}

// Shards implements Discovery.
func (d CatalogDiscovery) Shards(ctx context.Context, index string) ([]Shard, error) {
	if d.Catalog == nil {
		return nil, fmt.Errorf("searchhead: catalog discovery needs a catalog")
	}
	// The catalog's only enumeration is over records, so the index list is
	// derived from them rather than from a separate registry that could drift.
	indexes := []string{index}
	if index == "" {
		seen := make(map[string]bool)
		indexes = indexes[:0]
		if lister, ok := d.Catalog.(interface{ All() []lifecycle.Record }); ok {
			for _, rec := range lister.All() {
				if rec.Index != "" && !seen[rec.Index] {
					seen[rec.Index] = true
					indexes = append(indexes, rec.Index)
				}
			}
		}
		sort.Strings(indexes)
	}
	var out []Shard
	for _, idx := range indexes {
		ids, err := d.Catalog.ActiveSet(ctx, idx)
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			rec, ok, err := d.Catalog.Get(ctx, id)
			if err != nil {
				return nil, err
			}
			if !ok || rec.ParentOf != "" {
				continue
			}
			endpoint := ""
			if d.Endpoint != nil {
				endpoint = d.Endpoint(id)
			}
			out = append(out, Shard{
				ID:       id,
				Bucket:   id,
				Indexer:  endpoint,
				Index:    rec.Index,
				MinMs:    rec.MinMs,
				MaxMs:    rec.MaxMs,
				DocCount: rec.DocCount,
				Bytes:    rec.StoredBytes,
				State:    rec.State,
				Dir:      rec.Dir,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// Searcher runs the map half for one shard. A local searcher reads a bucket
// directory; a remote one posts to an indexer. Both satisfy this interface, which
// is what lets the fan-out code be tested without a network.
type Searcher interface {
	Search(ctx context.Context, shard Shard, plan *spl.Plan) (spl.ShardResult, error)
}

// TimeRange narrows a query. It is applied before planning, because a query with
// no explicit time bounds still needs one: an unbounded search is a denial of
// service waiting to happen.
type TimeRange struct {
	EarliestMs int64
	LatestMs   int64
}

// Config configures a Head.
type Config struct {
	Discovery Discovery
	Searcher  Searcher
	// MaxConcurrent bounds in-flight shard searches. Zero means 8.
	MaxConcurrent int
	// ShardTimeout bounds one shard. Zero means 30s, which is longer than any
	// healthy bucket read and short enough to give up on a wedged node.
	ShardTimeout time.Duration
	// Now is the clock, for tests.
	Now func() time.Time
}

// Head fans a query out and reduces the answers.
type Head struct {
	cfg Config
}

// New validates a Config.
func New(cfg Config) (*Head, error) {
	if cfg.Discovery == nil {
		return nil, fmt.Errorf("searchhead: Discovery is required")
	}
	if cfg.Searcher == nil {
		return nil, fmt.Errorf("searchhead: Searcher is required")
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = 8
	}
	if cfg.ShardTimeout <= 0 {
		cfg.ShardTimeout = 30 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Head{cfg: cfg}, nil
}

// SearchRequest is one query.
type SearchRequest struct {
	// Query is the SPL text.
	Query string
	// Index overrides or supplies the index when the query does not name one.
	Index string
	// Range narrows the search. Zero bounds mean unbounded, which the head
	// replaces with the shards' own ranges.
	Range TimeRange
	// MaxRows caps the returned rows after the plan runs. Zero means the plan's
	// own head decides.
	MaxRows int
}

// Search runs the query and returns the reduced result.
//
// Partial failures are returned in Result.Failures and do not fail the call: a
// search that loses one shard of forty is still useful, provided the answer says
// so. A failure that leaves no shard at all is an error.
func (h *Head) Search(ctx context.Context, req SearchRequest) (*spl.Result, error) {
	started := h.cfg.Now()
	plan, err := spl.Compile(req.Query)
	if err != nil {
		return nil, err
	}
	index := req.Index
	if plan.Index != "" {
		index = plan.Index
	}

	shards, err := h.cfg.Discovery.Shards(ctx, index)
	if err != nil {
		return nil, fmt.Errorf("searchhead: discover shards: %w", err)
	}
	candidates := selectShards(shards, index, req.Range)
	if len(shards) > 0 && len(candidates) == 0 {
		// No shard intersects the range. That is a legitimate empty answer,
		// not an error: the data simply is not there.
		return &spl.Result{Rows: nil, Explain: plan.Explain, Shards: 0}, nil
	}

	// Longest job first so the tail of the fan-out is short.
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].DocCount > candidates[j].DocCount
	})

	results := make([]spl.ShardResult, len(candidates))
	sem := make(chan struct{}, h.cfg.MaxConcurrent)
	var wg sync.WaitGroup
	for i, shard := range candidates {
		wg.Add(1)
		go func(i int, shard Shard) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			sctx, cancel := context.WithTimeout(ctx, h.cfg.ShardTimeout)
			defer cancel()
			res, err := h.cfg.Searcher.Search(sctx, shard, plan)
			if err != nil {
				res = spl.ShardResult{Shard: shard.ID, Err: err}
			}
			if res.Shard == "" {
				res.Shard = shard.ID
			}
			results[i] = res
		}(i, shard)
	}
	wg.Wait()

	rows, failures := spl.MergeShardResults(plan, results)
	if req.MaxRows > 0 && len(rows) > req.MaxRows {
		rows = rows[:req.MaxRows]
	}
	if len(failures) == len(candidates) && len(candidates) > 0 {
		return nil, fmt.Errorf("searchhead: every shard failed: %s", failures[0])
	}
	out := spl.ToResult(plan, rows, results, failures)
	out.ElapsedMs = h.cfg.Now().Sub(started).Milliseconds()
	return out, nil
}

// selectShards drops shards the query cannot match: wrong index or a time range
// that does not overlap. This is the single largest saving in a fan-out, because
// it happens before any I/O.
func selectShards(shards []Shard, index string, r TimeRange) []Shard {
	out := make([]Shard, 0, len(shards))
	for _, sh := range shards {
		if index != "" && sh.Index != "" && sh.Index != index {
			continue
		}
		if r.EarliestMs != 0 && sh.MaxMs != 0 && sh.MaxMs < r.EarliestMs {
			continue
		}
		if r.LatestMs != 0 && sh.MinMs != 0 && sh.MinMs > r.LatestMs {
			continue
		}
		out = append(out, sh)
	}
	return out
}

// Status is the cluster view the UI renders.
type Status struct {
	Indexes []IndexStatus `json:"indexes"`
	Shards  int           `json:"shards"`
	Docs    int64         `json:"docs"`
	Bytes   int64         `json:"bytes"`
	ByNode  []NodeStatus  `json:"by_node"`
}

// IndexStatus summarises one index.
type IndexStatus struct {
	Index  string `json:"index"`
	Shards int    `json:"shards"`
	Docs   int64  `json:"docs"`
	Bytes  int64  `json:"bytes"`
	MinMs  int64  `json:"min_ms"`
	MaxMs  int64  `json:"max_ms"`
	// States counts buckets by lifecycle state, so the monitoring view can
	// show Hot/Warm/Cold without a second request.
	States map[string]int `json:"states"`
}

// NodeStatus summarises one indexer's share.
type NodeStatus struct {
	Indexer string `json:"indexer"`
	Shards  int    `json:"shards"`
	Docs    int64  `json:"docs"`
	// Healthy is false when a shard on this node failed its last search. It is
	// advisory: the head keeps trying a node until a query says otherwise.
	Healthy bool `json:"healthy"`
}

// ClusterStatus summarises what the head can see.
func (h *Head) ClusterStatus(ctx context.Context) (*Status, error) {
	shards, err := h.cfg.Discovery.Shards(ctx, "")
	if err != nil {
		return nil, err
	}
	status := &Status{Shards: len(shards)}
	byIndex := make(map[string]*IndexStatus)
	byNode := make(map[string]*NodeStatus)
	for _, sh := range shards {
		st := byIndex[sh.Index]
		if st == nil {
			st = &IndexStatus{Index: sh.Index, MinMs: sh.MinMs, MaxMs: sh.MaxMs}
			byIndex[sh.Index] = st
		}
		st.Shards++
		st.Docs += int64(sh.DocCount)
		st.Bytes += sh.Bytes
		if st.States == nil {
			st.States = make(map[string]int, 4)
		}
		state := sh.State
		if state == "" {
			state = "warm"
		}
		st.States[state]++
		if sh.MinMs != 0 && (st.MinMs == 0 || sh.MinMs < st.MinMs) {
			st.MinMs = sh.MinMs
		}
		if sh.MaxMs > st.MaxMs {
			st.MaxMs = sh.MaxMs
		}

		node := sh.Indexer
		if node == "" {
			node = "local"
		}
		ns := byNode[node]
		if ns == nil {
			ns = &NodeStatus{Indexer: node, Healthy: true}
			byNode[node] = ns
		}
		ns.Shards++
		ns.Docs += int64(sh.DocCount)
	}
	for _, st := range byIndex {
		status.Indexes = append(status.Indexes, *st)
		status.Docs += st.Docs
		status.Bytes += st.Bytes
	}
	sort.Slice(status.Indexes, func(i, j int) bool { return status.Indexes[i].Index < status.Indexes[j].Index })
	for _, ns := range byNode {
		status.ByNode = append(status.ByNode, *ns)
	}
	sort.Slice(status.ByNode, func(i, j int) bool { return status.ByNode[i].Indexer < status.ByNode[j].Indexer })
	return status, nil
}
