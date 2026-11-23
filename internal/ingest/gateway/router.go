package gateway

import (
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"time"
)

// Shard is one index shard: a set of indexers that hold the same data once
// replicated, with one of them currently accepting writes.
//
// Primaries and Replicas are endpoint addresses. The gateway picks the first
// healthy primary, then falls back to a healthy replica: a replica is allowed to
// take writes only after the bucket lease moved, which the indexer enforces, so
// routing to one is a safe retry target during failover rather than a split-brain
// risk.
type Shard struct {
	Index     string   `json:"index"`
	ID        int      `json:"id"`
	Primaries []string `json:"primaries"`
	Replicas  []string `json:"replicas"`
	// RF and SF mirror the catalog so an operator reading the gateway's config
	// dump sees the whole picture in one place.
	RF int `json:"rf"`
	SF int `json:"sf"`
}

// Router maps (index, target) to an indexer endpoint.
//
// The mapping is a hash over the bucket key, not a round robin: a given event
// must reach the same shard every time, because the same event retried after a
// timeout has to land with the indexer that already holds the bucket. Round
// robin would scatter a retried batch across shards and turn at-least-once into
// duplicates in several buckets.
type Router struct {
	mu       sync.RWMutex
	byIndex  map[string][]Shard
	healthy  map[string]bool
	now      func() time.Time
	failures map[string]*healthState
	// FailThreshold is how many consecutive failures mark an endpoint
	// unhealthy. Default 3.
	FailThreshold int
	// Recovery is how long an unhealthy endpoint is avoided before a single
	// probe is allowed. Default 5s.
	Recovery time.Duration
}

type healthState struct {
	consecutive int
	until       time.Time
}

// NewRouter builds a router.
func NewRouter() *Router {
	return &Router{
		byIndex:       make(map[string][]Shard),
		healthy:       make(map[string]bool),
		failures:      make(map[string]*healthState),
		now:           time.Now,
		FailThreshold: 3,
		Recovery:      5 * time.Second,
	}
}

// SetShards replaces the shard map for an index. It validates the map before
// installing it: a shard map with no primary would silently drop that shard's
// traffic, so it is a configuration error at update time, not at write time.
func (r *Router) SetShards(index string, shards []Shard) error {
	if index == "" {
		return fmt.Errorf("gateway: empty index")
	}
	seen := make(map[int]struct{}, len(shards))
	for i := range shards {
		s := &shards[i]
		if s.Index == "" {
			s.Index = index
		}
		if s.Index != index {
			return fmt.Errorf("gateway: shard %d belongs to index %q, not %q", s.ID, s.Index, index)
		}
		if _, dup := seen[s.ID]; dup {
			return fmt.Errorf("gateway: duplicate shard id %d for index %q", s.ID, index)
		}
		seen[s.ID] = struct{}{}
		if len(s.Primaries) == 0 && len(s.Replicas) == 0 {
			return fmt.Errorf("gateway: shard %d for index %q has no endpoints", s.ID, index)
		}
		if s.RF > 0 && len(s.Primaries)+len(s.Replicas) < s.RF {
			return fmt.Errorf("gateway: shard %d for index %q has %d endpoints, RF is %d",
				s.ID, index, len(s.Primaries)+len(s.Replicas), s.RF)
		}
		if s.SF > s.RF && s.RF > 0 {
			return fmt.Errorf("gateway: shard %d for index %q has SF %d > RF %d", s.ID, index, s.SF, s.RF)
		}
	}
	cp := make([]Shard, len(shards))
	for i, s := range shards {
		cp[i] = s
		cp[i].Primaries = append([]string(nil), s.Primaries...)
		cp[i].Replicas = append([]string(nil), s.Replicas...)
	}
	sort.Slice(cp, func(i, j int) bool { return cp[i].ID < cp[j].ID })

	r.mu.Lock()
	r.byIndex[index] = cp
	r.mu.Unlock()
	return nil
}

// Route returns the endpoint that should receive a batch for index whose target
// bucket key is target.
//
// target is the value that decides bucket placement — for Sable it is the event
// time truncated to the index's partition width, so a batch of events spanning
// two partitions must be split before routing. Callers that do not know their
// partition width pass the batch's earliest event time; the indexer splits any
// remainder, which keeps routing decisions cheap and correct.
func (r *Router) Route(index string, target int64) (string, error) {
	r.mu.RLock()
	shards, ok := r.byIndex[index]
	r.mu.RUnlock()
	if !ok || len(shards) == 0 {
		return "", fmt.Errorf("%w: no shard map for index %q", ErrNoRoute, index)
	}

	shard := shards[shardFor(target, len(shards))]

	// Prefer a healthy primary: writes belong on the lease holder.
	for _, ep := range shard.Primaries {
		if r.isUsable(ep) {
			return ep, nil
		}
	}
	// Fall back to a replica. The indexer refuses the write if it does not hold
	// the lease, so this is a failover probe, not a correctness gamble.
	for _, ep := range shard.Replicas {
		if r.isUsable(ep) {
			return ep, nil
		}
	}
	return "", fmt.Errorf("%w: index %q shard %d has no healthy endpoint", ErrNoRoute, index, shard.ID)
}

// shardFor hashes the target onto a shard index. FNV-1a is used because it is
// stable across processes and languages: a routing decision must not change when
// the gateway is redeployed with a different Go version.
func shardFor(target int64, n int) int {
	h := fnv.New64a()
	var b [8]byte
	for i := 0; i < 8; i++ {
		b[i] = byte(target >> (8 * i))
	}
	h.Write(b[:])
	return int(h.Sum64() % uint64(n))
}

// isUsable reports whether an endpoint is currently worth trying.
func (r *Router) isUsable(ep string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.healthy[ep] {
		return true
	}
	st, tracked := r.failures[ep]
	if !tracked || st.consecutive < r.FailThreshold {
		// Untried endpoints are usable: an endpoint with no history is not
		// known to be broken.
		return true
	}
	// Half-open: after Recovery, one attempt is allowed.
	return r.now().After(st.until)
}

// ReportSuccess clears an endpoint's failure count.
func (r *Router) ReportSuccess(ep string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.failures, ep)
	r.healthy[ep] = true
}

// ReportFailure records a routing or write failure. After FailThreshold
// consecutive failures the endpoint is avoided until Recovery elapses.
func (r *Router) ReportFailure(ep string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.failures[ep]
	if !ok {
		st = &healthState{}
		r.failures[ep] = st
	}
	st.consecutive++
	if st.consecutive >= r.FailThreshold {
		r.healthy[ep] = false
		st.until = r.now().Add(r.Recovery)
	}
}

// SetHealthy marks an endpoint healthy or unhealthy from an external health
// check (the indexer's own /healthz), which is authoritative over inferred state.
func (r *Router) SetHealthy(ep string, healthy bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.healthy[ep] = healthy
	if healthy {
		delete(r.failures, ep)
	}
}

// Shards returns a snapshot of the shard map for an index.
func (r *Router) Shards(index string) []Shard {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Shard, len(r.byIndex[index]))
	copy(out, r.byIndex[index])
	return out
}

// Indexes returns the indexes with a shard map.
func (r *Router) Indexes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.byIndex))
	for k := range r.byIndex {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// SetClock replaces the router's clock for tests.
func (r *Router) SetClock(now func() time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.now = now
}
