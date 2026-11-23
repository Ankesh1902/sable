package searchhead

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/sable-oss/sable/internal/spl"
)

// Wire types for the shard protocol. They are JSON on purpose: a shard exchange
// carries rows, not millions of events (the map stages have already run), so the
// volume is small and a debuggable encoding is worth more than a few percent of
// bandwidth.

// shardRequest is what the head sends an indexer.
type shardRequest struct {
	Query string `json:"query"`
	// Bucket narrows the search to one bucket on that indexer. Empty means all
	// of the indexer's buckets for the index, which is the coarser fallback
	// when placement reports node granularity rather than bucket granularity.
	Bucket string `json:"bucket,omitempty"`
	Index  string `json:"index,omitempty"`
	// EarliestMs and LatestMs bound the rows.
	EarliestMs int64 `json:"earliest_ms,omitempty"`
	LatestMs   int64 `json:"latest_ms,omitempty"`
}

// shardResponse is what an indexer returns.
type shardResponse struct {
	Rows     []shardRow     `json:"rows,omitempty"`
	Partials []shardPartial `json:"partials,omitempty"`
	Scanned  int            `json:"scanned"`
	Error    string         `json:"error,omitempty"`
}

type shardRow struct {
	TimeMs int64             `json:"time_ms"`
	Bucket string            `json:"bucket,omitempty"`
	DocID  uint32            `json:"doc_id,omitempty"`
	Fields map[string]string `json:"fields"`
}

type shardPartial struct {
	Key    string            `json:"key,omitempty"`
	TimeMs int64             `json:"time_ms,omitempty"`
	Fields map[string]string `json:"fields,omitempty"`
	States []shardAggState   `json:"states"`
}

// shardAggState is a mergeable aggregate state. The dc set is sent as a list
// because a JSON object would lose order and duplicate the payload for no gain.
type shardAggState struct {
	Sum   float64  `json:"sum,omitempty"`
	Count int64    `json:"count,omitempty"`
	Min   float64  `json:"min,omitempty"`
	Max   float64  `json:"max,omitempty"`
	M2    float64  `json:"m2,omitempty"`
	Have  bool     `json:"have,omitempty"`
	Set   []string `json:"set,omitempty"`
}

func encodeStates(aggs []spl.Agg, states []*spl.AggState) []shardAggState {
	out := make([]shardAggState, len(states))
	for i, st := range states {
		enc := shardAggState{Sum: st.Sum, Count: st.Count, Min: st.Min, Max: st.Max, M2: st.M2, Have: st.Have}
		if st.Set != nil {
			enc.Set = make([]string, 0, len(st.Set))
			for k := range st.Set {
				enc.Set = append(enc.Set, k)
			}
		}
		out[i] = enc
	}
	return out
}

func decodeStates(aggs []spl.Agg, enc []shardAggState) []*spl.AggState {
	out := make([]*spl.AggState, len(enc))
	for i, e := range enc {
		st := spl.NewAggState(aggs[i].Func)
		st.Sum, st.Count, st.Min, st.Max, st.M2, st.Have = e.Sum, e.Count, e.Min, e.Max, e.M2, e.Have
		for _, v := range e.Set {
			st.Set[v] = struct{}{}
		}
		out[i] = st
	}
	return out
}

// RemoteSearcher asks an indexer to run the map half over HTTP.
type RemoteSearcher struct {
	// Client is the HTTP client. Nil means a client with a shard-appropriate
	// timeout.
	Client *http.Client
	// Scheme is http or https. Default http.
	Scheme string
	// Token is sent as a bearer token when set.
	Token string
	// Fallback is used when a shard names no indexer.
	Fallback string
}

// Search implements Searcher.
func (r *RemoteSearcher) Search(ctx context.Context, shard Shard, plan *spl.Plan) (spl.ShardResult, error) {
	res := spl.ShardResult{Shard: shard.ID}
	endpoint := shard.Indexer
	if endpoint == "" {
		endpoint = r.Fallback
	}
	if endpoint == "" {
		return res, fmt.Errorf("searchhead: shard %s has no indexer endpoint", shard.ID)
	}
	// Bucket is empty in coarse mode, where the shard stands for a whole node
	// and the indexer answers for all of its local buckets of that index.
	bucket := shard.Bucket
	reqBody := shardRequest{
		Query:      plan.Query.Raw,
		Bucket:     bucket,
		Index:      shard.Index,
		EarliestMs: shard.MinMs,
		LatestMs:   shard.MaxMs,
	}
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return res, err
	}
	scheme := r.Scheme
	if scheme == "" {
		scheme = "http"
	}
	url := scheme + "://" + endpoint + "/v1/search/shard"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return res, err
	}
	req.Header.Set("Content-Type", "application/json")
	if r.Token != "" {
		req.Header.Set("Authorization", "Bearer "+r.Token)
	}
	client := r.Client
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return res, fmt.Errorf("searchhead: shard %s: %w", shard.ID, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return res, fmt.Errorf("searchhead: read shard %s: %w", shard.ID, err)
	}
	if resp.StatusCode != http.StatusOK {
		return res, fmt.Errorf("searchhead: shard %s returned %d: %s", shard.ID, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var decoded shardResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		return res, fmt.Errorf("searchhead: decode shard %s: %w", shard.ID, err)
	}
	if decoded.Error != "" {
		return res, fmt.Errorf("searchhead: shard %s: %s", shard.ID, decoded.Error)
	}
	res.Scanned = decoded.Scanned
	res.Rows = make([]*spl.Row, 0, len(decoded.Rows))
	for _, r := range decoded.Rows {
		res.Rows = append(res.Rows, &spl.Row{TimeMs: r.TimeMs, Bucket: r.Bucket, DocID: r.DocID, Fields: r.Fields})
	}
	res.Partials = make([]*spl.PartialAgg, 0, len(decoded.Partials))
	for _, p := range decoded.Partials {
		if len(p.States) != len(plan.Aggs) {
			return res, fmt.Errorf("searchhead: shard %s returned %d states for %d aggregates", shard.ID, len(p.States), len(plan.Aggs))
		}
		res.Partials = append(res.Partials, &spl.PartialAgg{
			Key: p.Key, TimeMs: p.TimeMs, Fields: p.Fields, States: decodeStates(plan.Aggs, p.States),
		})
	}
	return res, nil
}

// ShardHandler is the indexer-side endpoint. It runs the map half over one
// bucket that lives on this node.
//
// It is deliberately stateless with respect to the cluster: the head decides
// which shard to ask, and this handler answers for the bucket named in the
// request (or for every local bucket of the index when none is named).
type ShardHandler struct {
	// Resolve returns the directory for a bucket id. It is a function so the
	// handler does not need to know how placement stores its data.
	Resolve func(bucketID string) (dir string, index string, ok bool)
	// List returns the local buckets for an index, used when the request names
	// no bucket.
	List func(index string) []Shard
	// Searcher runs the map half. Nil means a LocalSearcher.
	Searcher Searcher
	// MaxBodyBytes bounds a request. Default 1 MiB: a query is small.
	MaxBodyBytes int64
}

// ServeHTTP implements http.Handler.
func (h *ShardHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	maxBody := h.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = 1 << 20
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var req shardRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	plan, err := spl.Compile(req.Query)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	type target struct {
		shard Shard
	}
	var targets []target
	if req.Bucket != "" {
		if h.Resolve == nil {
			writeErr(w, http.StatusInternalServerError, fmt.Errorf("shard handler has no resolver"))
			return
		}
		dir, index, ok := h.Resolve(req.Bucket)
		if !ok {
			// A missing bucket is a normal race with a merge: the head may
			// hold a shard list from before a swap. Answering 404 lets the
			// head count it as a failed shard rather than as zero rows, which
			// would be a silently wrong answer.
			writeErr(w, http.StatusNotFound, fmt.Errorf("bucket %s not found on this indexer", req.Bucket))
			return
		}
		targets = append(targets, target{shard: Shard{ID: req.Bucket, Index: index, Dir: dir, MinMs: req.EarliestMs, MaxMs: req.LatestMs}})
	} else {
		if h.List == nil {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("request must name a bucket"))
			return
		}
		for _, sh := range h.List(req.Index) {
			if req.EarliestMs != 0 && sh.MaxMs != 0 && sh.MaxMs < req.EarliestMs {
				continue
			}
			if req.LatestMs != 0 && sh.MinMs != 0 && sh.MinMs > req.LatestMs {
				continue
			}
			sh.MinMs, sh.MaxMs = req.EarliestMs, req.LatestMs
			targets = append(targets, target{shard: sh})
		}
	}

	searcher := h.Searcher
	if searcher == nil {
		searcher = &LocalSearcher{}
	}
	out := shardResponse{}
	var rows []*spl.Row
	var partials []*spl.PartialAgg
	for _, t := range targets {
		res, err := searcher.Search(r.Context(), t.shard, plan)
		if err != nil {
			// One bucket failing mid-request must not discard the others:
			// report the error so the head marks the shard partial.
			out.Error = err.Error()
			writeJSON(w, http.StatusOK, out)
			return
		}
		out.Scanned += res.Scanned
		rows = append(rows, res.Rows...)
		partials = append(partials, res.Partials...)
	}
	for _, row := range rows {
		out.Rows = append(out.Rows, shardRow{TimeMs: row.TimeMs, Bucket: row.Bucket, DocID: row.DocID, Fields: row.Fields})
	}
	for _, p := range partials {
		out.Partials = append(out.Partials, shardPartial{
			Key: p.Key, TimeMs: p.TimeMs, Fields: p.Fields, States: encodeStates(plan.Aggs, p.States),
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}
