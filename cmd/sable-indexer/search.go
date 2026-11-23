package main

import (
	"context"
	"net/http"
	"path/filepath"

	"github.com/sable-oss/sable/internal/searchhead"
)

// searchAdder wires the shard-search endpoint into the indexer.
//
// The indexer is the only process that knows where a bucket lives, so the map
// half of a distributed query belongs here. The handler answers for a bucket id
// the head asked about; everything above that — which shards exist, how to merge
// partial aggregates — is the head's job.
func (ix *indexer) mountSearch(mux *http.ServeMux) {
	handler := &searchhead.ShardHandler{
		Resolve:  ix.resolveBucket,
		List:     ix.listShards,
		Searcher: &searchhead.LocalSearcher{},
	}
	mux.Handle("/v1/search/shard", ix.auth(handler))
}

// resolveBucket maps a bucket id to the directory holding it.
//
// The catalog is authoritative for location, which matters after a merge: the
// head may hold a shard list from before a swap, and answering from a stale path
// would read a directory the GC is about to unlink.
func (ix *indexer) resolveBucket(bucketID string) (string, string, bool) {
	if rec, ok, err := ix.cat.Get(context.Background(), bucketID); err == nil && ok && rec.Dir != "" {
		return rec.Dir, rec.Index, true
	}
	// A bucket being written is not in the catalog yet. Fall back to the HOT
	// directory so a query can see the recent events that have not sealed.
	ix.mu.Lock()
	hb, open := ix.hot[bucketID]
	ix.mu.Unlock()
	if open {
		return hb.dir, ix.cfg.index, true
	}
	// A sealed-but-unregistered bucket can exist in the window between Seal
	// and Register. Look in the conventional location before giving up.
	for _, state := range []string{"hot", "warm"} {
		dir := filepath.Join(ix.cfg.root, ix.cfg.index, state, bucketID)
		return dir, ix.cfg.index, true
	}
	return "", "", false
}

// listShards returns this indexer's buckets for an index. It is used when the
// head knows the index but not individual bucket ids, which is the case when
// placement reports node granularity.
func (ix *indexer) listShards(index string) []searchhead.Shard {
	ctx := context.Background()
	ids, err := ix.cat.ActiveSet(ctx, index)
	if err != nil {
		return nil
	}
	out := make([]searchhead.Shard, 0, len(ids))
	for _, id := range ids {
		rec, ok, err := ix.cat.Get(ctx, id)
		if err != nil || !ok || rec.ParentOf != "" {
			continue
		}
		out = append(out, searchhead.Shard{
			ID: id, Bucket: id, Index: rec.Index, Dir: rec.Dir,
			MinMs: rec.MinMs, MaxMs: rec.MaxMs, DocCount: rec.DocCount,
			Indexer: ix.cfg.host,
		})
	}
	// Include HOT buckets, which are not yet catalogued, so a search run
	// seconds after ingest does not report "no results". Each bucket's writer
	// is read under the bucket lock rather than under the map lock, because
	// Stats walks the writer's own state and a long seal must not block the
	// whole map.
	ix.mu.Lock()
	hot := make([]*hotBucket, 0, len(ix.hot))
	for _, hb := range ix.hot {
		hot = append(hot, hb)
	}
	ix.mu.Unlock()
	for _, hb := range hot {
		hb.mu.Lock()
		w := hb.w
		sealed := hb.sealed
		hb.mu.Unlock()
		if w == nil || sealed {
			continue
		}
		st := w.Stats()
		out = append(out, searchhead.Shard{
			ID: hb.id, Bucket: hb.id, Index: index, Dir: hb.dir,
			MinMs: st.MinMs, MaxMs: st.MaxMs, DocCount: st.NextDoc,
			Indexer: ix.cfg.host,
		})
	}
	return out
}
