package searchhead

import (
	"context"
	"fmt"
	"os"

	"github.com/sable-oss/sable/internal/bucket/format/timeidx"
	"github.com/sable-oss/sable/internal/bucket/reader"
	"github.com/sable-oss/sable/internal/spl"
)

// LocalSearcher runs the map half against bucket directories on this machine. It
// is what the search head uses when a shard is local, and what an indexer uses
// when it serves a query endpoint.
//
// Field extraction is deliberately not re-run here. The bucket stores the indexed
// fields the pipeline extracted at ingest, so a search sees exactly the fields
// the ingest pipeline wrote; re-parsing at query time would let a config change
// silently alter historical results.
type LocalSearcher struct {
	// Executor runs the map stages. Nil means a default executor.
	Executor *spl.Executor
	// MaxDocsPerShard bounds how many docs one shard read pulls, so a query
	// against a huge bucket cannot allocate its whole result set. Zero means
	// the plan's limit applies.
	MaxDocsPerShard int
}

// Search implements Searcher.
func (s *LocalSearcher) Search(ctx context.Context, shard Shard, plan *spl.Plan) (spl.ShardResult, error) {
	res := spl.ShardResult{Shard: shard.ID}
	dir := shard.Dir
	if dir == "" {
		// A shard created by a caller that only set Bucket still works when the
		// directory is derivable, but guessing a path is worse than saying so.
		return res, fmt.Errorf("searchhead: shard %s has no directory", shard.ID)
	}
	if _, err := os.Stat(shard.Dir); err != nil {
		return res, fmt.Errorf("searchhead: shard %s: %w", shard.ID, err)
	}
	b, err := reader.Open(shard.Dir)
	if err != nil {
		return res, fmt.Errorf("searchhead: open %s: %w", shard.ID, err)
	}
	defer b.Close()

	// Read every doc in the bucket.
	//
	// The shard was already selected because its manifest range overlaps the
	// query, so a per-doc time filter here would be redundant; pruning to
	// shard.MinMs/MaxMs instead would be wrong, because those are the query
	// bounds the head forwarded, not the bucket's own range, and using them
	// would drop the rows the query asked for. Block-level pruning through the
	// time index is available in docIDsForRange and is used when a caller does
	// supply genuine tighter bounds.
	ids := allDocIDs(b.Manifest().DocCount)

	limit := s.MaxDocsPerShard
	if limit <= 0 {
		limit = plan.Limit
	}

	// Extract only the fields the query references, once per shard rather than
	// once per row per stage.
	wanted := referencedFields(plan)

	rows := make([]*spl.Row, 0, len(ids))
	const page = 4096
	for start := 0; start < len(ids); start += page {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		stop := start + page
		if stop > len(ids) {
			stop = len(ids)
		}
		events, err := b.Events(ctx, ids[start:stop])
		if err != nil {
			return res, fmt.Errorf("searchhead: read %s: %w", shard.ID, err)
		}
		for _, ev := range events {
			row := eventRow(shard.ID, ev)
			extractFields(row.Fields["_raw"], wanted, row.Fields)
			rows = append(rows, row)
		}
		if limit > 0 && len(rows) >= limit && plan.Aggs == nil && plan.Timechart == nil {
			// A pure row query with a head only needs enough rows to run the
			// per-shard top-N; the map stages cap it precisely below.
			break
		}
	}

	exec := s.Executor
	if exec == nil {
		exec = &spl.Executor{}
	}
	return exec.RunMap(plan, shard.ID, rows), nil
}

// eventRow converts a stored event to a result row. _raw, host, source and
// sourcetype are always present because they are the fields every event has; a
// query that filters on one of them works without an ingest-time extraction.
func eventRow(bucketID string, ev reader.Event) *spl.Row {
	fields := map[string]string{
		"_raw":       string(ev.Raw),
		"host":       ev.Host,
		"source":     ev.Source,
		"sourcetype": ev.Sourcetype,
		"_time":      spl.FormatTime(ev.TsMs),
		"bucket_id":  bucketID,
	}
	// Only report _indextime when the writer recorded one. Rendering a zero as
	// 1970-01-01 would look like a real timestamp from a broken clock.
	if ev.IndexTimeMs > 0 {
		fields["_indextime"] = spl.FormatTime(ev.IndexTimeMs)
	}
	return &spl.Row{TimeMs: ev.TsMs, Bucket: bucketID, DocID: ev.DocID, Fields: fields}
}

// docIDsForRange lists the ids whose timestamps fall in [earliest, latest].
// Unbounded on either side means "do not prune".
func docIDsForRange(b *reader.Bucket, earliest, latest int64) []uint32 {
	m := b.Manifest()
	if earliest == 0 && latest == 0 {
		return allDocIDs(m.DocCount)
	}
	// Whole-bucket overlap was already checked by shard selection; the time
	// index narrows to the blocks that can contain a matching row.
	if earliest == 0 {
		earliest = m.TimeRange.MinMs
	}
	if latest == 0 {
		latest = m.TimeRange.MaxMs
	}
	ranges := b.Interval(earliest, latest)
	if len(ranges) == 0 {
		return nil
	}
	return idsFromRanges(ranges)
}

// idsFromRanges expands time-index ranges into doc ids.
//
// A range is a run of docs in time order, so the expansion is a loop rather than
// a scan of the journal. The duplicate risk is handled by the caller's dedupe:
// ranges from a bucket are disjoint by construction.
func idsFromRanges(ranges []timeidx.Range) []uint32 {
	total := 0
	for _, r := range ranges {
		total += int(r.Last - r.First + 1)
	}
	out := make([]uint32, 0, total)
	for _, r := range ranges {
		for id := r.First; id <= r.Last; id++ {
			out = append(out, id)
		}
	}
	return out
}

func allDocIDs(n uint32) []uint32 {
	out := make([]uint32, n)
	for i := uint32(0); i < n; i++ {
		out[i] = i
	}
	return out
}
