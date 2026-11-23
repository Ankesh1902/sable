package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/format/manifest"
	"github.com/sable-oss/sable/internal/bucket/reader"
	"github.com/sable-oss/sable/internal/bucket/writer"
)

// SplitResult is one output bucket of a split.
type SplitResult struct {
	BucketID    string
	Dir         string
	Manifest    *manifest.Manifest
	DocCount    uint32
	MinMs       int64
	MaxMs       int64
	StoredBytes int64
}

// SplitOptions configures a split.
type SplitOptions struct {
	// MinSpan is the smallest time span worth splitting. Default 24h.
	MinSpan time.Duration
	// Sync fsyncs outputs. Default true.
	Sync bool
}

// Splitter splits an over-wide bucket by day.
type Splitter struct {
	Catalog Catalog
	Root    string
	Emit    func(TierAction)
}

// Split separates a bucket whose time range spans more than one day into one
// bucket per UTC day, preserving event order within each output.
//
// The same ordering discipline as merge applies: every output is written,
// sealed, verified and registered before the parent leaves the active set. A
// crash part-way leaves a parent that still serves every event plus some
// unregistered directories that gc removes; it never leaves a gap.
//
// The split input's events are read in doc order and appended to the output for
// their day, so within a day the doc order is unchanged. Across days it is the
// day boundary that reorders, which is correct: a query that spans the boundary
// unions the buckets and sorts, and a query within one day sees exactly the
// original relative order.
func (s *Splitter) Split(ctx context.Context, bucketID string, opts SplitOptions) ([]SplitResult, error) {
	if opts.MinSpan <= 0 {
		opts.MinSpan = 24 * time.Hour
	}
	if s.Catalog == nil || s.Root == "" {
		return nil, errors.New("lifecycle: Splitter needs a Catalog and Root")
	}
	rec, ok, err := s.Catalog.Get(ctx, bucketID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotRegistered, bucketID)
	}
	if rec.ParentOf != "" {
		return nil, fmt.Errorf("lifecycle: bucket %s was already superseded by %s", bucketID, rec.ParentOf)
	}
	span := time.Duration(rec.MaxMs-rec.MinMs) * time.Millisecond
	if span < opts.MinSpan {
		return nil, fmt.Errorf("lifecycle: bucket spans %s, below the %s split threshold", span.Round(time.Minute), opts.MinSpan)
	}

	b, err := reader.Open(rec.Dir)
	if err != nil {
		return nil, fmt.Errorf("lifecycle: open %s: %w", bucketID, err)
	}
	defer b.Close()
	mf := b.Manifest()

	// First pass: count docs per UTC day so the outputs can be created with
	// correct ids before any event is written. Two passes over a local sealed
	// bucket are cheap and keep the code free of a "grow the output set" path.
	const chunk = 4096
	dayCounts := make(map[int64]uint32)
	for start := uint32(0); start < mf.DocCount; start += chunk {
		end := start + chunk
		if end > mf.DocCount {
			end = mf.DocCount
		}
		ids := make([]uint32, 0, end-start)
		for id := start; id < end; id++ {
			ids = append(ids, id)
		}
		events, err := b.Events(ctx, ids)
		if err != nil && !errors.Is(err, reader.ErrBlockCorrupt) {
			return nil, fmt.Errorf("lifecycle: read %s: %w", bucketID, err)
		}
		for _, e := range events {
			dayCounts[dayStart(e.TsMs)]++
		}
	}
	if len(dayCounts) < 2 {
		return nil, fmt.Errorf("lifecycle: bucket %s spans %s but holds events on %d day(s)",
			bucketID, span.Round(time.Hour), len(dayCounts))
	}

	days := make([]int64, 0, len(dayCounts))
	for d := range dayCounts {
		days = append(days, d)
	}
	sort.Slice(days, func(i, j int) bool { return days[i] < days[j] })

	// Create one writer per day.
	type openOut struct {
		day int64
		dir string
		id  string
		hw  *writer.Hot
		min int64
		max int64
	}
	outs := make(map[int64]*openOut, len(days))
	var created []*openOut
	cleanup := func() {
		for _, o := range created {
			_ = o.hw.Close()
			_ = os.RemoveAll(o.dir)
		}
	}
	for _, d := range days {
		id := SplitBucketID(mf.Index, bucketID, d)
		final := filepath.Join(s.Root, mf.Index, StateWarm, id)
		stage := final + ".tmp"
		if err := os.RemoveAll(stage); err != nil {
			cleanup()
			return nil, err
		}
		if err := os.MkdirAll(stage, 0o755); err != nil {
			cleanup()
			return nil, err
		}
		hw, err := writer.Open(writer.Options{
			Dir: stage, BucketID: id, Index: mf.Index, Tenant: mf.TenantID, SyncEnabled: opts.Sync,
		})
		if err != nil {
			cleanup()
			return nil, err
		}
		o := &openOut{
			day: d, dir: final, id: id, hw: hw,
			min: 1<<62 - 1, max: -(1 << 62),
		}
		// Stash the staging path in dir until the rename; renamed later.
		o.dir = stage
		outs[d] = o
		created = append(created, o)
	}

	// Second pass: write each event to its day's output.
	for start := uint32(0); start < mf.DocCount; start += chunk {
		if err := ctx.Err(); err != nil {
			cleanup()
			return nil, err
		}
		end := start + chunk
		if end > mf.DocCount {
			end = mf.DocCount
		}
		ids := make([]uint32, 0, end-start)
		for id := start; id < end; id++ {
			ids = append(ids, id)
		}
		events, err := b.Events(ctx, ids)
		if err != nil && !errors.Is(err, reader.ErrBlockCorrupt) {
			cleanup()
			return nil, fmt.Errorf("lifecycle: read %s: %w", bucketID, err)
		}
		for _, e := range events {
			o := outs[dayStart(e.TsMs)]
			if o == nil {
				continue
			}
			if e.TsMs < o.min {
				o.min = e.TsMs
			}
			if e.TsMs > o.max {
				o.max = e.TsMs
			}
		}
		// Batch per output so the writer's group commit still works.
		byDay := make(map[int64][]journal.RawEvent, len(outs))
		for _, e := range events {
			d := dayStart(e.TsMs)
			if outs[d] == nil {
				continue
			}
			byDay[d] = append(byDay[d], journal.RawEvent{
				TsMs: e.TsMs, IndexTimeMs: e.IndexTimeMs, Flags: e.Flags,
				Host: e.Host, Source: e.Source, Sourcetype: e.Sourcetype,
				Raw: append([]byte(nil), e.Raw...),
			})
		}
		for d, evs := range byDay {
			if err := outs[d].hw.Append(evs); err != nil {
				cleanup()
				return nil, fmt.Errorf("lifecycle: append split output: %w", err)
			}
		}
	}

	// Seal, commit, verify each output.
	results := make([]SplitResult, 0, len(created))
	for _, o := range created {
		sealed, err := o.hw.Seal(writer.SealOptions{Now: time.Now(), Sync: opts.Sync})
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("lifecycle: seal split output: %w", err)
		}
		sealed.Manifest.Lineage = &manifest.Lineage{Op: manifest.OpSplit, Parents: []string{bucketID}}
		if err := sealed.Manifest.Seal(); err != nil {
			cleanup()
			return nil, err
		}
		raw, err := sealed.Manifest.Marshal()
		if err != nil {
			cleanup()
			return nil, err
		}
		if err := writeFileAtomic(o.dir, "manifest.json", raw); err != nil {
			cleanup()
			return nil, err
		}
		final := filepath.Join(s.Root, mf.Index, StateWarm, o.id)
		if err := os.Rename(o.dir, final); err != nil {
			cleanup()
			return nil, fmt.Errorf("lifecycle: commit split output: %w", err)
		}
		if opts.Sync {
			if err := syncDir(filepath.Dir(final)); err != nil {
				return nil, err
			}
		}
		if err := verifyBucket(final); err != nil {
			return nil, fmt.Errorf("lifecycle: split output failed verification: %w", err)
		}
		results = append(results, SplitResult{
			BucketID: o.id, Dir: final, Manifest: sealed.Manifest,
			DocCount: sealed.Manifest.DocCount, MinMs: o.min, MaxMs: o.max,
			StoredBytes: sealed.Manifest.StoredBytes,
		})
	}
	created = nil // everything committed; cleanup must not delete committed dirs

	// Register all children, then swap them in in one call so a reader never
	// sees a moment where neither the parent nor some child is active.
	childIDs := make([]string, 0, len(results))
	for _, r := range results {
		if err := s.Catalog.Register(ctx, Record{
			BucketID: r.BucketID, TenantID: r.Manifest.TenantID, Index: r.Manifest.Index,
			State: StateWarm, Dir: r.Dir, ContentHash: r.Manifest.ContentHash,
			MinMs: r.MinMs, MaxMs: r.MaxMs, DocCount: r.DocCount,
			StoredBytes: r.StoredBytes, SealedAt: sealedAt(r.Manifest),
		}); err != nil {
			return nil, fmt.Errorf("lifecycle: register split output: %w", err)
		}
		childIDs = append(childIDs, r.BucketID)
	}
	if err := s.Catalog.SwapActive(ctx, mf.Index, []string{bucketID}, childIDs); err != nil {
		return nil, fmt.Errorf("lifecycle: swap split outputs: %w", err)
	}
	if err := s.Catalog.MarkParentOf(ctx, []string{bucketID}, joinIDs(childIDs)); err != nil {
		return nil, fmt.Errorf("lifecycle: mark split parent: %w", err)
	}
	if s.Emit != nil {
		s.Emit(TierAction{
			BucketID: bucketID, From: StateWarm, To: StateWarm,
			Reason: fmt.Sprintf("split into %d day buckets", len(results)),
		})
	}
	return results, nil
}

// SplitBucketID derives a stable id for one day of a split.
func SplitBucketID(index, parent string, dayMs int64) string {
	h := fnv64a(index)
	h = fnv64aAppend(h, parent)
	return fmt.Sprintf("s_%s_%s_%016x", sanitize(index),
		time.UnixMilli(dayMs).UTC().Format("20060102T000000Z"), h)
}

// dayStart truncates a millisecond timestamp to the start of its UTC day.
func dayStart(ms int64) int64 {
	t := time.UnixMilli(ms).UTC()
	y, mo, d := t.Date()
	return time.Date(y, mo, d, 0, 0, 0, 0, time.UTC).UnixMilli()
}

func joinIDs(ids []string) string {
	out := ""
	for i, id := range ids {
		if i > 0 {
			out += ","
		}
		out += id
	}
	return out
}
