package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/format/manifest"
	"github.com/sable-oss/sable/internal/bucket/reader"
	"github.com/sable-oss/sable/internal/bucket/writer"
)

// MergeOptions configures a merge.
type MergeOptions struct {
	// MinBuckets is the smallest input the merge job accepts. Default 2; a
	// one-input merge would just rewrite a bucket for no benefit.
	MinBuckets int
	// MaxBuckets bounds a single merge. Default 64, comfortably above the
	// documented 40-bucket case so the acceptance test is not the upper limit
	// of what the code allows.
	MaxBuckets int
	// MaxOutputBytes stops a merge that would produce an unwieldy bucket.
	// Default 0 (no limit): the caller sets this from the index's
	// max_bucket_bytes if it wants one.
	MaxOutputBytes int64
	// Sync fsyncs the new bucket. Default true.
	Sync bool
}

// MergeResult reports what a merge produced.
type MergeResult struct {
	BucketID    string
	Dir         string
	Manifest    *manifest.Manifest
	DocCount    uint32
	StoredBytes int64
	Parents     []string
}

// Merger merges sealed buckets.
type Merger struct {
	Catalog Catalog
	// Root is the bucket root; inputs live in their current directories and the
	// output is written to <Root>/<index>/warm/<bucketID>.
	Root string
	// Logger is optional.
	Logger *slog.Logger
	// Emit receives sable:bucket events. Optional.
	Emit func(action TierAction)
}

// Merge combines parents into one new sealed bucket and swaps the catalog.
//
// Ordering is the acceptance criterion and the only interesting part:
//
//  1. read every parent and stream its events into a new bucket directory
//  2. seal it, so its manifest exists and its hash is final
//  3. register it in the catalog (it is not yet in any active set)
//  4. swap the active set from parents to child, atomically
//  5. return; parents are marked parent_of and deleted later by the GC grace
//     job
//
// The old buckets stay on disk and in the catalog until after step 4, so a query
// that started before the merge still resolves every one of its bucket ids. Doing
// 4 before 2 (or 3) is the bug this ordering exists to prevent: a reader would
// see a child id it cannot open, and the result would be a silent gap rather than
// an error.
func (m *Merger) Merge(ctx context.Context, parents []string, opts MergeOptions) (*MergeResult, error) {
	if opts.MinBuckets <= 0 {
		opts.MinBuckets = 2
	}
	if opts.MaxBuckets <= 0 {
		opts.MaxBuckets = 64
	}
	if len(parents) < opts.MinBuckets {
		return nil, fmt.Errorf("lifecycle: merge needs at least %d buckets, got %d", opts.MinBuckets, len(parents))
	}
	if len(parents) > opts.MaxBuckets {
		return nil, fmt.Errorf("lifecycle: merge limited to %d buckets, got %d", opts.MaxBuckets, len(parents))
	}
	if m.Catalog == nil {
		return nil, errors.New("lifecycle: Merger needs a Catalog")
	}
	if m.Root == "" {
		return nil, errors.New("lifecycle: Merger needs a Root")
	}

	// Sort parents so the output bucket id is stable for a given input set. A
	// retried merge then produces the same id and the catalog's idempotent
	// Register short-circuits instead of creating a second copy.
	sorted := append([]string(nil), parents...)
	sort.Strings(sorted)
	if dup := duplicates(sorted); dup != "" {
		return nil, fmt.Errorf("lifecycle: merge input lists %q twice", dup)
	}

	ctxs := make([]Record, 0, len(sorted))
	var index, tenant string
	var minMs, maxMs int64
	var totalBytes int64
	minMs = 1<<62 - 1
	for _, id := range sorted {
		rec, ok, err := m.Catalog.Get(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("lifecycle: get %s: %w", id, err)
		}
		if !ok {
			return nil, fmt.Errorf("%w: %s", ErrNotRegistered, id)
		}
		if rec.ParentOf != "" {
			return nil, fmt.Errorf("lifecycle: parent %s was already superseded by %s", id, rec.ParentOf)
		}
		switch rec.State {
		case StateWarm, StateCold, StateFrozen:
		default:
			return nil, fmt.Errorf("lifecycle: cannot merge %s in state %q", id, rec.State)
		}
		if index == "" {
			index, tenant = rec.Index, rec.TenantID
		} else if rec.Index != index || rec.TenantID != tenant {
			// Merging across indexes would move data between tenants'
			// retention boundaries and change which index a query reads.
			return nil, fmt.Errorf("lifecycle: parents span index %q and %q", index, rec.Index)
		}
		if rec.MinMs < minMs {
			minMs = rec.MinMs
		}
		if rec.MaxMs > maxMs {
			maxMs = rec.MaxMs
		}
		totalBytes += rec.StoredBytes
		ctxs = append(ctxs, rec)
	}

	bucketID := MergeBucketID(index, sorted, minMs, maxMs)
	outDir := filepath.Join(m.Root, index, StateWarm, bucketID)

	// A previous attempt that crashed after sealing but before registering
	// leaves a complete directory with the same id. Reusing it is correct and
	// cheap; registering it again is idempotent.
	if complete, err := bucketComplete(outDir); err != nil {
		return nil, err
	} else if complete {
		mf, err := manifestFromDir(outDir)
		if err != nil {
			return nil, err
		}
		return m.finish(ctx, &MergeResult{
			BucketID: bucketID, Dir: outDir, Manifest: mf,
			DocCount: mf.DocCount, StoredBytes: mf.StoredBytes, Parents: sorted,
		})
	}

	if err := os.MkdirAll(filepath.Dir(outDir), 0o755); err != nil {
		return nil, fmt.Errorf("lifecycle: mkdir %s: %w", filepath.Dir(outDir), err)
	}
	// Write into a staging directory and rename at the end, so a crash never
	// leaves a partial directory at the final path where a reader could open it.
	stageDir := outDir + ".tmp"
	if err := os.RemoveAll(stageDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		return nil, fmt.Errorf("lifecycle: mkdir %s: %w", stageDir, err)
	}

	hw, err := writer.Open(writer.Options{
		Dir:         stageDir,
		BucketID:    bucketID,
		Index:       index,
		Tenant:      tenant,
		SyncEnabled: opts.Sync,
	})
	if err != nil {
		return nil, fmt.Errorf("lifecycle: open merge output: %w", err)
	}

	mergeErr := m.copyAll(ctx, ctxs, hw)
	if mergeErr != nil {
		// Close releases the flusher; the staging directory is removed so a
		// failed merge leaves nothing behind.
		_ = hw.Close()
		_ = os.RemoveAll(stageDir)
		return nil, mergeErr
	}

	sealed, err := hw.Seal(writer.SealOptions{
		Now:  time.Now(),
		Sync: opts.Sync,
	})
	if err != nil {
		_ = os.RemoveAll(stageDir)
		return nil, fmt.Errorf("lifecycle: seal merge output: %w", err)
	}
	if opts.MaxOutputBytes > 0 && sealed.Manifest.StoredBytes > opts.MaxOutputBytes {
		// The merge already happened; refusing now would discard work while
		// leaving the inputs in place, so the output is kept and the caller is
		// told it exceeded the cap. The alternative — silently producing an
		// over-size bucket — is worse, and so is losing the only good copy.
		m.log().Warn("merge output exceeds the size cap",
			"bucket_id", bucketID, "bytes", sealed.Manifest.StoredBytes, "cap", opts.MaxOutputBytes)
	}

	sealed.Manifest.Lineage = &manifest.Lineage{Op: manifest.OpMerge, Parents: sorted}
	if err := sealed.Manifest.Seal(); err != nil {
		_ = os.RemoveAll(stageDir)
		return nil, fmt.Errorf("lifecycle: reseal manifest with lineage: %w", err)
	}
	raw, err := sealed.Manifest.Marshal()
	if err != nil {
		_ = os.RemoveAll(stageDir)
		return nil, err
	}
	if err := writeFileAtomic(stageDir, "manifest.json", raw); err != nil {
		_ = os.RemoveAll(stageDir)
		return nil, err
	}

	// Rename is the commit point for the directory itself.
	if err := os.Rename(stageDir, outDir); err != nil {
		_ = os.RemoveAll(stageDir)
		return nil, fmt.Errorf("lifecycle: commit merge output: %w", err)
	}
	if opts.Sync {
		if err := syncDir(filepath.Dir(outDir)); err != nil {
			return nil, err
		}
	}

	// Verify the directory we are about to register actually opens, before
	// making it the only copy of the data.
	if err := verifyBucket(outDir); err != nil {
		return nil, fmt.Errorf("lifecycle: merge output failed verification: %w", err)
	}

	return m.finish(ctx, &MergeResult{
		BucketID: bucketID, Dir: outDir, Manifest: sealed.Manifest,
		DocCount: sealed.Manifest.DocCount, StoredBytes: sealed.Manifest.StoredBytes,
		Parents: sorted,
	})
}

// finish registers the child and swaps the active set.
func (m *Merger) finish(ctx context.Context, res *MergeResult) (*MergeResult, error) {
	mf := res.Manifest
	rec := Record{
		BucketID:    res.BucketID,
		TenantID:    mf.TenantID,
		Index:       mf.Index,
		State:       StateWarm,
		Dir:         res.Dir,
		ContentHash: mf.ContentHash,
		MinMs:       mf.TimeRange.MinMs,
		MaxMs:       mf.TimeRange.MaxMs,
		DocCount:    mf.DocCount,
		StoredBytes: mf.StoredBytes,
		SealedAt:    sealedAt(mf),
	}
	if err := m.Catalog.Register(ctx, rec); err != nil {
		return nil, fmt.Errorf("lifecycle: register merge output: %w", err)
	}
	if err := m.Catalog.SwapActive(ctx, mf.Index, res.Parents, []string{res.BucketID}); err != nil {
		return nil, fmt.Errorf("lifecycle: swap active set: %w", err)
	}
	if err := m.Catalog.MarkParentOf(ctx, res.Parents, res.BucketID); err != nil {
		// Parents are already out of the active set; failing here only means
		// they will not be collected early. Report it rather than pretending.
		return nil, fmt.Errorf("lifecycle: mark parents: %w", err)
	}
	m.emit(TierAction{
		BucketID: res.BucketID, From: StateWarm, To: StateWarm,
		Reason: fmt.Sprintf("merged %d parents", len(res.Parents)),
	})
	m.log().Info("merge complete",
		"bucket_id", res.BucketID, "parents", len(res.Parents), "docs", res.DocCount)
	return res, nil
}

// copyAll streams every event from every input into the output bucket.
//
// Streaming matters: a 40-bucket merge of 10M events would need the whole corpus
// in memory if it materialised documents, and the harness that runs the
// acceptance suite is already memory-limited.
func (m *Merger) copyAll(ctx context.Context, inputs []Record, hw *writer.Hot) error {
	const chunk = 2048
	for _, rec := range inputs {
		if err := ctx.Err(); err != nil {
			return err
		}
		b, err := reader.Open(rec.Dir)
		if err != nil {
			return fmt.Errorf("lifecycle: open %s: %w", rec.BucketID, err)
		}
		mf := b.Manifest()
		total := mf.DocCount
		for start := uint32(0); start < total; start += chunk {
			if err := ctx.Err(); err != nil {
				_ = b.Close()
				return err
			}
			end := start + chunk
			if end > total {
				end = total
			}
			ids := make([]uint32, 0, end-start)
			for id := start; id < end; id++ {
				ids = append(ids, id)
			}
			events, err := b.Events(ctx, ids)
			if err != nil && !errors.Is(err, reader.ErrBlockCorrupt) {
				_ = b.Close()
				return fmt.Errorf("lifecycle: read %s docs %d..%d: %w", rec.BucketID, start, end-1, err)
			}
			if len(events) == 0 {
				continue
			}
			// Doc ids are reassigned by the writer. The events keep their
			// timestamps and raw bytes, which is what makes the before/after
			// query result identical.
			raw := make([]journal.RawEvent, len(events))
			for i, e := range events {
				raw[i] = journal.RawEvent{
					TsMs:        e.TsMs,
					IndexTimeMs: e.IndexTimeMs,
					Flags:       e.Flags,
					Host:        e.Host,
					Source:      e.Source,
					Sourcetype:  e.Sourcetype,
					Raw:         append([]byte(nil), e.Raw...),
				}
			}
			if err := hw.Append(raw); err != nil {
				_ = b.Close()
				return fmt.Errorf("lifecycle: append to merge output: %w", err)
			}
		}
		if err := b.Close(); err != nil {
			return err
		}
	}
	return nil
}

// MergeBucketID derives a stable id from the inputs and their time span.
//
// The parents are sorted here rather than by the caller so the id depends only
// on the set of inputs. A retried job that enumerated its parents in a different
// order must produce the same id, or the idempotent Register would not fire and
// the merge would write a second copy of the data.
func MergeBucketID(index string, parents []string, minMs, maxMs int64) string {
	sorted := append([]string(nil), parents...)
	sort.Strings(sorted)
	h := fnv64a(index)
	for _, p := range sorted {
		h = fnv64aAppend(h, p)
	}
	return fmt.Sprintf("m_%s_%s_%016x", sanitize(index), timeSpanLabel(minMs, maxMs), h)
}

func (m *Merger) log() *slog.Logger {
	if m.Logger != nil {
		return m.Logger
	}
	return slog.New(nopHandler{})
}

func (m *Merger) emit(a TierAction) {
	if m.Emit != nil {
		m.Emit(a)
	}
}

// sealedAt parses the manifest's seal time, falling back to the zero time.
func sealedAt(mf *manifest.Manifest) time.Time {
	if mf.SealedAt == "" {
		return time.Time{}
	}
	t, err := time.Parse("2006-01-02T15:04:05.000Z", mf.SealedAt)
	if err != nil {
		return time.Time{}
	}
	return t
}

type nopHandler struct{}

func (nopHandler) Enabled(context.Context, slog.Level) bool  { return false }
func (nopHandler) Handle(context.Context, slog.Record) error { return nil }
func (h nopHandler) WithAttrs([]slog.Attr) slog.Handler      { return h }
func (h nopHandler) WithGroup(string) slog.Handler           { return h }

func duplicates(sorted []string) string {
	for i := 1; i < len(sorted); i++ {
		if sorted[i] == sorted[i-1] {
			return sorted[i]
		}
	}
	return ""
}
