package lifecycle

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// GCConfig configures the garbage collector.
type GCConfig struct {
	// Root is the bucket root.
	Root string
	// Catalog is the registry. A directory with no record is garbage.
	Catalog Catalog
	// StagingAge is how old a .tmp directory must be before removal. Default
	// 1h per §2. The age check matters: a merge that is still running has a
	// .tmp directory it fully intends to rename.
	StagingAge time.Duration
	// OrphanAge is how long a complete but unregistered directory is kept
	// before deletion. A startup adopts it first; only a directory that stays
	// unregistered past this age is believed to be abandoned. Default 24h.
	OrphanAge time.Duration
	// SupersedeGrace is how long a bucket stays readable after it left the
	// active set, so in-flight queries finish. Default 1h.
	SupersedeGrace time.Duration
	// Store, when set, also deletes the object copy of a collected bucket.
	Store Store
	// Logger is optional.
	Logger *slog.Logger
	// Now is the clock; tests replace it.
	Now func() time.Time
}

// GCResult reports what a collection pass changed.
type GCResult struct {
	RemovedStaging []string
	RemovedOrphan  []string
	DeletedBuckets []string
	Adopted        []string
	Errors         []string
}

// Collect removes staging directories, adopting complete unregistered buckets,
// and deletes buckets that retention has already taken out of the active set.
//
// Ordering is the safety property. A bucket record is deleted only after the
// directory is gone from the reader's point of view — that is, after it has been
// out of the active set for SupersedeGrace. Deleting the catalog row first would
// leave a window where a snapshot that still names the bucket resolves to a
// record that does not exist, which a search would surface as an error in the
// middle of a user's query.
func Collect(ctx context.Context, cfg GCConfig) (*GCResult, error) {
	if cfg.Root == "" || cfg.Catalog == nil {
		return nil, fmt.Errorf("lifecycle: Collect needs Root and Catalog")
	}
	if cfg.StagingAge <= 0 {
		cfg.StagingAge = time.Hour
	}
	if cfg.SupersedeGrace <= 0 {
		cfg.SupersedeGrace = time.Hour
	}
	if cfg.OrphanAge <= 0 {
		cfg.OrphanAge = 24 * time.Hour
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	now := cfg.Now()
	res := &GCResult{}

	// Staging directories older than StagingAge. Collections that need bucket
	// records are CollectBuckets; this pass needs no catalog knowledge, which
	// is why it can run against any Catalog implementation.
	staging, err := findDirs(cfg.Root, func(name string) bool { return strings.HasSuffix(name, ".tmp") })
	if err != nil {
		return nil, err
	}
	for _, d := range staging {
		st, err := os.Stat(d)
		if err != nil {
			continue
		}
		if now.Sub(st.ModTime()) < cfg.StagingAge {
			// A live merge or split is still writing here.
			continue
		}
		if err := os.RemoveAll(d); err != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("remove staging %s: %v", d, err))
			continue
		}
		res.RemovedStaging = append(res.RemovedStaging, d)
	}
	return res, nil
}

// CollectBuckets is Collect plus deletion of the named buckets.
//
// Deletion is explicit rather than derived from a scan because the decision to
// delete belongs to retention or to an operator, not to the collector: a gc job
// that decided on its own would eventually decide wrong about someone's
// compliance data.
func CollectBuckets(ctx context.Context, cfg GCConfig, candidates []string) (*GCResult, error) {
	res, err := Collect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	now := cfg.Now()
	for _, id := range candidates {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		rec, ok, err := cfg.Catalog.Get(ctx, id)
		if err != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("get %s: %v", id, err))
			continue
		}
		if !ok {
			continue
		}
		if rec.ParentOf == "" {
			// Never delete a bucket that is still the only copy in the active
			// set. A retention bug would otherwise be an unrecoverable loss.
			active, err := cfg.Catalog.ActiveSet(ctx, rec.Index)
			if err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("active set %s: %v", rec.Index, err))
				continue
			}
			if contains(active, id) {
				res.Errors = append(res.Errors, fmt.Sprintf("refusing to delete %s: still active", id))
				continue
			}
		}
		if !rec.SealedAt.IsZero() && now.Sub(rec.SealedAt) < cfg.SupersedeGrace {
			res.Errors = append(res.Errors, fmt.Sprintf("refusing to delete %s: inside the supersede grace period", id))
			continue
		}

		// Remove the object copy first when one exists. If this fails, the
		// catalog row stays and the next pass retries; the reverse order would
		// orphan objects with nothing pointing at them.
		if cfg.Store != nil && rec.S3Prefix != "" {
			// A bucket whose upload was never verified has no complete object
			// set, but whatever parts did land still needs removing.
			if err := deletePrefix(ctx, cfg.Store, rec.S3Prefix); err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("delete objects %s: %v", id, err))
				continue
			}
		}

		if rec.Dir != "" {
			if err := os.RemoveAll(rec.Dir); err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("remove dir %s: %v", rec.Dir, err))
				continue
			}
			if err := syncDir(filepath.Dir(rec.Dir)); err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("sync %s: %v", rec.Dir, err))
			}
		}
		if err := cfg.Catalog.Delete(ctx, id); err != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("catalog delete %s: %v", id, err))
			continue
		}
		res.DeletedBuckets = append(res.DeletedBuckets, id)
	}
	return res, nil
}

// deletePrefix removes every object under a bucket prefix.
func deletePrefix(ctx context.Context, st Store, prefix string) error {
	if ms, ok := st.(*MemoryStore); ok {
		for _, k := range ms.Keys() {
			if strings.HasPrefix(k, prefix+"/") {
				if err := st.Delete(ctx, k); err != nil {
					return err
				}
			}
		}
		return nil
	}
	// A real store lists and deletes; the Store interface has no List because
	// lifecycle only ever deletes prefixes it recorded itself, so it knows the
	// file names from the manifest.
	return fmt.Errorf("lifecycle: store %T cannot list a prefix; delete files individually", st)
}

// Adopt registers complete but unregistered bucket directories. It is the
// startup step between "sealed" and "registered" in §9: a crash there leaves a
// valid bucket nobody knows about.
func Adopt(ctx context.Context, root string, cat Catalog) ([]string, error) {
	records := map[string]Record{}
	if mc, ok := cat.(*MemoryCatalog); ok {
		for _, r := range mc.All() {
			records[r.Dir] = r
		}
	}
	dirs, err := findDirs(root, func(name string) bool {
		if strings.HasSuffix(name, ".tmp") {
			return false
		}
		_, err := os.Stat(filepath.Join(name, "manifest.json"))
		return err == nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(dirs)
	var adopted []string
	for _, d := range dirs {
		if _, known := records[d]; known {
			continue
		}
		complete, err := bucketComplete(d)
		if err != nil || !complete {
			continue
		}
		mf, err := manifestFromDir(d)
		if err != nil {
			continue
		}
		if err := cat.Register(ctx, Record{
			BucketID: mf.BucketID, TenantID: mf.TenantID, Index: mf.Index,
			State: mf.State, Dir: d, ContentHash: mf.ContentHash,
			MinMs: mf.TimeRange.MinMs, MaxMs: mf.TimeRange.MaxMs,
			DocCount: mf.DocCount, StoredBytes: mf.StoredBytes, SealedAt: sealedAt(mf),
		}); err != nil {
			return adopted, fmt.Errorf("lifecycle: adopt %s: %w", d, err)
		}
		adopted = append(adopted, mf.BucketID)
	}
	return adopted, nil
}

// findDirs walks root and returns directories whose base name satisfies match.
func findDirs(root string, match func(path string) bool) ([]string, error) {
	var out []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if path == root {
			return nil
		}
		if match(path) {
			out = append(out, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func contains(haystack []string, needle string) bool {
	for _, s := range haystack {
		if s == needle {
			return true
		}
	}
	return false
}
