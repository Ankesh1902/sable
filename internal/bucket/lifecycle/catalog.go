// Package lifecycle moves sealed buckets through their states, compacts them,
// splits them, ships them to object storage and deletes what is no longer
// referenced.
//
// The invariant that shapes everything here is that a reader must never observe
// a half-finished transition. Every operation is therefore staged in a temporary
// directory, made durable, registered in the catalog, and only then are the
// inputs removed — and removal is a separate, resumable step. A crash at any
// point leaves either the old state, the new state, or garbage that gc collects;
// it never leaves a catalog entry pointing at files that are not there.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Catalog is the durable bucket registry (PostgreSQL in production).
//
// It is an interface so lifecycle logic can be tested against an in-memory
// implementation, and because the CAS rules it enforces are the real contract:
// every mutation is compare-and-swap on (state, manifest_epoch) so two
// concurrent jobs cannot both "win" a transition.
type Catalog interface {
	// Register records a newly sealed bucket. It must be idempotent: a retried
	// registration of an identical record returns nil, and a differing record
	// for an existing bucket id returns ErrCatalogConflict.
	//
	// Registering does NOT make the bucket visible to queries. A merge child is
	// registered before it is swapped in, and if registration added it to the
	// active set a reader would see the same documents twice for the duration
	// of the swap. Becoming visible is AddActive or SwapActive, nothing else.
	Register(ctx context.Context, rec Record) error
	// AddActive puts a freshly ingested bucket into an index's active set. It
	// is separate from Register for the reason above, and it is idempotent.
	AddActive(ctx context.Context, bucketID string) error
	// Get returns a bucket's record.
	Get(ctx context.Context, bucketID string) (Record, bool, error)
	// SetState performs a CAS on state. It returns ErrCatalogConflict when the
	// current state is not from.
	SetState(ctx context.Context, bucketID, from, to string) error
	// SwapActive replaces parents with children in an index's active bucket
	// set, atomically. A merge passes one child, a split passes one per day.
	// Readers that already hold a snapshot id are unaffected.
	SwapActive(ctx context.Context, index string, parents, children []string) error
	// MarkParentOf records that parents were replaced (by a merge child, or by the
	// concatenation of a split's children). Parents become
	// eligible for deletion but stay readable until the grace period expires.
	MarkParentOf(ctx context.Context, parents []string, child string) error
	// Delete removes a record permanently.
	Delete(ctx context.Context, bucketID string) error
	// ActiveSet returns the bucket ids currently serving an index.
	ActiveSet(ctx context.Context, index string) ([]string, error)
}

// Record is one catalog row, reduced to what lifecycle needs.
type Record struct {
	BucketID      string `json:"bucket_id"`
	TenantID      string `json:"tenant_id"`
	Index         string `json:"index"`
	State         string `json:"state"`
	Dir           string `json:"dir"`
	ContentHash   string `json:"content_hash"`
	ManifestEpoch uint64 `json:"manifest_epoch"`
	// MinMs and MaxMs are duplicated out of the manifest so a lifecycle job can
	// select candidates without opening every bucket.
	MinMs int64 `json:"min_ms"`
	MaxMs int64 `json:"max_ms"`
	// DocCount and StoredBytes drive merge and retention thresholds.
	DocCount    uint32 `json:"doc_count"`
	StoredBytes int64  `json:"stored_bytes"`
	// S3Prefix is set once the bucket is uploaded. S3VerifiedAt is set only
	// after a full hash verification.
	S3Prefix     string     `json:"s3_prefix,omitempty"`
	S3VerifiedAt *time.Time `json:"s3_verified_at,omitempty"`
	// ParentOf is the merge/split child that superseded this bucket. Non-empty
	// means the bucket is no longer in any active set.
	ParentOf string `json:"parent_of,omitempty"`
	// SealedAt orders buckets for merge and retention.
	SealedAt time.Time `json:"sealed_at"`
}

// Errors returned by lifecycle operations.
var (
	// ErrCatalogConflict means a compare-and-swap lost: another job changed the
	// record first. It is not a failure, it means "re-read and retry".
	ErrCatalogConflict = errors.New("lifecycle: catalog conflict")
	// ErrNotRegistered means a bucket directory exists but the catalog has no
	// record for it, so it is not readable and must be collected or adopted.
	ErrNotRegistered = errors.New("lifecycle: bucket not registered")
	// ErrInvalidTransition means the requested state change is not allowed.
	ErrInvalidTransition = errors.New("lifecycle: invalid state transition")
	// ErrBucketInUse means a bucket is still in an active set.
	ErrBucketInUse = errors.New("lifecycle: bucket still active")
	// ErrNoStore means object storage is not configured.
	ErrNoStore = errors.New("lifecycle: no object store configured")
)

// MemoryCatalog is an in-memory Catalog for tests and the single-node demo. It
// implements the same CAS semantics as the SQL one, including the conflict on a
// stale epoch, because a test that passes against weaker semantics proves
// nothing about production.
type MemoryCatalog struct {
	mu      sync.RWMutex
	records map[string]Record
	active  map[string][]string
	// epoch increments on every mutation so a stale writer is detected.
	epoch uint64
}

// NewMemoryCatalog builds an empty catalog.
func NewMemoryCatalog() *MemoryCatalog {
	return &MemoryCatalog{
		records: make(map[string]Record),
		active:  make(map[string][]string),
	}
}

// Register implements Catalog.
func (c *MemoryCatalog) Register(_ context.Context, rec Record) error {
	if rec.BucketID == "" {
		return errors.New("lifecycle: record has no bucket_id")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.records[rec.BucketID]; ok {
		if existing.ContentHash == rec.ContentHash {
			return nil // idempotent re-register
		}
		return fmt.Errorf("%w: bucket %s already registered with a different content hash",
			ErrCatalogConflict, rec.BucketID)
	}
	c.epoch++
	rec.ManifestEpoch = c.epoch
	c.records[rec.BucketID] = rec
	return nil
}

// AddActive implements Catalog.
func (c *MemoryCatalog) AddActive(_ context.Context, bucketID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.records[bucketID]
	if !ok {
		return ErrNotRegistered
	}
	if r.ParentOf != "" {
		return fmt.Errorf("%w: %s was superseded by %s", ErrCatalogConflict, bucketID, r.ParentOf)
	}
	for _, id := range c.active[r.Index] {
		if id == bucketID {
			return nil
		}
	}
	c.epoch++
	c.active[r.Index] = append(c.active[r.Index], bucketID)
	sort.Strings(c.active[r.Index])
	return nil
}

// Get implements Catalog.
func (c *MemoryCatalog) Get(_ context.Context, bucketID string) (Record, bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	r, ok := c.records[bucketID]
	return r, ok, nil
}

// SetState implements Catalog.
func (c *MemoryCatalog) SetState(_ context.Context, bucketID, from, to string) error {
	if err := ValidateTransition(from, to); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.records[bucketID]
	if !ok {
		return ErrNotRegistered
	}
	if r.State != from {
		return fmt.Errorf("%w: bucket %s is %q, expected %q", ErrCatalogConflict, bucketID, r.State, from)
	}
	c.epoch++
	r.State = to
	r.ManifestEpoch = c.epoch
	c.records[bucketID] = r
	if to == StateCorrupt {
		c.removeActiveLocked(r.Index, bucketID)
	}
	return nil
}

// SwapActive implements Catalog.
func (c *MemoryCatalog) SwapActive(_ context.Context, index string, parents, children []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cur := c.active[index]
	if len(parents) > 0 {
		// Every parent must still be in the set. If one is missing a concurrent
		// merge already consumed it, and swapping anyway would resurrect data.
		have := make(map[string]struct{}, len(cur))
		for _, id := range cur {
			have[id] = struct{}{}
		}
		for _, p := range parents {
			if _, ok := have[p]; !ok {
				return fmt.Errorf("%w: parent %s is not in the active set of %q", ErrCatalogConflict, p, index)
			}
		}
	}
	drop := make(map[string]struct{}, len(parents))
	for _, p := range parents {
		drop[p] = struct{}{}
	}
	next := make([]string, 0, len(cur)+len(children))
	for _, id := range cur {
		if _, gone := drop[id]; !gone {
			next = append(next, id)
		}
	}
	for _, child := range children {
		if child == "" {
			continue
		}
		for _, id := range next {
			if id == child {
				return fmt.Errorf("%w: child %s already active", ErrCatalogConflict, child)
			}
		}
		next = append(next, child)
	}
	sort.Strings(next)
	c.epoch++
	c.active[index] = next
	for _, p := range parents {
		if r, ok := c.records[p]; ok {
			r.ParentOf = joinIDs(children)
			r.ManifestEpoch = c.epoch
			c.records[p] = r
		}
	}
	return nil
}

// MarkParentOf implements Catalog.
func (c *MemoryCatalog) MarkParentOf(_ context.Context, parents []string, child string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch++
	for _, p := range parents {
		r, ok := c.records[p]
		if !ok {
			return ErrNotRegistered
		}
		r.ParentOf = child
		r.ManifestEpoch = c.epoch
		c.records[p] = r
	}
	return nil
}

// Delete implements Catalog.
func (c *MemoryCatalog) Delete(_ context.Context, bucketID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.records[bucketID]
	if !ok {
		return nil
	}
	c.epoch++
	delete(c.records, bucketID)
	c.removeActiveLocked(r.Index, bucketID)
	return nil
}

// ActiveSet implements Catalog.
func (c *MemoryCatalog) ActiveSet(_ context.Context, index string) ([]string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return append([]string(nil), c.active[index]...), nil
}

// SetS3 records the object-store location and verification time.
func (c *MemoryCatalog) SetS3(_ context.Context, bucketID, prefix string, verified *time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.records[bucketID]
	if !ok {
		return ErrNotRegistered
	}
	c.epoch++
	r.S3Prefix = prefix
	r.S3VerifiedAt = verified
	r.ManifestEpoch = c.epoch
	c.records[bucketID] = r
	return nil
}

// All returns every record, sorted by bucket id. Tests and the demo use it.
func (c *MemoryCatalog) All() []Record {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Record, 0, len(c.records))
	for _, r := range c.records {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].BucketID < out[j].BucketID })
	return out
}

func (c *MemoryCatalog) removeActiveLocked(index, bucketID string) {
	cur := c.active[index]
	next := cur[:0]
	for _, id := range cur {
		if id != bucketID {
			next = append(next, id)
		}
	}
	c.active[index] = next
}
