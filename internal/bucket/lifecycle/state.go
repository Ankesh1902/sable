package lifecycle

import (
	"fmt"
	"sort"
	"time"
)

// Bucket states, mirroring the manifest and the SQL enum.
const (
	StateHot     = "hot"
	StateWarm    = "warm"
	StateCold    = "cold"
	StateFrozen  = "frozen"
	StateCorrupt = "corrupt"
)

// transitions is the state machine from §9. Every edge is legal exactly once
// per bucket, except into corrupt, which is reachable from anywhere and
// terminal for automation.
//
// frozen → warm exists for a restore: a frozen bucket is reintroduced on disk
// so a query can read it locally, then it returns to frozen when the restore
// expires. It is not a normal tiering edge, so it is gated behind an explicit
// restore call rather than the automatic tierer.
var transitions = map[string]map[string]struct{}{
	StateHot:  {StateWarm: {}, StateCorrupt: {}},
	StateWarm: {StateCold: {}, StateCorrupt: {}, StateHot: {}},
	// warm→hot is only used by a restore that materialises a cold bucket back
	// into an appendable form; the tierer never takes it.
	StateCold:    {StateFrozen: {}, StateWarm: {}, StateCorrupt: {}},
	StateFrozen:  {StateCold: {}, StateWarm: {}, StateCorrupt: {}},
	StateCorrupt: {},
}

// ValidateTransition reports whether from→to is permitted.
func ValidateTransition(from, to string) error {
	if _, ok := transitions[from]; !ok {
		return fmt.Errorf("%w: unknown state %q", ErrInvalidTransition, from)
	}
	if _, ok := transitions[from][to]; !ok {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	return nil
}

// TierPolicy decides when a bucket moves down a tier.
type TierPolicy struct {
	// WarmToCold is how long a bucket stays warm after sealing. Default 7 days.
	WarmToCold time.Duration
	// ColdToFrozen is how long a bucket stays cold. Default 30 days, i.e. the
	// time it may still be needed for an ad-hoc investigation before it becomes
	// archive-only.
	ColdToFrozen time.Duration
	// KeepWarmBytes keeps at least this much recent data local regardless of
	// age, so a query over yesterday's data never touches object storage.
	KeepWarmBytes int64
}

// DefaultTierPolicy returns the documented defaults.
func DefaultTierPolicy() TierPolicy {
	return TierPolicy{
		WarmToCold:    7 * 24 * time.Hour,
		ColdToFrozen:  30 * 24 * time.Hour,
		KeepWarmBytes: 20 << 30,
	}
}

// TierAction is one bucket's next move.
type TierAction struct {
	BucketID string
	From     string
	To       string
	Reason   string
}

// PlanTiering computes the tiering moves for an index.
//
// Buckets are considered newest first, and local bytes are accumulated until
// KeepWarmBytes is reached; everything newer stays warm no matter how old the
// policy says it is. That keeps the guarantee "recent queries are local" true
// even when an index is small enough that the age rule would evict everything.
func PlanTiering(records []Record, policy TierPolicy, now time.Time) []TierAction {
	if policy.WarmToCold <= 0 {
		policy = DefaultTierPolicy()
	}
	sorted := append([]Record(nil), records...)
	// Newest first by sealed time, then bucket id for determinism.
	sortRecordsNewestFirst(sorted)

	var kept int64
	var out []TierAction
	for _, r := range sorted {
		if r.State != StateWarm && r.State != StateCold {
			continue
		}
		if r.State == StateWarm {
			kept += r.StoredBytes
			if kept <= policy.KeepWarmBytes {
				continue
			}
		}
		age := now.Sub(r.SealedAt)
		switch r.State {
		case StateWarm:
			if age >= policy.WarmToCold {
				out = append(out, TierAction{
					BucketID: r.BucketID, From: StateWarm, To: StateCold,
					Reason: fmt.Sprintf("sealed %s ago", age.Round(time.Hour)),
				})
			}
		case StateCold:
			if age >= policy.WarmToCold+policy.ColdToFrozen {
				out = append(out, TierAction{
					BucketID: r.BucketID, From: StateCold, To: StateFrozen,
					Reason: fmt.Sprintf("cold for %s", (age - policy.WarmToCold).Round(time.Hour)),
				})
			}
		}
	}
	return out
}

// RetentionPolicy decides what may be deleted.
type RetentionPolicy struct {
	// MaxAge deletes buckets whose newest event is older than this. Zero means
	// keep forever, which is a deliberate configuration.
	MaxAge time.Duration
	// MaxBytesPerIndex deletes the oldest buckets until the index is under this
	// size. Zero means no size cap.
	MaxBytesPerIndex int64
	// GraceAfterSupersede keeps a bucket for this long after it was replaced by
	// a merge or split, so an in-flight query holding the old snapshot can
	// finish. Default 1h, matching the gc delay in §2.
	GraceAfterSupersede time.Duration
}

// DefaultRetentionPolicy returns the documented defaults.
func DefaultRetentionPolicy() RetentionPolicy {
	return RetentionPolicy{
		MaxAge:              90 * 24 * time.Hour,
		GraceAfterSupersede: time.Hour,
	}
}

// RetentionAction is one bucket to delete.
type RetentionAction struct {
	BucketID string
	Reason   string
	Bytes    int64
}

// PlanRetention computes deletions for an index.
//
// Two rules can fire independently: age and total size. Age is applied first so
// a size cap never causes the deletion of data that is still inside its
// retention window while an expired bucket remains.
func PlanRetention(records []Record, policy RetentionPolicy, now time.Time) []RetentionAction {
	if policy.GraceAfterSupersede <= 0 {
		policy.GraceAfterSupersede = time.Hour
	}
	sorted := append([]Record(nil), records...)
	sortRecordsOldestFirst(sorted)

	deleted := make(map[string]struct{})
	var out []RetentionAction
	var remaining int64
	for _, r := range sorted {
		if r.State == StateCorrupt {
			// Quarantined data is an operator decision, never automated.
			continue
		}
		remaining += r.StoredBytes
	}

	for _, r := range sorted {
		if r.State == StateCorrupt {
			continue
		}
		if _, gone := deleted[r.BucketID]; gone {
			continue
		}
		// A superseded bucket is deletable only after the grace period.
		if r.ParentOf != "" {
			if now.Sub(r.SealedAt) >= policy.GraceAfterSupersede {
				out = append(out, RetentionAction{
					BucketID: r.BucketID, Bytes: r.StoredBytes,
					Reason: fmt.Sprintf("superseded by %s", r.ParentOf),
				})
				deleted[r.BucketID] = struct{}{}
				remaining -= r.StoredBytes
			}
			continue
		}
		if policy.MaxAge > 0 {
			newest := time.UnixMilli(r.MaxMs)
			if r.MaxMs == 0 {
				newest = r.SealedAt
			}
			if now.Sub(newest) >= policy.MaxAge {
				out = append(out, RetentionAction{
					BucketID: r.BucketID, Bytes: r.StoredBytes,
					Reason: fmt.Sprintf("newest event is %s old", now.Sub(newest).Round(time.Hour)),
				})
				deleted[r.BucketID] = struct{}{}
				remaining -= r.StoredBytes
			}
		}
	}

	if policy.MaxBytesPerIndex > 0 && remaining > policy.MaxBytesPerIndex {
		for _, r := range sorted {
			if remaining <= policy.MaxBytesPerIndex {
				break
			}
			if r.State == StateCorrupt || r.ParentOf != "" {
				continue
			}
			if _, gone := deleted[r.BucketID]; gone {
				continue
			}
			out = append(out, RetentionAction{
				BucketID: r.BucketID, Bytes: r.StoredBytes,
				Reason: fmt.Sprintf("index is %d bytes over the %d byte cap",
					remaining-policy.MaxBytesPerIndex, policy.MaxBytesPerIndex),
			})
			deleted[r.BucketID] = struct{}{}
			remaining -= r.StoredBytes
		}
	}
	return out
}

func sortRecordsNewestFirst(rs []Record) {
	sort.SliceStable(rs, func(i, j int) bool {
		if !rs[i].SealedAt.Equal(rs[j].SealedAt) {
			return rs[i].SealedAt.After(rs[j].SealedAt)
		}
		return rs[i].BucketID < rs[j].BucketID
	})
}

func sortRecordsOldestFirst(rs []Record) {
	sort.SliceStable(rs, func(i, j int) bool {
		if !rs[i].SealedAt.Equal(rs[j].SealedAt) {
			return rs[i].SealedAt.Before(rs[j].SealedAt)
		}
		return rs[i].BucketID < rs[j].BucketID
	})
}
