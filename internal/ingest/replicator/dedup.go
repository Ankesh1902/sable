package replicator

import (
	"fmt"
	"sync"
)

// Dedup is the follower's idempotency window.
//
// Replication is at-least-once, so a follower that reconnects mid-window sees
// frames it already applied. The dedup key is the forwarder's idempotency key
// (forwarder_guid, spool_segment, seq), which is stable across retries because
// the forwarder generated it before the first attempt. A sequence-number window
// would not work: the retry may arrive after the primary renumbered.
//
// The window is a bounded FIFO. When it overflows, the oldest keys are evicted
// and a replay of an old frame would be applied twice — which is why the window
// is sized to the longest plausible reconnect (10 minutes of traffic at the
// tenant's rate) rather than to a fixed count.
type Dedup struct {
	mu   sync.Mutex
	seen map[Key]struct{}
	ring []Key
	head int
	size int
	// collisions counts lookups that found a key present, which is the
	// duplicate rate an operator wants to see after an outage.
	duplicates uint64
}

// Key identifies a batch. It matches the forwarder's idempotency key.
type Key struct {
	ForwarderGUID string
	SpoolSegment  uint64
	Seq           uint64
}

// String renders the key for logging.
func (k Key) String() string {
	return fmt.Sprintf("%s/%d/%d", k.ForwarderGUID, k.SpoolSegment, k.Seq)
}

// NewDedup builds a window holding at most capacity keys.
func NewDedup(capacity int) *Dedup {
	if capacity <= 0 {
		capacity = 1 << 20 // 1M keys, per architecture §3 step 6
	}
	return &Dedup{
		seen: make(map[Key]struct{}, capacity),
		ring: make([]Key, capacity),
		size: capacity,
	}
}

// Seen reports whether k was already applied, and records it if not.
//
// The two operations are one method on purpose: a separate Seen-then-Record
// would let two concurrent retries of the same batch both observe "not seen" and
// apply it twice.
func (d *Dedup) Seen(k Key) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.seen[k]; ok {
		d.duplicates++
		return true
	}
	// Evict the oldest key if the ring is full.
	if _, filled := d.seen[d.ring[d.head]]; filled && len(d.seen) >= d.size {
		delete(d.seen, d.ring[d.head])
	}
	d.ring[d.head] = k
	d.head = (d.head + 1) % d.size
	d.seen[k] = struct{}{}
	return false
}

// Len reports how many keys are remembered.
func (d *Dedup) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.seen)
}

// Duplicates reports how many lookups hit an existing key.
func (d *Dedup) Duplicates() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.duplicates
}
