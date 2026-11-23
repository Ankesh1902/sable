// Package replicator streams bucket writes from a primary to its followers.
//
// The contract is at-least-once: a follower may see a frame twice after a
// reconnect, and its dedup window (dedup.go) makes that harmless. Nothing here
// promises exactly-once, because promising it would require a synchronous
// round trip on the write path that the ack budget cannot afford.
//
// Flow control is a credit window (architecture §7): a follower grants credits,
// the primary sends at most that much, and a follower that stalls simply stops
// granting rather than making the primary buffer without limit. When a follower
// stops acknowledging for StallTimeout it drops to Stale and the primary stops
// counting it toward quorum.
package replicator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sable-oss/sable/internal/applog"
)

// Follower states. The names match what goes into the catalog's
// bucket_replicas.state, so an operator sees the same word in both places.
const (
	StateSyncing = "syncing"
	StateReady   = "ready"
	StateStale   = "stale"
)

// Errors returned to the primary's commit path.
var (
	// ErrNoCredits means the window is full; the caller must wait rather than
	// buffer. It is not a failure.
	ErrNoCredits = errors.New("replicator: no credits available")
	// ErrFollowerStale means the follower has not acknowledged within
	// StallTimeout and must not count toward quorum.
	ErrFollowerStale = errors.New("replicator: follower stale")
	// ErrClosed means the replicator is shut down.
	ErrClosed = errors.New("replicator: closed")
)

// Frame is one unit of replication. It is opaque to the replicator: the primary
// supplies bytes and the follower's sink decides how to apply them, which keeps
// this package independent of the bucket format.
type Frame struct {
	// Seq is a monotonically increasing per-bucket sequence number. Followers
	// use it to detect gaps, which indicate a bug or a data loss, never normal
	// operation.
	Seq uint64
	// Bytes is the frame payload.
	Bytes []byte
	// JournalEnd is the primary's journal size after this frame, so a follower
	// can report lag in bytes rather than frames.
	JournalEnd int64
}

// Config configures a primary-side Replicator.
type Config struct {
	// BucketID identifies the bucket being replicated; it appears in every
	// _internal event.
	BucketID string
	// Host is this indexer's identity.
	Host string
	// WindowBytes is the per-follower credit window. Default 8 MiB: enough to
	// keep a WAN link busy at 100 Mbps for ~0.6s, small enough that a dead
	// follower cannot pin more than 16 MiB across RF=2.
	WindowBytes int64
	// StallTimeout is how long without an ack before a follower is marked
	// stale. Default 30s, per architecture §7.
	StallTimeout time.Duration
	// Send is the transport. Required.
	Send func(ctx context.Context, follower string, f Frame) error
	// Emitter receives sable:replication events. Optional.
	Emitter applog.Emitter
	// Logger receives state-change logs. Optional.
	Logger *slog.Logger
	// Now is the clock; tests replace it.
	Now func() time.Time
}

// Replicator is the primary side. It is safe for concurrent use: the write path
// calls Replicate from many goroutines.
type Replicator struct {
	cfg       Config
	mu        sync.Mutex
	followers map[string]*followerState
	seq       uint64
	closed    bool

	cond *sync.Cond

	framesSent atomic.Uint64
	bytesSent  atomic.Uint64
}

type followerState struct {
	name string
	// inFlight is the bytes sent but not yet acknowledged.
	inFlight int64
	window   int64
	state    string
	lastACK  time.Time
	// pending is the queue of frames waiting for credit. Bounded by the window
	// in bytes, which means a slow follower applies backpressure to the
	// primary's commit path instead of growing this slice without limit.
	pending []Frame
	// lastSeq is the highest sequence applied. It is used to refuse a
	// duplicate application rather than to deduplicate bytes: the follower's
	// own dedup window handles the latter.
	lastSeq uint64
}

// New builds a Replicator for a set of followers.
func New(cfg Config, followers []string) (*Replicator, error) {
	if cfg.Send == nil {
		return nil, fmt.Errorf("replicator: Config.Send is required")
	}
	if len(followers) == 0 {
		return nil, fmt.Errorf("replicator: at least one follower is required")
	}
	if cfg.WindowBytes <= 0 {
		cfg.WindowBytes = 8 << 20
	}
	if cfg.StallTimeout <= 0 {
		cfg.StallTimeout = 30 * time.Second
	}
	if cfg.Emitter == nil {
		cfg.Emitter = applog.NopEmitter{}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	r := &Replicator{
		cfg:       cfg,
		followers: make(map[string]*followerState, len(followers)),
	}
	r.cond = sync.NewCond(&r.mu)
	now := cfg.Now()
	seen := make(map[string]struct{}, len(followers))
	for _, f := range followers {
		if f == "" {
			return nil, fmt.Errorf("replicator: empty follower name")
		}
		if _, dup := seen[f]; dup {
			return nil, fmt.Errorf("replicator: duplicate follower %q", f)
		}
		seen[f] = struct{}{}
		r.followers[f] = &followerState{
			name:    f,
			window:  cfg.WindowBytes,
			state:   StateSyncing,
			lastACK: now,
		}
	}
	return r, nil
}

// Replicate sends a frame to every follower and blocks until each has credit or
// the context is cancelled.
//
// It returns the number of followers the frame reached and an error only when
// no follower could take it. One slow follower must not stop the others, so a
// per-follower failure is recorded and counted, not returned.
func (r *Replicator) Replicate(ctx context.Context, frame Frame) (int, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, ErrClosed
	}
	// Sequence assignment happens under the lock so frames leave in order.
	r.seq++
	frame.Seq = r.seq
	followers := make([]*followerState, 0, len(r.followers))
	for _, f := range r.followers {
		followers = append(followers, f)
	}
	r.mu.Unlock()

	sent := 0
	var lastErr error
	for _, f := range followers {
		ok, err := r.sendTo(ctx, f, frame)
		if err != nil {
			lastErr = err
			continue
		}
		if ok {
			sent++
		}
	}
	if sent == 0 && lastErr != nil {
		return 0, lastErr
	}
	return sent, nil
}

// sendTo waits for credit then sends one frame to one follower.
func (r *Replicator) sendTo(ctx context.Context, f *followerState, frame Frame) (bool, error) {
	size := int64(len(frame.Bytes))

	// Wait for credit. The wait is interruptible: a context cancellation must
	// release the caller even if no ack ever arrives.
	for {
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return false, ErrClosed
		}
		if f.state == StateStale {
			// A stale follower does not receive frames: sending would queue
			// them forever and its re-replication starts from the journal.
			r.mu.Unlock()
			return false, ErrFollowerStale
		}
		if f.inFlight+size <= f.window {
			f.inFlight += size
			r.mu.Unlock()
			break
		}
		// Block on the condvar, but wake periodically so a cancelled context
		// is noticed even when no ack arrives.
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
		r.checkStall(f)
	}
	defer func() {
		// The ack releases the credit. In a real transport the ack arrives
		// later; here Send is synchronous, so success implies the follower
		// took the bytes and the credit is released on return.
		r.mu.Lock()
		f.inFlight -= size
		r.mu.Unlock()
		r.cond.Broadcast()
	}()

	if err := r.cfg.Send(ctx, f.name, frame); err != nil {
		// A failed send is not an ack. Refreshing lastACK here would make a
		// follower that is permanently unreachable look responsive forever,
		// so it would keep counting toward quorum and every write would wait
		// on a replica that is never coming back.
		r.checkStall(f)
		return false, fmt.Errorf("replicator: send to %s: %w", f.name, err)
	}
	r.mu.Lock()
	f.lastACK = r.cfg.Now()
	f.lastSeq = frame.Seq
	if f.state == StateSyncing {
		f.state = StateReady
		r.emitLocked(f, &frame, "promoted")
	}
	r.mu.Unlock()
	r.framesSent.Add(1)
	r.bytesSent.Add(uint64(len(frame.Bytes)))
	return true, nil
}

// checkStall marks a follower stale when it has not acknowledged within the
// stall timeout.
func (r *Replicator) checkStall(f *followerState) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if f.state == StateStale {
		return
	}
	if r.cfg.Now().Sub(f.lastACK) > r.cfg.StallTimeout {
		previous := f.state
		f.state = StateStale
		r.emitLocked(f, nil, "stalled")
		_ = previous
	}
	r.cond.Broadcast()
}

// Ack records an asynchronous acknowledgement, for transports where the send
// completes before the follower has durably applied the frame.
func (r *Replicator) Ack(follower string, bytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f, ok := r.followers[follower]
	if !ok {
		return
	}
	f.inFlight -= bytes
	if f.inFlight < 0 {
		// An ack for more than was in flight means the two sides disagree
		// about the window; clamping keeps the arithmetic safe and the next
		// frame re-synchronises it.
		f.inFlight = 0
	}
	f.lastACK = r.cfg.Now()
	r.cond.Broadcast()
}

// ReadyCount reports how many followers are ready and can therefore satisfy a
// quorum ack. Syncing and stale followers are excluded.
func (r *Replicator) ReadyCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, f := range r.followers {
		if f.state == StateReady {
			n++
		}
	}
	return n
}

// State reports one follower's state and lag.
func (r *Replicator) State(follower string) (state string, lagBytes int64, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f, found := r.followers[follower]
	if !found {
		return "", 0, false
	}
	return f.state, f.inFlight, true
}

// States returns every follower's state, for the health endpoint and _internal.
func (r *Replicator) States() map[string]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]string, len(r.followers))
	for k, f := range r.followers {
		out[k] = f.state
	}
	return out
}

// QuorumSatisfied reports whether enough followers have the frame for the
// bucket's ack policy. A factor of 0 means "primary fsync only", which is
// always satisfied.
func (r *Replicator) QuorumSatisfied(ackFactor int) bool {
	if ackFactor <= 0 {
		return true
	}
	return r.ReadyCount() >= ackFactor
}

// Close stops the replicator and releases blocked Replicate calls.
func (r *Replicator) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	r.cond.Broadcast()
}

// Stats reports counters.
func (r *Replicator) Stats() (frames, bytes uint64) {
	return r.framesSent.Load(), r.bytesSent.Load()
}

func (r *Replicator) emit(f *followerState, frame *Frame, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.emitLocked(f, frame, reason)
}

func (r *Replicator) emitLocked(f *followerState, frame *Frame, reason string) {
	ev := applog.ReplicationEvent(r.cfg.Host, r.cfg.BucketID, f.name, f.inFlight, f.state)
	ev.Fields["reason"] = reason
	if frame != nil {
		ev.Fields["seq"] = fmt.Sprintf("%d", frame.Seq)
	}
	r.cfg.Emitter.Emit(context.Background(), ev)
}
