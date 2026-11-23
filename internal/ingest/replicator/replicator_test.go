package replicator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sable-oss/sable/internal/applog"
)

type fakeTransport struct {
	mu    sync.Mutex
	got   map[string][]Frame
	fail  map[string]error
	block map[string]chan struct{}
}

func newFakeTransport(followers ...string) *fakeTransport {
	t := &fakeTransport{got: map[string][]Frame{}, fail: map[string]error{}, block: map[string]chan struct{}{}}
	for _, f := range followers {
		t.block[f] = nil
	}
	return t
}

func (t *fakeTransport) send(ctx context.Context, follower string, f Frame) error {
	t.mu.Lock()
	ch := t.block[follower]
	err := t.fail[follower]
	t.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err != nil {
		return err
	}
	t.mu.Lock()
	t.got[follower] = append(t.got[follower], f)
	t.mu.Unlock()
	return nil
}

func (t *fakeTransport) frames(follower string) []Frame {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]Frame(nil), t.got[follower]...)
}

func testNow() func() time.Time {
	now := time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	return func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
}

func TestReplicateToAllFollowers(t *testing.T) {
	tr := newFakeTransport("idx-b", "idx-c")
	r, err := New(Config{BucketID: "b1", Host: "idx-a", Send: tr.send}, []string{"idx-b", "idx-c"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()

	for i := 0; i < 5; i++ {
		n, err := r.Replicate(context.Background(), Frame{Bytes: []byte(fmt.Sprintf("frame-%d", i))})
		if err != nil {
			t.Fatalf("Replicate: %v", err)
		}
		if n != 2 {
			t.Fatalf("reached %d followers, want 2", n)
		}
	}
	for _, f := range []string{"idx-b", "idx-c"} {
		frames := tr.frames(f)
		if len(frames) != 5 {
			t.Fatalf("%s got %d frames, want 5", f, len(frames))
		}
		for i, fr := range frames {
			if fr.Seq != uint64(i+1) {
				t.Fatalf("%s frame %d has seq %d, want %d", f, i, fr.Seq, i+1)
			}
		}
	}
	if r.ReadyCount() != 2 {
		t.Fatalf("ReadyCount = %d, want 2", r.ReadyCount())
	}
}

func TestOrderIsPreserved(t *testing.T) {
	tr := newFakeTransport("f")
	r, _ := New(Config{BucketID: "b", Host: "h", Send: tr.send}, []string{"f"})
	defer r.Close()

	// Concurrent callers: sequence numbers must be assigned under the lock and
	// every frame must still arrive.
	var wg sync.WaitGroup
	const n = 100
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := r.Replicate(context.Background(), Frame{Bytes: []byte{byte(i)}}); err != nil {
				t.Errorf("Replicate: %v", err)
			}
		}(i)
	}
	wg.Wait()
	frames := tr.frames("f")
	if len(frames) != n {
		t.Fatalf("got %d frames, want %d", len(frames), n)
	}
	seen := make(map[uint64]struct{}, n)
	for _, f := range frames {
		if _, dup := seen[f.Seq]; dup {
			t.Fatalf("duplicate seq %d", f.Seq)
		}
		seen[f.Seq] = struct{}{}
	}
	if len(seen) != n {
		t.Fatalf("sequence numbers are not unique: %d distinct of %d", len(seen), n)
	}
}

func TestCreditWindowBlocksAndContextUnblocks(t *testing.T) {
	tr := newFakeTransport("slow")
	// One follower that never completes its send.
	hold := make(chan struct{})
	tr.block["slow"] = hold

	r, err := New(Config{
		BucketID:    "b",
		Host:        "h",
		WindowBytes: 10,
		Send:        tr.send,
	}, []string{"slow"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()

	// The first frame fits in the window and blocks inside Send.
	done := make(chan struct{})
	go func() {
		_, _ = r.Replicate(context.Background(), Frame{Bytes: make([]byte, 8)})
		close(done)
	}()
	time.Sleep(50 * time.Millisecond)

	// A second frame cannot fit while the first holds the window: it must wait
	// for credit rather than overrun it.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = r.Replicate(ctx, Frame{Bytes: make([]byte, 8)})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want DeadlineExceeded while the window is full", err)
	}
	close(hold)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("first Replicate did not finish after the window freed")
	}
}

func TestStaleFollowerIsExcluded(t *testing.T) {
	now := time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }

	tr := newFakeTransport("a", "b")
	// Follower "b" always errors, so it never acks.
	tr.fail["b"] = errors.New("unreachable")

	r, err := New(Config{
		BucketID:     "b1",
		Host:         "h",
		StallTimeout: 10 * time.Millisecond,
		Send:         tr.send,
		Now:          clock,
	}, []string{"a", "b"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()

	if _, err := r.Replicate(context.Background(), Frame{Bytes: []byte("x")}); err != nil {
		// One follower succeeding is enough for the call to succeed.
		t.Fatalf("Replicate: %v", err)
	}
	mu.Lock()
	now = now.Add(50 * time.Millisecond)
	mu.Unlock()

	// Trigger the stall check by attempting another replicate.
	_, _ = r.Replicate(context.Background(), Frame{Bytes: []byte("y")})

	state, _, ok := r.State("b")
	if !ok {
		t.Fatal("follower b unknown")
	}
	if state != StateStale {
		t.Fatalf("b state = %q, want %q", state, StateStale)
	}
	if r.ReadyCount() != 1 {
		t.Fatalf("ReadyCount = %d, want 1 (only the healthy follower)", r.ReadyCount())
	}
	if r.QuorumSatisfied(2) {
		t.Fatal("quorum of 2 satisfied with one stale follower")
	}
	if !r.QuorumSatisfied(1) {
		t.Fatal("quorum of 1 not satisfied with one ready follower")
	}
	if !r.QuorumSatisfied(0) {
		t.Fatal("primary-only ack must always be satisfied")
	}
}

func TestQuorumRequiresReadyFollowers(t *testing.T) {
	tr := newFakeTransport("a")
	r, _ := New(Config{BucketID: "b", Host: "h", Send: tr.send}, []string{"a"})
	defer r.Close()
	// Before any frame, the follower is syncing, not ready.
	if r.QuorumSatisfied(1) {
		t.Fatal("a syncing follower satisfied a quorum")
	}
	if _, err := r.Replicate(context.Background(), Frame{Bytes: []byte("x")}); err != nil {
		t.Fatalf("Replicate: %v", err)
	}
	if !r.QuorumSatisfied(1) {
		t.Fatal("a ready follower did not satisfy a quorum of 1")
	}
}

func TestDedupWindow(t *testing.T) {
	d := NewDedup(3)
	k := func(seq uint64) Key { return Key{ForwarderGUID: "g", SpoolSegment: 1, Seq: seq} }

	if d.Seen(k(1)) {
		t.Fatal("first sight reported as duplicate")
	}
	if !d.Seen(k(1)) {
		t.Fatal("replay not detected")
	}
	if d.Seen(k(2)) || d.Seen(k(3)) {
		t.Fatal("distinct keys reported as duplicates")
	}
	// Window holds 3; adding a fourth evicts the oldest (k(1)).
	if d.Seen(k(4)) {
		t.Fatal("k(4) reported as duplicate")
	}
	if d.Len() != 3 {
		t.Fatalf("Len = %d, want 3", d.Len())
	}
	if d.Seen(k(1)) {
		t.Fatal("k(1) should have been evicted from a 3-key window")
	}
	if d.Duplicates() != 1 {
		t.Fatalf("Duplicates = %d, want 1", d.Duplicates())
	}
}

func TestDedupConcurrentReplaysApplyOnce(t *testing.T) {
	d := NewDedup(1024)
	const workers = 16
	var applied atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Every worker retries the same batch at once.
			if !d.Seen(Key{ForwarderGUID: "g", SpoolSegment: 1, Seq: 1}) {
				applied.Add(1)
			}
		}()
	}
	wg.Wait()
	if applied.Load() != 1 {
		t.Fatalf("batch applied %d times; dedup must make concurrent retries idempotent", applied.Load())
	}
}

func TestDuplicateFollowerRejected(t *testing.T) {
	if _, err := New(Config{Send: func(context.Context, string, Frame) error { return nil }},
		[]string{"a", "a"}); err == nil {
		t.Fatal("duplicate follower names accepted")
	}
	if _, err := New(Config{Send: func(context.Context, string, Frame) error { return nil }}, nil); err == nil {
		t.Fatal("zero followers accepted")
	}
	if _, err := New(Config{}, []string{"a"}); err == nil {
		t.Fatal("nil Send accepted")
	}
}

func TestReplicateAfterClose(t *testing.T) {
	tr := newFakeTransport("a")
	r, _ := New(Config{BucketID: "b", Host: "h", Send: tr.send}, []string{"a"})
	r.Close()
	if _, err := r.Replicate(context.Background(), Frame{Bytes: []byte("x")}); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestEmitsReplicationEvents(t *testing.T) {
	rec := &applog.Recorder{}
	tr := newFakeTransport("a")
	r, _ := New(Config{
		BucketID: "b1", Host: "idx-a", Send: tr.send, Emitter: rec,
	}, []string{"a"})
	defer r.Close()
	if _, err := r.Replicate(context.Background(), Frame{Bytes: []byte("x")}); err != nil {
		t.Fatalf("Replicate: %v", err)
	}
	evs := rec.Events()
	if len(evs) == 0 {
		t.Fatal("no sable:replication events emitted")
	}
	var promoted bool
	for _, e := range evs {
		if e.Sourcetype != applog.SourcetypeReplication {
			t.Fatalf("unexpected sourcetype %q", e.Sourcetype)
		}
		if e.Fields["state"] == StateReady && e.Fields["reason"] == "promoted" {
			promoted = true
		}
	}
	if !promoted {
		t.Fatalf("no promotion event; got %d events", len(evs))
	}
}
