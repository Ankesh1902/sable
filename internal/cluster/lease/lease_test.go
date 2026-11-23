package lease

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeKV is an in-memory etcd stand-in. It keeps the same guarantees the
// manager relies on: a key holds at most one lease, PutIfNotExist is atomic, and
// a revoked lease removes its keys.
type fakeKV struct {
	mu       sync.Mutex
	nextID   int64
	grants   map[int64]bool
	keys     map[string]int64
	keyOwned map[string]string

	grantErr error
	keepErr  error
	putErr   error

	grantsMade int
	keepAlives int
	revokes    int
}

func newFakeKV() *fakeKV {
	return &fakeKV{
		grants:   map[int64]bool{},
		keys:     map[string]int64{},
		keyOwned: map[string]string{},
	}
}

func (f *fakeKV) Grant(_ context.Context, _ time.Duration) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.grantErr != nil {
		return 0, f.grantErr
	}
	f.nextID++
	f.grants[f.nextID] = true
	f.grantsMade++
	return f.nextID, nil
}

func (f *fakeKV) KeepAlive(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keepErr != nil {
		return f.keepErr
	}
	if !f.grants[id] {
		return errors.New("fake: unknown lease")
	}
	f.keepAlives++
	return nil
}

func (f *fakeKV) Revoke(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.grants, id)
	for k, v := range f.keys {
		if v == id {
			delete(f.keys, k)
			delete(f.keyOwned, k)
		}
	}
	f.revokes++
	return nil
}

func (f *fakeKV) Put(_ context.Context, key, value string, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return f.putErr
	}
	f.keys[key] = id
	f.keyOwned[key] = value
	return nil
}

func (f *fakeKV) PutIfNotExist(_ context.Context, key, value string, id int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return false, f.putErr
	}
	if _, exists := f.keys[key]; exists {
		return false, nil
	}
	f.keys[key] = id
	f.keyOwned[key] = value
	return true, nil
}

func (f *fakeKV) Get(_ context.Context, key string) (string, int64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id, ok := f.keys[key]
	if !ok {
		return "", 0, false, nil
	}
	return f.keyOwned[key], id, true, nil
}

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func newClock() *clock {
	return &clock{now: time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newManager(t *testing.T, kv KV, clk *clock) *Manager {
	t.Helper()
	m, err := New(Config{KV: kv, Now: clk.Now})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return m
}

func TestAcquireAndWritable(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	m := newManager(t, kv, clk)

	if err := m.Acquire(context.Background(), "b_main_1"); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if err := m.Writable("b_main_1"); err != nil {
		t.Fatalf("Writable: %v", err)
	}
	if got := m.Held(); len(got) != 1 || got[0] != "b_main_1" {
		t.Fatalf("Held = %v", got)
	}
	// The lease key must exist under the documented prefix.
	if _, _, ok, _ := kv.Get(context.Background(), "/sable/leases/bucket/b_main_1"); !ok {
		t.Fatal("lease key not written with the expected prefix")
	}
}

func TestAcquireConflictFromAnotherNode(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	// Node A acquires.
	a := newManager(t, kv, clk)
	if err := a.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("A Acquire: %v", err)
	}
	// Node B, a different manager over the same KV, must be refused.
	b := newManager(t, kv, clk)
	if err := b.Acquire(context.Background(), "b1"); !errors.Is(err, ErrHeld) {
		t.Fatalf("B got %v, want ErrHeld", err)
	}
	// B's failed attempt must not revoke A's lease.
	if err := a.Writable("b1"); err != nil {
		t.Fatalf("A lost its lease because B's attempt failed: %v", err)
	}
}

func TestAcquireIsIdempotentWhileHeld(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	m := newManager(t, kv, clk)
	if err := m.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if err := m.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("second Acquire: %v", err)
	}
	if kv.grantsMade != 1 {
		t.Fatalf("re-acquiring a held lease granted %d leases, want 1", kv.grantsMade)
	}
}

func TestTTLExpiryMakesBucketUnwritable(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	m := newManager(t, kv, clk)
	if err := m.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	// Default TTL is 15s. Just under it, still writable.
	clk.Advance(14 * time.Second)
	if err := m.Writable("b1"); err != nil {
		t.Fatalf("Writable at 14s: %v", err)
	}
	clk.Advance(2 * time.Second)
	if err := m.Writable("b1"); !errors.Is(err, ErrLost) {
		t.Fatalf("Writable after the TTL: got %v, want ErrLost", err)
	}
	// Once lost, the manager must not silently start writing again.
	if err := m.Writable("b1"); !errors.Is(err, ErrLost) {
		t.Fatalf("second Writable after expiry: got %v, want ErrLost", err)
	}
	if got := m.Held(); len(got) != 0 {
		t.Fatalf("an expired lease is still reported held: %v", got)
	}
}

func TestRenewExtendsDeadline(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	m := newManager(t, kv, clk)
	if err := m.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	clk.Advance(10 * time.Second)
	if err := m.Renew(context.Background()); err != nil {
		t.Fatalf("Renew: %v", err)
	}
	// 10s more puts us 20s past the original grant but only 10s past the
	// renewal, so the lease must still be valid.
	clk.Advance(10 * time.Second)
	if err := m.Writable("b1"); err != nil {
		t.Fatalf("Writable after renewal: %v", err)
	}
	if kv.keepAlives != 1 {
		t.Fatalf("keepAlives = %d, want 1", kv.keepAlives)
	}
}

func TestRenewFailureKeepsLeaseUntilLocalDeadline(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	m := newManager(t, kv, clk)
	if err := m.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	kv.keepErr = errors.New("etcd unavailable")
	if err := m.Renew(context.Background()); !errors.Is(err, ErrNoEtcd) {
		t.Fatalf("Renew: got %v, want ErrNoEtcd", err)
	}
	// The old grant is still valid; failing closed immediately would cause a
	// needless failover on a one-second etcd blip.
	if err := m.Writable("b1"); err != nil {
		t.Fatalf("Writable during an etcd blip: %v", err)
	}
	// Past the original deadline, it must stop.
	clk.Advance(16 * time.Second)
	if err := m.Writable("b1"); !errors.Is(err, ErrLost) {
		t.Fatalf("got %v, want ErrLost after the unrenewed deadline", err)
	}
}

func TestAcquireNeedsLiveEtcd(t *testing.T) {
	m := newManager(t, nil, newClock())
	if err := m.Acquire(context.Background(), "b1"); !errors.Is(err, ErrNoEtcd) {
		t.Fatalf("got %v, want ErrNoEtcd", err)
	}
	// With a nil KV, Renew must also refuse rather than pretend success.
	if err := m.Renew(context.Background()); !errors.Is(err, ErrNoEtcd) {
		t.Fatalf("Renew: got %v, want ErrNoEtcd", err)
	}
}

func TestGrantFailureDoesNotLeaveALocalLease(t *testing.T) {
	kv := newFakeKV()
	kv.grantErr = errors.New("no quorum")
	m := newManager(t, kv, newClock())
	if err := m.Acquire(context.Background(), "b1"); err == nil {
		t.Fatal("Acquire succeeded without a grant")
	}
	if err := m.Writable("b1"); !errors.Is(err, ErrLost) {
		t.Fatalf("got %v, want ErrLost; a failed grant must not grant local write access", err)
	}
}

func TestPutFailureRevokesTheGrant(t *testing.T) {
	kv := newFakeKV()
	kv.putErr = errors.New("write timeout")
	m := newManager(t, kv, newClock())
	if err := m.Acquire(context.Background(), "b1"); err == nil {
		t.Fatal("Acquire succeeded despite a failed Put")
	}
	// Leaking the grant would hold an etcd lease for every failed attempt until
	// the TTL ran out, eventually exhausting the cluster's lease budget.
	if kv.revokes != 1 {
		t.Fatalf("revokes = %d, want 1", kv.revokes)
	}
}

func TestReleaseFreesImmediately(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	a := newManager(t, kv, clk)
	if err := a.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if err := a.Release(context.Background(), "b1"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := a.Writable("b1"); !errors.Is(err, ErrLost) {
		t.Fatalf("Writable after release: got %v, want ErrLost", err)
	}
	// The next node can take it without waiting a TTL.
	b := newManager(t, kv, clk)
	if err := b.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("Acquire after release: %v", err)
	}
}

func TestReleaseUnknownBucketIsNoOp(t *testing.T) {
	m := newManager(t, newFakeKV(), newClock())
	if err := m.Release(context.Background(), "never-held"); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

func TestCloseRevokesEverything(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	m := newManager(t, kv, clk)
	for _, b := range []string{"b1", "b2", "b3"} {
		if err := m.Acquire(context.Background(), b); err != nil {
			t.Fatalf("Acquire %s: %v", b, err)
		}
	}
	if err := m.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if kv.revokes != 3 {
		t.Fatalf("revokes = %d, want 3", kv.revokes)
	}
	if len(m.Held()) != 0 {
		t.Fatal("leases still held after Close")
	}
	if err := m.Writable("b1"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Writable after Close: got %v, want ErrClosed", err)
	}
	if err := m.Acquire(context.Background(), "b4"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Acquire after Close: got %v, want ErrClosed", err)
	}
	// Double Close must be safe.
	if err := m.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestExpireNow(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	m := newManager(t, kv, clk)
	if err := m.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	m.ExpireNow("b1")
	if err := m.Writable("b1"); !errors.Is(err, ErrLost) {
		t.Fatalf("got %v, want ErrLost", err)
	}
	// Re-acquiring after expiry must contact etcd, not resurrect the old lease.
	if err := m.Acquire(context.Background(), "b1"); err != nil {
		t.Fatalf("re-Acquire: %v", err)
	}
	if kv.grantsMade != 2 {
		t.Fatalf("grantsMade = %d, want 2", kv.grantsMade)
	}
}

func TestEmptyBucketIDRejected(t *testing.T) {
	m := newManager(t, newFakeKV(), newClock())
	if err := m.Acquire(context.Background(), ""); err == nil {
		t.Fatal("empty bucket id accepted")
	}
}

func TestConfigDefaults(t *testing.T) {
	m, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if m.cfg.TTL != 15*time.Second {
		t.Fatalf("default TTL = %s, want 15s", m.cfg.TTL)
	}
	if m.cfg.Heartbeat != 5*time.Second {
		t.Fatalf("default Heartbeat = %s, want TTL/3", m.cfg.Heartbeat)
	}
	if m.cfg.KeyPrefix != "/sable/leases/bucket/" {
		t.Fatalf("default KeyPrefix = %q", m.cfg.KeyPrefix)
	}
}

func TestConcurrentAcquireOnlyOneWins(t *testing.T) {
	kv := newFakeKV()
	clk := newClock()
	const nodes = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	managers := make([]*Manager, nodes)
	for i := range managers {
		managers[i] = newManager(t, kv, clk)
	}
	for i := 0; i < nodes; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := managers[i].Acquire(context.Background(), "shared"); err == nil {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("%d nodes acquired the same bucket lease; exactly one may", wins)
	}
}
