//go:build integration

// Package etcd's integration tests run against a real etcd daemon.
//
// They are behind the `integration` build tag because a unit test suite must be
// runnable with no services; the properties being checked here (a lease really
// expiring, a txn really losing a race) do not exist in a fake. Point
// SABLE_ETCD_ENDPOINTS at a live cluster:
//
//	etcd --data-dir /tmp/etcddata --listen-client-urls http://127.0.0.1:2379
//	SABLE_ETCD_ENDPOINTS=127.0.0.1:2379 go test -tags integration ./internal/cluster/etcd/
package etcd

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sable-oss/sable/internal/cluster/lease"
)

func endpoints(t *testing.T) []string {
	t.Helper()
	raw := os.Getenv("SABLE_ETCD_ENDPOINTS")
	if raw == "" {
		t.Skip("SABLE_ETCD_ENDPOINTS not set; skipping real-etcd test")
	}
	var eps []string
	for _, p := range strings.Split(raw, ",") {
		if p = strings.TrimSpace(p); p != "" {
			eps = append(eps, p)
		}
	}
	if len(eps) == 0 {
		t.Skip("SABLE_ETCD_ENDPOINTS has no endpoints")
	}
	return eps
}

func dial(t *testing.T) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, Config{Endpoints: endpoints(t)})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// key returns a unique key so parallel runs and leftover state cannot collide.
func key(t *testing.T, suffix string) string {
	t.Helper()
	return "/sable/test/" + t.Name() + "/" + suffix + "-" + time.Now().Format("150405.000000000")
}

// TestGrantPutGetRevoke proves the adapter's basic contract against a daemon:
// a value written under a lease carries that lease id back, and revoking the
// lease deletes the key.
func TestGrantPutGetRevoke(t *testing.T) {
	c := dial(t)
	ctx := context.Background()
	k := key(t, "value")

	id, err := c.Grant(ctx, 15*time.Second)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if id == 0 {
		t.Fatal("Grant returned lease id 0")
	}
	if err := c.Put(ctx, k, "hello", id); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, leaseID, ok, err := c.Get(ctx, k)
	if err != nil || !ok {
		t.Fatalf("Get: value=%q ok=%v err=%v", got, ok, err)
	}
	if got != "hello" {
		t.Fatalf("Get value = %q, want hello", got)
	}
	if leaseID != id {
		t.Fatalf("Get lease = %d, want %d", leaseID, id)
	}

	if err := c.Revoke(ctx, id); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if _, _, ok, err := c.Get(ctx, k); err != nil || ok {
		t.Fatalf("key survived revoke: ok=%v err=%v", ok, err)
	}
}

// TestKeepAliveExtendsAndExpiredLeaseIsNotFound proves that a lease really does
// expire on the server and that the adapter reports it as ErrLeaseNotFound rather
// than as a transient error. This is the behaviour the indexer depends on: an
// expired lease must stop writes, not be retried.
func TestKeepAliveExtendsAndExpiredLeaseIsNotFound(t *testing.T) {
	c := dial(t)
	ctx := context.Background()
	k := key(t, "expiring")

	// 2s is the shortest TTL etcd accepts without a bespoke config, and it is
	// long enough to renew once.
	id, err := c.Grant(ctx, 2*time.Second)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if err := c.Put(ctx, k, "v", id); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := c.KeepAlive(ctx, id); err != nil {
		t.Fatalf("KeepAlive: %v", err)
	}
	if _, _, ok, err := c.Get(ctx, k); err != nil || !ok {
		t.Fatalf("key vanished after keepalive: ok=%v err=%v", ok, err)
	}

	// Let it expire without renewing. Polling with KeepAlive would renew it,
	// so the wait is a plain sleep past the TTL, then a single observation.
	time.Sleep(5 * time.Second)
	if _, _, ok, err := c.Get(ctx, k); err != nil || ok {
		t.Fatalf("key survived lease expiry: ok=%v err=%v", ok, err)
	}
	if err := c.KeepAlive(ctx, id); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("KeepAlive on dead lease = %v, want ErrLeaseNotFound", err)
	}
}

// TestPutIfNotExistIsAtomic is the core of "one writer per bucket": two
// concurrent creators must produce exactly one winner.
func TestPutIfNotExistIsAtomic(t *testing.T) {
	c := dial(t)
	ctx := context.Background()
	k := key(t, "exclusive")

	const racers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ok, err := c.PutIfNotExist(ctx, k, "owner", 0)
			if err != nil {
				t.Errorf("PutIfNotExist: %v", err)
				return
			}
			if ok {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("%d racers won the key, want exactly 1", wins)
	}
	if cur, _, ok, err := c.Get(ctx, k); err != nil || !ok || cur != "owner" {
		t.Fatalf("key state: value=%q ok=%v err=%v", cur, ok, err)
	}
}

// TestLeaseManagerAgainstRealEtcd drives the real lease.Manager over the real
// adapter. It is the end-to-end check that Phase 3's ownership model works
// outside a fake: a second node cannot take a held bucket, and it can take the
// bucket once the first releases it.
func TestLeaseManagerAgainstRealEtcd(t *testing.T) {
	c := dial(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	prefix := key(t, "leases") + "/"
	mk := func() *lease.Manager {
		m, err := lease.New(lease.Config{
			KV:        c,
			TTL:       15 * time.Second,
			Heartbeat: 5 * time.Second,
			KeyPrefix: prefix,
		})
		if err != nil {
			t.Fatalf("lease.New: %v", err)
		}
		t.Cleanup(func() { _ = m.Close(context.Background()) })
		return m
	}
	a, b := mk(), mk()

	if err := a.Acquire(ctx, "b_test_20250301T000000Z"); err != nil {
		t.Fatalf("node A acquire: %v", err)
	}
	if err := a.Writable("b_test_20250301T000000Z"); err != nil {
		t.Fatalf("node A writable: %v", err)
	}
	if err := b.Acquire(ctx, "b_test_20250301T000000Z"); !errors.Is(err, lease.ErrHeld) {
		t.Fatalf("node B acquire = %v, want ErrHeld", err)
	}
	if err := a.Renew(ctx); err != nil {
		t.Fatalf("node A renew: %v", err)
	}
	if err := a.Release(ctx, "b_test_20250301T000000Z"); err != nil {
		t.Fatalf("node A release: %v", err)
	}

	// After release the lease must be genuinely free on the server, not just
	// locally, so the retry loop tolerates the revoke landing.
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := b.Acquire(ctx, "b_test_20250301T000000Z")
		if err == nil {
			break
		}
		if !errors.Is(err, lease.ErrHeld) || time.Now().After(deadline) {
			t.Fatalf("node B acquire after release = %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := b.Writable("b_test_20250301T000000Z"); err != nil {
		t.Fatalf("node B writable after handover: %v", err)
	}
	if err := b.Release(ctx, "b_test_20250301T000000Z"); err != nil {
		t.Fatalf("node B release: %v", err)
	}
}

// TestListPrefix proves the registry read the search head uses to discover live
// indexers.
func TestListPrefix(t *testing.T) {
	c := dial(t)
	ctx := context.Background()
	prefix := key(t, "nodes") + "/"
	for _, name := range []string{"i1", "i2", "i3"} {
		if err := c.Put(ctx, prefix+name, name+"-addr", 0); err != nil {
			t.Fatalf("Put %s: %v", name, err)
		}
	}
	got, err := c.List(ctx, prefix)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("List returned %d keys, want 3: %v", len(got), got)
	}
	if got[prefix+"i2"] != "i2-addr" {
		t.Fatalf("List value = %q", got[prefix+"i2"])
	}
}
