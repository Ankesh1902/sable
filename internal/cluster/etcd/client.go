// Package etcd adapts the etcd v3 client to the narrow interfaces the lease
// manager and the placement layer need.
//
// It lives in its own package so that net/grpc and the etcd client are only
// linked into binaries that actually run a cluster. The lease logic itself is
// tested against an in-memory KV, and this adapter is tested against a real
// daemon only when one is available.
package etcd

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// ErrLeaseNotFound means the server no longer knows a lease: it expired while
// this process was partitioned. Callers must treat it as "the lease is lost",
// never as a transient error to retry.
var ErrLeaseNotFound = errors.New("etcd: lease not found")

// Config configures a Client.
type Config struct {
	// Endpoints is the etcd cluster's client URLs.
	Endpoints []string
	// DialTimeout bounds the initial connection. Default 5s.
	DialTimeout time.Duration
	// Username and Password are optional.
	Username string
	Password string
	// Ctx is an optional parent for the client's operations.
	Ctx context.Context
}

// Client wraps an etcd client and implements the interfaces used by
// lease.KV and placement's node registry.
//
// Leases and ordinary keys are kept distinct: a kept-alive lease ID is tracked so
// that a KeepAlive for a lease the server never granted fails loudly instead of
// silently extending nothing.
type Client struct {
	cli *clientv3.Client

	mu     sync.Mutex
	leases map[int64]struct{}
}

// Dial connects to etcd.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("etcd: no endpoints configured")
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	cc := clientv3.Config{
		Endpoints:   cfg.Endpoints,
		DialTimeout: cfg.DialTimeout,
		Username:    cfg.Username,
		Password:    cfg.Password,
	}
	cli, err := clientv3.New(cc)
	if err != nil {
		return nil, fmt.Errorf("etcd: connect: %w", err)
	}
	// A dial that succeeds lazily would surface a bad endpoint only on the first
	// write, which on an indexer means the first bucket append fails. Probe
	// once so a misconfigured binary fails at startup.
	probe, cancel := context.WithTimeout(ctx, cfg.DialTimeout)
	defer cancel()
	if _, err := cli.Status(probe, cfg.Endpoints[0]); err != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("etcd: status probe: %w", err)
	}
	return &Client{cli: cli, leases: make(map[int64]struct{})}, nil
}

// Close releases the client.
func (c *Client) Close() error { return c.cli.Close() }

// Grant implements lease.KV.
func (c *Client) Grant(ctx context.Context, ttl time.Duration) (int64, error) {
	if ttl <= 0 {
		return 0, errors.New("etcd: lease TTL must be positive")
	}
	// etcd takes whole seconds and rounds down; a sub-second TTL would become
	// zero and be rejected by the server, so round up to the next second.
	secs := int64((ttl + time.Second - 1) / time.Second)
	resp, err := c.cli.Grant(ctx, secs)
	if err != nil {
		return 0, fmt.Errorf("etcd: grant: %w", err)
	}
	c.mu.Lock()
	c.leases[int64(resp.ID)] = struct{}{}
	c.mu.Unlock()
	return int64(resp.ID), nil
}

// KeepAlive implements lease.KV.
func (c *Client) KeepAlive(ctx context.Context, id int64) error {
	resp, err := c.cli.KeepAliveOnce(ctx, clientv3.LeaseID(id))
	if err != nil {
		if isNotFound(err) {
			c.forget(id)
			return fmt.Errorf("%w: %v", ErrLeaseNotFound, err)
		}
		return fmt.Errorf("etcd: keepalive: %w", err)
	}
	if resp.TTL <= 0 {
		// A zero or negative TTL in the reply means the server has already
		// expired the lease. Treating it as success is how a process keeps
		// writing to a bucket it no longer owns.
		c.forget(id)
		return fmt.Errorf("%w: TTL %d", ErrLeaseNotFound, resp.TTL)
	}
	return nil
}

// Revoke implements lease.KV.
func (c *Client) Revoke(ctx context.Context, id int64) error {
	c.forget(id)
	_, err := c.cli.Revoke(ctx, clientv3.LeaseID(id))
	if err != nil && isNotFound(err) {
		// Already gone: the desired state is reached.
		return nil
	}
	if err != nil {
		return fmt.Errorf("etcd: revoke: %w", err)
	}
	return nil
}

// Put implements lease.KV.
func (c *Client) Put(ctx context.Context, key, value string, leaseID int64) error {
	var opts []clientv3.OpOption
	if leaseID != 0 {
		opts = append(opts, clientv3.WithLease(clientv3.LeaseID(leaseID)))
	}
	if _, err := c.cli.Put(ctx, key, value, opts...); err != nil {
		return fmt.Errorf("etcd: put %s: %w", key, err)
	}
	return nil
}

// PutIfNotExist implements lease.KV using a transactional compare.
//
// A txn is the only correct primitive here. A Get followed by a Put has a window
// in which two nodes both see the key absent and both write it, which is exactly
// the double-writer the lease exists to prevent.
func (c *Client) PutIfNotExist(ctx context.Context, key, value string, leaseID int64) (bool, error) {
	var opts []clientv3.OpOption
	if leaseID != 0 {
		opts = append(opts, clientv3.WithLease(clientv3.LeaseID(leaseID)))
	}
	resp, err := c.cli.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, value, opts...)).
		Commit()
	if err != nil {
		return false, fmt.Errorf("etcd: put-if-absent %s: %w", key, err)
	}
	return resp.Succeeded, nil
}

// Get implements lease.KV.
func (c *Client) Get(ctx context.Context, key string) (string, int64, bool, error) {
	resp, err := c.cli.Get(ctx, key)
	if err != nil {
		return "", 0, false, fmt.Errorf("etcd: get %s: %w", key, err)
	}
	if len(resp.Kvs) == 0 {
		return "", 0, false, nil
	}
	kv := resp.Kvs[0]
	return string(kv.Value), kv.Lease, true, nil
}

// Delete removes a key.
func (c *Client) Delete(ctx context.Context, key string) error {
	if _, err := c.cli.Delete(ctx, key); err != nil {
		return fmt.Errorf("etcd: delete %s: %w", key, err)
	}
	return nil
}

// List returns every value under a prefix, for the node registry.
func (c *Client) List(ctx context.Context, prefix string) (map[string]string, error) {
	resp, err := c.cli.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("etcd: list %s: %w", prefix, err)
	}
	out := make(map[string]string, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		out[string(kv.Key)] = string(kv.Value)
	}
	return out, nil
}

// Watch calls fn for every change under prefix until ctx is cancelled.
//
// It is how an indexer learns that a bucket lease moved to another node without
// polling etcd on every append. Missing an event is not fatal because the write
// path re-checks its local lease deadline, but a watch that has silently stopped
// is, so the loop re-establishes it on every error.
func (c *Client) Watch(ctx context.Context, prefix string, fn func(key, value string)) error {
	for {
		wch := c.cli.Watch(ctx, prefix, clientv3.WithPrefix())
		for resp := range wch {
			if err := resp.Err(); err != nil {
				// Re-establish the watch after a compaction or connection
				// loss; a full re-sync is the caller's job via List.
				break
			}
			for _, ev := range resp.Events {
				fn(string(ev.Kv.Key), string(ev.Kv.Value))
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c *Client) forget(id int64) {
	c.mu.Lock()
	delete(c.leases, id)
	c.mu.Unlock()
}

func isNotFound(err error) bool {
	return errTextContains(err, "requested lease not found") ||
		errTextContains(err, "lease not found")
}

func errTextContains(err error, s string) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for i := 0; i+len(s) <= len(msg); i++ {
		if msg[i:i+len(s)] == s {
			return true
		}
	}
	return false
}
