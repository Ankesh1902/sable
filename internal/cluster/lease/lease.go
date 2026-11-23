// Package lease grants bucket ownership through etcd.
//
// Exactly one indexer may write a HOT bucket at a time. That is enforced with an
// etcd lease on /sable/leases/bucket/<bucket_id>: the holder accepts writes, and
// when the lease expires a follower promotes itself and the forwarder's retries
// land there. The behaviour that matters is what happens when etcd is
// unreachable, so that case is the one the tests focus on:
//
//   - You cannot acquire a lease without a live etcd. Acquiring on a guess would
//     create two writers.
//   - You do not lose a lease immediately when the connection drops; you keep
//     writing until the lease's local deadline passes, because the lease may
//     still be valid on the server and stopping early would cause an unnecessary
//     failover.
//   - You must stop writing the moment the local deadline passes. The server may
//     have already granted the bucket to someone else.
package lease

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Errors from the lease manager.
var (
	// ErrHeld means another indexer holds the lease.
	ErrHeld = errors.New("lease: held by another node")
	// ErrLost means this node's lease expired and it must stop writing.
	ErrLost = errors.New("lease: lost")
	// ErrNoEtcd means no etcd connection is available.
	ErrNoEtcd = errors.New("lease: no etcd connection")
	// ErrClosed means the manager is shut down.
	ErrClosed = errors.New("lease: closed")
)

// KV is the subset of etcd the lease manager needs. Defining it here keeps the
// package testable without a daemon while letting the production client be a
// thin adapter over clientv3.
//
// Grant returns a lease ID; KeepAlive renews it; Revoke releases it; Put writes
// a key attached to the lease; Get reads a key. Compare-and-swap is expressed as
// PutIfNotExist because that is the only atomic operation a bucket lease needs.
type KV interface {
	Grant(ctx context.Context, ttl time.Duration) (id int64, err error)
	KeepAlive(ctx context.Context, id int64) error
	Revoke(ctx context.Context, id int64) error
	Put(ctx context.Context, key, value string, leaseID int64) error
	PutIfNotExist(ctx context.Context, key, value string, leaseID int64) (bool, error)
	Get(ctx context.Context, key string) (value string, leaseID int64, ok bool, err error)
}

// Config configures a Manager.
type Config struct {
	// KV is the etcd client. Required for Acquire and Renew.
	KV KV
	// TTL is the lease TTL. Default 15s per architecture §6.
	TTL time.Duration
	// Heartbeat is the renewal interval. Default TTL/3, so two renewals may be
	// lost before the lease expires.
	Heartbeat time.Duration
	// KeyPrefix is the etcd key prefix. Default "/sable/leases/bucket/".
	KeyPrefix string
	// Now is the clock; tests replace it.
	Now func() time.Time
}

// Manager tracks this node's bucket leases.
type Manager struct {
	cfg Config

	mu     sync.Mutex
	leases map[string]*bucketLease
	closed bool
}

type bucketLease struct {
	bucketID string
	leaseID  int64
	// expiresAt is the local deadline. After it, the holder must stop writing
	// even if it has not heard from etcd.
	expiresAt time.Time
	held      bool
}

// New builds a Manager.
func New(cfg Config) (*Manager, error) {
	if cfg.TTL <= 0 {
		cfg.TTL = 15 * time.Second
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = cfg.TTL / 3
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "/sable/leases/bucket/"
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Manager{
		cfg:    cfg,
		leases: make(map[string]*bucketLease),
	}, nil
}

func (m *Manager) key(bucketID string) string { return m.cfg.KeyPrefix + bucketID }

// Acquire tries to take the lease for a bucket.
//
// It always contacts etcd. A local-only success would let two nodes believe they
// hold the same bucket during a partition, which is the split brain the lease
// exists to prevent.
func (m *Manager) Acquire(ctx context.Context, bucketID string) error {
	if bucketID == "" {
		return fmt.Errorf("lease: empty bucket id")
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ErrClosed
	}
	var stale *bucketLease
	if l, ok := m.leases[bucketID]; ok {
		if l.held && m.cfg.Now().Before(l.expiresAt) {
			m.mu.Unlock()
			return nil // already held and still valid
		}
		// The local record outlived its deadline but the etcd key may still
		// exist: the lease can renew server-side while this node is frozen (a
		// stop-the-world pause, a container suspend). Reusing the old grant
		// would be wrong, but leaving the key behind would make this node block
		// itself until the server TTL ran out, so the stale grant is revoked
		// before a fresh one is requested.
		stale = l
		delete(m.leases, bucketID)
	}
	m.mu.Unlock()

	if m.cfg.KV == nil {
		return ErrNoEtcd
	}
	if stale != nil {
		_ = m.cfg.KV.Revoke(ctx, stale.leaseID)
	}
	id, err := m.cfg.KV.Grant(ctx, m.cfg.TTL)
	if err != nil {
		return fmt.Errorf("%w: grant: %v", ErrNoEtcd, err)
	}
	got, err := m.cfg.KV.PutIfNotExist(ctx, m.key(bucketID), ownerValue(), id)
	if err != nil {
		_ = m.cfg.KV.Revoke(ctx, id)
		return fmt.Errorf("%w: put: %v", ErrNoEtcd, err)
	}
	if !got {
		_ = m.cfg.KV.Revoke(ctx, id)
		return ErrHeld
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.leases[bucketID] = &bucketLease{
		bucketID:  bucketID,
		leaseID:   id,
		expiresAt: m.cfg.Now().Add(m.cfg.TTL),
		held:      true,
	}
	return nil
}

// Renew extends every held lease. It is called on the heartbeat interval.
//
// A renewal failure does not immediately drop the lease: the previous grant is
// still valid until expiresAt, and keeping the writer alive through a brief etcd
// blip avoids a failover that would cost more than the blip. The lease is dropped
// when expiresAt passes.
func (m *Manager) Renew(ctx context.Context) error {
	if m.cfg.KV == nil {
		return ErrNoEtcd
	}
	m.mu.Lock()
	ids := make([]int64, 0, len(m.leases))
	buckets := make([]string, 0, len(m.leases))
	for id, l := range m.leases {
		if l.held {
			ids = append(ids, l.leaseID)
			buckets = append(buckets, id)
		}
	}
	m.mu.Unlock()

	var firstErr error
	for i, id := range ids {
		if err := m.cfg.KV.KeepAlive(ctx, id); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		m.mu.Lock()
		if l, ok := m.leases[buckets[i]]; ok && l.leaseID == id {
			l.expiresAt = m.cfg.Now().Add(m.cfg.TTL)
		}
		m.mu.Unlock()
	}
	if firstErr != nil {
		return fmt.Errorf("%w: keepalive: %v", ErrNoEtcd, firstErr)
	}
	return nil
}

// Writable reports whether this node may write the bucket right now. It is
// checked on every append: a lease can expire between heartbeats, and appending
// after that is how two writers corrupt a bucket.
func (m *Manager) Writable(bucketID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	l, ok := m.leases[bucketID]
	if !ok || !l.held {
		return ErrLost
	}
	if !m.cfg.Now().Before(l.expiresAt) {
		l.held = false
		return ErrLost
	}
	return nil
}

// Release gives up a bucket lease and revokes it so another node can take it
// immediately rather than waiting for the TTL.
func (m *Manager) Release(ctx context.Context, bucketID string) error {
	m.mu.Lock()
	l, ok := m.leases[bucketID]
	if ok {
		delete(m.leases, bucketID)
	}
	m.mu.Unlock()
	if !ok {
		return nil
	}
	if m.cfg.KV != nil {
		if err := m.cfg.KV.Revoke(ctx, l.leaseID); err != nil {
			// The lease expires on its own; a failed revoke only delays the
			// next holder by up to one TTL.
			return fmt.Errorf("lease: revoke %s: %w", bucketID, err)
		}
	}
	return nil
}

// Held returns the bucket ids this node holds.
func (m *Manager) Held() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.leases))
	for id, l := range m.leases {
		if l.held {
			out = append(out, id)
		}
	}
	return out
}

// ExpireNow forces a lease to appear expired. Tests use it to assert what the
// write path does when the deadline passes without a renewal.
func (m *Manager) ExpireNow(bucketID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l, ok := m.leases[bucketID]; ok {
		l.expiresAt = m.cfg.Now().Add(-time.Second)
	}
}

// Close releases every held lease.
func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	list := make([]*bucketLease, 0, len(m.leases))
	for _, l := range m.leases {
		list = append(list, l)
	}
	m.leases = make(map[string]*bucketLease)
	m.mu.Unlock()

	var firstErr error
	for _, l := range list {
		if m.cfg.KV != nil {
			if err := m.cfg.KV.Revoke(ctx, l.leaseID); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func ownerValue() string { return "sable-indexer" }
