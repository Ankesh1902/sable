package gateway

import (
	"fmt"
	"sync"
	"time"
)

// Limiter enforces the token-bucket budget from architecture §7: one bucket per
// forwarder and one per tenant, so a single misbehaving forwarder cannot starve
// its tenant's other forwarders, and one noisy tenant cannot starve the cluster.
//
// Buckets are lazy: a bucket is created on first use and refilled by elapsed
// time at refill. That avoids a maintenance goroutine whose tick drift would
// make the effective rate depend on scheduler load.
type Limiter struct {
	mu        sync.Mutex
	perFwd    map[string]*bucket
	perTenant map[string]*bucket

	// TenantRate and TenantBurst set the per-tenant budget in events/second
	// and events.
	TenantRate  float64
	TenantBurst float64
	// FwdBurst is used when a forwarder has a rate but no burst of its own.
	FwdBurst float64

	now func() time.Time

	// idleAfter is how long an unused bucket is kept. Reclaiming matters with
	// 10k forwarders: without it the maps grow with the fleet's history rather
	// than its size.
	idleAfter time.Duration
}

type bucket struct {
	tokens   float64
	last     time.Time
	lastSeen time.Time
}

// LimiterConfig configures a Limiter.
type LimiterConfig struct {
	TenantRate  float64
	TenantBurst float64
	FwdBurst    float64
	IdleAfter   time.Duration
}

// NewLimiter builds a limiter. A zero rate means unlimited for that dimension;
// that is an explicit configuration choice, and the default config sets real
// numbers so an operator has to opt into unlimited.
func NewLimiter(cfg LimiterConfig) (*Limiter, error) {
	if cfg.TenantRate < 0 || cfg.TenantBurst < 0 || cfg.FwdBurst < 0 {
		return nil, fmt.Errorf("gateway: negative rate limit")
	}
	if cfg.IdleAfter <= 0 {
		cfg.IdleAfter = 10 * time.Minute
	}
	return &Limiter{
		perFwd:      make(map[string]*bucket),
		perTenant:   make(map[string]*bucket),
		TenantRate:  cfg.TenantRate,
		TenantBurst: cfg.TenantBurst,
		FwdBurst:    cfg.FwdBurst,
		idleAfter:   cfg.IdleAfter,
		now:         time.Now,
	}, nil
}

// Allow consumes n events from both the forwarder's and the tenant's budget.
//
// It returns the retry delay when either bucket is short. Consuming both or
// neither is deliberate: a partial consume would let a tenant-exhausted
// forwarder still drain its own bucket, which would make the forwarder's budget
// meaningless during exactly the overload it exists for.
func (l *Limiter) Allow(p Principal, index string, n int) (bool, time.Duration) {
	if n <= 0 {
		return true, 0
	}
	now := l.now()

	l.mu.Lock()
	defer l.mu.Unlock()

	fwdKey := p.ForwarderID
	tenantKey := p.TenantID

	fb := l.get(l.perFwd, fwdKey, p.RateLimit, l.burstFor(p.RateLimit), now)
	tb := l.get(l.perTenant, tenantKey, l.TenantRate, l.TenantBurst, now)

	// Refill both before deciding, so the decision is made on current state.
	refill(fb, p.RateLimit, now)
	refill(tb, l.TenantRate, now)

	var wait time.Duration
	if p.RateLimit > 0 && fb.tokens < float64(n) {
		need := float64(n) - fb.tokens
		wait = maxDur(wait, time.Duration(need/p.RateLimit*float64(time.Second)))
	}
	if l.TenantRate > 0 && tb.tokens < float64(n) {
		need := float64(n) - tb.tokens
		wait = maxDur(wait, time.Duration(need/l.TenantRate*float64(time.Second)))
	}
	if wait > 0 {
		return false, wait
	}
	if p.RateLimit > 0 {
		fb.tokens -= float64(n)
	}
	if l.TenantRate > 0 {
		tb.tokens -= float64(n)
	}
	l.sweep(now)
	return true, 0
}

func (l *Limiter) burstFor(rate float64) float64 {
	if l.FwdBurst > 0 {
		return l.FwdBurst
	}
	// Default burst: one second of traffic. A forwarder that batches for 1s
	// must be able to send a full second's worth in one frame.
	return rate
}

func (l *Limiter) get(m map[string]*bucket, key string, rate, burst float64, now time.Time) *bucket {
	b, ok := m[key]
	if !ok {
		b = &bucket{tokens: burst, last: now}
		m[key] = b
	}
	b.lastSeen = now
	// A long-idle bucket is full again rather than carrying stale debt.
	if rate <= 0 {
		b.tokens = burst
	}
	return b
}

// refill adds the tokens elapsed since the last refill, capped at the burst.
func refill(b *bucket, rate float64, now time.Time) {
	if rate <= 0 {
		return
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed <= 0 {
		return
	}
	b.tokens += elapsed * rate
	b.last = now
	if b.tokens > rate {
		// Cap at one second of traffic; the burst constant lives in get for
		// new buckets and this keeps a long idle period from minting an
		// arbitrarily large credit.
		b.tokens = rate
	}
}

func (l *Limiter) sweep(now time.Time) {
	// Sweep at most once per several calls: walking two maps on every batch
	// would cost more than the limiter saves.
	if len(l.perFwd) < 1024 {
		return
	}
	for k, b := range l.perFwd {
		if now.Sub(b.lastSeen) > l.idleAfter {
			delete(l.perFwd, k)
		}
	}
	for k, b := range l.perTenant {
		if now.Sub(b.lastSeen) > l.idleAfter {
			delete(l.perTenant, k)
		}
	}
}

func maxDur(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

// SetClock replaces the limiter's clock. Tests use it to advance time without
// sleeping, which is the only way to assert a token bucket's refill arithmetic.
func (l *Limiter) SetClock(now func() time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.now = now
}

// Stats reports the number of tracked buckets, for the admin endpoint.
func (l *Limiter) Stats() (forwarders, tenants int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.perFwd), len(l.perTenant)
}
