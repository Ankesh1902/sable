package gateway

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sable-oss/sable/internal/applog"
	"github.com/sable-oss/sable/internal/ingest/pipeline"
	"github.com/sable-oss/sable/internal/ingest/wire"
)

type fakeUpstream struct {
	mu       sync.Mutex
	calls    []call
	failNext error
	block    chan struct{}
}

type call struct {
	endpoint string
	index    string
	events   int
}

func (f *fakeUpstream) Forward(ctx context.Context, endpoint, index string, events []pipeline.Event) error {
	if f.block != nil {
		select {
		case <-f.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNext != nil {
		err := f.failNext
		f.failNext = nil
		f.calls = append(f.calls, call{endpoint, index, len(events)})
		return err
	}
	f.calls = append(f.calls, call{endpoint, index, len(events)})
	return nil
}

func (f *fakeUpstream) snapshot() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]call, len(f.calls))
	copy(out, f.calls)
	return out
}

const testToken = "fwd-token-abc"

func newTestServer(t *testing.T) (*Server, *MemoryAuthenticator, *fakeUpstream, *applog.Recorder) {
	t.Helper()
	auth := NewMemoryAuthenticator()
	if err := auth.Add(testToken, Token{
		ForwarderID: "fwd-1",
		TenantID:    "t_acme",
		Indexes:     []string{"main", "security"},
		RateLimit:   1_000_000,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	router := NewRouter()
	if err := router.SetShards("main", []Shard{
		{ID: 0, Primaries: []string{"idx-a:9100"}, Replicas: []string{"idx-b:9100"}, RF: 2, SF: 1},
	}); err != nil {
		t.Fatalf("SetShards: %v", err)
	}
	if err := router.SetShards("security", []Shard{
		{ID: 0, Primaries: []string{"idx-a:9100"}, RF: 1, SF: 1},
	}); err != nil {
		t.Fatalf("SetShards: %v", err)
	}
	lim, err := NewLimiter(LimiterConfig{TenantRate: 1_000_000, TenantBurst: 1_000_000, FwdBurst: 1_000_000})
	if err != nil {
		t.Fatalf("NewLimiter: %v", err)
	}
	up := &fakeUpstream{}
	rec := &applog.Recorder{}
	srv, err := NewServer(Config{
		Host:     "gw-1",
		Auth:     auth,
		Router:   router,
		Limiter:  lim,
		Upstream: up,
		Emitter:  rec,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return srv, auth, up, rec
}

func frame(t *testing.T, n int) []byte {
	t.Helper()
	evs := make([]wire.Event, n)
	for i := range evs {
		evs[i] = wire.Event{
			TimeMs:     1740787200000 + int64(i),
			Host:       "web-01",
			Source:     "/var/log/nginx/access.log",
			Sourcetype: "access_combined",
			Raw:        []byte(`10.0.0.1 - - [01/Mar/2025:00:00:00 +0000] "GET / HTTP/1.1" 200 1`),
		}
	}
	f, err := wire.EncodeFrame(evs)
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	return wire.EncodeEnvelope(f)
}

func TestAdmitHappyPath(t *testing.T) {
	srv, _, up, rec := newTestServer(t)
	resp, err := srv.Admit(context.Background(), IngestRequest{
		Token: testToken, Index: "main", Frame: frame(t, 10),
	})
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	if resp.Accepted != 10 {
		t.Fatalf("accepted %d events, want 10", resp.Accepted)
	}
	calls := up.snapshot()
	if len(calls) != 1 || calls[0].endpoint != "idx-a:9100" || calls[0].events != 10 {
		t.Fatalf("upstream calls = %+v", calls)
	}
	if got := len(rec.Events()); got != 1 {
		t.Fatalf("emitted %d _internal events, want 1", got)
	}
	if ev := rec.Events()[0]; ev.Fields["index"] != "main" || ev.Fields["events"] != "10" {
		t.Fatalf("_internal event = %+v", ev)
	}
	st := srv.Stats()
	if st.Accepted != 1 || st.Forwarded != 10 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestAdmitRejectsBadToken(t *testing.T) {
	srv, _, up, _ := newTestServer(t)
	_, err := srv.Admit(context.Background(), IngestRequest{Token: "wrong", Index: "main", Frame: frame(t, 1)})
	if !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("got %v, want ErrUnauthenticated", err)
	}
	if o, _ := Classify(err); o != OutcomeHalt {
		t.Fatalf("Classify = %v, want OutcomeHalt; a bad token must not be retried", o)
	}
	if len(up.snapshot()) != 0 {
		t.Fatal("an unauthenticated batch reached the upstream")
	}
}

func TestAdmitRejectsForeignIndex(t *testing.T) {
	srv, _, up, _ := newTestServer(t)
	_, err := srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "other_tenant", Frame: frame(t, 1)})
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("got %v, want ErrPermissionDenied", err)
	}
	if len(up.snapshot()) != 0 {
		t.Fatal("a batch for a non-allowed index reached the upstream")
	}
}

func TestAllowlistRejectsBeforeDecoding(t *testing.T) {
	srv, _, _, _ := newTestServer(t)
	// A frame that would fail to decode, plus a foreign index: the index must
	// be rejected first, which proves the check happens before decompression.
	_, err := srv.Admit(context.Background(), IngestRequest{
		Token: testToken, Index: "nope", Frame: []byte("garbage that is not a frame at all"),
	})
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("got %v, want ErrPermissionDenied (checked before the frame is validated)", err)
	}
}

func TestAdmitRejectsMalformedFramePermanently(t *testing.T) {
	srv, _, _, _ := newTestServer(t)
	_, err := srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "main", Frame: []byte("junk")})
	if err == nil {
		t.Fatal("malformed frame accepted")
	}
	if o, _ := Classify(err); o != OutcomeHalt {
		t.Fatalf("Classify = %v, want OutcomeHalt; retrying identical bytes cannot succeed", o)
	}
}

func TestRevokedForwarderRejected(t *testing.T) {
	srv, auth, _, _ := newTestServer(t)
	auth.Revoke(testToken)
	_, err := srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "main", Frame: frame(t, 1)})
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("got %v, want ErrPermissionDenied for a revoked forwarder", err)
	}
}

func TestReadOnlyVetoesIngest(t *testing.T) {
	auth := NewMemoryAuthenticator()
	_ = auth.Add(testToken, Token{ForwarderID: "f", TenantID: "t", Indexes: []string{"main"}})
	router := NewRouter()
	_ = router.SetShards("main", []Shard{{ID: 0, Primaries: []string{"a:1"}}})
	lim, _ := NewLimiter(LimiterConfig{})
	srv, err := NewServer(Config{
		Auth: auth, Router: router, Limiter: lim, Upstream: &fakeUpstream{},
		ReadOnly: func() bool { return true },
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	_, err = srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "main", Frame: frame(t, 1)})
	if !errors.Is(err, ErrTenantBlocked) {
		t.Fatalf("got %v, want ErrTenantBlocked", err)
	}
	if o, _ := Classify(err); o != OutcomeUnavailable {
		t.Fatalf("Classify = %v, want OutcomeUnavailable so the forwarder tries another gateway", o)
	}
}

func TestRateLimitReturnsRetryAfter(t *testing.T) {
	auth := NewMemoryAuthenticator()
	_ = auth.Add(testToken, Token{ForwarderID: "f", TenantID: "t", Indexes: []string{"main"}, RateLimit: 10})
	router := NewRouter()
	_ = router.SetShards("main", []Shard{{ID: 0, Primaries: []string{"a:1"}}})
	lim, _ := NewLimiter(LimiterConfig{TenantRate: 1000, TenantBurst: 1000, FwdBurst: 10})
	srv, err := NewServer(Config{Auth: auth, Router: router, Limiter: lim, Upstream: &fakeUpstream{}})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	// First batch of 10 fits exactly in the burst.
	if _, err := srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "main", Frame: frame(t, 10)}); err != nil {
		t.Fatalf("first batch: %v", err)
	}
	// The second must be throttled with a positive wait.
	_, err = srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "main", Frame: frame(t, 10)})
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("got %v, want ErrRateLimited", err)
	}
	var rle *RateLimitError
	if !errors.As(err, &rle) || rle.RetryAfter <= 0 {
		t.Fatalf("RetryAfter not set: %+v", err)
	}
	if o, wait := Classify(err); o != OutcomeThrottle || wait <= 0 {
		t.Fatalf("Classify = %v, %s; want throttle with a wait", o, wait)
	}
}

func TestForwardFailureReportsEndpointUnhealthy(t *testing.T) {
	srv, _, up, _ := newTestServer(t)
	up.failNext = errors.New("connection refused")
	_, err := srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "main", Frame: frame(t, 5)})
	if err == nil {
		t.Fatal("forward failure was reported as success")
	}
	if o, _ := Classify(err); o != OutcomeRetry {
		t.Fatalf("Classify = %v, want OutcomeRetry", o)
	}
	// After enough failures the primary is avoided and the replica is used.
	for i := 0; i < 3; i++ {
		up.failNext = errors.New("connection refused")
		_, _ = srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "main", Frame: frame(t, 5)})
	}
	resp, err := srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "main", Frame: frame(t, 5)})
	if err != nil {
		t.Fatalf("Admit after failover: %v", err)
	}
	if resp.Accepted != 5 {
		t.Fatalf("accepted %d", resp.Accepted)
	}
	calls := up.snapshot()
	last := calls[len(calls)-1]
	if last.endpoint != "idx-b:9100" {
		t.Fatalf("last forward went to %s, want the replica idx-b:9100", last.endpoint)
	}
}

func TestNoRouteForUnknownIndex(t *testing.T) {
	auth := NewMemoryAuthenticator()
	// "*" allows the index, so the rejection must come from routing.
	_ = auth.Add(testToken, Token{ForwarderID: "f", TenantID: "t", Indexes: []string{"*"}})
	router := NewRouter()
	lim, _ := NewLimiter(LimiterConfig{})
	srv, _ := NewServer(Config{Auth: auth, Router: router, Limiter: lim, Upstream: &fakeUpstream{}})
	_, err := srv.Admit(context.Background(), IngestRequest{Token: testToken, Index: "ghost", Frame: frame(t, 1)})
	if !errors.Is(err, ErrNoRoute) {
		t.Fatalf("got %v, want ErrNoRoute", err)
	}
}

func TestStreamConcurrencyCap(t *testing.T) {
	auth := NewMemoryAuthenticator()
	_ = auth.Add(testToken, Token{ForwarderID: "f", TenantID: "t", Indexes: []string{"main"}})
	router := NewRouter()
	_ = router.SetShards("main", []Shard{{ID: 0, Primaries: []string{"a:1"}}})
	lim, _ := NewLimiter(LimiterConfig{})
	srv, err := NewServer(Config{
		Auth: auth, Router: router, Limiter: lim, Upstream: &fakeUpstream{},
		MaxConcurrentStreams: 2,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	r1, err := srv.AcquireStream()
	if err != nil {
		t.Fatalf("stream 1: %v", err)
	}
	r2, err := srv.AcquireStream()
	if err != nil {
		t.Fatalf("stream 2: %v", err)
	}
	if _, err := srv.AcquireStream(); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("stream 3: got %v, want ErrRateLimited", err)
	}
	r1()
	r3, err := srv.AcquireStream()
	if err != nil {
		t.Fatalf("stream after release: %v", err)
	}
	// Double release must not push the counter below zero.
	r1()
	r2()
	r3()
	if n := srv.Stats().Streams; n != 0 {
		t.Fatalf("streams = %d after all releases, want 0", n)
	}
}

func TestEarliestAndRouting(t *testing.T) {
	auth := NewMemoryAuthenticator()
	_ = auth.Add(testToken, Token{ForwarderID: "f", TenantID: "t", Indexes: []string{"main"}})
	router := NewRouter()
	// Two shards: routing must be stable for the same target.
	_ = router.SetShards("main", []Shard{
		{ID: 0, Primaries: []string{"a:1"}},
		{ID: 1, Primaries: []string{"b:1"}},
	})
	lim, _ := NewLimiter(LimiterConfig{})
	up := &fakeUpstream{}
	srv, _ := NewServer(Config{Auth: auth, Router: router, Limiter: lim, Upstream: up})

	// 1000 distinct targets must land on more than one shard, and the same
	// target must always land on the same one.
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		target := int64(1740787200000 + i*3_600_000)
		ep, err := router.Route("main", target)
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		seen[ep] = true
		ep2, _ := router.Route("main", target)
		if ep2 != ep {
			t.Fatalf("target %d routed to %s then %s", target, ep, ep2)
		}
	}
	if len(seen) < 2 {
		t.Fatalf("all targets routed to one shard (%v); hashing is not distributing", seen)
	}
	_ = srv
}

func TestPartitionTruncationIsStable(t *testing.T) {
	auth := NewMemoryAuthenticator()
	_ = auth.Add(testToken, Token{ForwarderID: "f", TenantID: "t", Indexes: []string{"main"}})
	router := NewRouter()
	_ = router.SetShards("main", []Shard{
		{ID: 0, Primaries: []string{"a:1"}},
		{ID: 1, Primaries: []string{"b:1"}},
		{ID: 2, Primaries: []string{"c:1"}},
	})
	lim, _ := NewLimiter(LimiterConfig{})
	up := &fakeUpstream{}
	srv, _ := NewServer(Config{Auth: auth, Router: router, Limiter: lim, Upstream: up})

	// Events inside one 1h partition must all route to the same endpoint even
	// though they carry different times.
	const partition = int64(3_600_000)
	base := int64(1740787200000)
	var first string
	for i := 0; i < 50; i++ {
		evs := []wire.Event{{
			TimeMs: base + int64(i)*60_000, Host: "h", Source: "s", Sourcetype: "st", Raw: []byte("x"),
		}}
		f, _ := wire.EncodeFrame(evs)
		if _, err := srv.Admit(context.Background(), IngestRequest{
			Token: testToken, Index: "main", PartitionMs: partition, Frame: wire.EncodeEnvelope(f),
		}); err != nil {
			t.Fatalf("Admit: %v", err)
		}
	}
	for _, c := range up.snapshot() {
		if first == "" {
			first = c.endpoint
		}
		if c.endpoint != first {
			t.Fatalf("events in one partition split across %s and %s", first, c.endpoint)
		}
	}
}

func TestAuthenticatorConstantTimePaths(t *testing.T) {
	auth := NewMemoryAuthenticator()
	_ = auth.Add("token-one", Token{ForwarderID: "f1", TenantID: "t", Indexes: []string{"main"}})
	// An unknown token and a known-wrong token must both be
	// ErrUnauthenticated; neither may leak whether a hash exists.
	if _, err := auth.Authenticate(context.Background(), "token-two"); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("unknown token: %v", err)
	}
	if _, err := auth.Authenticate(context.Background(), ""); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("empty token: %v", err)
	}
	p, err := auth.Authenticate(context.Background(), "token-one")
	if err != nil {
		t.Fatalf("valid token: %v", err)
	}
	if p.ForwarderID != "f1" || p.TenantID != "t" {
		t.Fatalf("principal = %+v", p)
	}
}

func TestAuthorizeInternalIndexNeedsExplicitGrant(t *testing.T) {
	p := Principal{ForwarderID: "f", TenantID: "t", Indexes: []string{"*"}}
	if err := Authorize(p, "main"); err != nil {
		t.Fatalf("main: %v", err)
	}
	if err := Authorize(p, "_internal"); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("wildcard must not grant _internal writes, got %v", err)
	}
	p.Indexes = []string{"_internal"}
	if err := Authorize(p, "_internal"); err != nil {
		t.Fatalf("explicit _internal grant refused: %v", err)
	}
}

func TestShardMapValidation(t *testing.T) {
	r := NewRouter()
	cases := []struct {
		name   string
		shards []Shard
	}{
		{"no endpoints", []Shard{{ID: 0}}},
		{"duplicate id", []Shard{{ID: 0, Primaries: []string{"a"}}, {ID: 0, Primaries: []string{"b"}}}},
		{"sf above rf", []Shard{{ID: 0, Primaries: []string{"a"}, RF: 1, SF: 2}}},
		{"too few copies for rf", []Shard{{ID: 0, Primaries: []string{"a"}, RF: 3}}},
	}
	for _, c := range cases {
		if err := r.SetShards("main", c.shards); err == nil {
			t.Fatalf("%s: invalid shard map accepted", c.name)
		}
	}
}

func TestClassifyTable(t *testing.T) {
	cases := []struct {
		err  error
		want Outcome
	}{
		{ErrUnauthenticated, OutcomeHalt},
		{ErrPermissionDenied, OutcomeHalt},
		{wire.ErrBadCRC, OutcomeHalt},
		{wire.ErrTooLarge, OutcomeHalt},
		{ErrTenantBlocked, OutcomeUnavailable},
		{ErrNoRoute, OutcomeUnavailable},
		{fmt.Errorf("wrap: %w", ErrPermissionDenied), OutcomeHalt},
		{errors.New("upstream down"), OutcomeRetry},
	}
	for _, c := range cases {
		if got, _ := Classify(c.err); got != c.want {
			t.Fatalf("Classify(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

func TestLimiterRefillArithmetic(t *testing.T) {
	lim, err := NewLimiter(LimiterConfig{TenantRate: 100, TenantBurst: 100, FwdBurst: 100})
	if err != nil {
		t.Fatalf("NewLimiter: %v", err)
	}
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	lim.SetClock(func() time.Time { return now })
	p := Principal{ForwarderID: "f", TenantID: "t", RateLimit: 100}

	if ok, wait := lim.Allow(p, "main", 100); !ok || wait != 0 {
		t.Fatalf("first 100 events: ok=%v wait=%s", ok, wait)
	}
	ok, wait := lim.Allow(p, "main", 50)
	if ok {
		t.Fatal("budget should be exhausted")
	}
	// 50 tokens at 100/s is 0.5s.
	if wait < 490*time.Millisecond || wait > 510*time.Millisecond {
		t.Fatalf("wait = %s, want ~500ms", wait)
	}
	now = now.Add(500 * time.Millisecond)
	if ok, _ := lim.Allow(p, "main", 50); !ok {
		t.Fatal("bucket did not refill after 500ms")
	}
	// Refill cannot exceed the burst: idle for an hour, then ask for more than
	// the burst and expect refusal.
	now = now.Add(time.Hour)
	if ok, _ := lim.Allow(p, "main", 101); ok {
		t.Fatal("a long idle period minted more than the burst")
	}
}

func TestLimiterTenantBudgetBlocksAllForwarders(t *testing.T) {
	lim, _ := NewLimiter(LimiterConfig{TenantRate: 100, TenantBurst: 100, FwdBurst: 100})
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	lim.SetClock(func() time.Time { return now })

	a := Principal{ForwarderID: "f1", TenantID: "shared", RateLimit: 100}
	b := Principal{ForwarderID: "f2", TenantID: "shared", RateLimit: 100}
	if ok, _ := lim.Allow(a, "main", 100); !ok {
		t.Fatal("first forwarder should fit")
	}
	// The tenant budget is now gone even though f2's own bucket is full.
	if ok, _ := lim.Allow(b, "main", 10); ok {
		t.Fatal("tenant budget was not enforced across forwarders")
	}
	// A different tenant is unaffected.
	c := Principal{ForwarderID: "f3", TenantID: "other", RateLimit: 100}
	if ok, _ := lim.Allow(c, "main", 10); !ok {
		t.Fatal("a different tenant was blocked by another tenant's usage")
	}
}
