package jobs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// counter is a Job that records how many times it ran.
type counter struct {
	name   string
	runs   atomic.Int64
	block  chan struct{}
	err    error
	panics bool
}

func (c *counter) Name() string { return c.name }

func (c *counter) Run(ctx context.Context) error {
	c.runs.Add(1)
	if c.block != nil {
		select {
		case <-c.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if c.panics {
		panic("boom")
	}
	return c.err
}

func TestAddRejectsBadJobs(t *testing.T) {
	s := NewScheduler(nil)
	if err := s.Add(nil, Schedule{}); err == nil {
		t.Fatal("nil job accepted")
	}
	if err := s.Add(&counter{name: ""}, Schedule{}); err == nil {
		t.Fatal("job without a name accepted")
	}
	if err := s.Add(&counter{name: "a"}, Schedule{Every: -time.Second}); err == nil {
		t.Fatal("negative interval accepted")
	}
	if err := s.Add(&counter{name: "a"}, Schedule{}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := s.Add(&counter{name: "a"}, Schedule{}); err == nil {
		t.Fatal("duplicate job name accepted")
	}
}

func TestRunOnceReportsErrors(t *testing.T) {
	s := NewScheduler(nil)
	ok := &counter{name: "ok"}
	bad := &counter{name: "bad", err: errors.New("nope")}
	_ = s.Add(ok, Schedule{})
	_ = s.Add(bad, Schedule{})

	if err := s.RunOnce(context.Background(), "ok"); err != nil {
		t.Fatalf("RunOnce ok: %v", err)
	}
	if err := s.RunOnce(context.Background(), "bad"); err == nil {
		t.Fatal("RunOnce returned nil for a failing job")
	}
	if err := s.RunOnce(context.Background(), "missing"); err == nil {
		t.Fatal("RunOnce accepted an unknown job name")
	}
	if ok.runs.Load() != 1 || bad.runs.Load() != 1 {
		t.Fatalf("runs = %d, %d", ok.runs.Load(), bad.runs.Load())
	}
}

func TestPanicInJobIsContained(t *testing.T) {
	s := NewScheduler(nil)
	p := &counter{name: "panicky", panics: true}
	_ = s.Add(p, Schedule{})
	if err := s.RunOnce(context.Background(), "panicky"); err == nil {
		t.Fatal("a panicking job reported success")
	}
	st := s.Status()[0]
	if st.Failures != 1 {
		t.Fatalf("Failures = %d, want 1", st.Failures)
	}
	if st.LastErr == "" {
		t.Fatal("the panic was not recorded")
	}
	// The scheduler must still be usable afterwards.
	ok := &counter{name: "after"}
	_ = s.Add(ok, Schedule{})
	if err := s.RunOnce(context.Background(), "after"); err != nil {
		t.Fatalf("RunOnce after a panic: %v", err)
	}
}

func TestOverlappingPassesAreSkipped(t *testing.T) {
	s := NewScheduler(nil)
	release := make(chan struct{})
	c := &counter{name: "slow", block: release}
	_ = s.Add(c, Schedule{})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = s.RunOnce(context.Background(), "slow")
	}()
	// Wait until it is actually running.
	deadline := time.Now().Add(time.Second)
	for !s.Status()[0].Running {
		if time.Now().After(deadline) {
			t.Fatal("job never started")
		}
		time.Sleep(time.Millisecond)
	}
	// A second pass must return immediately without running the job again.
	done := make(chan struct{})
	go func() {
		_ = s.RunOnce(context.Background(), "slow")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("a second pass blocked instead of being skipped")
	}
	close(release)
	wg.Wait()
	if c.runs.Load() != 1 {
		t.Fatalf("job ran %d times, want 1; passes must not overlap", c.runs.Load())
	}
}

func TestScheduledRunsAndStop(t *testing.T) {
	s := NewScheduler(nil)
	c := &counter{name: "ticker"}
	_ = s.Add(c, Schedule{Every: 10 * time.Millisecond, Jitter: time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for c.runs.Load() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("job ran only %d times", c.runs.Load())
		}
		time.Sleep(time.Millisecond)
	}
	s.Stop()
	n := c.runs.Load()
	// After Stop, no further passes may start.
	time.Sleep(40 * time.Millisecond)
	if got := c.runs.Load(); got > n+1 {
		t.Fatalf("job kept running after Stop: %d -> %d", n, got)
	}
	if err := s.Start(ctx); !errors.Is(err, ErrStopped) {
		t.Fatalf("Start after Stop: got %v, want ErrStopped", err)
	}
}

func TestOneShotJobRunsOnce(t *testing.T) {
	s := NewScheduler(nil)
	c := &counter{name: "once"}
	_ = s.Add(c, Schedule{})
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for c.runs.Load() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("one-shot job never ran")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond)
	s.Stop()
	if got := c.runs.Load(); got != 1 {
		t.Fatalf("one-shot job ran %d times", got)
	}
}

func TestStopWaitsForRunningPass(t *testing.T) {
	s := NewScheduler(nil)
	release := make(chan struct{})
	c := &counter{name: "blocked", block: release}
	// An explicit tiny jitter keeps the first pass immediate; the default
	// stagger for an hourly job is deliberately large.
	_ = s.Add(c, Schedule{Every: time.Hour, Jitter: time.Nanosecond})
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for !s.Status()[0].Running {
		if time.Now().After(deadline) {
			t.Fatal("job never started")
		}
		time.Sleep(time.Millisecond)
	}
	stopped := make(chan struct{})
	go func() {
		s.Stop()
		close(stopped)
	}()
	// Stop must not return while a pass is still in flight: returning early
	// would let it keep writing after the process believes it has drained.
	select {
	case <-stopped:
		t.Fatal("Stop returned while a pass was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return after the pass finished")
	}
}

func TestStatusTracksRunsAndFailures(t *testing.T) {
	s := NewScheduler(nil)
	c := &counter{name: "flaky"}
	_ = s.Add(c, Schedule{Every: time.Hour})
	_ = s.RunOnce(context.Background(), "flaky")
	c.err = errors.New("later failure")
	_ = s.RunOnce(context.Background(), "flaky")

	st := s.Status()
	if len(st) != 1 {
		t.Fatalf("Status returned %d entries", len(st))
	}
	if st[0].Runs != 2 || st[0].Failures != 1 {
		t.Fatalf("status = %+v", st[0])
	}
	if st[0].LastErr == "" {
		t.Fatal("LastErr is empty after a failure")
	}
}

func TestFuncAdapter(t *testing.T) {
	var n atomic.Int64
	j := Func{JobName: "fn", Fn: func(context.Context) error {
		n.Add(1)
		return nil
	}}
	if j.Name() != "fn" {
		t.Fatalf("Name = %q", j.Name())
	}
	if err := j.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if n.Load() != 1 {
		t.Fatalf("Fn called %d times", n.Load())
	}
	// A Func with no body is a no-op, not a panic.
	if err := (Func{JobName: "empty"}).Run(context.Background()); err != nil {
		t.Fatalf("empty Func: %v", err)
	}
}

func TestTimeoutCancelsPass(t *testing.T) {
	s := NewScheduler(nil)
	c := &counter{name: "hang", block: make(chan struct{})}
	_ = s.Add(c, Schedule{Timeout: 20 * time.Millisecond})
	start := time.Now()
	err := s.RunOnce(context.Background(), "hang")
	if err == nil {
		t.Fatal("a timed-out job reported success")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("timeout took %s", elapsed)
	}
}

func TestJitterStaysInRange(t *testing.T) {
	for i := 0; i < 100; i++ {
		d := jitterFor(Schedule{Jitter: 10 * time.Second}, pseudoRand)
		if d < 0 || d >= 10*time.Second {
			t.Fatalf("jitter %s outside [0, 10s)", d)
		}
	}
	if got := jitterFor(Schedule{}, pseudoRand); got != 0 {
		t.Fatalf("zero jitter produced %s", got)
	}
}

func TestStopIsIdempotent(t *testing.T) {
	s := NewScheduler(nil)
	_ = s.Add(&counter{name: "x"}, Schedule{Every: time.Hour, Jitter: time.Nanosecond})
	_ = s.Start(context.Background())
	s.Stop()
	s.Stop() // must not panic
}

func TestStartTwiceFails(t *testing.T) {
	s := NewScheduler(nil)
	_ = s.Add(&counter{name: "x"}, Schedule{Every: time.Hour})
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Stop()
	if err := s.Start(context.Background()); err == nil {
		t.Fatal("a second Start was accepted")
	}
}

var _ = fmt.Sprintf
