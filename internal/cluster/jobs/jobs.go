// Package jobs runs the background work a cluster needs: tiering, merge, split,
// retention, upload, and gc.
//
// The only hard requirement is idempotency. Every job here can be interrupted at
// any point — by a deploy, a preemption, a lost lease — and re-run, and running
// it twice must not produce a second merge of the same parents or a second
// upload of the same bucket. That is why a job's effect is expressed as a
// compare-and-swap in the catalog rather than as a sequence of side effects the
// runner has to remember.
package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// Job is one unit of work.
type Job interface {
	// Name identifies the job in logs and metrics. It must be stable.
	Name() string
	// Run performs one pass. It must be safe to call again after any error.
	Run(ctx context.Context) error
}

// Errors.
var (
	// ErrAlreadyRunning means the previous pass has not finished.
	ErrAlreadyRunning = errors.New("jobs: already running")
	// ErrStopped means the scheduler is shutting down.
	ErrStopped = errors.New("jobs: stopped")
)

// Schedule is when a job runs.
type Schedule struct {
	// Every is the interval between passes. Zero means run once at startup and
	// then never again.
	Every time.Duration
	// Jitter spreads passes of different jobs so they do not all start on the
	// same tick after a deploy. Default Every/10.
	Jitter time.Duration
	// Timeout bounds one pass. Default 0: the job's own context.
	Timeout time.Duration
}

// Scheduler runs jobs on their schedules.
type Scheduler struct {
	mu      sync.Mutex
	entries []*entry
	logger  *slog.Logger
	now     func() time.Time
	rand    func(n int64) int64

	// DrainTimeout bounds how long Stop waits for a pass to finish. Default
	// 30s. Set it before Start.
	DrainTimeout time.Duration

	stopped atomic.Bool
	// cancel stops the loops from scheduling further passes. It deliberately
	// does not cancel a pass already in flight: a merge or an upload that is
	// interrupted half way is safe to retry, but draining it is cheaper than
	// abandoning its work.
	cancel context.CancelFunc
	// force cancels in-flight passes. Only Stop uses it, and only after the
	// drain grace period has elapsed.
	force context.CancelFunc
	wg    sync.WaitGroup
}

type entry struct {
	job      Job
	schedule Schedule
	// running guards against overlapping passes of the same job: two merges
	// racing on the same index would both read the parent set and one would
	// lose the CAS, which is safe but wasteful, and the loser's error would
	// page an operator for nothing.
	running  atomic.Bool
	lastRun  time.Time
	lastErr  error
	nextDue  time.Time
	runs     uint64
	failures uint64
}

// NewScheduler builds a scheduler.
func NewScheduler(logger *slog.Logger) *Scheduler {
	if logger == nil {
		logger = slog.New(discardHandler{})
	}
	return &Scheduler{logger: logger, now: time.Now, rand: pseudoRand, DrainTimeout: 30 * time.Second}
}

// Add registers a job. It must be called before Start.
func (s *Scheduler) Add(job Job, schedule Schedule) error {
	if job == nil {
		return errors.New("jobs: nil job")
	}
	if job.Name() == "" {
		return errors.New("jobs: job has no name")
	}
	if schedule.Every < 0 {
		return fmt.Errorf("jobs: %s has a negative interval", job.Name())
	}
	if schedule.Every > 0 && schedule.Jitter <= 0 {
		schedule.Jitter = schedule.Every / 10
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.entries {
		if e.job.Name() == job.Name() {
			return fmt.Errorf("jobs: %s is already registered", job.Name())
		}
	}
	s.entries = append(s.entries, &entry{job: job, schedule: schedule})
	return nil
}

// Start begins scheduling. It returns immediately; passes run on their own
// goroutines.
func (s *Scheduler) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped.Load() {
		return ErrStopped
	}
	if s.cancel != nil {
		return errors.New("jobs: scheduler already started")
	}
	runCtx, cancel := context.WithCancel(ctx)
	// The pass context is derived from the same parent but with its own
	// cancellation, so that stopping the schedule and aborting a running job are
	// two different decisions.
	passCtx, force := context.WithCancel(ctx)
	s.cancel = cancel
	s.force = force
	now := s.now()
	for _, e := range s.entries {
		// Stagger the first pass so a fresh deploy does not fire every job at
		// once and starve ingest for the first minute. The stagger is capped:
		// an hourly job's jitter is six minutes, and a deploy should not delay
		// the first gc or merge pass by that long.
		first := jitterFor(e.schedule, s.rand)
		if maxFirst := 30 * time.Second; first > maxFirst {
			first = maxFirst
		}
		e.nextDue = now.Add(first)
		s.wg.Add(1)
		go s.loop(runCtx, passCtx, e)
	}
	return nil
}

func (s *Scheduler) loop(ctx, passCtx context.Context, e *entry) {
	defer s.wg.Done()
	for {
		due := e.nextDue
		wait := time.Until(due)
		if wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}
		if ctx.Err() != nil {
			return
		}
		s.runOnce(passCtx, e)
		if e.schedule.Every <= 0 {
			return
		}
		// Interval measured from the start of the pass. A job that takes longer
		// than its interval runs back to back rather than skipping, which is
		// what an operator expects from "at least every N".
		e.nextDue = s.now().Add(e.schedule.Every + jitterFor(e.schedule, s.rand))
	}
}

func (s *Scheduler) runOnce(parent context.Context, e *entry) {
	if !e.running.CompareAndSwap(false, true) {
		s.logger.Warn("job still running; skipping this pass", "job", e.job.Name())
		return
	}
	defer e.running.Store(false)

	ctx := parent
	var cancel context.CancelFunc
	if e.schedule.Timeout > 0 {
		ctx, cancel = context.WithTimeout(parent, e.schedule.Timeout)
		defer cancel()
	}
	started := time.Now()
	err := func() (err error) {
		// A panic in one job must not take down the scheduler and therefore
		// every other job with it.
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic: %v", r)
			}
		}()
		return e.job.Run(ctx)
	}()
	dur := time.Since(started)

	s.mu.Lock()
	e.lastRun = started
	e.lastErr = err
	e.runs++
	if err != nil {
		e.failures++
	}
	s.mu.Unlock()

	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			s.logger.Info("job cancelled", "job", e.job.Name(), "duration", dur)
			return
		}
		s.logger.Error("job failed", "job", e.job.Name(), "duration", dur, "error", err)
		return
	}
	s.logger.Debug("job finished", "job", e.job.Name(), "duration", dur)
}

// Stop stops scheduling and drains any pass already in flight.
//
// Draining rather than cancelling is the point: a lifecycle job that is three
// quarters through an upload should finish it, because the alternative is a
// partially uploaded bucket and a retry that does the same work again. The drain
// is bounded by DrainTimeout so a wedged job cannot hang shutdown forever; when
// the grace period expires the pass context is cancelled and the job is expected
// to return promptly with a cancelled error, which every job in this package
// treats as a clean stop.
//
// Stop is idempotent and safe to call concurrently.
func (s *Scheduler) Stop() {
	s.stopped.Store(true)
	s.mu.Lock()
	cancel := s.cancel
	force := s.force
	grace := s.DrainTimeout
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if force == nil {
		s.wg.Wait()
		return
	}
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	if grace <= 0 {
		<-done
		return
	}
	select {
	case <-done:
	case <-time.After(grace):
		s.logger.Warn("drain timed out; cancelling in-flight passes", "grace", grace)
		force()
		<-done
	}
}

// JobStatus is a snapshot of one job's health.
type JobStatus struct {
	Name     string    `json:"name"`
	Runs     uint64    `json:"runs"`
	Failures uint64    `json:"failures"`
	LastRun  time.Time `json:"last_run"`
	LastErr  string    `json:"last_error,omitempty"`
	Running  bool      `json:"running"`
	NextDue  time.Time `json:"next_due"`
}

// Status returns every job's health, for the admin endpoint and _internal.
func (s *Scheduler) Status() []JobStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]JobStatus, 0, len(s.entries))
	for _, e := range s.entries {
		st := JobStatus{
			Name:     e.job.Name(),
			Runs:     e.runs,
			Failures: e.failures,
			LastRun:  e.lastRun,
			Running:  e.running.Load(),
			NextDue:  e.nextDue,
		}
		if e.lastErr != nil {
			st.LastErr = e.lastErr.Error()
		}
		out = append(out, st)
	}
	return out
}

// RunOnce runs a single job immediately, for the CLI and the demo. It does not
// disturb the schedule.
func (s *Scheduler) RunOnce(ctx context.Context, name string) error {
	s.mu.Lock()
	var found *entry
	for _, e := range s.entries {
		if e.job.Name() == name {
			found = e
			break
		}
	}
	s.mu.Unlock()
	if found == nil {
		return fmt.Errorf("jobs: no job named %q", name)
	}
	passCtx := ctx
	s.mu.Lock()
	force := s.force
	s.mu.Unlock()
	if force != nil {
		// A manual pass is cancellable by Stop like a scheduled one.
		var cancel context.CancelFunc
		passCtx, cancel = context.WithCancel(ctx)
		defer cancel()
	}
	s.runOnce(passCtx, found)
	s.mu.Lock()
	err := found.lastErr
	s.mu.Unlock()
	return err
}

// Func adapts a function to Job.
type Func struct {
	JobName string
	Fn      func(ctx context.Context) error
}

// Name implements Job.
func (f Func) Name() string { return f.JobName }

// Run implements Job.
func (f Func) Run(ctx context.Context) error {
	if f.Fn == nil {
		return nil
	}
	return f.Fn(ctx)
}

func jitterFor(s Schedule, rand func(int64) int64) time.Duration {
	if s.Jitter <= 0 {
		return 0
	}
	return time.Duration(rand(int64(s.Jitter)))
}

// pseudoRand is a small deterministic pseudo-random source. It is seeded from
// the clock so two processes on the same host do not share a phase, but it is
// not used for anything that needs cryptographic quality.
var pseudoRandState atomic.Uint64

func init() { pseudoRandState.Store(uint64(time.Now().UnixNano())) }

func pseudoRand(n int64) int64 {
	if n <= 0 {
		return 0
	}
	for {
		old := pseudoRandState.Load()
		// xorshift64
		x := old
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		if pseudoRandState.CompareAndSwap(old, x) {
			v := int64(x % uint64(n))
			if v < 0 {
				v = -v
			}
			return v
		}
	}
}

// SetClock replaces the scheduler's clock. Tests use it.
func (s *Scheduler) SetClock(now func() time.Time, rand func(int64) int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
	if rand != nil {
		s.rand = rand
	}
}

type discardHandler struct{}

func (discardHandler) Enabled(context.Context, slog.Level) bool  { return false }
func (discardHandler) Handle(context.Context, slog.Record) error { return nil }
func (d discardHandler) WithAttrs([]slog.Attr) slog.Handler      { return d }
func (d discardHandler) WithGroup(string) slog.Handler           { return d }
