package applog

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Sourcetypes for _internal, per architecture §8. They are values, not free
// text, because a dashboard or alert keyed on `sourcetype=sable:ingest` breaks
// silently if a component spells it differently.
const (
	SourcetypeIngest      = "sable:ingest"
	SourcetypeQuery       = "sable:query"
	SourcetypeBucket      = "sable:bucket"
	SourcetypeForwarder   = "sable:forwarder"
	SourcetypeReplication = "sable:replication"
	SourcetypeAuth        = "sable:auth"
)

// Emitter is where _internal events go. The ingest path implements it; a test
// can supply a recorder. Emit must not block: it is called from the write path,
// and a slow _internal index must never slow the customer's logs.
type Emitter interface {
	Emit(ctx context.Context, ev InternalEvent)
}

// InternalEvent is one platform event, shaped like any other indexed event plus
// its structured fields.
type InternalEvent struct {
	Sourcetype string
	Time       time.Time
	Host       string
	Fields     map[string]string
	Message    string
}

// Clone returns a deep copy. The emitter hands events to another goroutine, so
// the caller's map must not be aliased: a caller that reuses one map for a whole
// batch would otherwise rewrite events already queued.
func (e InternalEvent) Clone() InternalEvent {
	out := e
	out.Fields = make(map[string]string, len(e.Fields))
	for k, v := range e.Fields {
		out.Fields[k] = v
	}
	return out
}

// Field renders a structured event as key=value pairs in sorted order. Sorted
// output is what makes the emitted _raw diffable and a golden test meaningful.
func (e InternalEvent) Field() string {
	msg := e.Message
	if msg == "" {
		parts := make([]string, 0, len(e.Fields))
		for k, v := range e.Fields {
			parts = append(parts, k+"="+quoteIfNeeded(v))
		}
		sort.Strings(parts)
		msg = strings.Join(parts, " ")
	}
	return fmt.Sprintf("sourcetype=%s %s", e.Sourcetype, msg)
}

// quoteIfNeeded wraps a value containing spaces in quotes so a kv extraction of
// the emitted event recovers the same string.
func quoteIfNeeded(v string) string {
	if v == "" {
		return `""`
	}
	if strings.ContainsAny(v, " \t\"") {
		return strconv.Quote(v)
	}
	return v
}

// AsyncEmitter buffers _internal events and hands them to a sink on its own
// goroutine.
//
// The bounded queue is the whole design. Emitting inline would put the
// _internal index's latency inside the ingest ack path, which violates the
// ack-p99 budget for a reason the customer did not cause. Emitting without a
// bound would let a stalled sink grow the queue until the indexer dies. So the
// queue is bounded and, when it is full, events are dropped and counted: an
// operator can see "we lost 4031 internal events" in the metrics rather than
// discovering it as a gap in a chart.
type AsyncEmitter struct {
	queue   chan InternalEvent
	sink    func(context.Context, InternalEvent)
	logger  *slog.Logger
	dropped atomic.Uint64
	emitted atomic.Uint64

	closeOnce sync.Once
	done      chan struct{}
	grace     time.Duration
	wg        sync.WaitGroup
	// closing makes Emit drop instead of queue once Close has begun, so the
	// drain below is guaranteed to terminate.
	closing atomic.Bool
}

// AsyncConfig configures an AsyncEmitter.
type AsyncConfig struct {
	// QueueSize is the number of events that may wait for the sink. Default
	// 4096: a few seconds of ingest telemetry at 1k EPS.
	QueueSize int
	// Sink receives one event at a time. It may block; the emitter's goroutine
	// is the only caller.
	Sink func(context.Context, InternalEvent)
	// Logger receives drop warnings. Optional.
	Logger *slog.Logger
	// DrainTimeout bounds how long Close waits for queued events to reach the
	// sink. Default 2s. A sink that blocks past this is logged and abandoned
	// rather than allowed to hang shutdown.
	DrainTimeout time.Duration
}

// NewAsyncEmitter starts the emitter goroutine.
func NewAsyncEmitter(cfg AsyncConfig) (*AsyncEmitter, error) {
	if cfg.Sink == nil {
		return nil, fmt.Errorf("applog: AsyncEmitter needs a Sink")
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 4096
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 2 * time.Second
	}
	e := &AsyncEmitter{
		queue:  make(chan InternalEvent, cfg.QueueSize),
		sink:   cfg.Sink,
		logger: cfg.Logger,
		done:   make(chan struct{}),
		grace:  cfg.DrainTimeout,
	}
	e.wg.Add(1)
	go e.run()
	return e, nil
}

func (e *AsyncEmitter) run() {
	defer e.wg.Done()
	for {
		select {
		case ev, ok := <-e.queue:
			if !ok {
				return
			}
			e.deliver(ev)
		case <-e.done:
			// Drain what is already queued before returning. Selecting on
			// done alone would drop events that had been accepted, which
			// makes shutdown lose exactly the telemetry that explains it.
			for {
				select {
				case ev, ok := <-e.queue:
					if !ok {
						return
					}
					e.deliver(ev)
				default:
					return
				}
			}
		}
	}
}

func (e *AsyncEmitter) deliver(ev InternalEvent) {
	// Detached context: the event outlives the request that produced it, and
	// cancelling the emit because the forwarder disconnected would lose
	// exactly the telemetry an operator needs.
	e.sink(context.Background(), ev)
	e.emitted.Add(1)
}

// Emit queues an event, dropping it if the queue is full. It never blocks.
func (e *AsyncEmitter) Emit(_ context.Context, ev InternalEvent) {
	if e.closing.Load() {
		e.dropped.Add(1)
		return
	}
	select {
	case e.queue <- ev.Clone():
	default:
		n := e.dropped.Add(1)
		// Log the first drop and then every 1000th: a log line per dropped
		// event would turn a full queue into a log flood.
		if e.logger != nil && (n == 1 || n%1000 == 0) {
			e.logger.Warn("_internal event dropped: queue full",
				"dropped_total", n, "sourcetype", ev.Sourcetype)
		}
	}
}

// Dropped reports how many events were discarded.
func (e *AsyncEmitter) Dropped() uint64 { return e.dropped.Load() }

// Emitted reports how many events reached the sink.
func (e *AsyncEmitter) Emitted() uint64 { return e.emitted.Load() }

// Close stops the emitter, drains events that are already queued, and waits for
// the sink to finish them.
//
// The drain is bounded by DrainTimeout. An unbounded wait on a sink that is the
// very thing failing is how a shutdown hangs; a bounded one still delivers the
// events an operator needs to see why the sink was failing. New Emit calls after
// Close begins are dropped and counted, so the queue cannot grow while draining.
func (e *AsyncEmitter) Close() {
	e.closeOnce.Do(func() {
		e.closing.Store(true)
		close(e.done)
		finished := make(chan struct{})
		go func() {
			e.wg.Wait()
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(e.grace):
			if e.logger != nil {
				e.logger.Warn("_internal drain timed out; abandoning queued events",
					"grace", e.grace, "queued", len(e.queue))
			}
		}
	})
}

// NopEmitter discards events. It is the default for tests and for tools that do
// not run the platform.
type NopEmitter struct{}

// Emit discards ev.
func (NopEmitter) Emit(context.Context, InternalEvent) {}

// Recorder keeps events in memory. It is for tests and the demo dashboard.
type Recorder struct {
	mu     sync.Mutex
	events []InternalEvent
}

// Emit appends ev.
func (r *Recorder) Emit(_ context.Context, ev InternalEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev.Clone())
}

// Events returns a deep copy of everything recorded. The copy is deep because a
// caller that mutated a returned event's Fields would otherwise corrupt the
// recorder's history and make a later assertion depend on test order.
func (r *Recorder) Events() []InternalEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]InternalEvent, len(r.events))
	for i, e := range r.events {
		out[i] = e.Clone()
	}
	return out
}

// IngestEvent builds the sable:ingest event described in §8.
func IngestEvent(host, index string, events int, bytes int64, batchMs float64, codecRatio float64, ackMs float64) InternalEvent {
	return InternalEvent{
		Sourcetype: SourcetypeIngest,
		Time:       Now(),
		Host:       host,
		Fields: map[string]string{
			"index":       index,
			"events":      strconv.Itoa(events),
			"bytes":       strconv.FormatInt(bytes, 10),
			"batch_ms":    formatFloat(batchMs),
			"codec_ratio": formatFloat(codecRatio),
			"ack_ms":      formatFloat(ackMs),
		},
	}
}

// BucketEvent builds the sable:bucket lifecycle event.
func BucketEvent(host, bucketID, stateFrom, stateTo string, bytes int64, docs int, reason string) InternalEvent {
	return InternalEvent{
		Sourcetype: SourcetypeBucket,
		Time:       Now(),
		Host:       host,
		Fields: map[string]string{
			"bucket_id":  bucketID,
			"state_from": stateFrom,
			"state_to":   stateTo,
			"bytes":      strconv.FormatInt(bytes, 10),
			"docs":       strconv.Itoa(docs),
			"reason":     reason,
		},
	}
}

// ReplicationEvent builds the sable:replication health event.
func ReplicationEvent(host, bucketID, follower string, lagBytes int64, state string) InternalEvent {
	return InternalEvent{
		Sourcetype: SourcetypeReplication,
		Time:       Now(),
		Host:       host,
		Fields: map[string]string{
			"bucket_id": bucketID,
			"follower":  follower,
			"lag_bytes": strconv.FormatInt(lagBytes, 10),
			"state":     state,
		},
	}
}

func formatFloat(f float64) string {
	return strconv.FormatFloat(f, 'f', 2, 64)
}
