package applog

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNewLogger(t *testing.T) {
	for _, lvl := range []string{"", "debug", "INFO", "Warn", "error"} {
		if _, err := NewLogger(&bytes.Buffer{}, lvl); err != nil {
			t.Fatalf("level %q: %v", lvl, err)
		}
	}
	if _, err := NewLogger(&bytes.Buffer{}, "verbose"); err == nil {
		t.Fatal("an unknown level was accepted; an operator writing VERBOSE would silently get info")
	}
}

func TestLoggerEmitsJSON(t *testing.T) {
	var buf bytes.Buffer
	l, err := NewLogger(&buf, "info")
	if err != nil {
		t.Fatalf("NewLogger: %v", err)
	}
	l = WithComponent(l, "indexer", "1.0.0")
	l.Info("started", "addr", ":9100")
	out := buf.String()
	for _, want := range []string{`"component":"indexer"`, `"version":"1.0.0"`, `"msg":"started"`, `"addr":":9100"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("log output %q missing %s", out, want)
		}
	}
}

func TestEmitDoesNotBlockWhenFull(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	e, err := NewAsyncEmitter(AsyncConfig{
		QueueSize: 2,
		Sink: func(context.Context, InternalEvent) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
		},
	})
	if err != nil {
		t.Fatalf("NewAsyncEmitter: %v", err)
	}

	// One event is taken by the sink and blocks there; two more fill the queue.
	e.Emit(context.Background(), ev("sable:ingest"))
	<-started
	e.Emit(context.Background(), ev("sable:ingest"))
	e.Emit(context.Background(), ev("sable:ingest"))

	done := make(chan struct{})
	go func() {
		e.Emit(context.Background(), ev("sable:ingest"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Emit blocked when the queue was full; it is called on the ingest path")
	}
	if got := e.Dropped(); got != 1 {
		t.Fatalf("Dropped = %d, want 1", got)
	}

	close(release)
	e.Close()
}

func TestEmitterDeliversAndClones(t *testing.T) {
	var mu sync.Mutex
	var got []InternalEvent
	e, err := NewAsyncEmitter(AsyncConfig{
		Sink: func(_ context.Context, ev InternalEvent) {
			mu.Lock()
			got = append(got, ev)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("NewAsyncEmitter: %v", err)
	}

	// Reuse one map across events: if the emitter aliased it, every queued
	// event would end up showing the last value.
	shared := map[string]string{"events": "1"}
	e.Emit(context.Background(), InternalEvent{Sourcetype: SourcetypeIngest, Fields: shared})
	shared["events"] = "2"
	e.Emit(context.Background(), InternalEvent{Sourcetype: SourcetypeIngest, Fields: shared})
	shared["events"] = "3"
	e.Emit(context.Background(), InternalEvent{Sourcetype: SourcetypeIngest, Fields: shared})

	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n == 3 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("only %d events delivered", n)
		default:
			time.Sleep(time.Millisecond)
		}
	}
	e.Close()

	mu.Lock()
	defer mu.Unlock()
	for i, want := range []string{"1", "2", "3"} {
		if got[i].Fields["events"] != want {
			t.Fatalf("event %d has events=%s, want %s; the emitter aliased the caller's map",
				i, got[i].Fields["events"], want)
		}
	}
}

func TestRecorderCopies(t *testing.T) {
	r := &Recorder{}
	fields := map[string]string{"a": "1"}
	r.Emit(context.Background(), InternalEvent{Fields: fields})
	fields["a"] = "mutated"
	evs := r.Events()
	if evs[0].Fields["a"] != "1" {
		t.Fatal("Recorder kept a reference to the caller's map")
	}
	evs[0].Fields["a"] = "also mutated"
	if r.Events()[0].Fields["a"] != "1" {
		t.Fatal("Events() exposed the Recorder's internal map")
	}
}

func TestFieldRenderingIsStable(t *testing.T) {
	ev := InternalEvent{
		Sourcetype: SourcetypeBucket,
		Fields: map[string]string{
			"state_to":   "warm",
			"bucket_id":  "b_main_1",
			"reason":     "size threshold reached",
			"state_from": "hot",
		},
	}
	got := ev.Field()
	want := `sourcetype=sable:bucket bucket_id=b_main_1 reason="size threshold reached" state_from=hot state_to=warm`
	if got != want {
		t.Fatalf("Field() = %q\n          want %q", got, want)
	}
	// Stable across calls: a golden test that reordered would be useless.
	if ev.Field() != got {
		t.Fatal("Field() is not deterministic")
	}
}

func TestTypedEventsCarrySpecFields(t *testing.T) {
	ing := IngestEvent("idx-1", "main", 500, 4096, 12.5, 4.25, 3.0)
	for _, k := range []string{"index", "events", "bytes", "batch_ms", "codec_ratio", "ack_ms"} {
		if _, ok := ing.Fields[k]; !ok {
			t.Fatalf("sable:ingest missing field %q required by §8", k)
		}
	}
	rep := ReplicationEvent("idx-1", "b1", "idx-2", 1024, "syncing")
	for _, k := range []string{"bucket_id", "follower", "lag_bytes", "state"} {
		if _, ok := rep.Fields[k]; !ok {
			t.Fatalf("sable:replication missing field %q", k)
		}
	}
	b := BucketEvent("idx-1", "b1", "hot", "warm", 100, 10, "sealed")
	for _, k := range []string{"bucket_id", "state_from", "state_to", "bytes", "docs", "reason"} {
		if _, ok := b.Fields[k]; !ok {
			t.Fatalf("sable:bucket missing field %q", k)
		}
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	e, err := NewAsyncEmitter(AsyncConfig{Sink: func(context.Context, InternalEvent) {}})
	if err != nil {
		t.Fatalf("NewAsyncEmitter: %v", err)
	}
	e.Close()
	e.Close() // must not panic on a double close
}

func TestAsyncEmitterRequiresSink(t *testing.T) {
	if _, err := NewAsyncEmitter(AsyncConfig{}); err == nil {
		t.Fatal("AsyncEmitter accepted a nil Sink; every Emit would be lost silently")
	}
}

func TestEmitterSurvivesSinkPanicRecoveryExpectation(t *testing.T) {
	// The sink runs on the emitter goroutine. A panic there would kill the
	// process, so this test documents the contract: sinks must not panic. It
	// asserts the normal path still works with a sink that returns quickly.
	var n int
	var mu sync.Mutex
	e, err := NewAsyncEmitter(AsyncConfig{Sink: func(context.Context, InternalEvent) {
		mu.Lock()
		n++
		mu.Unlock()
	}})
	if err != nil {
		t.Fatalf("NewAsyncEmitter: %v", err)
	}
	for i := 0; i < 50; i++ {
		e.Emit(context.Background(), ev("sable:ingest"))
	}
	e.Close()
	mu.Lock()
	defer mu.Unlock()
	if n == 0 {
		t.Fatal("no events delivered")
	}
}

func ev(st string) InternalEvent {
	return InternalEvent{Sourcetype: st, Fields: map[string]string{"events": "1"}}
}

func TestRecorderNopAreEmitters(t *testing.T) {
	var _ Emitter = NopEmitter{}
	var _ Emitter = &Recorder{}
}

var _ = errors.New
var _ = slog.LevelInfo
