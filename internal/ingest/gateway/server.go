package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sable-oss/sable/internal/applog"
	"github.com/sable-oss/sable/internal/ingest/pipeline"
	"github.com/sable-oss/sable/internal/ingest/wire"
)

// Upstream forwards a decoded batch to the indexer that owns its shard.
//
// It is an interface, not a concrete gRPC client, so the admission logic can be
// tested end to end without a network and so a future transport change cannot
// alter admission semantics.
type Upstream interface {
	// Forward sends events to endpoint for index and returns the indexer's ack
	// in milliseconds. A returned error means the batch was not durably
	// accepted and the forwarder must retry.
	Forward(ctx context.Context, endpoint, index string, events []pipeline.Event) error
}

// Config configures a Server.
type Config struct {
	// Host is this gateway's identity in _internal events.
	Host string
	// Auth resolves forwarder tokens. Required.
	Auth Authenticator
	// Router maps index to shard. Required.
	Router *Router
	// Limiter enforces per-forwarder and per-tenant budgets. Required.
	Limiter *Limiter
	// Upstream delivers to indexers. Required.
	Upstream Upstream
	// Emitter receives _internal events. Optional; a nil emitter discards.
	Emitter applog.Emitter
	// Logger receives operational logs. Optional.
	Logger *slog.Logger
	// MaxFrameBytes bounds a single received frame before decoding. Default
	// wire.MaxFrameBytes.
	MaxFrameBytes int
	// MaxConcurrentStreams caps simultaneous ingest streams per gateway, per
	// architecture §7.
	MaxConcurrentStreams int
	// ReadOnly blocks ingestion entirely (cluster in read-only-degraded).
	ReadOnly func() bool
}

// Server is the gateway's admission control and routing.
//
// It is a plain struct with no transport in it: the gRPC service and the HTTP
// /v1/raw handler both call Admit, which is what keeps the two entry points from
// drifting in how they authenticate or limit.
type Server struct {
	cfg Config

	streams   atomic.Int64
	accepted  atomic.Uint64
	rejected  atomic.Uint64
	forwarded atomic.Uint64
}

// NewServer validates and builds a gateway server.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Auth == nil {
		return nil, fmt.Errorf("gateway: Config.Auth is required")
	}
	if cfg.Router == nil {
		return nil, fmt.Errorf("gateway: Config.Router is required")
	}
	if cfg.Limiter == nil {
		return nil, fmt.Errorf("gateway: Config.Limiter is required")
	}
	if cfg.Upstream == nil {
		return nil, fmt.Errorf("gateway: Config.Upstream is required")
	}
	if cfg.Emitter == nil {
		cfg.Emitter = applog.NopEmitter{}
	}
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = wire.MaxFrameBytes
	}
	if cfg.MaxConcurrentStreams <= 0 {
		cfg.MaxConcurrentStreams = 2000
	}
	if cfg.ReadOnly == nil {
		cfg.ReadOnly = func() bool { return false }
	}
	return &Server{cfg: cfg}, nil
}

// IngestRequest is one batch as it arrived from a forwarder.
type IngestRequest struct {
	// Token is the forwarder credential from the stream metadata.
	Token string
	// Index is the target index, from the batch metadata.
	Index string
	// PartitionMs is the index's time-partition width. Zero means the indexer
	// owns splitting; routing then uses the earliest event time.
	PartitionMs int64
	// Frame is the compressed envelope from the wire.
	Frame []byte
	// ReceivedAt is when the frame arrived, for the ack latency metric.
	ReceivedAt time.Time
}

// IngestResponse reports what happened, in terms the forwarder can act on.
type IngestResponse struct {
	// Accepted is the number of events durably accepted downstream.
	Accepted int
	// Events is the number decoded, for the forwarder's own accounting.
	Events int
	// ACKMs is the end-to-end admit-to-ack latency.
	ACKMs float64
}

// Admit performs the full admission path for one batch: authenticate, check the
// allowlist, enforce the read-only gate, rate limit, decode, route, forward.
//
// Errors are the sentinel values in this package. The caller maps them to
// transport codes; Admit never returns a bare error it did not classify,
// because an unclassified error would become a retryable code by default and
// turn a permanent auth failure into a retry storm.
func (s *Server) Admit(ctx context.Context, req IngestRequest) (IngestResponse, error) {
	started := time.Now()
	if req.ReceivedAt.IsZero() {
		req.ReceivedAt = started
	}

	// 1. Authenticate. Everything after this trusts p, so nothing before it may
	//    read the frame.
	p, err := s.cfg.Auth.Authenticate(ctx, req.Token)
	if err != nil {
		s.rejected.Add(1)
		return IngestResponse{}, err
	}

	// 2. Read-only gate. Checked before the frame is decoded so a paused cluster
	//    does the least possible work per rejected batch.
	if s.cfg.ReadOnly() {
		s.rejected.Add(1)
		return IngestResponse{}, fmt.Errorf("%w: cluster is read-only-degraded", ErrTenantBlocked)
	}

	// 3. Allowlist, before decoding: a forwarder writing to a foreign index must
	//    not be able to make us decompress its payload.
	if err := Authorize(p, req.Index); err != nil {
		s.rejected.Add(1)
		return IngestResponse{}, err
	}

	// 4. Concurrency cap.
	if n := s.streams.Load(); n >= int64(s.cfg.MaxConcurrentStreams) {
		s.rejected.Add(1)
		return IngestResponse{}, fmt.Errorf("%w: %d concurrent streams", ErrRateLimited, n)
	}

	// 5. Decode. Bound the input before doing anything with it.
	if len(req.Frame) > s.cfg.MaxFrameBytes {
		s.rejected.Add(1)
		return IngestResponse{}, fmt.Errorf("%w: frame %d bytes exceeds %d",
			wire.ErrTooLarge, len(req.Frame), s.cfg.MaxFrameBytes)
	}
	decoded, err := wire.DecodeFrame(req.Frame)
	if err != nil {
		// A malformed frame is permanent: retrying the same bytes cannot help.
		s.rejected.Add(1)
		return IngestResponse{}, err
	}
	if len(decoded) == 0 {
		// An empty batch is a no-op, not an error: the forwarder's batcher can
		// legitimately produce one at a linger boundary.
		return IngestResponse{}, nil
	}

	// 6. Rate limit on decoded event count, not frame bytes: the budget is
	//    expressed in events/second and a frame of huge events would otherwise
	//    undercharge against it.
	ok, wait := s.cfg.Limiter.Allow(p, req.Index, len(decoded))
	if !ok {
		s.rejected.Add(1)
		return IngestResponse{}, &RateLimitError{RetryAfter: wait, Forwarder: p.ForwarderID}
	}

	// 7. Convert to pipeline events. The pipeline then owns timestamp
	//    extraction and field extraction, so the same rules apply whether the
	//    bytes came from a forwarder or the HTTP endpoint.
	events := make([]pipeline.Event, 0, len(decoded))
	for _, d := range decoded {
		events = append(events, pipeline.Event{
			TimeMs:      d.TimeMs,
			IndexTimeMs: started.UnixMilli(),
			Host:        d.Host,
			Source:      d.Source,
			Sourcetype:  d.Sourcetype,
			Raw:         d.Raw,
		})
	}

	// 8. Route. The target is the earliest event time, truncated to the
	//    partition width, which is the value that decides the bucket.
	target := earliest(events)
	if req.PartitionMs > 0 {
		target = target / req.PartitionMs * req.PartitionMs
	}
	ep, err := s.cfg.Router.Route(req.Index, target)
	if err != nil {
		s.rejected.Add(1)
		return IngestResponse{}, err
	}

	// 9. Forward.
	fctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := s.cfg.Upstream.Forward(fctx, ep, req.Index, events); err != nil {
		s.cfg.Router.ReportFailure(ep)
		s.rejected.Add(1)
		return IngestResponse{}, fmt.Errorf("gateway: forward to %s: %w", ep, err)
	}
	s.cfg.Router.ReportSuccess(ep)

	ackMs := float64(time.Since(started).Microseconds()) / 1000.0
	s.accepted.Add(1)
	s.forwarded.Add(uint64(len(events)))

	// 10. Emit telemetry. Never blocks; a full _internal queue drops and counts.
	s.cfg.Emitter.Emit(ctx, applog.IngestEvent(
		s.cfg.Host, req.Index, len(events),
		int64(rawBytes(events)),
		float64(started.Sub(req.ReceivedAt).Microseconds())/1000.0,
		codecRatio(req.Frame, events),
		ackMs,
	))

	return IngestResponse{Accepted: len(events), Events: len(events), ACKMs: ackMs}, nil
}

// RateLimitError carries the wait a forwarder should observe. It is a distinct
// type so the transport can set a Retry-After without string matching.
type RateLimitError struct {
	RetryAfter time.Duration
	Forwarder  string
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("%s: forwarder %s must wait %s", ErrRateLimited.Error(), e.Forwarder, e.RetryAfter.Round(time.Millisecond))
}

// Is makes errors.Is(err, ErrRateLimited) work for a *RateLimitError.
func (e *RateLimitError) Is(target error) bool { return target == ErrRateLimited }

// Stats is a point-in-time snapshot of the gateway's counters.
type Stats struct {
	Accepted  uint64 `json:"accepted_batches"`
	Rejected  uint64 `json:"rejected_batches"`
	Forwarded uint64 `json:"forwarded_events"`
	Streams   int64  `json:"active_streams"`
}

// Stats returns the counters.
func (s *Server) Stats() Stats {
	return Stats{
		Accepted:  s.accepted.Load(),
		Rejected:  s.rejected.Load(),
		Forwarded: s.forwarded.Load(),
		Streams:   s.streams.Load(),
	}
}

// AcquireStream reserves a streaming slot, returning a release function. The
// gRPC handler calls this once per stream so the concurrency cap is enforced
// per connection rather than per batch.
func (s *Server) AcquireStream() (func(), error) {
	n := s.streams.Add(1)
	if n > int64(s.cfg.MaxConcurrentStreams) {
		s.streams.Add(-1)
		return nil, fmt.Errorf("%w: %d concurrent streams", ErrRateLimited, n-1)
	}
	var once sync.Once
	return func() { once.Do(func() { s.streams.Add(-1) }) }, nil
}

// earliest returns the smallest event time, or the zero time if none is set.
func earliest(events []pipeline.Event) int64 {
	if len(events) == 0 {
		return 0
	}
	min := events[0].TimeMs
	for _, e := range events[1:] {
		if e.TimeMs < min {
			min = e.TimeMs
		}
	}
	return min
}

func rawBytes(events []pipeline.Event) int {
	n := 0
	for _, e := range events {
		n += len(e.Raw)
	}
	return n
}

// codecRatio reports wire bytes to raw bytes, which is the compression ratio an
// operator monitors to spot a forwarder sending incompressible data.
func codecRatio(frame []byte, events []pipeline.Event) float64 {
	raw := rawBytes(events)
	if raw == 0 {
		return 0
	}
	return float64(raw) / float64(len(frame))
}

// Classify maps an Admit error to the four outcomes a transport can express.
type Outcome int

// Transport outcomes.
const (
	// OutcomeRetry means transient: try again, possibly elsewhere.
	OutcomeRetry Outcome = iota
	// OutcomeHalt means permanent: stop retrying this batch and surface the
	// error, because a retry cannot succeed.
	OutcomeHalt
	// OutcomeThrottle means retry after a specific delay.
	OutcomeThrottle
	// OutcomeUnavailable means this gateway cannot serve; try another.
	OutcomeUnavailable
)

// Classify decides a transport outcome. It exists so the gRPC mapping is in one
// place and a new error type cannot default to "retry" by accident.
func Classify(err error) (Outcome, time.Duration) {
	if err == nil {
		return OutcomeRetry, 0
	}
	var rle *RateLimitError
	switch {
	case errors.As(err, &rle):
		return OutcomeThrottle, rle.RetryAfter
	case errors.Is(err, ErrUnauthenticated), errors.Is(err, ErrPermissionDenied):
		return OutcomeHalt, 0
	case errors.Is(err, wire.ErrBadMagic), errors.Is(err, wire.ErrBadVersion),
		errors.Is(err, wire.ErrBadCRC), errors.Is(err, wire.ErrBadEnvelope),
		errors.Is(err, wire.ErrMalformed), errors.Is(err, wire.ErrTruncated):
		return OutcomeHalt, 0
	case errors.Is(err, ErrTenantBlocked), errors.Is(err, ErrNoRoute),
		errors.Is(err, ErrShuttingDown):
		return OutcomeUnavailable, 0
	case errors.Is(err, wire.ErrTooLarge):
		return OutcomeHalt, 0
	default:
		// Forwarding failure, timeout, or context cancellation: retrying is
		// correct, and the forwarder's own backoff caps the rate.
		return OutcomeRetry, 0
	}
}
