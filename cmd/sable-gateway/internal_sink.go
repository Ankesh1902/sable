package main

import (
	"context"
	"time"

	"github.com/sable-oss/sable/internal/applog"
	"github.com/sable-oss/sable/internal/ingest/pipeline"
)

// gatewayUpstream is the narrow view of the data path the telemetry sink needs.
type gatewayUpstream interface {
	Forward(ctx context.Context, endpoint, index string, events []pipeline.Event) error
}

// internalSink forwards gateway telemetry to the indexer's _internal index.
//
// It uses the same Upstream as the data path, so the telemetry exercises the
// ordinary encoding, retry and authentication behaviour. A failure is dropped
// rather than retried: a gap in a chart is preferable to a stalled emitter
// goroutine, which would also drop every later event.
func internalSink(up gatewayUpstream) func(context.Context, applog.InternalEvent) {
	return func(ctx context.Context, ev applog.InternalEvent) {
		ts := ev.Time.UnixMilli()
		if ts == 0 {
			ts = time.Now().UnixMilli()
		}
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_ = up.Forward(cctx, "", "_internal", []pipeline.Event{{
			TimeMs:     ts,
			Host:       ev.Host,
			Source:     "sable:" + ev.Sourcetype,
			Sourcetype: ev.Sourcetype,
			Raw:        []byte(ev.Field()),
		}})
	}
}
