package main

import (
	"context"
	"strings"

	"github.com/sable-oss/sable/internal/applog"
	"github.com/sable-oss/sable/internal/ingest/wire"
)

// internalSink writes _internal events into the indexer's own _internal index.
//
// They go through the same ingest path as customer data, which is the point: an
// operator charts ingest rate and bucket seals with the ordinary query language
// rather than a second metrics system. The only guard is against recursion — a
// _internal bucket that seals would emit a bucket event that writes to itself —
// so events about the internal index are dropped here.
func (ix *indexer) internalSink(ctx context.Context, ev applog.InternalEvent) {
	if strings.HasPrefix(ev.Fields["bucket_id"], "b__internal_") ||
		ev.Fields["index"] == "_internal" {
		return
	}
	ts := ev.Time.UnixMilli()
	if ts == 0 {
		ts = nowMs()
	}
	raw := []byte(ev.Field())
	if err := ix.ingest(ctx, "_internal", []wire.Event{{
		TimeMs:     ts,
		Host:       ev.Host,
		Source:     "sable:" + ev.Sourcetype,
		Sourcetype: ev.Sourcetype,
		Raw:        raw,
	}}); err != nil {
		// The sink runs on the emitter goroutine; a failure here must not kill
		// it, because that would silently stop all _internal telemetry.
		ix.logger.Debug("write _internal event", "error", err)
	}
}
