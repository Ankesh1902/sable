// Package applog provides structured process logging and the _internal event
// emitter.
//
// Two different things live here because they answer two different questions.
// The logger (logger.go) is for an operator reading a terminal: it says what
// this process did. The emitter (internal_index.go) is for an analyst searching
// `index=_internal` in the product: it says what the platform did, in the same
// event format as any other data, so ingest rates and replication lag can be
// charted with the ordinary query language rather than a separate metrics
// system.
package applog

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"
)

// Level names accepted by NewLogger, matching slog's levels.
const (
	LevelDebug = "debug"
	LevelInfo  = "info"
	LevelWarn  = "warn"
	LevelError = "error"
)

// NewLogger builds a JSON slog logger at the named level.
//
// JSON is the default because these logs are shipped to the same place as the
// data they describe, and a human can still read them with jq. A malformed level
// name is a startup error rather than a silent fallback: an operator who writes
// "INFO" expects info, not the default.
func NewLogger(w io.Writer, level string) (*slog.Logger, error) {
	if w == nil {
		w = os.Stderr
	}
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "", LevelInfo:
		lvl = slog.LevelInfo
	case LevelDebug:
		lvl = slog.LevelDebug
	case LevelWarn:
		lvl = slog.LevelWarn
	case LevelError:
		lvl = slog.LevelError
	default:
		return nil, fmt.Errorf("applog: unknown level %q (want debug, info, warn or error)", level)
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lvl})
	return slog.New(h), nil
}

// WithComponent returns a logger tagged with the component name, which is the
// field every log query groups by first.
func WithComponent(l *slog.Logger, component, version string) *slog.Logger {
	if l == nil {
		return nil
	}
	return l.With("component", component, "version", version)
}

// Now is the clock used by the package. Tests replace it so emitted timestamps
// are deterministic.
var Now = time.Now
