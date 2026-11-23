package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/sable-oss/sable/internal/searchhead"
	"github.com/sable-oss/sable/internal/workspace"
)

// Saved searches, alerts and settings.
//
// These are plain REST resources over the workspace store. The shape is
// deliberately dull: a list, a get, a put, a delete. An analyst who wants to
// automate their deployment can drive it with curl, and the UI is just one more
// client of the same endpoints.

// mountWorkspace registers the workspace routes on mux.
func mountWorkspace(mux *http.ServeMux, store *workspace.Store, head *searchhead.Head, auth func(http.Handler) http.Handler, logger *slog.Logger) {
	// Both the collection and the collection-with-name paths are registered.
	// A ServeMux pattern without a trailing slash matches exactly, so
	// registering only "/api/v1/saved" would send "/api/v1/saved/errors" to
	// the UI handler and return the app shell as JSON to an API client.
	saved := auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleSaved(store, w, r)
	}))
	mux.Handle("/api/v1/saved", saved)
	mux.Handle("/api/v1/saved/", saved)

	alerts := auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleAlerts(store, head, logger, w, r)
	}))
	mux.Handle("/api/v1/alerts", alerts)
	mux.Handle("/api/v1/alerts/", alerts)

	settings := auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleSettings(store, w, r)
	}))
	mux.Handle("/api/v1/settings", settings)
	mux.Handle("/api/v1/settings/", settings)
}

// nameFromPath returns the object name after the collection segment.
func nameFromPath(path, collection string) string {
	rest := strings.TrimPrefix(path, collection)
	return strings.Trim(rest, "/")
}

func handleSaved(store *workspace.Store, w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		name := nameFromPath(r.URL.Path, "/api/v1/saved")
		if name == "" {
			writeJSON(w, http.StatusOK, map[string]any{"saved_searches": store.ListSearches()})
			return
		}
		sv, err := store.GetSearch(name)
		if errors.Is(err, workspace.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "no saved search named " + name})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, sv)

	case http.MethodPost, http.MethodPut:
		body := struct {
			Name       string `json:"name"`
			Query      string `json:"query"`
			EarliestMs int64  `json:"earliest_ms"`
			LatestMs   int64  `json:"latest_ms"`
		}{}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request: " + err.Error()})
			return
		}
		// A PUT to /saved/name may omit the name in the body; taking it from
		// the path keeps a REST client's intent unambiguous.
		if body.Name == "" {
			body.Name = nameFromPath(r.URL.Path, "/api/v1/saved")
		}
		sv, err := store.PutSearch(workspace.SavedSearch{
			Name: body.Name, Query: body.Query,
			EarliestMs: body.EarliestMs, LatestMs: body.LatestMs,
		})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, sv)

	case http.MethodDelete:
		name := nameFromPath(r.URL.Path, "/api/v1/saved")
		if name == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "name is required"})
			return
		}
		if err := store.DeleteSearch(name); errors.Is(err, workspace.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "no saved search named " + name})
			return
		} else if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": name})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "use GET, POST, PUT or DELETE"})
	}
}

func handleAlerts(store *workspace.Store, head *searchhead.Head, logger *slog.Logger, w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		name := nameFromPath(r.URL.Path, "/api/v1/alerts")
		if name == "" {
			writeJSON(w, http.StatusOK, map[string]any{"alerts": store.ListAlerts()})
			return
		}
		a, err := store.GetAlert(name)
		if errors.Is(err, workspace.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "no alert named " + name})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, a)

	case http.MethodPost, http.MethodPut:
		body := struct {
			Name       string `json:"name"`
			Query      string `json:"query"`
			IntervalMs int64  `json:"interval_ms"`
			EarliestMs int64  `json:"earliest_ms"`
			LatestMs   int64  `json:"latest_ms"`
			Threshold  int    `json:"threshold"`
			Comparator string `json:"comparator"`
			Enabled    *bool  `json:"enabled"`
		}{}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request: " + err.Error()})
			return
		}
		if body.Name == "" {
			body.Name = nameFromPath(r.URL.Path, "/api/v1/alerts")
		}
		enabled := true
		if body.Enabled != nil {
			enabled = *body.Enabled
		}
		a, err := store.PutAlert(workspace.Alert{
			Name: body.Name, Query: body.Query, IntervalMs: body.IntervalMs,
			EarliestMs: body.EarliestMs, LatestMs: body.LatestMs,
			Threshold: body.Threshold, Comparator: body.Comparator, Enabled: enabled,
		})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, a)

	case http.MethodDelete:
		name := nameFromPath(r.URL.Path, "/api/v1/alerts")
		if name == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "name is required"})
			return
		}
		if err := store.DeleteAlert(name); errors.Is(err, workspace.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "no alert named " + name})
			return
		} else if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": name})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "use GET, POST, PUT or DELETE"})
	}
}

func handleSettings(store *workspace.Store, w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, store.GetSettings())
	case http.MethodPut, http.MethodPost:
		var in workspace.Settings
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request: " + err.Error()})
			return
		}
		got, err := store.PutSettings(in)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, got)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "use GET or PUT"})
	}
}

// runAlertScheduler evaluates enabled alerts on their intervals.
//
// One goroutine loop with a one-minute tick rather than a timer per alert: the
// minimum interval is a minute, so a single sweep at that granularity is exactly
// as responsive and cannot leak a timer per alert. A slow evaluation delays the
// next sweep, which is the correct backpressure — firing evaluations at a node
// that is already struggling is how an alerting system takes down the thing it
// monitors.
func runAlertScheduler(ctx context.Context, store *workspace.Store, head *searchhead.Head, logger *slog.Logger) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	// lastRun holds the operator-observed time of the previous evaluation, so a
	// restart does not immediately re-fire an alert that just ran.
	lastRun := make(map[string]time.Time)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweepAlerts(ctx, store, head, logger, lastRun)
		}
	}
}

func sweepAlerts(ctx context.Context, store *workspace.Store, head *searchhead.Head, logger *slog.Logger, lastRun map[string]time.Time) {
	for _, a := range store.ListAlerts() {
		if !a.Enabled {
			continue
		}
		if a.LastRun != nil && time.Since(*a.LastRun) < time.Duration(a.IntervalMs)*time.Millisecond {
			continue
		}
		if observed, ok := lastRun[a.Name]; ok && time.Since(observed) < time.Duration(a.IntervalMs)*time.Millisecond {
			continue
		}
		lastRun[a.Name] = time.Now()

		req := searchhead.SearchRequest{Query: a.Query, MaxRows: 1}
		now := time.Now().UnixMilli()
		if a.EarliestMs > 0 {
			req.Range.EarliestMs = now - a.EarliestMs
		}
		if a.LatestMs > 0 {
			req.Range.LatestMs = now - a.LatestMs
		}
		res, err := head.Search(ctx, req)
		value := 0
		if err == nil {
			// The alert's condition is on the row count. An aggregation
			// returns one row per group, so counting rows counts groups; that
			// is why an alert query should end in `| stats count` when it wants
			// event counts, and the docs say so.
			value = len(res.Rows)
		}
		updated, recErr := store.RecordEvaluation(a.Name, value, err)
		if recErr != nil {
			logger.Warn("record alert evaluation", "alert", a.Name, "error", recErr)
		}
		if err != nil {
			logger.Warn("alert evaluation failed", "alert", a.Name, "error", err)
			continue
		}
		if updated.State == workspace.AlertFiring {
			logger.Info("alert firing", "alert", a.Name, "value", value, "query", a.Query)
		}
	}
}
