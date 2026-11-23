// Package workspace stores the analyst's saved objects: searches, alerts and
// settings.
//
// It is a small durable store rather than a database binding because that is what
// the objects are: a handful of named documents per deployment, read on every page
// load and written when someone clicks save. A file with atomic replacement gives
// crash safety without a schema migration, and the JSON on disk is readable by
// hand when a deployment needs to be repaired at 3am.
//
// Alerts are stored, evaluated by the scheduler, and their state is kept here too.
// The distinction matters: an alert *definition* is user data and must survive a
// restart; an alert *evaluation* is operational state and can be recomputed.
package workspace

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// ErrNotFound is returned when a named object does not exist.
var ErrNotFound = errors.New("workspace: not found")

// SavedSearch is a named query.
type SavedSearch struct {
	Name string `json:"name"`
	// Query is the SPL text, verbatim, including any trailing whitespace the
	// user left: rewriting it would make a shared link open differently from
	// what they saved.
	Query string `json:"query"`
	// EarliestMs and LatestMs are relative offsets in milliseconds. Zero means
	// "all time", which is what an analyst expects of a stored search.
	EarliestMs int64     `json:"earliest_ms,omitempty"`
	LatestMs   int64     `json:"latest_ms,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// AlertState is the outcome of the most recent evaluation.
type AlertState string

// Alert states.
const (
	AlertOK      AlertState = "ok"
	AlertFiring  AlertState = "firing"
	AlertError   AlertState = "error"
	AlertUnknown AlertState = "unknown"
)

// Alert is a saved search that runs on a schedule and fires on a condition.
type Alert struct {
	Name  string `json:"name"`
	Query string `json:"query"`
	// IntervalMs is how often to evaluate. Minimum one minute: an alert loop
	// tighter than that is a monitoring bug, not an alert.
	IntervalMs int64 `json:"interval_ms"`
	// EarliestMs and LatestMs bound the window each evaluation searches.
	EarliestMs int64 `json:"earliest_ms"`
	LatestMs   int64 `json:"latest_ms"`
	// Condition is a threshold applied to the search's row count. Zero means
	// "fire when there is at least one row", which is the common case: an
	// alert on errors fires when an error exists.
	Threshold int `json:"threshold"`
	// Comparator is ">", ">=", "<", "<=", "==" or "!=". Empty means ">=".
	Comparator string `json:"comparator,omitempty"`
	Enabled    bool   `json:"enabled"`
	// State is the last evaluation's outcome.
	State AlertState `json:"state"`
	// LastRun and LastValue describe the last evaluation.
	LastRun   *time.Time `json:"last_run,omitempty"`
	LastValue int        `json:"last_value"`
	LastError string     `json:"last_error,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
	UpdatedAt time.Time  `json:"updated_at"`
}

// Settings are deployment-wide preferences the UI exposes.
type Settings struct {
	// Theme is "dark" or "light"; the console is dark-first and the light
	// palette is a deliberate variant, not an accident of defaults.
	Theme string `json:"theme"`
	// DefaultTimeRangeMs is preselected in the time picker.
	DefaultTimeRangeMs int64 `json:"default_time_range_ms"`
	// MaxResultRows caps what a single search returns.
	MaxResultRows int `json:"max_result_rows"`
	// AutorefreshMs is the dashboard refresh interval; zero means off.
	AutorefreshMs int64 `json:"autorefresh_ms"`
	// PinnedFields are the fields shown in Selected Fields regardless of the
	// query's own field set.
	PinnedFields []string `json:"pinned_fields"`
}

// DefaultSettings returns the values a fresh deployment starts with.
func DefaultSettings() Settings {
	return Settings{
		Theme:              "dark",
		DefaultTimeRangeMs: 3_600_000,
		MaxResultRows:      1000,
		AutorefreshMs:      0,
		PinnedFields:       []string{"host", "source", "sourcetype", "status"},
	}
}

// Store is a durable workspace. It is safe for concurrent use.
type Store struct {
	mu       sync.RWMutex
	path     string
	searches map[string]SavedSearch
	alerts   map[string]Alert
	settings Settings
	// clock is injectable so tests can assert ordering without sleeping.
	now func() time.Time
}

// persisted is the on-disk shape. A version field is included from the first
// release because the alternative — guessing a format later — is how stores end
// up with a migration nobody wrote.
type persisted struct {
	Version  int           `json:"version"`
	Searches []SavedSearch `json:"searches"`
	Alerts   []Alert       `json:"alerts"`
	Settings Settings      `json:"settings"`
}

const storeVersion = 1

// Open loads a store from path, creating it if it does not exist.
func Open(path string) (*Store, error) {
	s := &Store{
		path:     path,
		searches: make(map[string]SavedSearch),
		alerts:   make(map[string]Alert),
		settings: DefaultSettings(),
		now:      time.Now,
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		// A first run has nothing to migrate: seed defaults and write them so
		// the file exists and a backup taken later contains the settings.
		if path != "" {
			if err := s.save(); err != nil {
				return nil, err
			}
		}
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("workspace: read %s: %w", path, err)
	}
	var p persisted
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("workspace: parse %s: %w", path, err)
	}
	if p.Version > storeVersion {
		return nil, fmt.Errorf("workspace: %s was written by a newer version (%d)", path, p.Version)
	}
	for _, sv := range p.Searches {
		if sv.Name != "" {
			s.searches[sv.Name] = sv
		}
	}
	for _, a := range p.Alerts {
		if a.Name != "" {
			s.alerts[a.Name] = a
		}
	}
	if p.Settings.Theme != "" {
		s.settings = p.Settings
	}
	return s, nil
}

// save writes the store atomically: a temporary file in the same directory,
// fsynced, then renamed over the target. A direct write would truncate the file
// first and lose everything if the process died between the two steps.
func (s *Store) save() error {
	if s.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("workspace: create directory: %w", err)
	}
	p := persisted{Version: storeVersion, Settings: s.settings}
	for _, v := range s.searches {
		p.Searches = append(p.Searches, v)
	}
	for _, v := range s.alerts {
		p.Alerts = append(p.Alerts, v)
	}
	sort.Slice(p.Searches, func(i, j int) bool { return p.Searches[i].Name < p.Searches[j].Name })
	sort.Slice(p.Alerts, func(i, j int) bool { return p.Alerts[i].Name < p.Alerts[j].Name })
	raw, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return fmt.Errorf("workspace: encode: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), ".workspace-*.tmp")
	if err != nil {
		return fmt.Errorf("workspace: temp file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return fmt.Errorf("workspace: write: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("workspace: sync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("workspace: close: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("workspace: replace: %w", err)
	}
	return nil
}

// validateName rejects names that would make a shared URL ambiguous or a log
// line unreadable.
func validateName(kind, name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return fmt.Errorf("workspace: %s name is required", kind)
	}
	if len(name) > 128 {
		return fmt.Errorf("workspace: %s name is longer than 128 characters", kind)
	}
	return nil
}

// ListSearches returns saved searches, ordered by name.
func (s *Store) ListSearches() []SavedSearch {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]SavedSearch, 0, len(s.searches))
	for _, v := range s.searches {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// GetSearch returns one saved search.
func (s *Store) GetSearch(name string) (SavedSearch, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.searches[name]
	if !ok {
		return SavedSearch{}, ErrNotFound
	}
	return v, nil
}

// PutSearch creates or replaces a saved search.
func (s *Store) PutSearch(sv SavedSearch) (SavedSearch, error) {
	if err := validateName("search", sv.Name); err != nil {
		return SavedSearch{}, err
	}
	if strings.TrimSpace(sv.Query) == "" {
		return SavedSearch{}, fmt.Errorf("workspace: search %q has an empty query", sv.Name)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UTC()
	if prev, ok := s.searches[sv.Name]; ok {
		sv.CreatedAt = prev.CreatedAt
	} else {
		sv.CreatedAt = now
	}
	sv.UpdatedAt = now
	s.searches[sv.Name] = sv
	if err := s.save(); err != nil {
		// Roll back so memory and disk cannot disagree after a failed write.
		delete(s.searches, sv.Name)
		return SavedSearch{}, err
	}
	return sv, nil
}

// DeleteSearch removes a saved search.
func (s *Store) DeleteSearch(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, ok := s.searches[name]
	if !ok {
		return ErrNotFound
	}
	delete(s.searches, name)
	if err := s.save(); err != nil {
		s.searches[name] = prev
		return err
	}
	return nil
}

// ListAlerts returns alerts ordered by name.
func (s *Store) ListAlerts() []Alert {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Alert, 0, len(s.alerts))
	for _, v := range s.alerts {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// GetAlert returns one alert.
func (s *Store) GetAlert(name string) (Alert, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.alerts[name]
	if !ok {
		return Alert{}, ErrNotFound
	}
	return v, nil
}

// PutAlert creates or replaces an alert definition.
//
// The evaluation fields (State, LastRun, LastValue, LastError) are server-owned:
// a client that posts a definition cannot claim its alert is firing.
func (s *Store) PutAlert(a Alert) (Alert, error) {
	if err := validateName("alert", a.Name); err != nil {
		return Alert{}, err
	}
	if strings.TrimSpace(a.Query) == "" {
		return Alert{}, fmt.Errorf("workspace: alert %q has an empty query", a.Name)
	}
	if a.IntervalMs < 60_000 {
		return Alert{}, fmt.Errorf("workspace: alert %q interval must be at least 60s", a.Name)
	}
	if a.Comparator == "" {
		a.Comparator = ">="
	}
	switch a.Comparator {
	case ">", ">=", "<", "<=", "==", "!=":
	default:
		return Alert{}, fmt.Errorf("workspace: alert %q has invalid comparator %q", a.Name, a.Comparator)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UTC()
	if prev, ok := s.alerts[a.Name]; ok {
		a.CreatedAt = prev.CreatedAt
		a.State = prev.State
		a.LastRun = prev.LastRun
		a.LastValue = prev.LastValue
		a.LastError = prev.LastError
	} else {
		a.CreatedAt = now
		a.State = AlertUnknown
	}
	a.UpdatedAt = now
	s.alerts[a.Name] = a
	if err := s.save(); err != nil {
		delete(s.alerts, a.Name)
		return Alert{}, err
	}
	return a, nil
}

// DeleteAlert removes an alert.
func (s *Store) DeleteAlert(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, ok := s.alerts[name]
	if !ok {
		return ErrNotFound
	}
	delete(s.alerts, name)
	if err := s.save(); err != nil {
		s.alerts[name] = prev
		return err
	}
	return nil
}

// RecordEvaluation stores the outcome of an alert run.
func (s *Store) RecordEvaluation(name string, value int, evalErr error) (Alert, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.alerts[name]
	if !ok {
		return Alert{}, ErrNotFound
	}
	now := s.now().UTC()
	a.LastRun = &now
	a.LastValue = value
	if evalErr != nil {
		a.State = AlertError
		a.LastError = evalErr.Error()
	} else {
		a.LastError = ""
		if Fires(a, value) {
			a.State = AlertFiring
		} else {
			a.State = AlertOK
		}
	}
	s.alerts[name] = a
	// A failed save must not lose the definition, so the error is returned but
	// the in-memory state stays updated: evaluation is operational and will
	// run again.
	if err := s.save(); err != nil {
		return a, err
	}
	return a, nil
}

// Fires reports whether a value satisfies an alert's condition.
func Fires(a Alert, value int) bool {
	threshold := a.Threshold
	if threshold == 0 {
		threshold = 1
	}
	switch a.Comparator {
	case ">":
		return value > threshold
	case ">=", "":
		return value >= threshold
	case "<":
		return value < threshold
	case "<=":
		return value <= threshold
	case "==":
		return value == threshold
	case "!=":
		return value != threshold
	}
	return false
}

// GetSettings returns the current settings.
func (s *Store) GetSettings() Settings {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := s.settings
	out.PinnedFields = append([]string(nil), s.settings.PinnedFields...)
	return out
}

// PutSettings replaces the settings, normalising values that would break the UI.
func (s *Store) PutSettings(in Settings) (Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if in.Theme != "dark" && in.Theme != "light" {
		in.Theme = "dark"
	}
	if in.DefaultTimeRangeMs <= 0 {
		in.DefaultTimeRangeMs = 3_600_000
	}
	if in.MaxResultRows <= 0 {
		in.MaxResultRows = 1000
	}
	if in.MaxResultRows > 100_000 {
		in.MaxResultRows = 100_000
	}
	if in.AutorefreshMs < 0 {
		in.AutorefreshMs = 0
	}
	// Pinned fields are a display list: dedupe and drop blanks so the sidebar
	// cannot render an empty row.
	seen := make(map[string]bool, len(in.PinnedFields))
	cleaned := make([]string, 0, len(in.PinnedFields))
	for _, f := range in.PinnedFields {
		f = strings.TrimSpace(f)
		if f == "" || seen[f] {
			continue
		}
		seen[f] = true
		cleaned = append(cleaned, f)
	}
	in.PinnedFields = cleaned
	prev := s.settings
	s.settings = in
	if err := s.save(); err != nil {
		s.settings = prev
		return Settings{}, err
	}
	return in, nil
}
