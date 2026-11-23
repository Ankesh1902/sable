package workspace

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func newStore(t *testing.T) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "workspace.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s, path
}

func TestOpenReturnsDefaultsAndWritesFile(t *testing.T) {
	s, path := newStore(t)
	got := s.GetSettings()
	if got.Theme != "dark" {
		t.Fatalf("theme = %q, want dark", got.Theme)
	}
	if got.DefaultTimeRangeMs != 3_600_000 {
		t.Fatalf("default range = %d", got.DefaultTimeRangeMs)
	}
	if len(got.PinnedFields) == 0 {
		t.Fatal("no pinned fields by default")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("store file was not created: %v", err)
	}
}

func TestSavedSearchesRoundTripThroughDisk(t *testing.T) {
	s, path := newStore(t)
	if _, err := s.PutSearch(SavedSearch{Name: "errors", Query: `index=main status>=500`, EarliestMs: 3600_000}); err != nil {
		t.Fatalf("PutSearch: %v", err)
	}
	if _, err := s.PutSearch(SavedSearch{Name: "all", Query: `index=main`}); err != nil {
		t.Fatalf("PutSearch: %v", err)
	}

	// Reopen from disk: what the analyst saved must survive a restart.
	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	list := reopened.ListSearches()
	if len(list) != 2 {
		t.Fatalf("got %d searches, want 2", len(list))
	}
	if list[0].Name != "all" || list[1].Name != "errors" {
		t.Fatalf("searches are not sorted by name: %v", []string{list[0].Name, list[1].Name})
	}
	got, err := reopened.GetSearch("errors")
	if err != nil {
		t.Fatalf("GetSearch: %v", err)
	}
	if got.Query != `index=main status>=500` {
		t.Fatalf("query round trip = %q", got.Query)
	}
	if got.EarliestMs != 3600_000 {
		t.Fatalf("range round trip = %d", got.EarliestMs)
	}
	if got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
		t.Fatal("timestamps were not set")
	}
}

func TestPutSearchPreservesCreatedAtOnUpdate(t *testing.T) {
	s, _ := newStore(t)
	created := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return created }
	first, err := s.PutSearch(SavedSearch{Name: "a", Query: `index=main`})
	if err != nil {
		t.Fatalf("PutSearch: %v", err)
	}
	s.now = func() time.Time { return created.Add(time.Hour) }
	second, err := s.PutSearch(SavedSearch{Name: "a", Query: `index=other`})
	if err != nil {
		t.Fatalf("PutSearch: %v", err)
	}
	if !second.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("created_at changed on update: %v -> %v", first.CreatedAt, second.CreatedAt)
	}
	if !second.UpdatedAt.After(first.UpdatedAt) {
		t.Fatal("updated_at did not advance")
	}
}

func TestPutSearchRejectsEmptyNameAndQuery(t *testing.T) {
	s, _ := newStore(t)
	if _, err := s.PutSearch(SavedSearch{Name: "  ", Query: "x"}); err == nil {
		t.Fatal("expected an error for an empty name")
	}
	if _, err := s.PutSearch(SavedSearch{Name: "ok", Query: "   "}); err == nil {
		t.Fatal("expected an error for an empty query")
	}
}

func TestDeleteSearchIsIdempotentInTheRightWay(t *testing.T) {
	s, _ := newStore(t)
	if _, err := s.PutSearch(SavedSearch{Name: "x", Query: "index=main"}); err != nil {
		t.Fatalf("PutSearch: %v", err)
	}
	if err := s.DeleteSearch("x"); err != nil {
		t.Fatalf("DeleteSearch: %v", err)
	}
	if err := s.DeleteSearch("x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second delete = %v, want ErrNotFound", err)
	}
	if _, err := s.GetSearch("x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetSearch after delete = %v", err)
	}
}

func TestAlertValidationAndDefaults(t *testing.T) {
	s, _ := newStore(t)
	if _, err := s.PutAlert(Alert{Name: "too-fast", Query: "index=main", IntervalMs: 1000}); err == nil {
		t.Fatal("expected an error for a sub-minute interval")
	}
	got, err := s.PutAlert(Alert{Name: "errors", Query: `index=main status>=500`, IntervalMs: 300_000})
	if err != nil {
		t.Fatalf("PutAlert: %v", err)
	}
	if got.Comparator != ">=" {
		t.Fatalf("default comparator = %q, want >=", got.Comparator)
	}
	if got.State != AlertUnknown {
		t.Fatalf("new alert state = %q, want unknown", got.State)
	}
	if _, err := s.PutAlert(Alert{Name: "bad", Query: "index=main", IntervalMs: 300_000, Comparator: "~="}); err == nil {
		t.Fatal("expected an error for an invalid comparator")
	}
}

func TestAlertEvaluationDrivesState(t *testing.T) {
	s, _ := newStore(t)
	if _, err := s.PutAlert(Alert{Name: "errors", Query: `index=main`, IntervalMs: 60_000, Threshold: 5}); err != nil {
		t.Fatalf("PutAlert: %v", err)
	}
	if a, err := s.RecordEvaluation("errors", 9, nil); err != nil || a.State != AlertFiring {
		t.Fatalf("evaluation above threshold = %v, %v", a.State, err)
	}
	if a, err := s.RecordEvaluation("errors", 2, nil); err != nil || a.State != AlertOK {
		t.Fatalf("evaluation below threshold = %v, %v", a.State, err)
	}
	if a, err := s.RecordEvaluation("errors", 0, errors.New("index unavailable")); err != nil || a.State != AlertError {
		t.Fatalf("failed evaluation = %v, %v", a.State, err)
	}
	if a, _ := s.GetAlert("errors"); a.LastError != "index unavailable" {
		t.Fatalf("last_error = %q", a.LastError)
	}
}

func TestPutAlertCannotForgeEvaluationState(t *testing.T) {
	s, _ := newStore(t)
	s.now = time.Now
	if _, err := s.PutAlert(Alert{Name: "a", Query: "index=main", IntervalMs: 60_000}); err != nil {
		t.Fatalf("PutAlert: %v", err)
	}
	if _, err := s.RecordEvaluation("a", 3, nil); err != nil {
		t.Fatalf("RecordEvaluation: %v", err)
	}
	// A client re-posting the definition claims it is firing; the server must
	// keep its own view.
	if _, err := s.PutAlert(Alert{Name: "a", Query: "index=main", IntervalMs: 60_000, State: AlertFiring, LastValue: 99, Threshold: 100}); err != nil {
		t.Fatalf("PutAlert: %v", err)
	}
	got, _ := s.GetAlert("a")
	if got.LastValue != 3 {
		t.Fatalf("last_value was overwritten by the client: %d", got.LastValue)
	}
	if got.Threshold != 100 {
		t.Fatal("the definition itself should still be updated")
	}
}

func TestFiresComparators(t *testing.T) {
	cases := []struct {
		cmp  string
		thr  int
		val  int
		want bool
	}{
		{">=", 5, 5, true}, {">", 5, 5, false}, {"<", 5, 4, true},
		{"<=", 5, 5, true}, {"==", 5, 5, true}, {"!=", 5, 5, false},
		{"", 0, 1, true}, // zero threshold means "at least one"
		{"", 0, 0, false},
	}
	for _, c := range cases {
		a := Alert{Comparator: c.cmp, Threshold: c.thr}
		if got := Fires(a, c.val); got != c.want {
			t.Errorf("Fires(cmp=%q thr=%d val=%d) = %v, want %v", c.cmp, c.thr, c.val, got, c.want)
		}
	}
}

func TestSettingsAreNormalised(t *testing.T) {
	s, _ := newStore(t)
	got, err := s.PutSettings(Settings{
		Theme: "neon", DefaultTimeRangeMs: -1, MaxResultRows: 0,
		PinnedFields: []string{"host", " host ", "", "source", "host"},
	})
	if err != nil {
		t.Fatalf("PutSettings: %v", err)
	}
	if got.Theme != "dark" {
		t.Fatalf("theme = %q, want dark", got.Theme)
	}
	if got.DefaultTimeRangeMs != 3_600_000 {
		t.Fatalf("range = %d", got.DefaultTimeRangeMs)
	}
	if got.MaxResultRows != 1000 {
		t.Fatalf("max rows = %d", got.MaxResultRows)
	}
	if len(got.PinnedFields) != 2 || got.PinnedFields[0] != "host" || got.PinnedFields[1] != "source" {
		t.Fatalf("pinned fields = %v, want deduped [host source]", got.PinnedFields)
	}
}

func TestSettingsPersistAcrossReopen(t *testing.T) {
	s, path := newStore(t)
	if _, err := s.PutSettings(Settings{Theme: "light", DefaultTimeRangeMs: 86_400_000, MaxResultRows: 200, PinnedFields: []string{"status"}}); err != nil {
		t.Fatalf("PutSettings: %v", err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got := reopened.GetSettings()
	if got.Theme != "light" || got.MaxResultRows != 200 || len(got.PinnedFields) != 1 {
		t.Fatalf("settings did not persist: %+v", got)
	}
}

func TestOpenRejectsNewerFormatAndCorruptFile(t *testing.T) {
	dir := t.TempDir()
	newer := filepath.Join(dir, "newer.json")
	if err := os.WriteFile(newer, []byte(`{"version":99}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(newer); err == nil {
		t.Fatal("expected an error for a newer store version")
	}
	corrupt := filepath.Join(dir, "corrupt.json")
	if err := os.WriteFile(corrupt, []byte(`{not json`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(corrupt); err == nil {
		t.Fatal("expected an error for a corrupt store")
	}
}

func TestSaveIsAtomicOnFailure(t *testing.T) {
	// A store whose directory was replaced by a file cannot be written. The
	// in-memory map must roll back so it does not report a search that is not
	// on disk.
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "workspace.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := os.RemoveAll(filepath.Join(dir, "sub")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sub"), []byte("blocker"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutSearch(SavedSearch{Name: "x", Query: "index=main"}); err == nil {
		t.Fatal("expected the write to fail")
	}
	if _, err := s.GetSearch("x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a failed save left the search in memory: %v", err)
	}
}

func TestConcurrentWritesAreSerialised(t *testing.T) {
	s, _ := newStore(t)
	done := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func(i int) {
			_, err := s.PutSearch(SavedSearch{Name: string(rune('a' + i)), Query: "index=main"})
			done <- err
		}(i)
	}
	for i := 0; i < 8; i++ {
		if err := <-done; err != nil {
			t.Fatalf("concurrent PutSearch: %v", err)
		}
	}
	if len(s.ListSearches()) != 8 {
		t.Fatalf("got %d searches, want 8", len(s.ListSearches()))
	}
}
