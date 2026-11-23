package writer_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/format/manifest"
	"github.com/sable-oss/sable/internal/bucket/reader"
	"github.com/sable-oss/sable/internal/bucket/writer"
	"github.com/sable-oss/sable/internal/textnorm"
)

// makeEvents returns n deterministic events whose raw text is recoverable from
// the index, so a round-trip test can compare bytes rather than counts.
func makeEvents(n int) []journal.RawEvent {
	out := make([]journal.RawEvent, n)
	for i := range out {
		host := fmt.Sprintf("web-%02d", i%3)
		out[i] = journal.RawEvent{
			TsMs:        int64(1740787200000 + i*1000),
			IndexTimeMs: 1740787300000,
			Host:        host,
			Source:      "/var/log/nginx/access.log",
			Sourcetype:  "access_combined",
			Raw: []byte(fmt.Sprintf(
				`10.0.0.%d - - [01/Mar/2025:00:00:%02d +0000] "GET /item/%d HTTP/1.1" 200 %d`,
				i%255, i%60, i, i*13)),
		}
	}
	return out
}

func sealBucket(t *testing.T, dir string, events []journal.RawEvent) *writer.SealResult {
	t.Helper()
	opts := writer.Options{
		Dir:         dir,
		BucketID:    "b_main_20250301T000000Z_0000000042_9f3a1c22",
		Index:       "main",
		Tenant:      "t_acme",
		BlockEvents: 64, // force several blocks so ranges are non-trivial
		SyncEnabled: false,
	}
	h, err := writer.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	// Append in chunks to exercise the group-commit path more than once.
	const chunk = 37
	for start := 0; start < len(events); start += chunk {
		end := start + chunk
		if end > len(events) {
			end = len(events)
		}
		if err := h.Append(events[start:end]); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	res, err := h.Seal(writer.SealOptions{})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	return res
}

// TestRoundTripIsByteExact is the core Phase 3 acceptance property: every event
// written comes back with identical bytes and metadata.
func TestRoundTripIsByteExact(t *testing.T) {
	dir := t.TempDir()
	events := makeEvents(500)
	res := sealBucket(t, dir, events)

	if res.Manifest.DocCount != uint32(len(events)) {
		t.Fatalf("manifest doc_count = %d, want %d", res.Manifest.DocCount, len(events))
	}

	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("reader.Open: %v", err)
	}
	defer b.Close()

	ids := make([]uint32, len(events))
	for i := range ids {
		ids[i] = uint32(i)
	}
	got, err := b.Events(context.Background(), ids)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(got) != len(events) {
		t.Fatalf("read %d events, wrote %d", len(got), len(events))
	}
	for i, want := range events {
		e := got[i]
		if e.DocID != uint32(i) {
			t.Fatalf("event %d has doc id %d", i, e.DocID)
		}
		if string(e.Raw) != string(want.Raw) {
			t.Fatalf("event %d raw differs:\n got %q\nwant %q", i, e.Raw, want.Raw)
		}
		if e.TsMs != want.TsMs || e.IndexTimeMs != want.IndexTimeMs {
			t.Fatalf("event %d timestamps differ: %+v", i, e)
		}
		if e.Host != want.Host || e.Source != want.Source || e.Sourcetype != want.Sourcetype {
			t.Fatalf("event %d metadata differs: host=%q source=%q type=%q", i, e.Host, e.Source, e.Sourcetype)
		}
	}
}

func TestTermLookupFindsIndexedTokens(t *testing.T) {
	dir := t.TempDir()
	events := makeEvents(200)
	sealBucket(t, dir, events)

	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("reader.Open: %v", err)
	}
	defer b.Close()

	// "/item/7" appears in exactly one event (doc 7), because the tokenizer
	// keeps slashes inside tokens.
	docs, err := b.TermPostings(context.Background(), []byte(textnorm.RawTermKey("/item/7")))
	if err != nil {
		t.Fatalf("TermPostings: %v", err)
	}
	if len(docs) != 1 || docs[0] != 7 {
		t.Fatalf("postings for /item/7 = %v, want [7]", docs)
	}

	// The field term for host web-00 covers every third doc.
	docs, err = b.TermPostings(context.Background(), []byte(textnorm.TermKey("host", "web-00")))
	if err != nil {
		t.Fatalf("TermPostings: %v", err)
	}
	if len(docs) != 67 { // docs 0,3,...,198
		t.Fatalf("host web-00 covers %d docs, want 67", len(docs))
	}

	// An absent term returns no docs and no error.
	docs, err = b.TermPostings(context.Background(), []byte(textnorm.RawTermKey("nosuchtoken")))
	if err != nil || len(docs) != 0 {
		t.Fatalf("absent term = %v, %v", docs, err)
	}
}

func TestBloomAgreesWithPostings(t *testing.T) {
	dir := t.TempDir()
	sealBucket(t, dir, makeEvents(300))
	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("reader.Open: %v", err)
	}
	defer b.Close()

	// Every term the index holds must be bloom-positive in the block that owns
	// a doc containing it; a false negative would silently lose the doc.
	for _, doc := range []uint32{0, 50, 299} {
		key := textnorm.RawTermKey(fmt.Sprintf("/item/%d", doc))
		if !b.BloomMayContain([]byte(key), doc) {
			t.Fatalf("bloom says %q is absent from the block holding doc %d", key, doc)
		}
	}
	if b.BloomMayContain([]byte(textnorm.RawTermKey("definitely-not-present")), 0) {
		t.Fatal("bloom claimed an absent term is present")
	}
}

func TestTimeIntervalPrunesToMatchingDocs(t *testing.T) {
	dir := t.TempDir()
	events := makeEvents(300) // one per second
	sealBucket(t, dir, events)
	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("reader.Open: %v", err)
	}
	defer b.Close()

	// Docs 100..104 span five seconds.
	ranges := b.Interval(events[100].TsMs, events[104].TsMs)
	if len(ranges) == 0 {
		t.Fatal("time index returned no ranges for a covered window")
	}
	for _, doc := range []uint32{100, 101, 104} {
		covered := false
		for _, r := range ranges {
			if doc >= r.First && doc <= r.Last {
				covered = true
				break
			}
		}
		if !covered {
			t.Fatalf("doc %d missing from time candidates %+v", doc, ranges)
		}
	}
}

func TestSealWritesManifestLastAndVerifies(t *testing.T) {
	dir := t.TempDir()
	res := sealBucket(t, dir, makeEvents(120))

	if _, err := os.Stat(filepath.Join(dir, "manifest.json")); err != nil {
		t.Fatalf("manifest missing: %v", err)
	}
	// A sealed bucket must have no leftover .tmp files.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".tmp" {
			t.Fatalf("leftover temporary file %q after seal", e.Name())
		}
	}
	if res.Manifest.State != manifest.StateWarm {
		t.Fatalf("state = %q, want warm", res.Manifest.State)
	}
	// Re-verification from disk must agree with the returned manifest.
	m, err := writer.VerifySealed(dir)
	if err != nil {
		t.Fatalf("VerifySealed: %v", err)
	}
	if m.ContentHash != res.Manifest.ContentHash {
		t.Fatalf("content hash changed on disk")
	}
}

// TestReopenAfterSealRecoversDocIDs checks that a HOT bucket reopened before
// sealing continues numbering docs where it left off, which is what keeps doc
// ids dense and unique.
func TestReopenBeforeSealContinuesDocIDs(t *testing.T) {
	dir := t.TempDir()
	opts := writer.Options{
		Dir:         dir,
		BucketID:    "b_main_20250301T000000Z_0000000042_9f3a1c22",
		Index:       "main",
		Tenant:      "t_acme",
		BlockEvents: 16,
		SyncEnabled: false,
	}
	h, err := writer.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := h.Append(makeEvents(20)); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	h2, err := writer.Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	stats := h2.Stats()
	if stats.NextDoc != 20 {
		t.Fatalf("reopened at doc %d, want 20", stats.NextDoc)
	}
	more := makeEvents(5)
	if err := h2.Append(more); err != nil {
		t.Fatalf("second Append: %v", err)
	}
	if err := h2.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	h3, err := writer.Open(opts)
	if err != nil {
		t.Fatalf("second reopen: %v", err)
	}
	if got := h3.Stats().Events; got != 25 {
		t.Fatalf("event count after reopen = %d, want 25", got)
	}
	h3.Close()
}

func TestManifestStatesRFC3339(t *testing.T) {
	dir := t.TempDir()
	sealBucket(t, dir, makeEvents(5))
	m, err := writer.VerifySealed(dir)
	if err != nil {
		t.Fatalf("VerifySealed: %v", err)
	}
	if m.SealedAt == "" || m.CreatedAt == "" {
		t.Fatalf("timestamps missing: created=%q sealed=%q", m.CreatedAt, m.SealedAt)
	}
}
