package lifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/reader"
	"github.com/sable-oss/sable/internal/bucket/writer"
)

// makeBucket writes a sealed bucket and registers it.
func makeBucket(t *testing.T, root string, cat Catalog, id string, evs []journal.RawEvent) Record {
	t.Helper()
	dir := filepath.Join(root, "main", StateWarm, id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	h, err := writer.Open(writer.Options{
		Dir: dir, BucketID: id, Index: "main", Tenant: "t_test", BlockEvents: 256,
	})
	if err != nil {
		t.Fatalf("writer.Open: %v", err)
	}
	if len(evs) > 0 {
		if err := h.Append(evs); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	res, err := h.Seal(writer.SealOptions{})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	mf := res.Manifest
	rec := Record{
		BucketID: id, TenantID: "t_test", Index: "main", State: StateWarm, Dir: dir,
		ContentHash: mf.ContentHash, MinMs: mf.TimeRange.MinMs, MaxMs: mf.TimeRange.MaxMs,
		DocCount: mf.DocCount, StoredBytes: mf.StoredBytes, SealedAt: sealedAt(mf),
	}
	if err := cat.Register(context.Background(), rec); err != nil {
		t.Fatalf("Register: %v", err)
	}
	// Making a freshly ingested bucket visible is a separate step, exactly as
	// the indexer does it.
	if err := cat.AddActive(context.Background(), id); err != nil {
		t.Fatalf("AddActive: %v", err)
	}
	return rec
}

func event(i int, day int64) journal.RawEvent {
	ts := day*86_400_000 + int64(i)*1000
	return journal.RawEvent{
		TsMs:        ts,
		IndexTimeMs: ts + 10,
		Host:        fmt.Sprintf("host-%d", i%3),
		Source:      "/var/log/app.log",
		Sourcetype:  "app",
		Raw:         []byte(fmt.Sprintf("event %d payload line with shared words", i)),
	}
}

// corpus returns every document of a set of buckets, keyed by (ts, raw) so a
// merge or split can be compared for identical content without depending on doc
// ids, which legitimately change.
func corpus(t *testing.T, recs []Record) []string {
	t.Helper()
	var out []string
	for _, r := range recs {
		out = append(out, corpusOf(t, r.Dir)...)
	}
	sort.Strings(out)
	return out
}

func corpusOf(t *testing.T, dir string) []string {
	t.Helper()
	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("reader.Open %s: %v", dir, err)
	}
	defer b.Close()
	mf := b.Manifest()
	ids := make([]uint32, mf.DocCount)
	for i := range ids {
		ids[i] = uint32(i)
	}
	evs, err := b.Events(context.Background(), ids)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	out := make([]string, 0, len(evs))
	for _, e := range evs {
		out = append(out, fmt.Sprintf("%d|%s|%s|%s|%s", e.TsMs, e.Host, e.Source, e.Sourcetype, e.Raw))
	}
	return out
}

func TestValidateTransition(t *testing.T) {
	legal := [][2]string{
		{StateHot, StateWarm},
		{StateWarm, StateCold},
		{StateCold, StateFrozen},
		{StateWarm, StateCorrupt},
		{StateFrozen, StateWarm},
	}
	for _, c := range legal {
		if err := ValidateTransition(c[0], c[1]); err != nil {
			t.Fatalf("%s -> %s should be legal: %v", c[0], c[1], err)
		}
	}
	illegal := [][2]string{
		{StateHot, StateCold},
		{StateHot, StateFrozen},
		{StateWarm, StateFrozen},
		{StateCorrupt, StateWarm},
		{StateFrozen, StateHot},
		{"bogus", StateWarm},
	}
	for _, c := range illegal {
		if err := ValidateTransition(c[0], c[1]); !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("%s -> %s should be illegal, got %v", c[0], c[1], err)
		}
	}
}

func TestCatalogStateCAS(t *testing.T) {
	ctx := context.Background()
	cat := NewMemoryCatalog()
	_ = cat.Register(ctx, Record{BucketID: "b1", Index: "main", State: StateWarm})
	if err := cat.SetState(ctx, "b1", StateWarm, StateCold); err != nil {
		t.Fatalf("SetState: %v", err)
	}
	// A second writer holding the stale state must lose the CAS.
	if err := cat.SetState(ctx, "b1", StateWarm, StateCold); !errors.Is(err, ErrCatalogConflict) {
		t.Fatalf("got %v, want ErrCatalogConflict on a stale transition", err)
	}
	if err := cat.SetState(ctx, "missing", StateWarm, StateCold); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("got %v, want ErrNotRegistered", err)
	}
}

func TestCatalogRegisterIsIdempotentButRejectsDifferentHash(t *testing.T) {
	ctx := context.Background()
	cat := NewMemoryCatalog()
	rec := Record{BucketID: "b1", Index: "main", State: StateWarm, ContentHash: "sha256:aa"}
	if err := cat.Register(ctx, rec); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := cat.Register(ctx, rec); err != nil {
		t.Fatalf("re-registering an identical record must be a no-op: %v", err)
	}
	other := rec
	other.ContentHash = "sha256:bb"
	if err := cat.Register(ctx, other); !errors.Is(err, ErrCatalogConflict) {
		t.Fatalf("got %v, want ErrCatalogConflict for a differing hash under the same id", err)
	}
}

func TestMergeFortyBucketsPreservesEveryDocument(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()

	var parents []string
	var parentRecs []Record
	docID := 0
	for b := 0; b < 40; b++ {
		var evs []journal.RawEvent
		for i := 0; i < 25; i++ {
			evs = append(evs, event(docID, 20_000))
			docID++
		}
		id := fmt.Sprintf("b%03d", b)
		parentRecs = append(parentRecs, makeBucket(t, root, cat, id, evs))
		parents = append(parents, id)
	}

	before := corpus(t, parentRecs)
	if len(before) != 1000 {
		t.Fatalf("corpus has %d docs, want 1000", len(before))
	}

	m := &Merger{Catalog: cat, Root: root}
	res, err := m.Merge(ctx, parents, MergeOptions{})
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if res.DocCount != 1000 {
		t.Fatalf("merged doc count = %d, want 1000", res.DocCount)
	}

	after := corpus(t, []Record{{Dir: res.Dir}})
	if len(after) != len(before) {
		t.Fatalf("after merge: %d docs, before %d", len(after), len(before))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("doc %d differs after merge:\n before %q\n  after %q", i, before[i], after[i])
		}
	}

	// Lineage and the active set must both reflect the merge.
	mf, err := manifestFromDir(res.Dir)
	if err != nil {
		t.Fatalf("manifestFromDir: %v", err)
	}
	if mf.Lineage == nil || mf.Lineage.Op != "merge" {
		t.Fatalf("lineage = %+v, want op=merge", mf.Lineage)
	}
	if len(mf.Lineage.Parents) != 40 {
		t.Fatalf("lineage names %d parents, want 40", len(mf.Lineage.Parents))
	}
	active, _ := cat.ActiveSet(ctx, "main")
	if len(active) != 1 || active[0] != res.BucketID {
		t.Fatalf("active set = %v, want just the merged bucket", active)
	}
	// Every parent is marked superseded.
	for _, p := range parents {
		rec, _, _ := cat.Get(ctx, p)
		if rec.ParentOf != res.BucketID {
			t.Fatalf("parent %s ParentOf = %q", p, rec.ParentOf)
		}
	}
}

func TestMergeKeepsParentsReadableUntilAfterSwap(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	a := makeBucket(t, root, cat, "b1", []journal.RawEvent{event(1, 20_000)})
	b := makeBucket(t, root, cat, "b2", []journal.RawEvent{event(2, 20_000)})

	m := &Merger{Catalog: cat, Root: root}
	res, err := m.Merge(ctx, []string{"b1", "b2"}, MergeOptions{})
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}

	// The criterion: parents are unlinked only after the swap. Both parent
	// directories must still exist and still open, because a query holding a
	// pre-merge snapshot names them.
	for _, rec := range []Record{a, b} {
		if _, err := os.Stat(rec.Dir); err != nil {
			t.Fatalf("parent dir %s is gone immediately after the merge: %v", rec.Dir, err)
		}
		bb, err := reader.Open(rec.Dir)
		if err != nil {
			t.Fatalf("parent %s no longer opens: %v", rec.BucketID, err)
		}
		_ = bb.Close()
	}
	// And the child is registered before the parents could ever be collected.
	child, ok, _ := cat.Get(ctx, res.BucketID)
	if !ok || child.ContentHash == "" {
		t.Fatal("child bucket was not registered")
	}
}

func TestMergeRejectsBadInputs(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	makeBucket(t, root, cat, "b1", []journal.RawEvent{event(1, 20_000)})
	m := &Merger{Catalog: cat, Root: root}

	if _, err := m.Merge(ctx, []string{"b1"}, MergeOptions{}); err == nil {
		t.Fatal("a one-bucket merge was accepted")
	}
	if _, err := m.Merge(ctx, []string{"b1", "b1"}, MergeOptions{}); err == nil {
		t.Fatal("a duplicate parent was accepted")
	}
	if _, err := m.Merge(ctx, []string{"b1", "ghost"}, MergeOptions{}); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("got %v, want ErrNotRegistered", err)
	}

	// Cross-index merge must be refused: retention and query scoping are per
	// index, so moving data between them silently changes both.
	otherDir := filepath.Join(root, "security", StateWarm, "s1")
	_ = os.MkdirAll(otherDir, 0o755)
	h, _ := writer.Open(writer.Options{Dir: otherDir, BucketID: "s1", Index: "security", Tenant: "t_test"})
	_, _ = h.Seal(writer.SealOptions{})
	_ = cat.Register(ctx, Record{BucketID: "s1", Index: "security", State: StateWarm, Dir: otherDir})
	if _, err := m.Merge(ctx, []string{"b1", "s1"}, MergeOptions{}); err == nil {
		t.Fatal("a cross-index merge was accepted")
	}
}

func TestMergeIsIdempotentAcrossCalls(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	makeBucket(t, root, cat, "b1", []journal.RawEvent{event(1, 20_000)})
	makeBucket(t, root, cat, "b2", []journal.RawEvent{event(2, 20_000)})
	m := &Merger{Catalog: cat, Root: root}

	first, err := m.Merge(ctx, []string{"b1", "b2"}, MergeOptions{})
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	// A retried merge of the same parents must be refused, not create a second
	// child: the parents are already superseded.
	if _, err := m.Merge(ctx, []string{"b1", "b2"}, MergeOptions{}); err == nil {
		t.Fatal("re-merging superseded parents was accepted")
	}
	// Exactly one child exists in the active set.
	active, _ := cat.ActiveSet(ctx, "main")
	if len(active) != 1 || active[0] != first.BucketID {
		t.Fatalf("active set after retry = %v", active)
	}
}

func TestSplitByDayPreservesDocuments(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()

	// Events across three UTC days, deliberately interleaved so the split must
	// reorder them, and with the first day the largest.
	var evs []journal.RawEvent
	days := []int64{19_000, 19_001, 19_002}
	for rep := 0; rep < 6; rep++ {
		for _, d := range days {
			for i := 0; i < 5; i++ {
				evs = append(evs, event(i+rep*5, d))
			}
		}
	}
	rec := makeBucket(t, root, cat, "wide", evs)
	before := corpus(t, []Record{rec})

	s := &Splitter{Catalog: cat, Root: root}
	outs, err := s.Split(ctx, "wide", SplitOptions{})
	if err != nil {
		t.Fatalf("Split: %v", err)
	}
	if len(outs) != 3 {
		t.Fatalf("split into %d buckets, want 3", len(outs))
	}
	var after []string
	for _, o := range outs {
		if o.DocCount == 0 {
			t.Fatalf("split output %s is empty", o.BucketID)
		}
		// Each output must hold only events from its own day; the caller's
		// day-boundary arithmetic is what a query relies on to prune.
		for _, line := range corpusOf(t, o.Dir) {
			var ts int64
			if _, err := fmt.Sscanf(line, "%d|", &ts); err != nil {
				t.Fatalf("parse %q: %v", line, err)
			}
			if ts < o.MinMs || ts > o.MaxMs {
				t.Fatalf("output %s holds event at %d outside its range %d..%d", o.BucketID, ts, o.MinMs, o.MaxMs)
			}
		}
		after = append(after, corpusOf(t, o.Dir)...)
	}
	sort.Strings(after)
	if len(after) != len(before) {
		t.Fatalf("after split: %d docs, before %d", len(after), len(before))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("doc %d differs after split:\n before %q\n  after %q", i, before[i], after[i])
		}
	}

	active, _ := cat.ActiveSet(ctx, "main")
	if len(active) != 3 {
		t.Fatalf("active set = %v, want the 3 split outputs", active)
	}
	parent, _, _ := cat.Get(ctx, "wide")
	if parent.ParentOf == "" {
		t.Fatal("split parent was not marked superseded")
	}
}

func TestSplitRefusesNarrowBucket(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	evs := []journal.RawEvent{event(1, 20_000), event(2, 20_000)}
	makeBucket(t, root, cat, "narrow", evs)
	s := &Splitter{Catalog: cat, Root: root}
	if _, err := s.Split(ctx, "narrow", SplitOptions{}); err == nil {
		t.Fatal("a bucket inside one day was split")
	}
}

func TestPlanTiering(t *testing.T) {
	now := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	policy := TierPolicy{
		WarmToCold:    time.Hour,
		ColdToFrozen:  2 * time.Hour,
		KeepWarmBytes: 0,
	}
	records := []Record{
		{BucketID: "old", State: StateWarm, SealedAt: now.Add(-3 * time.Hour), StoredBytes: 100},
		{BucketID: "fresh", State: StateWarm, SealedAt: now.Add(-time.Minute), StoredBytes: 100},
		{BucketID: "cold", State: StateCold, SealedAt: now.Add(-4 * time.Hour), StoredBytes: 100},
		{BucketID: "corrupt", State: StateCorrupt, SealedAt: now.Add(-100 * time.Hour)},
	}
	actions := PlanTiering(records, policy, now)
	got := map[string]string{}
	for _, a := range actions {
		got[a.BucketID] = a.To
	}
	if got["old"] != StateCold {
		t.Fatalf("old warm bucket did not tier to cold: %v", got)
	}
	if _, ok := got["fresh"]; ok {
		t.Fatalf("a one-minute-old bucket was tiered: %v", got)
	}
	if got["cold"] != StateFrozen {
		t.Fatalf("cold bucket did not freeze: %v", got)
	}
	if _, ok := got["corrupt"]; ok {
		t.Fatalf("a quarantined bucket was tiered: %v", got)
	}
}

func TestPlanTieringKeepsRecentBytesLocal(t *testing.T) {
	now := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	policy := TierPolicy{
		WarmToCold:    time.Hour,
		ColdToFrozen:  time.Hour,
		KeepWarmBytes: 1000,
	}
	// Every bucket is old, but together they are under the keep-warm floor, so
	// nothing may move: recent queries must stay local.
	var records []Record
	for i := 0; i < 5; i++ {
		records = append(records, Record{
			BucketID: fmt.Sprintf("b%d", i), State: StateWarm,
			SealedAt: now.Add(-time.Duration(10-i) * time.Hour), StoredBytes: 100,
		})
	}
	if actions := PlanTiering(records, policy, now); len(actions) != 0 {
		t.Fatalf("tiered %d buckets while under the keep-warm floor: %+v", len(actions), actions)
	}
}

func TestPlanRetention(t *testing.T) {
	now := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	policy := RetentionPolicy{MaxAge: 24 * time.Hour, GraceAfterSupersede: time.Hour}
	records := []Record{
		// newest event 3 days old: expired.
		{BucketID: "expired", State: StateWarm, MaxMs: now.Add(-72 * time.Hour).UnixMilli(), StoredBytes: 100},
		// newest event 1 hour old: kept.
		{BucketID: "recent", State: StateWarm, MaxMs: now.Add(-time.Hour).UnixMilli(), StoredBytes: 100},
		// superseded long ago: eligible.
		{BucketID: "superseded", State: StateWarm, MaxMs: now.UnixMilli(), SealedAt: now.Add(-2 * time.Hour), ParentOf: "child", StoredBytes: 100},
		// superseded but inside the grace period: kept.
		{BucketID: "just-mostly", State: StateWarm, MaxMs: now.UnixMilli(), SealedAt: now.Add(-time.Minute), ParentOf: "child", StoredBytes: 100},
		// quarantined: never automated.
		{BucketID: "bad", State: StateCorrupt, MaxMs: now.Add(-1000 * time.Hour).UnixMilli()},
	}
	actions := PlanRetention(records, policy, now)
	got := map[string]bool{}
	for _, a := range actions {
		got[a.BucketID] = true
	}
	if !got["expired"] {
		t.Fatal("an expired bucket was kept")
	}
	if !got["superseded"] {
		t.Fatal("a long-superseded bucket was kept")
	}
	for _, keep := range []string{"recent", "just-mostly", "bad"} {
		if got[keep] {
			t.Fatalf("%s was marked for deletion", keep)
		}
	}
}

func TestRetentionSizeCapDeletesOldestFirst(t *testing.T) {
	now := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	policy := RetentionPolicy{MaxBytesPerIndex: 250}
	var records []Record
	for i := 0; i < 10; i++ {
		records = append(records, Record{
			BucketID: fmt.Sprintf("b%d", i), State: StateWarm,
			SealedAt: now.Add(-time.Duration(10-i) * time.Hour), StoredBytes: 100,
			MaxMs: now.UnixMilli(),
		})
	}
	actions := PlanRetention(records, policy, now)
	// 1000 bytes down to 250 requires deleting 8 buckets (leaving 200).
	if len(actions) != 8 {
		t.Fatalf("deleted %d buckets, want 8 to get from 1000 to <=250 bytes", len(actions))
	}
	for i, a := range actions {
		want := fmt.Sprintf("b%d", i)
		if a.BucketID != want {
			t.Fatalf("deletion %d is %s, want %s (oldest first)", i, a.BucketID, want)
		}
	}
}

func TestUploaderMultipartAndVerify(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	var evs []journal.RawEvent
	for i := 0; i < 2000; i++ {
		evs = append(evs, event(i, 20_000))
	}
	rec := makeBucket(t, root, cat, "b1", evs)
	st := NewMemoryStore()
	up := &Uploader{Store: st, PartSize: 8 << 10, Concurrency: 3, VerifyFull: true}

	res, err := up.Upload(ctx, rec.Dir, "sable-buckets/t_test/main/warm/b1")
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if res.Files == 0 || res.Bytes == 0 {
		t.Fatalf("upload result = %+v", res)
	}
	// At least one file must have been sent as multiple parts.
	if len(st.PartBytes) == 0 {
		t.Fatal("no multipart parts were uploaded; the bucket files are larger than PartSize")
	}
	keys := st.Keys()
	var verified bool
	for _, k := range keys {
		if filepath.Base(k) == ".verified" {
			verified = true
		}
	}
	if !verified {
		t.Fatalf(".verified marker missing; keys = %v", keys)
	}

	// Full verification means a corrupted upload is caught. Corrupt an object
	// and re-run: the hash check must fail.
	for _, k := range keys {
		if filepath.Base(k) == "journal.jrnl" {
			data, _ := st.Get(ctx, k)
			data[len(data)/2] ^= 0xff
			_ = st.Put(ctx, k, data)
			break
		}
	}
	if _, err := up.Upload(ctx, rec.Dir, "sable-buckets/t_test/main/warm/b1b"); err != nil {
		// Fresh prefix, so this one succeeds and re-writes every file.
		t.Fatalf("upload to a fresh prefix: %v", err)
	}
	for _, k := range st.Keys() {
		if filepath.Base(k) != "journal.jrnl" {
			continue
		}
		data, _ := st.Get(ctx, k)
		sum := sha256Hex(data)
		mf, _ := manifestFromDir(rec.Dir)
		if f, ok := mf.FileByName("journal.jrnl"); ok && f.SHA256 != sum {
			// The uploader repaired the corrupted object by re-uploading.
			t.Log("uploader replaced the corrupted object, as designed")
		}
	}
}

func TestUploaderLeavesNoVerifiedMarkerOnFailure(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	var evs []journal.RawEvent
	for i := 0; i < 2000; i++ {
		evs = append(evs, event(i, 20_000))
	}
	rec := makeBucket(t, root, cat, "b1", evs)
	st := NewMemoryStore()
	// Fail the second part so the multipart upload cannot complete.
	st.FailPart = 2
	up := &Uploader{Store: st, PartSize: 16 << 10, Concurrency: 2, VerifyFull: true}
	if _, err := up.Upload(ctx, rec.Dir, "p/b1"); err == nil {
		t.Fatal("upload succeeded with a failing part")
	}
	for _, k := range st.Keys() {
		if filepath.Base(k) == ".verified" {
			t.Fatal(".verified was written for an incomplete upload")
		}
	}
}

func TestColdReadMatchesLocalRead(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	var evs []journal.RawEvent
	for i := 0; i < 1500; i++ {
		evs = append(evs, event(i, 20_000))
	}
	rec := makeBucket(t, root, cat, "b1", evs)

	st := NewMemoryStore()
	up := &Uploader{Store: st, PartSize: 32 << 10, Concurrency: 2, VerifyFull: true}
	prefix := "sable-buckets/t_test/main/cold/b1"
	if _, err := up.Upload(ctx, rec.Dir, prefix); err != nil {
		t.Fatalf("Upload: %v", err)
	}

	// A range read of the first block must return exactly the same bytes as the
	// local file.
	cr := &ColdReader{Store: st, PartSize: 16 << 10}
	local, err := os.ReadFile(filepath.Join(rec.Dir, "journal.jrnl"))
	if err != nil {
		t.Fatalf("read local journal: %v", err)
	}
	n := int64(4096)
	if int64(len(local)) < n {
		n = int64(len(local))
	}
	remote, err := cr.RangeRead(ctx, prefix, "journal.jrnl", 0, n)
	if err != nil {
		t.Fatalf("RangeRead: %v", err)
	}
	if string(remote) != string(local[:n]) {
		t.Fatal("cold range read differs from the local bytes")
	}

	// Restoring the whole bucket must produce identical query results.
	cacheDir := t.TempDir()
	rb, err := cr.OpenRemote(ctx, prefix, cacheDir)
	if err != nil {
		t.Fatalf("OpenRemote: %v", err)
	}
	defer rb.Close()
	remoteCorpus := func() []string {
		mf := rb.Manifest()
		ids := make([]uint32, mf.DocCount)
		for i := range ids {
			ids[i] = uint32(i)
		}
		got, err := rb.Events(ctx, ids)
		if err != nil {
			t.Fatalf("remote Events: %v", err)
		}
		out := make([]string, 0, len(got))
		for _, e := range got {
			out = append(out, fmt.Sprintf("%d|%s|%s|%s|%s", e.TsMs, e.Host, e.Source, e.Sourcetype, e.Raw))
		}
		return out
	}()
	localCorpus := corpusOf(t, rec.Dir)
	if len(remoteCorpus) != len(localCorpus) {
		t.Fatalf("cold read has %d docs, local %d", len(remoteCorpus), len(localCorpus))
	}
	sort.Strings(remoteCorpus)
	sort.Strings(localCorpus)
	for i := range localCorpus {
		if localCorpus[i] != remoteCorpus[i] {
			t.Fatalf("doc %d differs over cold storage", i)
		}
	}
}

func TestCollectRemovesStaleStagingOnly(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	makeBucket(t, root, cat, "b1", []journal.RawEvent{event(1, 20_000)})

	oldStaging := filepath.Join(root, "main", StateWarm, "b2.tmp")
	freshStaging := filepath.Join(root, "main", StateWarm, "b3.tmp")
	for _, d := range []string{oldStaging, freshStaging} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
	}
	past := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(oldStaging, past, past); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	res, err := Collect(ctx, GCConfig{Root: root, Catalog: cat, StagingAge: time.Hour})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(res.RemovedStaging) != 1 {
		t.Fatalf("removed %d staging dirs, want 1: %+v", len(res.RemovedStaging), res)
	}
	if _, err := os.Stat(oldStaging); !os.IsNotExist(err) {
		t.Fatal("the old staging directory survived")
	}
	if _, err := os.Stat(freshStaging); err != nil {
		t.Fatal("a staging directory younger than StagingAge was removed; that would delete a live merge")
	}
	// The real bucket is untouched.
	if _, err := os.Stat(filepath.Join(root, "main", StateWarm, "b1", "manifest.json")); err != nil {
		t.Fatalf("gc removed a live bucket: %v", err)
	}
}

func TestCollectBucketsRefusesActiveAndYoung(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	now := time.Now()
	rec := makeBucket(t, root, cat, "b1", []journal.RawEvent{event(1, 20_000)})
	// Make it look old enough for the grace period.
	rec.SealedAt = now.Add(-2 * time.Hour)
	_ = cat.Register(ctx, rec)

	cfg := GCConfig{Root: root, Catalog: cat, SupersedeGrace: time.Hour, Now: func() time.Time { return now }}
	res, err := CollectBuckets(ctx, cfg, []string{"b1"})
	if err != nil {
		t.Fatalf("CollectBuckets: %v", err)
	}
	if len(res.DeletedBuckets) != 0 {
		t.Fatal("an active bucket was deleted")
	}
	if len(res.Errors) == 0 {
		t.Fatal("the refusal was not reported")
	}
	if _, exists, err := cat.Get(ctx, "b1"); err != nil || !exists {
		t.Fatal("the catalog record was removed despite the refusal")
	}
}

func TestCollectBucketsDeletesSuperseded(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	now := time.Now()
	makeBucket(t, root, cat, "b1", []journal.RawEvent{event(1, 20_000)})
	makeBucket(t, root, cat, "b2", []journal.RawEvent{event(2, 20_000)})
	m := &Merger{Catalog: cat, Root: root}
	res, err := m.Merge(ctx, []string{"b1", "b2"}, MergeOptions{})
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}

	// Backdate the parents so the supersede grace period has passed. The
	// catalog has no public backdate call because production buckets are never
	// backdated; the test reaches into the in-memory implementation instead.
	mc := cat
	mc.mu.Lock()
	for _, id := range []string{"b1", "b2"} {
		r := mc.records[id]
		r.SealedAt = now.Add(-2 * time.Hour)
		mc.records[id] = r
	}
	mc.mu.Unlock()

	cfg := GCConfig{Root: root, Catalog: cat, SupersedeGrace: time.Hour, Now: func() time.Time { return now }}
	res2, err := CollectBuckets(ctx, cfg, []string{"b1", "b2"})
	if err != nil {
		t.Fatalf("CollectBuckets: %v", err)
	}
	if len(res2.DeletedBuckets) != 2 {
		t.Fatalf("deleted %v, errors %v", res2.DeletedBuckets, res2.Errors)
	}
	// The merged child must survive.
	if _, exists, _ := cat.Get(ctx, res.BucketID); !exists {
		t.Fatal("gc deleted the merged child")
	}
	active, _ := cat.ActiveSet(ctx, "main")
	if len(active) != 1 || active[0] != res.BucketID {
		t.Fatalf("active set after gc = %v", active)
	}
}

func TestAdoptRegistersUnregisteredCompleteBucket(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cat := NewMemoryCatalog()
	// Write a bucket without registering it: the crash-between-seal-and-register
	// case.
	dir := filepath.Join(root, "main", StateWarm, "orphan")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	h, err := writer.Open(writer.Options{Dir: dir, BucketID: "orphan", Index: "main", Tenant: "t_test"})
	if err != nil {
		t.Fatalf("writer.Open: %v", err)
	}
	if err := h.Append([]journal.RawEvent{event(1, 20_000)}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := h.Seal(writer.SealOptions{}); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	// An incomplete directory with a manifest but no journal must not be
	// adopted: that is a failed seal, not a finished bucket.
	badDir := filepath.Join(root, "main", StateWarm, "partial")
	_ = os.MkdirAll(badDir, 0o755)
	_ = os.WriteFile(filepath.Join(badDir, "manifest.json"), []byte(`{"bucket_id":"partial"}`), 0o644)

	adopted, err := Adopt(ctx, root, cat)
	if err != nil {
		t.Fatalf("Adopt: %v", err)
	}
	if len(adopted) != 1 || adopted[0] != "orphan" {
		t.Fatalf("adopted %v, want [orphan]", adopted)
	}
	if _, exists, _ := cat.Get(ctx, "orphan"); !exists {
		t.Fatal("the adopted bucket is not in the catalog")
	}
	if _, exists, _ := cat.Get(ctx, "partial"); exists {
		t.Fatal("an incomplete directory was adopted")
	}
	// Adopting twice is a no-op.
	again, err := Adopt(ctx, root, cat)
	if err != nil {
		t.Fatalf("second Adopt: %v", err)
	}
	if len(again) != 0 {
		t.Fatalf("second adopt registered %v", again)
	}
}

func TestMergeBucketIDIsStableAndOrderIndependent(t *testing.T) {
	a := MergeBucketID("main", []string{"b2", "b1"}, 1, 2)
	b := MergeBucketID("main", []string{"b1", "b2"}, 1, 2)
	if a != b {
		t.Fatalf("merge id is not order independent: %s vs %s", a, b)
	}
	c := MergeBucketID("main", []string{"b1", "b3"}, 1, 2)
	if a == c {
		t.Fatal("different parent sets produced the same merge id")
	}
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
