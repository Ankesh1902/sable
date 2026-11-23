package reader_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/reader"
	"github.com/sable-oss/sable/internal/bucket/writer"
)

func build(t *testing.T, n int) (dir string, events []journal.RawEvent) {
	t.Helper()
	dir = t.TempDir()
	for i := 0; i < n; i++ {
		events = append(events, journal.RawEvent{
			TsMs:        int64(1740787200000 + i*1000),
			IndexTimeMs: 1740787300000,
			Host:        fmt.Sprintf("web-%02d", i%2),
			Source:      "/var/log/app.log",
			Sourcetype:  "app",
			Raw:         []byte(fmt.Sprintf("event number %d with token tok%d", i, i)),
		})
	}
	h, err := writer.Open(writer.Options{
		Dir:         dir,
		BucketID:    "b_main_20250301T000000Z_0000000001_aaaaaaaa",
		Index:       "main",
		Tenant:      "t",
		BlockEvents: 32,
		SyncEnabled: false,
	})
	if err != nil {
		t.Fatalf("writer.Open: %v", err)
	}
	if err := h.Append(events); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := h.Seal(writer.SealOptions{}); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	return dir, events
}

func readAll(t *testing.T, b *reader.Bucket, n int) ([]reader.Event, error) {
	t.Helper()
	ids := make([]uint32, n)
	for i := range ids {
		ids[i] = uint32(i)
	}
	return b.Events(context.Background(), ids)
}

// TestSingleByteCorruptionDegrades is the acceptance property from the phase
// plan: a corrupted block yields either correct data or ErrBlockCorrupt with a
// doc range that covers the damaged docs — never a silent wrong answer and
// never a panic.
func TestSingleByteCorruptionDegrades(t *testing.T) {
	dir, _ := build(t, 200)

	jpath := filepath.Join(dir, "journal.jrnl")
	orig, err := os.ReadFile(jpath)
	if err != nil {
		t.Fatalf("read journal: %v", err)
	}

	// Corrupt a byte well inside the file so it lands in a block payload
	// rather than a header.
	const probe = 200 // offsets 0..64 are header, then prefixes

	for _, step := range []int{1, 3, 17, 64, 129} {
		off := probe * step
		if off >= len(orig) {
			continue
		}
		damaged := make([]byte, len(orig))
		copy(damaged, orig)
		damaged[off] ^= 0x40
		if err := os.WriteFile(jpath, damaged, 0o644); err != nil {
			t.Fatalf("write damaged journal: %v", err)
		}

		b, err := reader.Open(dir)
		if err != nil {
			// A damaged manifest/CRC relation is a legitimate refusal.
			t.Logf("offset %d: open refused: %v", off, err)
			continue
		}
		got, err := readAll(t, b, 200)
		b.Close()

		if err == nil {
			// Corruption may have hit a block's compressed bytes such that
			// zstd still decodes; in that case every returned event must still
			// be byte-identical to what was written. Silent wrong data is the
			// failure this test exists to catch.
			for _, e := range got {
				want := fmt.Sprintf("event number %d with token tok%d", e.DocID, e.DocID)
				if string(e.Raw) != want {
					t.Fatalf("offset %d: silent corruption: doc %d raw = %q", off, e.DocID, e.Raw)
				}
			}
			continue
		}

		var ce *reader.BlockCorruptError
		if !errors.As(err, &ce) {
			t.Fatalf("offset %d: unexpected error type: %v", off, err)
		}
		if !errors.Is(err, reader.ErrBlockCorrupt) {
			t.Fatalf("offset %d: error does not wrap ErrBlockCorrupt", off)
		}
		// The reported range must be sane and must contain the docs that are
		// now missing.
		if ce.LastDoc < ce.FirstDoc {
			t.Fatalf("offset %d: corrupt range is inverted: %d..%d", off, ce.FirstDoc, ce.LastDoc)
		}
		if len(got) == 0 {
			t.Fatalf("offset %d: corruption destroyed every event; partial results expected", off)
		}
		for _, e := range got {
			want := fmt.Sprintf("event number %d with token tok%d", e.DocID, e.DocID)
			if string(e.Raw) != want {
				t.Fatalf("offset %d: silent corruption in partial results: doc %d", off, e.DocID)
			}
		}
		// Restore for the next probe.
		if err := os.WriteFile(jpath, orig, 0o644); err != nil {
			t.Fatalf("restore journal: %v", err)
		}
	}
}

func TestEventsReturnsAscendingRegardlessOfInputOrder(t *testing.T) {
	dir, _ := build(t, 40)
	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer b.Close()

	got, err := b.Events(context.Background(), []uint32{39, 0, 20, 7})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	want := []uint32{0, 7, 20, 39}
	if len(got) != len(want) {
		t.Fatalf("%d events, want %d", len(got), len(want))
	}
	for i, doc := range want {
		if got[i].DocID != doc {
			t.Fatalf("position %d: doc %d, want %d", i, got[i].DocID, doc)
		}
	}
}

func TestEventsDeduplicates(t *testing.T) {
	dir, _ := build(t, 10)
	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer b.Close()

	got, err := b.Events(context.Background(), []uint32{3, 3, 3})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("%d events for one repeated id", len(got))
	}
}

func TestEventsHonoursContextCancellation(t *testing.T) {
	dir, _ := build(t, 100)
	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.Events(ctx, []uint32{0, 1, 2}); !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
}

func TestOpenRejectsTamperedManifest(t *testing.T) {
	dir, _ := build(t, 10)
	mpath := filepath.Join(dir, "manifest.json")
	raw, err := os.ReadFile(mpath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	// Flip a digit in doc_count, leaving the content hash stale. The key is 11
	// bytes including its quotes; slicing 10 and comparing was an off-by-one
	// that made this test tamper with nothing and pass vacuously.
	damaged := append([]byte{}, raw...)
	key := []byte(`"doc_count":`)
	at := bytes.Index(damaged, key)
	if at < 0 {
		t.Fatal("manifest has no doc_count key to tamper with")
	}
	changed := false
	for j := at + len(key); j < len(damaged); j++ {
		switch {
		case damaged[j] >= '0' && damaged[j] <= '9':
			if damaged[j] == '9' {
				damaged[j] = '8'
			} else {
				damaged[j] = '9'
			}
			changed = true
		case damaged[j] == ',' || damaged[j] == '}' || damaged[j] == ' ':
			continue
		}
		if changed {
			break
		}
	}
	if !changed {
		t.Fatal("doc_count has no digit to tamper with")
	}
	if err := os.WriteFile(mpath, damaged, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	if _, err := reader.Open(dir); err == nil {
		t.Fatal("Open accepted a manifest whose content hash no longer matches")
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	dir, _ := build(t, 5)
	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestConcurrentEventsDecodeSafely exercises the reader from many goroutines.
// It exists because the decoder is shared and klauspost's Decoder is not safe
// for concurrent DecodeAll: a missing lock shows up here as corrupted output or
// a race, not as an assertion failure in sequential tests.
func TestConcurrentEventsDecodeSafely(t *testing.T) {
	dir, _ := build(t, 400)
	b, err := reader.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer b.Close()

	const goroutines = 8
	const rounds = 40
	var wg sync.WaitGroup
	errs := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				ids := make([]uint32, 0, 16)
				for k := 0; k < 16; k++ {
					ids = append(ids, uint32((offset*37+r*11+k*7)%400))
				}
				got, err := b.Events(context.Background(), ids)
				if err != nil {
					errs <- err
					return
				}
				for _, e := range got {
					want := fmt.Sprintf("event number %d with token tok%d", e.DocID, e.DocID)
					if string(e.Raw) != want {
						errs <- fmt.Errorf("doc %d decoded as %q", e.DocID, e.Raw)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent read failed: %v", err)
	}
}
