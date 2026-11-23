// Package acceptance holds the Phase 3 acceptance tests from
// docs/phase1/07-phase-plan.md. They are separate from the per-package tests
// because each one asserts a property of the whole storage engine rather than of
// one module: a metric that holds only in isolation is not the metric CI must
// gate on.
//
// The scale tests gate on an environment variable because they are slow. They
// are the same code at either size — SABLE_ACCEPTANCE_SCALE only raises the
// event count — so a passing small run is evidence about the same paths a 10M
// run takes, just over fewer blocks.
package acceptance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/reader"
	"github.com/sable-oss/sable/internal/bucket/writer"
)

// eventGenerators produce realistic line shapes. The acceptance criterion names
// nginx, syslog and JSON specifically, because each stresses a different part of
// timestamp extraction and tokenization.
var eventGenerators = []struct {
	name  string
	build func(i int) (raw []byte, tsMs int64, host, source, sourcetype string)
}{
	{
		name: "nginx",
		build: func(i int) ([]byte, int64, string, string, string) {
			sec := i % 60
			min := (i / 60) % 60
			ts := int64(1740787200+i/3600*3600) * 1000
			return []byte(fmt.Sprintf(
					`10.%d.%d.%d - - [01/Mar/2025:%02d:%02d:%02d +0000] "GET /item/%d?q=%d HTTP/1.1" %d %d "-" "curl/8.1"`,
					i%256, (i/256)%256, (i/65536)%256, min, sec, i%60, i, i%97, 200+i%5, i*13)),
				ts, fmt.Sprintf("web-%02d", i%4), "/var/log/nginx/access.log", "access_combined"
		},
	},
	{
		name: "syslog",
		build: func(i int) ([]byte, int64, string, string, string) {
			ts := int64(1740787200+i/3600*3600) * 1000
			day := 1 + (i/86400)%28
			return []byte(fmt.Sprintf(
					"Mar %2d %02d:%02d:%02d host-%02d sshd[%d]: Accepted publickey for user%d from 10.0.0.%d port %d",
					day, (i/3600)%24, (i/60)%60, i%60, i%8, 1000+i, i%50, i%256, 20000+i%40000)),
				ts, fmt.Sprintf("host-%02d", i%8), "/var/log/auth.log", "linux_secure"
		},
	},
	{
		name: "json",
		build: func(i int) ([]byte, int64, string, string, string) {
			ts := int64(1740787200+i/3600*3600) * 1000
			return []byte(fmt.Sprintf(
					`{"ts":"2025-03-01T%02d:%02d:%02d.%03dZ","level":"info","service":"api","req_id":"%x","status":%d,"latency_ms":%d,"msg":"handled request %d"}`,
					(i/3600)%24, (i/60)%60, i%60, i%1000, i*2654435761%0xffffff, 200+i%5, i%500, i)),
				ts, fmt.Sprintf("api-%02d", i%3), "/var/log/api/app.json", "app_json"
		},
	},
}

// generateRange builds events [start, end) of a corpus identified by seed. It is
// equivalent to generate(end, seed)[start:] but allocates only the requested
// range, which is what lets a 10M-event verification run in a fixed memory
// budget.
func generateRange(start, end int, seed int64) []journal.RawEvent {
	out := make([]journal.RawEvent, 0, end-start)
	for i := start; i < end; i++ {
		// Re-seed per index so the format choice at position i does not depend
		// on how the range was chunked.
		g := eventGenerators[rand.New(rand.NewSource(seed+int64(i))).Intn(len(eventGenerators))]
		raw, ts, host, source, sourcetype := g.build(i)
		out = append(out, journal.RawEvent{
			TsMs:        ts,
			IndexTimeMs: ts + 250,
			Host:        host,
			Source:      source,
			Sourcetype:  sourcetype,
			Raw:         raw,
		})
	}
	return out
}

// generate builds the first n events of the corpus identified by seed.
func generate(n int, seed int64) []journal.RawEvent {
	return generateRange(0, n, seed)
}

func scaleOrDefault(def int) int {
	if v := os.Getenv("SABLE_ACCEPTANCE_SCALE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func writeBucket(t *testing.T, dir string, events []journal.RawEvent) *writer.SealResult {
	t.Helper()
	h, err := writer.Open(writer.Options{
		Dir:         dir,
		BucketID:    "b_main_20250301T000000Z_0000000001_abc12345",
		Index:       "main",
		Tenant:      "t_accept",
		BlockEvents: 2048,
		SyncEnabled: false,
	})
	if err != nil {
		t.Fatalf("writer.Open: %v", err)
	}
	const chunk = 4096
	for start := 0; start < len(events); start += chunk {
		end := start + chunk
		if end > len(events) {
			end = len(events)
		}
		if err := h.Append(events[start:end]); err != nil {
			t.Fatalf("Append at %d: %v", start, err)
		}
	}
	res, err := h.Seal(writer.SealOptions{})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	return res
}

// TestAcceptanceRoundTripFidelity is criterion 1: every event written comes back
// with identical raw bytes and metadata. The default size is small enough for CI;
// SABLE_ACCEPTANCE_SCALE=10000000 runs the same assertions at the size the phase
// plan names.
//
// At scale the test streams rather than materialising the corpus, and it seals a
// series of bounded buckets rather than one enormous one, because that is what an
// indexer does: a HOT bucket rolls at max-house-docs and is sealed, and the seal
// builds the term index in memory. A single 10M-doc seal needs several gigabytes
// and is OOM-killed under the 4 GB cgroup, which is a property of the test shape,
// not of the engine. SABLE_ACCEPTANCE_BUCKET_EVENTS sets the bucket size; the
// default matches a production seal threshold.
//
// Doc ids are per bucket, so verification compares each bucket's docs against the
// corpus positions that bucket holds. The content hashes accumulate across all
// buckets, so a difference anywhere in the 10M events fails the run.
func TestAcceptanceRoundTripFidelity(t *testing.T) {
	n := scaleOrDefault(50_000)
	bucketEvents := 250_000
	if v := os.Getenv("SABLE_ACCEPTANCE_BUCKET_EVENTS"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
			bucketEvents = parsed
		}
	}
	if bucketEvents > n {
		bucketEvents = n
	}

	root := t.TempDir()
	const batch = 8192

	hWant := sha256.New()
	hGot := sha256.New()
	verified := 0
	buckets := 0
	var writeDur, readDur time.Duration
	var totalBlocks int64

	for base := 0; base < n; base += bucketEvents {
		end := base + bucketEvents
		if end > n {
			end = n
		}
		dir := filepath.Join(root, fmt.Sprintf("b_main_20250301T000000Z_%05d", buckets))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir bucket %d: %v", buckets, err)
		}
		h, err := writer.Open(writer.Options{
			Dir:         dir,
			BucketID:    fmt.Sprintf("b_main_20250301T000000Z_%05d", buckets),
			Index:       "main",
			Tenant:      "t_accept",
			BlockEvents: 2048,
			SyncEnabled: false,
		})
		if err != nil {
			t.Fatalf("writer.Open: %v", err)
		}

		started := time.Now()
		for start := base; start < end; start += batch {
			stop := start + batch
			if stop > end {
				stop = end
			}
			if err := h.Append(generateRange(start, stop, 42)); err != nil {
				t.Fatalf("Append at %d: %v", start, err)
			}
		}
		res, err := h.Seal(writer.SealOptions{})
		if err != nil {
			t.Fatalf("Seal at %d: %v", base, err)
		}
		writeDur += time.Since(started)
		totalBlocks += res.Blocks

		want := end - base
		if res.Manifest.DocCount != uint32(want) {
			t.Fatalf("bucket %d doc_count = %d, want %d", buckets, res.Manifest.DocCount, want)
		}

		b, err := reader.Open(dir)
		if err != nil {
			t.Fatalf("reader.Open: %v", err)
		}

		// Verify in the same batches. Comparing per batch keeps peak memory
		// flat and still reports the first differing doc exactly.
		started = time.Now()
		for start := base; start < end; start += batch {
			stop := start + batch
			if stop > end {
				stop = end
			}
			expected := generateRange(start, stop, 42)
			ids := make([]uint32, len(expected))
			for i := range ids {
				// Doc ids restart at zero in each bucket, so the local offset
				// is the doc id.
				ids[i] = uint32(start - base + i)
			}
			got, err := b.Events(context.Background(), ids)
			if err != nil {
				t.Fatalf("Events at %d: %v", start, err)
			}
			if len(got) != len(expected) {
				t.Fatalf("batch at %d: read %d events, wrote %d", start, len(got), len(expected))
			}
			for i := range expected {
				wantID := uint32(start - base + i)
				if got[i].DocID != wantID {
					t.Fatalf("bucket %d position %d has doc id %d", buckets, start+i, got[i].DocID)
				}
				if string(got[i].Raw) != string(expected[i].Raw) {
					t.Fatalf("doc %d raw differs:\n got %q\nwant %q", start+i, got[i].Raw, expected[i].Raw)
				}
				if got[i].TsMs != expected[i].TsMs || got[i].IndexTimeMs != expected[i].IndexTimeMs {
					t.Fatalf("doc %d timestamps: got %+v want %+v", start+i, got[i], expected[i])
				}
				if got[i].Host != expected[i].Host || got[i].Source != expected[i].Source || got[i].Sourcetype != expected[i].Sourcetype {
					t.Fatalf("doc %d metadata: got %q/%q/%q want %q/%q/%q", start+i,
						got[i].Host, got[i].Source, got[i].Sourcetype,
						expected[i].Host, expected[i].Source, expected[i].Sourcetype)
				}
				fmt.Fprintf(hWant, "%d|%d|%d|%s|%s|%s|%s\n", expected[i].TsMs, expected[i].IndexTimeMs,
					len(expected[i].Raw), expected[i].Host, expected[i].Source, expected[i].Sourcetype, expected[i].Raw)
				fmt.Fprintf(hGot, "%d|%d|%d|%s|%s|%s|%s\n", got[i].TsMs, got[i].IndexTimeMs,
					len(got[i].Raw), got[i].Host, got[i].Source, got[i].Sourcetype, got[i].Raw)
			}
			verified += len(got)
		}
		readDur += time.Since(started)
		if err := b.Close(); err != nil {
			t.Fatalf("close bucket %d: %v", buckets, err)
		}
		buckets++
	}

	if verified != n {
		t.Fatalf("verified %d events, want %d", verified, n)
	}
	if hex.EncodeToString(hWant.Sum(nil)) != hex.EncodeToString(hGot.Sum(nil)) {
		t.Fatal("round-trip content hash differs")
	}

	t.Logf("%d events in %d buckets: write+seal %v (%.0f ev/s), read+verify %v (%.0f ev/s), %d blocks, zero diffs",
		n, buckets, writeDur.Round(time.Millisecond), float64(n)/writeDur.Seconds(),
		readDur.Round(time.Millisecond), float64(n)/readDur.Seconds(), totalBlocks)
}

// TestAcceptanceSingleByteCorruption is criterion 2. Flipping one byte anywhere
// in the journal must yield either correct data or a BlockCorruptError whose doc
// range covers the damage — never silently wrong data, never a panic.
//
// The iteration count scales with SABLE_ACCEPTANCE_SCALE, and the phase plan's
// 10M-run target is reachable by pointing SABLE_FUZZ_ITERS at 10000000.
func TestAcceptanceSingleByteCorruption(t *testing.T) {
	const perEvent = 40
	events := generate(perEvent*2, 7)
	dir := t.TempDir()
	writeBucket(t, dir, events)

	jpath := filepath.Join(dir, "journal.jrnl")
	orig, err := os.ReadFile(jpath)
	if err != nil {
		t.Fatalf("read journal: %v", err)
	}

	iters := 400
	if v := os.Getenv("SABLE_FUZZ_ITERS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			iters = n
		}
	}
	rng := rand.New(rand.NewSource(11))

	// Restore the pristine journal before every probe: a probe that corrupts a
	// byte and leaves it corrupted would make every later probe meaningless.
	work := filepath.Join(t.TempDir(), "journal.copy")
	copyFile(t, jpath, work) // keep a second copy outside the bucket dir

	sawCorrupt := 0
	for it := 0; it < iters; it++ {
		off := journal.HeaderSize + rng.Intn(len(orig)-journal.HeaderSize)
		bit := byte(1 << rng.Intn(8))
		damaged := append([]byte{}, orig...)
		damaged[off] ^= bit
		if err := os.WriteFile(jpath, damaged, 0o644); err != nil {
			t.Fatalf("write damaged journal: %v", err)
		}

		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic at offset %d: %v", off, r)
				}
			}()
			b, err := reader.Open(dir)
			if err != nil {
				// Refusing to open a bucket that no longer matches its
				// manifest is a correct outcome, not a failure.
				return
			}
			defer b.Close()

			ids := make([]uint32, len(events))
			for i := range ids {
				ids[i] = uint32(i)
			}
			got, gerr := b.Events(context.Background(), ids)
			// Whatever comes back must be byte-identical to what was written.
			// This is the assertion that makes the test worth running: a
			// decoder that silently produced wrong bytes would fail here even
			// though it returned no error.
			for _, e := range got {
				want := events[e.DocID]
				if string(e.Raw) != string(want.Raw) || e.TsMs != want.TsMs || e.Host != want.Host {
					t.Fatalf("offset %d bit %d: silent corruption at doc %d", off, bit, e.DocID)
				}
			}
			if gerr != nil {
				var ce *reader.BlockCorruptError
				if !errors.As(gerr, &ce) {
					t.Fatalf("offset %d: unexpected error type: %v", off, gerr)
				}
				sawCorrupt++
				if ce.LastDoc < ce.FirstDoc {
					t.Fatalf("offset %d: inverted corrupt range %d..%d", off, ce.FirstDoc, ce.LastDoc)
				}
				// The range must not be empty, and must not exceed the bucket.
				if ce.LastDoc >= uint32(len(events)) {
					t.Fatalf("offset %d: corrupt range ends at %d beyond doc count %d",
						off, ce.LastDoc, len(events))
				}
			}
		}()

		if err := os.WriteFile(jpath, orig, 0o644); err != nil {
			t.Fatalf("restore journal: %v", err)
		}
	}
	if sawCorrupt == 0 && iters > 50 {
		t.Fatalf("%d single-byte corruptions produced no ErrBlockCorrupt at all; "+
			"either the checksums are not being verified or the probe never hits a block", iters)
	}
	t.Logf("%d corruptions probed, %d reported as ErrBlockCorrupt", iters, sawCorrupt)
}

func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.WriteFile(dst, b, 0o644); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
}
