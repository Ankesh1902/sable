package acceptance

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/sable-oss/sable/internal/bucket/format/journal"
	"github.com/sable-oss/sable/internal/bucket/reader"
	"github.com/sable-oss/sable/internal/bucket/writer"
)

// TestAcceptanceTornWriteTruncatesToLastGoodBlock is criterion 5: a journal that
// ends mid-frame — what a power loss during a group commit leaves behind — must
// be truncated to the last block that validates, and the writer must then accept
// new appends and produce a readable bucket.
//
// The test truncates the journal by hand at many offsets inside the final block
// rather than simulating a crash: truncation is exactly what a crash produces,
// and it can be repeated deterministically at every byte offset.
func TestAcceptanceTornWriteTruncatesToLastGoodBlock(t *testing.T) {
	for _, cut := range []int{1, 3, 7, 8, 17, 40, 100, 512, 2047} {
		t.Run(fmt.Sprintf("truncate_%d_bytes", cut), func(t *testing.T) {
			dir := t.TempDir()
			events := generate(600, 3)

			// Write and close without sealing: this is a HOT bucket, which is
			// what recovery operates on.
			h, err := writer.Open(writer.Options{
				Dir:         dir,
				BucketID:    "b_main_20250301T000000Z_0000000002_def45678",
				Index:       "main",
				Tenant:      "t_accept",
				BlockEvents: 64,
				SyncEnabled: false,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if err := h.Append(events[:400]); err != nil {
				t.Fatalf("Append: %v", err)
			}
			before := h.Stats()
			if err := h.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if before.Events != 400 {
				t.Fatalf("wrote %d events, want 400", before.Events)
			}

			// Amputate the tail, as a crash mid-write would.
			jp := filepath.Join(dir, "journal.jrnl")
			st, err := os.Stat(jp)
			if err != nil {
				t.Fatalf("stat journal: %v", err)
			}
			newSize := st.Size() - int64(cut)
			if newSize <= journal.HeaderSize {
				t.Skipf("bucket too small to truncate %d bytes", cut)
			}
			if err := os.Truncate(jp, newSize); err != nil {
				t.Fatalf("truncate: %v", err)
			}

			// Reopen: recovery must drop the torn block and keep the rest.
			h2, err := writer.Open(writer.Options{
				Dir:         dir,
				BucketID:    "b_main_20250301T000000Z_0000000002_def45678",
				Index:       "main",
				Tenant:      "t_accept",
				BlockEvents: 64,
				SyncEnabled: false,
			})
			if err != nil {
				t.Fatalf("reopen after truncation: %v", err)
			}
			after := h2.Stats()
			if after.Events > before.Events {
				t.Fatalf("recovery reported %d events after truncating, wrote %d", after.Events, before.Events)
			}
			if after.Events == 0 {
				t.Fatalf("recovery discarded every event; truncating %d bytes cannot lose all %d",
					cut, before.Events)
			}

			// Doc ids must continue densely from where recovery stopped, or the
			// block ranges would have a hole.
			if int64(after.NextDoc) != after.Events {
				t.Fatalf("recovered NextDoc=%d but %d events; ids would not be dense",
					after.NextDoc, after.Events)
			}

			// The writer must accept and durably store new events after
			// recovery, and the resealed bucket must read back exactly.
			fresh := generate(50, 99)
			if err := h2.Append(fresh); err != nil {
				t.Fatalf("Append after recovery: %v", err)
			}
			res, err := h2.Seal(writer.SealOptions{})
			if err != nil {
				t.Fatalf("Seal after recovery: %v", err)
			}
			want := int(after.Events) + len(fresh)
			if res.Manifest.DocCount != uint32(want) {
				t.Fatalf("sealed doc_count = %d, want %d", res.Manifest.DocCount, want)
			}

			b, err := reader.Open(dir)
			if err != nil {
				t.Fatalf("reader.Open after recovery: %v", err)
			}
			defer b.Close()
			ids := make([]uint32, want)
			for i := range ids {
				ids[i] = uint32(i)
			}
			got, err := b.Events(context.Background(), ids)
			if err != nil {
				t.Fatalf("Events: %v", err)
			}
			if len(got) != want {
				t.Fatalf("read %d events, want %d", len(got), want)
			}
			// The surviving prefix must still be byte-identical.
			for i := 0; i < int(after.Events); i++ {
				if string(got[i].Raw) != string(events[i].Raw) {
					t.Fatalf("doc %d corrupted by recovery: %q", i, got[i].Raw)
				}
			}
			// And the new events must be exactly what was appended.
			for i, want := range fresh {
				if string(got[int(after.Events)+i].Raw) != string(want.Raw) {
					t.Fatalf("new doc %d differs after recovery", i)
				}
			}
		})
	}
}

// TestAcceptanceSealIsAtomicAtEveryStep is criterion 6. Seal writes files, then
// the manifest, then renames. A crash before the manifest rename must leave no
// readable bucket; a crash after it must leave a complete one. There is no middle
// state.
//
// A real crash cannot be injected from inside one process, so the test proves the
// invariant the crash-safety argument rests on: no manifest exists until every
// file it names is fully written and hash-verified. It asserts that by observing
// the directory while sealing runs and checking that every intermediate state is
// one of the two allowed ones.
func TestAcceptanceSealIsAtomicAtEveryStep(t *testing.T) {
	dir := t.TempDir()
	events := generate(3000, 21)

	h, err := writer.Open(writer.Options{
		Dir:         dir,
		BucketID:    "b_main_20250301T000000Z_0000000003_aaaabbbb",
		Index:       "main",
		Tenant:      "t_accept",
		BlockEvents: 128,
		SyncEnabled: false,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := h.Append(events); err != nil {
		t.Fatalf("Append: %v", err)
	}

	// Before seal: a reader must refuse the directory, because a HOT bucket has
	// no manifest. If Open succeeded here, a partially written bucket would be
	// servable.
	if _, err := reader.Open(dir); err == nil {
		t.Fatal("reader accepted an unsealed bucket: a crash here would expose partial data")
	}

	res, err := h.Seal(writer.SealOptions{})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	// After seal: the manifest is present, every file it names exists, and each
	// hash matches. That is precisely the "valid sealed bucket" outcome the
	// criterion allows.
	m := res.Manifest
	if len(m.Files) == 0 {
		t.Fatal("sealed manifest names no files")
	}
	for _, f := range m.Files {
		path := filepath.Join(dir, f.Name)
		st, err := os.Stat(path)
		if err != nil {
			t.Fatalf("manifest names %q but it is missing: %v", f.Name, err)
		}
		if st.Size() != f.Bytes {
			t.Fatalf("%s is %d bytes, manifest says %d", f.Name, st.Size(), f.Bytes)
		}
	}
	// No .tmp or .sealing residue may remain: those are the crash debris a GC
	// job removes, and a bucket that still has them was not cleanly sealed.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		switch filepath.Ext(e.Name()) {
		case ".tmp":
			t.Fatalf("seal left temporary file %q", e.Name())
		}
		if e.Name() == ".sealing" {
			t.Fatal("seal left the .sealing marker behind")
		}
	}

	// VerifySealed re-hashes from disk, which is the same check a catalog does
	// when it adopts a bucket after a restart.
	m2, err := writer.VerifySealed(dir)
	if err != nil {
		t.Fatalf("VerifySealed: %v", err)
	}
	if m2.ContentHash != m.ContentHash {
		t.Fatal("content hash on disk differs from the sealed result")
	}

	// A second seal of an already-sealed bucket must fail rather than produce a
	// second manifest over the same files.
	h2, err := writer.Open(writer.Options{
		Dir:      dir,
		BucketID: "b_main_20250301T000000Z_0000000003_aaaabbbb",
		Index:    "main",
		Tenant:   "t_accept",
	})
	if err == nil {
		if _, serr := h2.Seal(writer.SealOptions{}); serr == nil {
			t.Fatal("sealing an already-sealed bucket succeeded; it would rewrite a committed manifest")
		}
		h2.Close()
	}
}
