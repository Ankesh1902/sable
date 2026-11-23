package timeidx

import (
	"errors"
	"math/rand"
	"testing"
)

func docs(pairs ...int64) []Document {
	out := make([]Document, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, Document{TsMs: pairs[i], DocID: uint32(pairs[i+1])})
	}
	return out
}

const minute = 60_000

func TestBuildSingleBucket(t *testing.T) {
	idx, err := Build(docs(
		0, 0,
		minute/2, 1,
		minute-1, 2,
	), 1)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(idx.Entries) != 1 {
		t.Fatalf("%d entries, want 1", len(idx.Entries))
	}
	e := idx.Entries[0]
	if e.FirstDoc != 0 || e.LastDoc != 2 || e.Count != 3 {
		t.Fatalf("entry = %+v", e)
	}
}

func TestBuildSplitsByMinutes(t *testing.T) {
	idx, err := Build(docs(
		0, 0,
		minute, 1,
		2*minute, 2,
	), 1)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(idx.Entries) != 3 {
		t.Fatalf("%d entries, want 3", len(idx.Entries))
	}
	if idx.MinMs != 0 || idx.MaxMs != 2*minute+minute-1 {
		t.Fatalf("bounds = %d..%d", idx.MinMs, idx.MaxMs)
	}
}

// Late events carry a low _time but a high doc id. The span must widen rather
// than the table reordering, which is the documented behaviour readers depend
// on.
func TestLateEventWidensSpan(t *testing.T) {
	idx, err := Build(docs(
		0, 0,
		100, 1,
		minute-10, 2, // still inside the first minute bucket [0, 59999]
	), 1)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(idx.Entries) != 1 {
		t.Fatalf("%d entries, want 1", len(idx.Entries))
	}
	if e := idx.Entries[0]; e.FirstDoc != 0 || e.LastDoc != 2 || e.Count != 3 {
		t.Fatalf("entry = %+v", e)
	}
}

func TestOutOfOrderTimesSortIntoBuckets(t *testing.T) {
	// Arrival order is reversed relative to time.
	idx, err := Build(docs(
		3*minute, 0,
		minute, 1,
		0, 2,
	), 1)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(idx.Entries) != 3 {
		t.Fatalf("%d entries, want 3", len(idx.Entries))
	}
	// Entries sorted by time: earliest bucket holds doc 2, latest holds doc 0.
	if idx.Entries[0].FirstDoc != 2 || idx.Entries[2].FirstDoc != 0 {
		t.Fatalf("entries not ordered by time: %+v", idx.Entries)
	}
}

func TestFifteenMinuteGranularity(t *testing.T) {
	var d []Document
	for i := 0; i < 15; i++ {
		d = append(d, Document{TsMs: int64(i) * minute, DocID: uint32(i)})
	}
	idx, err := Build(d, 15)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(idx.Entries) != 1 {
		t.Fatalf("%d entries, want 1 for a quarter hour", len(idx.Entries))
	}
}

func TestNegativeTimesUseFloorDivision(t *testing.T) {
	// Floor division, not truncation: -60001 must land in
	// [-120000, -60001] rather than in [-60000, -1] alongside -1, which is
	// what C-style truncating division would produce.
	idx, err := Build(docs(-1, 0, -minute-1, 1), 1)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(idx.Entries) != 2 {
		t.Fatalf("%d entries, want 2", len(idx.Entries))
	}
	if idx.Entries[0].MinMs != -2*minute || idx.Entries[1].MinMs != -minute {
		t.Fatalf("bad floor: %+v", idx.Entries)
	}
	// An exact bucket boundary belongs to the bucket that starts there.
	idx, err = Build(docs(-minute, 0, -1, 1), 1)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(idx.Entries) != 1 || idx.Entries[0].MinMs != -minute {
		t.Fatalf("exact boundary not floored into [-60000, -1]: %+v", idx.Entries)
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	idx, err := Build(docs(0, 0, minute, 1, 5*minute, 2), 1)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	b, err := idx.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if len(b) != HeaderSize+EntrySize*len(idx.Entries) {
		t.Fatalf("encoded %d bytes, want %d", len(b), HeaderSize+EntrySize*len(idx.Entries))
	}
	got, err := Parse(b)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got.BucketMinutes != idx.BucketMinutes || got.MinMs != idx.MinMs || got.MaxMs != idx.MaxMs {
		t.Fatalf("header mismatch: %+v", got)
	}
	if len(got.Entries) != len(idx.Entries) {
		t.Fatalf("%d entries, want %d", len(got.Entries), len(idx.Entries))
	}
	for i := range got.Entries {
		if got.Entries[i] != idx.Entries[i] {
			t.Fatalf("entry %d = %+v, want %+v", i, got.Entries[i], idx.Entries[i])
		}
	}
}

func TestParseRejectsCorruption(t *testing.T) {
	idx, _ := Build(docs(0, 0), 1)
	b, _ := idx.Marshal()

	t.Run("bad magic", func(t *testing.T) {
		m := append([]byte{}, b...)
		m[0] ^= 0xFF
		if _, err := Parse(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("bad version", func(t *testing.T) {
		m := append([]byte{}, b...)
		m[4] = 9
		if _, err := Parse(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("entry count exceeds payload", func(t *testing.T) {
		m := append([]byte{}, b...)
		m[8] = 0xFF
		m[9] = 0xFF
		if _, err := Parse(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("truncated", func(t *testing.T) {
		if _, err := Parse(b[:HeaderSize+EntrySize-1]); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("short header", func(t *testing.T) {
		if _, err := Parse(b[:10]); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
}

func TestCandidatesNarrowsToIntersectingBuckets(t *testing.T) {
	// 10 minutes, one doc per minute at doc id = minute index.
	var d []Document
	for i := 0; i < 10; i++ {
		d = append(d, Document{TsMs: int64(i) * minute, DocID: uint32(i)})
	}
	idx, err := Build(d, 1)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	// Minutes 3, 4 and 5 are chosen; their doc spans are adjacent (3, 4, 5),
	// so Candidates coalesces them into one range. That is the documented
	// behaviour — MergeSorted and the adjacent-range rule exist so a scan pays
	// one seek instead of three — and the range is still exact here.
	got := idx.Candidates(3*minute, 5*minute)
	if len(got) != 1 {
		t.Fatalf("%d ranges, want 1 covering minutes 3..5: %+v", len(got), got)
	}
	if got[0].First != 3 || got[0].Last != 5 {
		t.Fatalf("range = %+v, want 3..5", got[0])
	}

	// A window that excludes minute 3 must not include doc 3.
	got = idx.Candidates(4*minute, 5*minute)
	if len(got) != 1 || got[0].First != 4 || got[0].Last != 5 {
		t.Fatalf("range = %+v, want 4..5", got)
	}
}

func TestCandidatesMergesAdjacent(t *testing.T) {
	var d []Document
	for i := 0; i < 5; i++ {
		d = append(d, Document{TsMs: int64(i) * minute, DocID: uint32(i)})
	}
	idx, _ := Build(d, 1)
	got := idx.Candidates(0, 4*minute)
	if len(got) != 1 {
		t.Fatalf("%d ranges, want 1 merged range: %+v", len(got), got)
	}
	if got[0].First != 0 || got[0].Last != 4 {
		t.Fatalf("merged range = %+v", got[0])
	}
}

func TestCandidatesOutsideRange(t *testing.T) {
	idx, _ := Build(docs(10*minute, 0, 20*minute, 1), 1)
	if got := idx.Candidates(0, minute); got != nil {
		t.Fatalf("range before all data returned %+v", got)
	}
	if got := idx.Candidates(100*minute, 200*minute); got != nil {
		t.Fatalf("range after all data returned %+v", got)
	}
	if got := idx.Candidates(minute, 0); got != nil {
		t.Fatalf("inverted range returned %+v", got)
	}
}

func TestCandidatesEmptyIndex(t *testing.T) {
	idx, _ := Build(nil, 1)
	if got := idx.Candidates(0, minute); got != nil {
		t.Fatalf("empty index returned %+v", got)
	}
}

// The doc-id span of a bucket may be widened by late events, so candidates is
// allowed to be a superset. This test pins that it is never a subset: an event
// inside the window must always be covered.
func TestCandidatesNeverMissMatchingDoc(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for trial := 0; trial < 200; trial++ {
		n := 1 + rng.Intn(200)
		d := make([]Document, n)
		ts := make([]int64, n)
		for i := range d {
			ts[i] = int64(rng.Intn(60 * 60 * 1000)) // one hour window
			d[i] = Document{TsMs: ts[i], DocID: uint32(i)}
		}
		idx, err := Build(d, 1)
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		lo := int64(rng.Intn(60 * 60 * 1000))
		hi := lo + int64(rng.Intn(5*minute))
		ranges := idx.Candidates(lo, hi)
		covered := func(doc uint32) bool {
			for _, r := range ranges {
				if doc >= r.First && doc <= r.Last {
					return true
				}
			}
			return false
		}
		for i, t0 := range ts {
			if t0 >= lo && t0 <= hi && !covered(uint32(i)) {
				t.Fatalf("trial %d: doc %d at %d missing from candidates %+v", trial, i, t0, ranges)
			}
		}
	}
}
