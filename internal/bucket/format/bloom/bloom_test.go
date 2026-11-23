package bloom

import (
	"errors"
	"fmt"
	"testing"
)

func TestNoFalseNegatives(t *testing.T) {
	// The whole point: every term that was added must be reported present in
	// its own block. A false negative loses data silently.
	f := NewWithDocs(DefaultParams(), 100_000)
	terms := make([][]byte, 0, 5000)
	for i := 0; i < 5000; i++ {
		term := []byte(fmt.Sprintf("term-%d", i))
		terms = append(terms, term)
		f.Add(term, uint32(i))
	}
	for i, term := range terms {
		if !f.MayContain(term, uint32(i)) {
			t.Fatalf("added term %q missing from block of doc %d", term, i)
		}
	}
}

func TestFalsePositiveRateIsLow(t *testing.T) {
	const n = 200_000
	f := NewWithDocs(DefaultParams(), n)
	for i := 0; i < n; i++ {
		f.Add([]byte(fmt.Sprintf("present-%d", i)), uint32(i))
	}
	// One block holds 8192 docs; probe with terms that were never added.
	fp := 0
	const probes = 50_000
	for i := 0; i < probes; i++ {
		if f.MayContain([]byte(fmt.Sprintf("absent-%d", i)), 0) {
			fp++
		}
	}
	rate := float64(fp) / probes
	if rate > 0.01 {
		t.Fatalf("false-positive rate %.4f exceeds 1%%", rate)
	}
}

func TestAbsentTermIsDefinitelyAbsentInEmptyFilter(t *testing.T) {
	f := New(DefaultParams())
	if f.MayContain([]byte("anything"), 0) {
		t.Fatal("empty filter claimed to contain a term")
	}
}

func TestDocsBeyondLastBlock(t *testing.T) {
	f := NewWithDocs(DefaultParams(), 10)
	f.Add([]byte("only"), 0)
	if f.MayContain([]byte("only"), 100_000) {
		t.Fatal("doc id beyond the filter's blocks reported present")
	}
}

func TestMarshalParseRoundTrip(t *testing.T) {
	f := NewWithDocs(DefaultParams(), 20_000)
	present := make(map[uint32][]byte)
	for i := uint32(0); i < 20_000; i++ {
		term := []byte(fmt.Sprintf("t%d", i))
		present[i] = term
		f.Add(term, i)
	}
	raw, err := f.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	r, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if r.NumBlocks() != uint64(f.NumBlocks()) {
		t.Fatalf("%d blocks, want %d", r.NumBlocks(), f.NumBlocks())
	}
	for doc, term := range present {
		if !r.MayContain(term, doc) {
			t.Fatalf("term %q missing after round trip (doc %d)", term, doc)
		}
	}
}

func TestParseRejectsCorruption(t *testing.T) {
	f := NewWithDocs(DefaultParams(), 100)
	f.Add([]byte("x"), 0)
	raw, err := f.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	t.Run("short", func(t *testing.T) {
		if _, err := Parse(raw[:20]); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("bad magic", func(t *testing.T) {
		m := append([]byte{}, raw...)
		m[0] ^= 0xFF
		if _, err := Parse(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("zero k", func(t *testing.T) {
		m := append([]byte{}, raw...)
		m[24], m[25], m[26], m[27] = 0, 0, 0, 0
		if _, err := Parse(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("huge block count", func(t *testing.T) {
		m := append([]byte{}, raw...)
		m[8], m[9], m[10], m[11] = 0xFF, 0xFF, 0xFF, 0xFF
		if _, err := Parse(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("bits not multiple of 64", func(t *testing.T) {
		m := append([]byte{}, raw...)
		m[16] = 3
		if _, err := Parse(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
}

func TestSingleByteCorruptionNeverPanics(t *testing.T) {
	f := NewWithDocs(DefaultParams(), 5000)
	for i := uint32(0); i < 5000; i++ {
		f.Add([]byte(fmt.Sprintf("t%d", i)), i)
	}
	raw, err := f.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	for i := 0; i < len(raw); i++ {
		m := append([]byte{}, raw...)
		m[i] ^= 0xFF
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic at byte %d: %v", i, r)
				}
			}()
			if r, err := Parse(m); err == nil {
				_ = r.MayContain([]byte("t1"), 1)
			}
		}()
	}
}

func TestParamsReportedForManifest(t *testing.T) {
	f := NewWithDocs(DefaultParams(), 8192)
	raw, _ := f.Marshal()
	r, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	p := r.Params()
	if p.K != DefaultK || p.BlockDocs != DefaultBlockDocs {
		t.Fatalf("params = %+v", p)
	}
	if p.BitsPerKey != DefaultBitsPerKey {
		t.Fatalf("bits per key = %d, want %d", p.BitsPerKey, DefaultBitsPerKey)
	}
}
