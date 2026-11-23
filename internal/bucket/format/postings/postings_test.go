package postings

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

func buildSample(t *testing.T) (*Dictionary, *Postings, map[string][]uint32) {
	t.Helper()
	b := NewBuilder()
	want := map[string][]uint32{
		"\x01nginx":      {0, 1, 2, 3, 4},
		"\x01status":     {0, 2, 4},
		"status\x1f200":  {0, 1, 2, 3, 4, 5, 6, 7},
		"host\x1fweb-01": {0, 2, 4, 6},
	}
	for key, docs := range want {
		for _, d := range docs {
			b.Set([]byte(key), d)
		}
	}
	dict, postRaw, err := b.Seal(100)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	p, err := OpenPostings(postRaw)
	if err != nil {
		t.Fatalf("OpenPostings: %v", err)
	}
	return dict, p, want
}

func TestSealLookupAndList(t *testing.T) {
	dict, p, want := buildSample(t)
	if dict.TermCount() != uint64(len(want)) {
		t.Fatalf("%d terms, want %d", dict.TermCount(), len(want))
	}
	for key, wantDocs := range want {
		term, ok, err := dict.Lookup([]byte(key))
		if err != nil {
			t.Fatalf("Lookup(%q): %v", key, err)
		}
		if !ok {
			t.Fatalf("term %q missing", key)
		}
		if term.DocFreq != uint32(len(wantDocs)) {
			t.Fatalf("term %q doc_freq = %d, want %d", key, term.DocFreq, len(wantDocs))
		}
		got, err := p.List(term)
		if err != nil {
			t.Fatalf("List(%q): %v", key, err)
		}
		if !equal(got, wantDocs) {
			t.Fatalf("postings for %q = %v, want %v", key, got, wantDocs)
		}
	}
}

func TestLookupMiss(t *testing.T) {
	dict, _, _ := buildSample(t)
	for _, key := range []string{"absent", "\x01zzz", "host\x1fweb-99", ""} {
		if _, ok, err := dict.Lookup([]byte(key)); err != nil || ok {
			t.Fatalf("Lookup(%q) = ok=%v err=%v, want absent", key, ok, err)
		}
	}
}

func TestLookupAtBlockBoundaries(t *testing.T) {
	// Force many dictionary blocks by adding enough terms.
	b := NewBuilder()
	for i := 0; i < 20_000; i++ {
		b.Set([]byte(fmt.Sprintf("k%06d", i)), 0)
	}
	dict, postRaw, err := b.Seal(1)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if len(dict.blocks) < 2 {
		t.Fatalf("only %d dictionary blocks; test needs several", len(dict.blocks))
	}
	p, err := OpenPostings(postRaw)
	if err != nil {
		t.Fatalf("OpenPostings: %v", err)
	}
	for _, i := range []int{0, 1, 4999, 5000, 19999} {
		key := fmt.Sprintf("k%06d", i)
		term, ok, err := dict.Lookup([]byte(key))
		if err != nil || !ok {
			t.Fatalf("Lookup(%q) = ok=%v err=%v", key, ok, err)
		}
		docs, err := p.List(term)
		if err != nil {
			t.Fatalf("List(%q): %v", key, err)
		}
		if !equal(docs, []uint32{0}) {
			t.Fatalf("postings for %q = %v", key, docs)
		}
	}
}

func TestIterateCoversEveryTermInOrder(t *testing.T) {
	dict, _, want := buildSample(t)
	var keys []string
	err := dict.Iterate(func(term Term) error {
		keys = append(keys, string(term.Key))
		return nil
	})
	if err != nil {
		t.Fatalf("Iterate: %v", err)
	}
	if len(keys) != len(want) {
		t.Fatalf("%d terms, want %d", len(keys), len(want))
	}
	for i := 1; i < len(keys); i++ {
		if keys[i-1] >= keys[i] {
			t.Fatalf("terms out of order at %d: %q then %q", i, keys[i-1], keys[i])
		}
	}
}

func TestDuplicateDocsAreDeduped(t *testing.T) {
	// At-least-once delivery can add the same (term, doc) twice.
	b := NewBuilder()
	b.Set([]byte("k"), 1)
	b.Set([]byte("k"), 1)
	b.Set([]byte("k"), 2)
	dict, postRaw, err := b.Seal(10)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	term, ok, _ := dict.Lookup([]byte("k"))
	if !ok {
		t.Fatal("term missing")
	}
	if term.DocFreq != 2 {
		t.Fatalf("doc_freq = %d, want 2", term.DocFreq)
	}
	p, _ := OpenPostings(postRaw)
	docs, err := p.List(term)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if !equal(docs, []uint32{1, 2}) {
		t.Fatalf("postings = %v", docs)
	}
}

func TestCardinalityGuardFlagsVeryCommonTerms(t *testing.T) {
	b := NewBuilder()
	// A term in every one of 1000 docs is 100% > 30%, so the planner will skip
	// it in favour of a scan — but it must remain in the index. Dropping it
	// here would make any query path that ignored the guard silently wrong.
	for d := uint32(0); d < 1000; d++ {
		b.Set([]byte("common"), d)
	}
	b.Set([]byte("rare"), 5)
	dict, postRaw, err := b.Seal(1000)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	common, ok, err := dict.Lookup([]byte("common"))
	if err != nil {
		t.Fatalf("Lookup(common): %v", err)
	}
	if !ok {
		t.Fatal("a high-cardinality term was removed from the dictionary")
	}
	if common.DocFreq != 1000 {
		t.Fatalf("common doc_freq = %d, want 1000 so the planner can see it exceeds the cutoff",
			common.DocFreq)
	}
	if _, ok, _ := dict.Lookup([]byte("rare")); !ok {
		t.Fatal("rare term is missing")
	}
	if got := dict.HighCardinalityKeys(); got != 1 {
		t.Fatalf("high-cardinality keys = %d, want 1", got)
	}
	// The postings for the common term must still be readable, since a planner
	// that decides a scan is not cheaper needs them.
	p, err := OpenPostings(postRaw)
	if err != nil {
		t.Fatalf("OpenPostings: %v", err)
	}
	docs, err := p.List(common)
	if err != nil {
		t.Fatalf("List(common): %v", err)
	}
	if len(docs) != 1000 {
		t.Fatalf("common postings = %d docs, want 1000", len(docs))
	}
}

func TestCardinalityGuardSkippedForTinyBuckets(t *testing.T) {
	// Without the guard, every term in a 10-doc bucket is dropped and the
	// index becomes useless.
	b := NewBuilder()
	for d := uint32(0); d < 10; d++ {
		b.Set([]byte("present"), d)
	}
	dict, _, err := b.Seal(10)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, ok, _ := dict.Lookup([]byte("present")); !ok {
		t.Fatal("term from a tiny bucket was dropped by the cardinality guard")
	}
}

func TestMultiBlockPostings(t *testing.T) {
	b := NewBuilder()
	var docs []uint32
	for d := uint32(0); d < 1000; d += 3 {
		docs = append(docs, d)
		b.Set([]byte("sparse"), d)
	}
	dict, postRaw, err := b.Seal(1000)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	p, _ := OpenPostings(postRaw)
	term, _, _ := dict.Lookup([]byte("sparse"))
	got, err := p.List(term)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if !equal(got, docs) {
		t.Fatalf("got %d docs, want %d", len(got), len(docs))
	}
}

func TestOpenRejectsCorruption(t *testing.T) {
	_, postRaw, err := buildSample2()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	t.Run("short", func(t *testing.T) {
		if _, err := OpenPostings(postRaw[:8]); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("bad magic", func(t *testing.T) {
		m := append([]byte{}, postRaw...)
		m[0] ^= 0xFF
		if _, err := OpenPostings(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
}

func buildSample2() (*Dictionary, []byte, error) {
	b := NewBuilder()
	b.Set([]byte("a"), 0)
	return b.Seal(1)
}

func TestOpenDictionaryRejectsCorruption(t *testing.T) {
	dict, _, err := buildSample2()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	raw := dict.raw
	t.Run("short", func(t *testing.T) {
		if _, err := OpenDictionary(raw[:16]); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("bad magic", func(t *testing.T) {
		m := append([]byte{}, raw...)
		m[0] ^= 0xFF
		if _, err := OpenDictionary(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
	t.Run("index offset out of range", func(t *testing.T) {
		m := append([]byte{}, raw...)
		m[24], m[25], m[26], m[27] = 0xFF, 0xFF, 0xFF, 0xFF
		if _, err := OpenDictionary(m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("want ErrInvalid, got %v", err)
		}
	})
}

func TestDictionaryCorruptionNeverPanics(t *testing.T) {
	b := NewBuilder()
	for i := 0; i < 500; i++ {
		b.Set([]byte(fmt.Sprintf("term-%04d", i)), uint32(i))
	}
	dict, _, err := b.Seal(1000)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	raw := dict.raw
	rng := rand.New(rand.NewSource(3))
	for i := 0; i < 5000; i++ {
		m := append([]byte{}, raw...)
		for f := 1 + rng.Intn(3); f > 0; f-- {
			m[rng.Intn(len(m))] ^= byte(1 << rng.Intn(8))
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic on corrupt dictionary: %v", r)
				}
			}()
			d, err := OpenDictionary(m)
			if err == nil {
				_, _, _ = d.Lookup([]byte("term-0100"))
			}
		}()
	}
}

func TestPostingsCorruptionNeverPanics(t *testing.T) {
	b := NewBuilder()
	for d := uint32(0); d < 2000; d += 2 {
		b.Set([]byte("k"), d)
	}
	dict, postRaw, err := b.Seal(2000)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	term, _, _ := dict.Lookup([]byte("k"))
	rng := rand.New(rand.NewSource(5))
	for i := 0; i < 5000; i++ {
		m := append([]byte{}, postRaw...)
		for f := 1 + rng.Intn(3); f > 0; f-- {
			m[rng.Intn(len(m))] ^= byte(1 << rng.Intn(8))
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic on corrupt postings: %v", r)
				}
			}()
			p, err := OpenPostings(m)
			if err != nil {
				return
			}
			t2 := term
			if uint64(t2.PostingsOff)+uint64(t2.PostingsLen) <= uint64(len(m)) {
				_, _ = p.List(t2)
			}
		}()
	}
}

func TestIntersect(t *testing.T) {
	cases := []struct {
		a, b, want []uint32
	}{
		{nil, nil, nil},
		{[]uint32{1, 2, 3}, nil, nil},
		{[]uint32{1, 2, 3}, []uint32{2, 3, 4}, []uint32{2, 3}},
		{[]uint32{1, 5, 9}, []uint32{1, 5, 9}, []uint32{1, 5, 9}},
		{[]uint32{1, 2}, []uint32{3, 4}, nil},
	}
	for i, tc := range cases {
		if got := Intersect(tc.a, tc.b); !equal(got, tc.want) {
			t.Fatalf("case %d: Intersect(%v, %v) = %v, want %v", i, tc.a, tc.b, got, tc.want)
		}
	}
}

func TestUnion(t *testing.T) {
	got := Union([]uint32{1, 3, 5}, []uint32{2, 3, 6})
	want := []uint32{1, 2, 3, 5, 6}
	if !equal(got, want) {
		t.Fatalf("Union = %v, want %v", got, want)
	}
}

func TestComplement(t *testing.T) {
	got := Complement([]uint32{1, 4}, 6)
	want := []uint32{0, 2, 3, 5}
	if !equal(got, want) {
		t.Fatalf("Complement = %v, want %v", got, want)
	}
	if got := Complement(nil, 3); !equal(got, []uint32{0, 1, 2}) {
		t.Fatalf("Complement(nil, 3) = %v", got)
	}
	if got := Complement([]uint32{0, 1, 2}, 3); len(got) != 0 {
		t.Fatalf("Complement of the whole range = %v", got)
	}
}

func TestSetOperationsRandomized(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	for trial := 0; trial < 200; trial++ {
		a := randomSorted(rng, 50)
		b := randomSorted(rng, 50)
		if got, want := Intersect(a, b), naiveIntersect(a, b); !equal(got, want) {
			t.Fatalf("Intersect mismatch: %v vs %v", got, want)
		}
		if got, want := Union(a, b), naiveUnion(a, b); !equal(got, want) {
			t.Fatalf("Union mismatch: %v vs %v", got, want)
		}
	}
}

func randomSorted(rng *rand.Rand, n int) []uint32 {
	set := make(map[uint32]struct{})
	for len(set) < n {
		set[rng.Uint32()%500] = struct{}{}
	}
	out := make([]uint32, 0, len(set))
	for v := range set {
		out = append(out, v)
	}
	sortSlice(out)
	return out
}

func sortSlice(s []uint32) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func naiveIntersect(a, b []uint32) []uint32 {
	set := make(map[uint32]struct{}, len(b))
	for _, v := range b {
		set[v] = struct{}{}
	}
	var out []uint32
	for _, v := range a {
		if _, ok := set[v]; ok {
			out = append(out, v)
		}
	}
	return out
}

func naiveUnion(a, b []uint32) []uint32 {
	set := make(map[uint32]struct{}, len(a)+len(b))
	for _, v := range a {
		set[v] = struct{}{}
	}
	for _, v := range b {
		set[v] = struct{}{}
	}
	out := make([]uint32, 0, len(set))
	for v := range set {
		out = append(out, v)
	}
	sortSlice(out)
	return out
}

func equal(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestDictionaryRawBytesAreCanonicalSorted(t *testing.T) {
	b := NewBuilder()
	// Insert in non-sorted order; the dictionary must sort.
	for _, k := range []string{"zeta", "alpha", "mid"} {
		b.Set([]byte(k), 0)
	}
	dict, _, err := b.Seal(1)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	var keys []string
	if err := dict.Iterate(func(t Term) error {
		keys = append(keys, string(t.Key))
		return nil
	}); err != nil {
		t.Fatalf("Iterate: %v", err)
	}
	want := []string{"alpha", "mid", "zeta"}
	if len(keys) != 3 || keys[0] != want[0] || keys[1] != want[1] || keys[2] != want[2] {
		t.Fatalf("keys = %v, want %v", keys, want)
	}
	if !bytes.Equal(dict.blocks[0].firstKey, []byte("alpha")) {
		t.Fatalf("first block key = %q", dict.blocks[0].firstKey)
	}
}
