package textnorm

import (
	"reflect"
	"testing"
)

func TestNormalizeValue(t *testing.T) {
	cases := map[string]string{
		"Web-01":   "web-01",
		"WEB-01":   "web-01",
		"":         "",
		"10.1.2.3": "10.1.2.3",
		"Ünïcøde":  "ünïcøde",
		"ＡＢＣ":      "abc",    // full-width forms fold under NFKC
		"Straße":   "straße", // simple fold does not expand ß
	}
	for in, want := range cases {
		if got := NormalizeValue(in); got != want {
			t.Errorf("NormalizeValue(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNormalizeValueIsIdempotent(t *testing.T) {
	for _, s := range []string{"Web-01", "ＡＢＣ", "Ünïcøde", "x.y-z@a/b_c"} {
		once := NormalizeValue(s)
		twice := NormalizeValue(once)
		if once != twice {
			t.Errorf("not idempotent for %q: %q -> %q", s, once, twice)
		}
	}
}

func TestTokenizeStandard(t *testing.T) {
	got, trunc := Standard.Tokenize(`10.0.0.5 - - [01/Mar/2025:00:00:01 +0000] "GET /api/v1/items HTTP/1.1" 200 512`)
	// Spec §4.1: split on non-alphanumerics except `_ . - @ /`, all kept inside
	// a token. So "01/Mar/2025" is one token, as is "/api/v1/items".
	want := []string{
		"10.0.0.5",
		"01/mar/2025", "00", "00", "01", "0000",
		"get", "/api/v1/items", "http/1.1", "200", "512",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tokens:\n got %q\nwant %q", got, want)
	}
	if trunc {
		t.Fatal("unexpected truncation")
	}
}

func TestTokenizeDropsSingleRunes(t *testing.T) {
	got, _ := Standard.Tokenize("a bb ccc d")
	if want := []string{"bb", "ccc"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTokenizeKeepsSingleRunesWhenConfigured(t *testing.T) {
	tk := Tokenizer{MinRunes: 1, MaxBytes: 128}
	got, _ := tk.Tokenize("a bb c")
	if want := []string{"a", "bb", "c"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTokenizeDropsSeparators(t *testing.T) {
	got, _ := Standard.Tokenize("foo,bar;baz(qux)!")
	want := []string{"foo", "bar", "baz", "qux"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTokenizeLowercases(t *testing.T) {
	got, _ := Standard.Tokenize("GET /API/Items")
	want := []string{"get", "/api/items"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTokenizeUnicodeFoldsFirst(t *testing.T) {
	// NFKC turns the ligature into "fi"; the token must then match "file".
	got, _ := Standard.Tokenize("ﬁle")
	if want := []string{"file"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTokenizeTruncatesAndFlags(t *testing.T) {
	long := ""
	for i := 0; i < 300; i++ {
		long += "a"
	}
	tk := Tokenizer{MinRunes: 2, MaxBytes: 128}
	got, trunc := tk.Tokenize(long)
	if !trunc {
		t.Fatal("a 300-byte token was not flagged as truncated")
	}
	if len(got) != 1 || len(got[0]) != 128 {
		t.Fatalf("got %d tokens of lengths %v, want one of 128", len(got), lengths(got))
	}
}

func TestTruncationCutsOnRuneBoundary(t *testing.T) {
	// Three bytes per rune; a 128-byte cap must not split a rune.
	word := ""
	for i := 0; i < 100; i++ {
		word += "日"
	}
	tk := Tokenizer{MinRunes: 1, MaxBytes: 128}
	got, trunc := tk.Tokenize(word)
	if !trunc {
		t.Fatal("not flagged as truncated")
	}
	if len(got[0]) > 128 {
		t.Fatalf("token is %d bytes, over the 128-byte cap", len(got[0]))
	}
	for i, r := range got[0] {
		if r == '\uFFFD' {
			t.Fatalf("rune boundary split at byte %d", i)
		}
	}
}

func TestTokenizeEmpty(t *testing.T) {
	got, trunc := Standard.Tokenize("")
	if len(got) != 0 || trunc {
		t.Fatalf("empty string produced %q trunc=%v", got, trunc)
	}
}

func TestTokenizeHandlesPathologicalInput(t *testing.T) {
	// A single 10 MB run with no separators must not buffer the whole thing.
	long := make([]byte, 10<<20)
	for i := range long {
		long[i] = 'a'
	}
	got, trunc := Standard.Tokenize(string(long))
	if !trunc {
		t.Fatal("expected truncation flag")
	}
	if len(got) == 0 {
		t.Fatal("no tokens produced")
	}
	for _, tok := range got {
		if len(tok) > 128 {
			t.Fatalf("token of %d bytes exceeds cap", len(tok))
		}
	}
}

func TestTermKeySeparatesFieldAndValue(t *testing.T) {
	// "a\x1fb" must not collide with field "a\x1fb", value "" or any other
	// split, because the separator is not a legal normalized field name.
	k1 := TermKey("status", "404")
	k2 := TermKey("status", "404 ")
	// Trailing space is a token separator, but NormalizeValue only folds case:
	// the two values stay distinct, which is the point of exact-term storage.
	if k1 == k2 {
		t.Fatal("values differing by a space collided")
	}
	if k1 != "status\x1f404" {
		t.Fatalf("key = %q", k1)
	}
}

func TestTermKeyCaseFoldsValue(t *testing.T) {
	if TermKey("host", "WEB-01") != TermKey("host", "web-01") {
		t.Fatal("case variants of a value produced different keys")
	}
}

func TestRawTermKeyCannotCollideWithFieldKey(t *testing.T) {
	raw := RawTermKey("host")
	field := TermKey("host", "")
	if raw == field {
		t.Fatalf("raw term %q collided with field term %q", raw, field)
	}
	if raw[0] != 0x01 {
		t.Fatalf("raw key prefix = %#x", raw[0])
	}
}

func lengths(ss []string) []int {
	out := make([]int, len(ss))
	for i, s := range ss {
		out[i] = len(s)
	}
	return out
}

func BenchmarkTokenize(b *testing.B) {
	line := `10.0.0.5 - - [01/Mar/2025:00:00:01 +0000] "GET /api/v1/items?page=2 HTTP/1.1" 200 512 "-" "Mozilla/5.0"`
	b.SetBytes(int64(len(line)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = Standard.Tokenize(line)
	}
}
