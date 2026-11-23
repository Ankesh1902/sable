// Package textnorm is the single source of truth for term normalization.
//
// The indexer and the query planner both call this package, which is the only
// way to keep "what the index contains" and "what the query asks for" identical.
// Any change that alters output must bump Version: the manifest records the
// version used at index time (see docs/phase1/02-storage-format.md §12), and a
// planner seeing a mismatch must refuse to trust postings and fall back to a
// _raw scan.
package textnorm

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// Version is the normalization contract version. Bump on any behavioural change.
const Version = 1

// FieldRawPrefix marks a term extracted from event text rather than from a
// field. It is a byte that cannot appear in a field name, so the two namespaces
// can never collide in terms.dict.
const FieldRawPrefix = "\x01"

// FieldSep separates field name from value in a field term key. Unit
// separator, again impossible in a normalized field name.
const FieldSep = "\x1f"

// Tokenizer splits text for the inverted index.
//
// The zero value is not usable; construct with Standard or Default for a
// sourcetype. MinRunes implements the "drop tokens of length 1" rule;
// MaxBytes caps storage per token.
type Tokenizer struct {
	MinRunes int
	MaxBytes int
}

// Standard is the default tokenizer: drop single-character tokens, cap a token
// at 128 bytes.
var Standard = Tokenizer{MinRunes: 2, MaxBytes: 128}

// Truncated reports that at least one token exceeded MaxBytes and was stored
// shortened. Search must not treat a truncated term as exact.
type Truncation struct {
	Truncated bool
}

// isTokenRune mirrors the "standard" tokenizer in the spec: alphanumerics plus
// the punctuation that appears inside meaningful log tokens (host names, IPs,
// paths, emails).
func isTokenRune(r rune) bool {
	if r < utf8.RuneSelf {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return true
		}
		switch r {
		case '_', '.', '-', '@', '/':
			return true
		}
		return false
	}
	return unicode.IsLetter(r) || unicode.IsDigit(r)
}

// NormalizeValue canonicalizes a field value for exact-term storage: NFKC, then
// simple case folding. No splitting, so "Web-01" and "web-01" meet at the same
// key while remaining distinct from the tokens of a longer string.
func NormalizeValue(s string) string {
	if isASCII(s) {
		return asciiLower(s)
	}
	return strings.Map(unicode.ToLower, norm.NFKC.String(s))
}

// Tokenize splits s into normalized tokens and reports whether any token was
// truncated to MaxBytes.
func (t Tokenizer) Tokenize(s string) ([]string, bool) {
	if t.MaxBytes <= 0 {
		t.MaxBytes = Standard.MaxBytes
	}
	if t.MinRunes <= 0 {
		t.MinRunes = Standard.MinRunes
	}

	// NFKC first: it can change rune counts and even introduce separators
	// (e.g. U+00BD -> "1/2"), so splitting before normalizing would produce
	// tokens that differ from what the query planner sees.
	s = norm.NFKC.String(s)

	out := make([]string, 0, 16)
	truncated := false
	var b strings.Builder

	flush := func() {
		if b.Len() == 0 {
			return
		}
		tok := b.String()
		b.Reset()
		if utf8.RuneCountInString(tok) < t.MinRunes {
			return
		}
		if len(tok) > t.MaxBytes {
			tok = truncateBytes(tok, t.MaxBytes)
			truncated = true
		}
		out = append(out, asciiLower(tok))
	}

	for _, r := range s {
		if isTokenRune(r) {
			b.WriteRune(r)
			// Guard against unbounded growth on adversarial input (a
			// 100 MB "token" would otherwise be buffered in full).
			if b.Len() > 4*t.MaxBytes {
				flush()
			}
			continue
		}
		flush()
	}
	flush()
	return out, truncated
}

// TermKey builds the dictionary key for a field/value pair. Values are
// normalized with NormalizeValue; the caller must pass the raw value.
func TermKey(field, value string) string {
	return field + FieldSep + NormalizeValue(value)
}

// RawTermKey builds the dictionary key for a token taken from _raw text. The
// token must already be lowercased by Tokenize.
func RawTermKey(token string) string {
	return FieldRawPrefix + token
}

func truncateBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	// Cut on a rune boundary so the stored term is valid UTF-8.
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// asciiLower avoids the allocation and Unicode tables for the common case.
// Log tokens are overwhelmingly ASCII.
func asciiLower(s string) string {
	hasUpper := false
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return s
	}
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}
