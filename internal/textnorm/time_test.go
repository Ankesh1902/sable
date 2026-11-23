package textnorm

import (
	"testing"
	"time"
)

func ts(t *testing.T, s, wantLocal string) {
	t.Helper()
	got, ok := ParseTimestamp(s, 2025, time.UTC)
	if !ok {
		t.Fatalf("ParseTimestamp(%q) failed", s)
	}
	want, err := time.Parse(time.RFC3339Nano, wantLocal)
	if err != nil {
		t.Fatalf("bad test expectation %q: %v", wantLocal, err)
	}
	if !got.Equal(want) {
		t.Fatalf("ParseTimestamp(%q) = %s, want %s", s, got.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
	}
}

func TestParseISOVariants(t *testing.T) {
	ts(t, "2025-03-01T00:00:03Z", "2025-03-01T00:00:03Z")
	ts(t, "2025-03-01T00:00:03.114Z", "2025-03-01T00:00:03.114Z")
	ts(t, "2025-03-01T00:00:03+02:00", "2025-02-28T22:00:03Z")
	ts(t, "2025-03-01T00:00:03", "2025-03-01T00:00:03Z")
	ts(t, "2025-03-01 00:00:03", "2025-03-01T00:00:03Z")
	ts(t, "2025-03-01 00:00:03.250", "2025-03-01T00:00:03.25Z")
	ts(t, "2025/03/01 00:00:03", "2025-03-01T00:00:03Z")
}

func TestParseCLF(t *testing.T) {
	ts(t, `10.0.0.1 - - [01/Mar/2025:12:34:56 +0000] "GET / HTTP/1.1" 200`,
		"2025-03-01T12:34:56Z")
	// Non-UTC offset must be honoured, not ignored.
	ts(t, `10.0.0.1 - - [01/Mar/2025:12:34:56 -0700] "GET / HTTP/1.1" 200`,
		"2025-03-01T19:34:56Z")
}

func TestParseSyslogUsesResolvedYearAndZone(t *testing.T) {
	// "%b %e" pads single days with a space; both forms must parse.
	for _, in := range []string{
		"Mar  1 00:00:03 web-01 sshd[1]: accepted",
		"Mar 1 00:00:03 web-01 sshd[1]: accepted",
	} {
		got, ok := ParseTimestamp(in, 2024, time.UTC)
		if !ok {
			t.Fatalf("ParseTimestamp(%q) failed", in)
		}
		want := time.Date(2024, 3, 1, 0, 0, 3, 0, time.UTC)
		if !got.Equal(want) {
			t.Fatalf("ParseTimestamp(%q) = %s, want %s", in, got, want)
		}
	}
}

func TestParseSyslogDefaultsToCurrentYear(t *testing.T) {
	got, ok := ParseTimestamp("Dec 31 23:59:59 host x", 0, time.UTC)
	if !ok {
		t.Fatal("failed")
	}
	if got.Year() != time.Now().UTC().Year() {
		t.Fatalf("year = %d, want %d", got.Year(), time.Now().UTC().Year())
	}
}

func TestParseRespectsLocation(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skip("tzdata unavailable")
	}
	got, ok := ParseTimestamp("2025-03-01 00:00:03", 2025, ny)
	if !ok {
		t.Fatal("failed")
	}
	if want := time.Date(2025, 3, 1, 5, 0, 3, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestParseRejectsNonTimestamps(t *testing.T) {
	for _, in := range []string{
		"",
		"hello world",
		"GET /index.html HTTP/1.1",
		"status=200 bytes=512",
		"9999-99-99T99:99:99Z",
	} {
		if got, ok := ParseTimestamp(in, 2025, time.UTC); ok {
			t.Fatalf("ParseTimestamp(%q) unexpectedly succeeded: %s", in, got)
		}
	}
}

func TestParseDoesNotScanWholeLine(t *testing.T) {
	// A valid timestamp beyond the prefix window must not be found: scanning
	// the whole line would cost a field split per event for no benefit.
	pad := ""
	for i := 0; i < 60; i++ {
		pad += "xxxxxxxx "
	}
	line := pad + "2025-03-01T00:00:03Z"
	if _, ok := ParseTimestamp(line, 2025, time.UTC); ok {
		t.Fatal("timestamp beyond the prefix window was parsed")
	}
}

func TestParseFindsTimestampAfterLeadingFields(t *testing.T) {
	// The CLF case: the timestamp is the fourth field, wrapped in brackets.
	ts(t, `10.0.0.5 - - [01/Mar/2025:00:00:01 +0000] "GET / HTTP/1.1" 200`,
		"2025-03-01T00:00:01Z")
	// A prefixed syslog line, e.g. relayed with the host first.
	got, ok := ParseTimestamp("web-01 Mar  1 00:00:03 sshd[1]: ok", 2024, time.UTC)
	if !ok {
		t.Fatal("failed to find syslog timestamp after a hostname")
	}
	if want := time.Date(2024, 3, 1, 0, 0, 3, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestParseEpochUnits(t *testing.T) {
	want := time.Date(2025, 3, 1, 0, 0, 3, 0, time.UTC)
	target := want.Unix()
	cases := []string{
		itoa(target),           // seconds
		itoa(target * 1000),    // millis
		itoa(target * 1000000), // micros
	}
	for _, in := range cases {
		got, ok := ParseEpoch(in)
		if !ok {
			t.Fatalf("ParseEpoch(%q) failed", in)
		}
		if !got.Equal(want) {
			t.Fatalf("ParseEpoch(%q) = %s, want %s", in, got, want)
		}
	}
}

func TestParseEpochRejectsSmallIDs(t *testing.T) {
	for _, in := range []string{"200", "12345", "999999999"} {
		if got, ok := ParseEpoch(in); ok {
			t.Fatalf("ParseEpoch(%q) interpreted a small number as %s", in, got)
		}
	}
}

func TestParseEpochRejectsAmbiguousLengths(t *testing.T) {
	for _, in := range []string{"12345678901", "123456789012", "12345678901234"} {
		if _, ok := ParseEpoch(in); ok {
			t.Fatalf("ParseEpoch(%q) guessed a unit for an ambiguous length", in)
		}
	}
}

func TestParseEpochRejectsOutOfRange(t *testing.T) {
	// Year 3000 is beyond the 1970..2300 window that guards against IDs.
	if _, ok := ParseEpoch("32503680000"); ok {
		t.Fatal("accepted a far-future epoch")
	}
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
