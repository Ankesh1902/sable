package textnorm

import (
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Timestamp extraction. The indexer needs an event time for every event, and
// the value decides which bucket and which time.idx range the event lands in.
// A parser that is merely "close enough" produces buckets that look correct and
// queries that silently miss data, so each layout here is pinned by a test with
// a real line of that format.

// TimeLayouts lists the layouts tried in order. Order matters: the first match
// wins, so more specific layouts must precede prefixes of themselves (RFC3339
// with nanos before RFC3339, datetime with offset before without).
//
// Go's reference time is 2006-01-02T15:04:05Z07:00; the layouts below are all
// anchored to that.
var TimeLayouts = []string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02T15:04:05.999999",
	"2006-01-02T15:04:05",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02 15:04:05.999999",
	"2006-01-02 15:04:05",
	"2006/01/02 15:04:05",
	"02/Jan/2006:15:04:05 -0700", // Apache / CLF
	"02-Jan-2006 15:04:05",
	"2006-01-02",
	"Jan _2 15:04:05", // BSD syslog, no year, no zone
	"Jan 2 15:04:05",
}

// headWindow bounds how much of a line is inspected. Real log lines put the
// timestamp in the first few fields; scanning a 1 MB line for a date would cost
// more than the rest of the event's processing.
const headWindow = 96

// maxFields is how many whitespace-separated fields of the head are tried as a
// candidate start. Log lines put the timestamp early, and a longer search would
// start matching numbers that are not timestamps.
const maxFields = 6

// maxJoin is the longest run of fields a single timestamp can occupy:
// "01/Mar/2025:12:34:56 +0000" is two, "Mar 1 00:00:03" is three.
const maxJoin = 3

// ParseTimestamp extracts an event time from the head of an event.
//
// resolvedYear and loc supply the missing pieces of formats that omit them:
// BSD syslog has no year and no zone, so the indexer passes the year it observed
// at ingest and the host's configured zone. A zero resolvedYear means the
// current year in loc.
//
// It returns the parsed time and true, or the zero time and false. Callers fall
// back to index time, which is what a reader of the warehouse expects when the
// format genuinely carries no timestamp.
func ParseTimestamp(s string, resolvedYear int, loc *time.Location) (time.Time, bool) {
	if loc == nil {
		loc = time.UTC
	}
	head := safeHead(s, headWindow)
	fields := strings.Fields(head)
	if len(fields) == 0 {
		return time.Time{}, false
	}
	if len(fields) > maxFields {
		fields = fields[:maxFields]
	}

	for i := 0; i < len(fields); i++ {
		// A timestamp starts with a digit (ISO, CLF, epoch) or a month
		// abbreviation (syslog). Skipping other fields avoids running 14
		// layout parses against a hostname.
		cand, ok := timestampField(fields[i])
		if !ok {
			continue
		}
		// Try the longest run of fields first. A date-only layout such as
		// "2006-01-02" is a prefix of "2006-01-02 15:04:05", so a shortest-
		// first search matches the date and silently drops the time. Most
		// specific first is the only order that keeps seconds.
		for n := maxJoin; n >= 1; n-- {
			if i+n > len(fields) {
				continue
			}
			joined := cand
			if n > 1 {
				joined = cand + " " + strings.Join(fields[i+1:i+n], " ")
			}
			if t, ok := tryLayouts(joined, resolvedYear, loc); ok {
				return t, true
			}
		}
	}
	return time.Time{}, false
}

// timestampField strips the punctuation that wraps a timestamp in real logs
// ("[" in CLF, quotes in JSON) and reports whether the field could begin one.
func timestampField(field string) (string, bool) {
	field = strings.TrimLeft(field, "[(\"")
	if field == "" {
		return "", false
	}
	c := field[0]
	if c >= '0' && c <= '9' {
		return field, true
	}
	if c >= 'A' && c <= 'Z' && len(field) >= 3 {
		switch field[:3] {
		case "Jan", "Feb", "Mar", "Apr", "May", "Jun",
			"Jul", "Aug", "Sep", "Oct", "Nov", "Dec":
			return field, true
		}
	}
	return "", false
}

func tryLayouts(cand string, resolvedYear int, loc *time.Location) (time.Time, bool) {
	// CLF wraps the timestamp in brackets; JSON logs often wrap it in quotes.
	cand = strings.TrimSpace(cand)
	cand = strings.Trim(cand, "[](),\"")
	cand = strings.TrimSpace(cand)
	if cand == "" {
		return time.Time{}, false
	}
	for _, layout := range TimeLayouts {
		if strings.Contains(layout, "Jan _2") || strings.Contains(layout, "Jan 2") {
			if t, err := parseSyslog(cand, resolvedYear, loc); err == nil {
				return t.UTC(), true
			}
			continue
		}
		t, err := time.ParseInLocation(layout, cand, loc)
		if err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// parseSyslog parses "%b %e %H:%M:%S" with the missing year supplied.
func parseSyslog(s string, resolvedYear int, loc *time.Location) (time.Time, error) {
	t, err := time.ParseInLocation("Jan _2 15:04:05", s, loc)
	if err != nil {
		t, err = time.ParseInLocation("Jan 2 15:04:05", s, loc)
		if err != nil {
			return time.Time{}, err
		}
	}
	year := resolvedYear
	if year == 0 {
		year = time.Now().In(loc).Year()
	}
	return time.Date(year, t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), 0, loc), nil
}

// safeHead returns the first n bytes of s without splitting a UTF-8 rune.
func safeHead(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// ParseEpoch interprets a bare integer as an epoch timestamp. Log lines often
// prefix a millisecond count (JSON logs, Kubernetes) with no separators, and
// those get missed by layout parsing.
//
// The unit is inferred from digit count: 10 ~ seconds, 13 ~ millis, 16 ~ micros,
// 19 ~ nanos. Other lengths are ambiguous and are rejected rather than guessed.
// Values outside 1970..2300 are rejected so a status code or an id is not
// mistaken for a timestamp.
func ParseEpoch(digits string) (time.Time, bool) {
	if len(digits) < 10 || len(digits) > 19 {
		return time.Time{}, false
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n <= 0 {
		return time.Time{}, false
	}
	var t time.Time
	switch len(digits) {
	case 10:
		t = time.Unix(n, 0)
	case 13:
		t = time.UnixMilli(n)
	case 16:
		t = time.UnixMicro(n)
	case 19:
		t = time.Unix(0, n)
	default:
		return time.Time{}, false
	}
	const lo = 0           // 1970-01-01
	const hi = 10413792000 // 2300-01-01
	if t.Unix() < lo || t.Unix() > hi {
		return time.Time{}, false
	}
	return t.UTC(), true
}
