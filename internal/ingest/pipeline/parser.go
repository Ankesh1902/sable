package pipeline

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sable-oss/sable/internal/textnorm"
)

// Event is one indexed event, after framing, timestamp extraction, transforms
// and field extraction. It is the pipeline's output and the writer's input.
type Event struct {
	// TimeMs is _time, UTC milliseconds. Zero means the line carried no
	// timestamp and ingest time was used instead (parsed=false in the stats).
	TimeMs int64
	// IndexTimeMs is when the indexer accepted the event. It is always set,
	// even when TimeMs came from the text.
	IndexTimeMs int64
	Host        string
	Source      string
	Sourcetype  string
	Raw         []byte
	// Fields are the extracted indexed fields, already in declaration order.
	Fields []Field
	// Truncated records that Raw was shortened to Limits.MaxEventBytes.
	Truncated bool
}

// Field is one extracted indexed field value. A Field with Present=false is
// omitted from the column but still occupies a slot in Events' field layout,
// which is what lets a column reader tell "missing" from "empty string" (§5.4).
type Field struct {
	Name    string
	Value   string
	Present bool
}

// Get returns the value of a field by name.
func (e *Event) Get(name string) (string, bool) {
	for _, f := range e.Fields {
		if f.Name == name && f.Present {
			return f.Value, true
		}
	}
	return "", false
}

// Stats summarises what a Run did. It exists so the ingest path can emit one
// sable:ingest event per batch without re-counting the events.
type Stats struct {
	Events       int
	Bytes        int64
	Truncated    int
	TimeFromLine int
	TimeFromNow  int
	Fields       int
	Transformed  int
}

// Add accumulates o into s.
func (s *Stats) Add(o Stats) {
	s.Events += o.Events
	s.Bytes += o.Bytes
	s.Truncated += o.Truncated
	s.TimeFromLine += o.TimeFromLine
	s.TimeFromNow += o.TimeFromNow
	s.Fields += o.Fields
	s.Transformed += o.Transformed
}

// Ingest is one line or record as the forwarder delivered it, plus the metadata
// the gateway routed it with. Event time is usually absent: extracting it is the
// pipeline's job, and doing it here rather than in the forwarder keeps the
// timestamp rules in one place.
type Ingest struct {
	TimeMs     int64 // 0 if the source did not supply one
	Host       string
	Source     string
	Sourcetype string
	Raw        []byte
}

// Processor applies a ConfigSet to a stream of input events. It is stateless
// apart from the clock, so any number of goroutines may share one.
type Processor struct {
	cfg  *ConfigSet
	now  func() time.Time
	year int // resolved year for year-less timestamps; 0 means use clock year
}

// NewProcessor builds a processor. now may be nil, in which case time.Now is
// used; tests pass a fixed clock so year-less timestamps are deterministic.
func NewProcessor(cfg *ConfigSet, now func() time.Time) *Processor {
	if cfg == nil {
		panic("pipeline: nil ConfigSet")
	}
	if now == nil {
		now = time.Now
	}
	return &Processor{cfg: cfg, now: now}
}

// SetResolvedYear fixes the year used for syslog-style timestamps that carry no
// year. It defaults to the current year in the event's zone; an indexer sets it
// once per connection so a stream that spans New Year does not flip halfway.
func (p *Processor) SetResolvedYear(y int) { p.year = y }

// Process converts one input into zero or more events.
//
// One input can become several events when the payload contains multiple lines
// (a forwarder batch may carry a multiline blob, and syslog over UDP can pack
// frames). Splitting is controlled by the sourcetype's framing; the default
// returns exactly one event, which is the common case for a line-oriented
// forwarder.
func (p *Processor) Process(in Ingest) ([]Event, Stats, error) {
	cfg := p.cfg.For(in.Source, in.Sourcetype)
	now := p.now()
	indexMs := now.UnixMilli()

	pieces := splitPayload(cfg, in.Raw)
	out := make([]Event, 0, len(pieces))
	var stats Stats
	for _, piece := range pieces {
		ev, ok, err := p.processOne(cfg, in, piece, indexMs)
		if err != nil {
			return nil, stats, err
		}
		if !ok {
			// An empty piece (trailing newline, blank line) is not an event.
			continue
		}
		stats.Events++
		stats.Bytes += int64(len(ev.Raw))
		if ev.Truncated {
			stats.Truncated++
		}
		if ev.TimeMs != indexMs || cfg.TimeFormat != "" {
			stats.TimeFromLine++
		} else {
			stats.TimeFromNow++
		}
		stats.Fields += len(ev.Fields)
		out = append(out, ev)
	}
	return out, stats, nil
}

// processOne applies transforms, extracts the time, and extracts fields for a
// single already-framed piece of text.
func (p *Processor) processOne(cfg *StreamConfig, in Ingest, raw []byte, indexMs int64) (Event, bool, error) {
	raw = trimEvent(raw)
	if len(raw) == 0 {
		return Event{}, false, nil
	}

	ev := Event{
		IndexTimeMs: indexMs,
		Host:        in.Host,
		Source:      in.Source,
		Sourcetype:  in.Sourcetype,
	}

	// Transforms run before timestamp extraction and before field extraction,
	// so a normalising rewrite benefits both. They are bounded: a chain that
	// re-feeds itself stops at MaxTransformPasses rather than looping.
	for i := 0; i < len(cfg.Transforms); i++ {
		if i >= cfg.Limits.MaxTransformPasses {
			break
		}
		ev.Raw = cfg.Transforms[i].Apply(raw)
		raw = ev.Raw
	}
	if ev.Raw == nil {
		ev.Raw = raw
	}
	// _raw is stored as UTF-8 and the journal encoder rejects invalid UTF-8, so
	// sanitise unconditionally: truncation and lossy replacement are separate
	// concerns, and doing replacement only on the truncation path left every
	// short invalid event to be rejected downstream as an ingest error.
	before := len(ev.Raw)
	ev.Raw = sanitizeUTF8(ev.Raw, cfg.Limits.MaxEventBytes)
	if len(ev.Raw) < before || !utf8.Valid(raw) {
		ev.Truncated = len(ev.Raw) < before
	}

	// Timestamp: a supplied time from the source wins (the forwarder already
	// parsed it, or a syslog header carried it). Otherwise read the text.
	if in.TimeMs != 0 {
		ev.TimeMs = in.TimeMs
	} else if ts, ok := extractTime(cfg, ev.Raw, p.year, p.now()); ok {
		ev.TimeMs = ts
	} else {
		// No timestamp in the line: ingest time is the event time. This is the
		// documented fallback and is counted so a sourcetype with a broken
		// TIME_FORMAT is visible as a spike in TimeFromNow.
		ev.TimeMs = indexMs
	}

	fields, err := extractFields(cfg, ev.Raw)
	if err != nil {
		return Event{}, false, err
	}
	ev.Fields = fields
	return ev, true, nil
}

// extractTime applies the sourcetype's timestamp rule, falling back to the
// shared layout table.
func extractTime(cfg *StreamConfig, raw []byte, resolvedYear int, now time.Time) (int64, bool) {
	text := string(raw)
	searchFrom := 0
	if cfg.TimePrefix != "" {
		idx := strings.Index(text, cfg.TimePrefix)
		if idx < 0 {
			// The prefix is mandatory when configured: without it we would be
			// guessing, and a guess produces a wrong _time silently.
			return 0, false
		}
		searchFrom = idx + len(cfg.TimePrefix)
	}

	if cfg.TimeFormat != "" {
		cand := strings.TrimSpace(text[searchFrom:])
		cand = strings.TrimLeft(cand, "[(\"'")
		// Try progressively longer prefixes of the remaining text: a layout
		// like "2006-01-02 15:04:05" stops at exactly its own length, and a
		// shortest-first search would match a date-only prefix of it.
		limit := len(cand)
		if limit > 64 {
			limit = 64
		}
		for n := limit; n > 0; n-- {
			if t, err := time.ParseInLocation(cfg.TimeFormat, strings.TrimSpace(cand[:n]), cfg.TimeZone); err == nil {
				return t.UTC().UnixMilli(), true
			}
		}
		return 0, false
	}

	// No explicit format: use the shared table so a sourcetype without
	// timestamp props still gets the same treatment as the acceptance corpus.
	//
	// RFC 5424/3164 messages begin with "<PRI>", which is not part of the
	// timestamp. The shared table scans the head of the line, and "<34>Mar" is
	// not a candidate start, so the PRI must be removed here rather than taught
	// to textnorm, whose contract is about timestamps alone.
	head := stripSyslogPRI(text[searchFrom:])
	year := resolvedYear
	if year == 0 {
		year = now.Year()
	}
	if t, ok := textnorm.ParseTimestamp(head, year, cfg.TimeZone); ok {
		return t.UnixMilli(), true
	}
	return 0, false
}

// splitPayload frames one input payload into event texts.
//
// Framing is skipped when the payload is unmistakably JSON: a single JSON
// object is one event even though it contains newlines or spaces, and splitting
// it would destroy it. Auto mode uses that rule, then falls back to lines.
func splitPayload(cfg *StreamConfig, payload []byte) [][]byte {
	switch cfg.Framing {
	case FramingJSON:
		return [][]byte{payload}
	case FramingSyslog:
		return splitSyslog(payload)
	}
	if cfg.LinePattern != nil {
		return splitByPattern(cfg.LinePattern, payload)
	}
	if cfg.Framing == FramingAuto && looksJSON(payload) {
		return [][]byte{payload}
	}
	return splitLines(payload)
}

// stripSyslogPRI removes a leading "<PRI>" facility/severity prefix.
func stripSyslogPRI(s string) string {
	if len(s) < 3 || s[0] != '<' {
		return s
	}
	i := 1
	for i < len(s) && i < 5 && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i >= len(s) || s[i] != '>' || i == 1 {
		return s
	}
	return s[i+1:]
}

// splitLines splits on newlines, keeping everything else byte-exact. A
// trailing newline produces no empty event.
func splitLines(payload []byte) [][]byte {
	if len(payload) == 0 {
		return nil
	}
	out := make([][]byte, 0, 1+strings.Count(string(payload), "\n"))
	start := 0
	for i := 0; i < len(payload); i++ {
		if payload[i] == '\n' {
			end := i
			if end > start && payload[end-1] == '\r' {
				end--
			}
			out = append(out, payload[start:end])
			start = i + 1
		}
	}
	if start < len(payload) {
		end := len(payload)
		if end > start && payload[end-1] == '\r' {
			end--
		}
		out = append(out, payload[start:end])
	}
	return out
}

// splitByPattern frames with a regex whose first group starts each event. Text
// before the first match is its own event, because a preamble is data the user
// sent and dropping it would be data loss.
func splitByPattern(re *Regex, payload []byte) [][]byte {
	text := string(payload)
	matches := re.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		return splitLines(payload)
	}
	// Use the first capture group as the break marker. FindAllStringSubmatch
	// does not give indices of a specific group, so find them with the slice
	// positions of the whole matches and then the group inside each.
	out := make([][]byte, 0, len(matches))
	locs := re.re.FindAllStringSubmatchIndex(text, -1)
	for i, loc := range locs {
		start := loc[0]
		if len(loc) >= 4 && loc[2] >= 0 {
			start = loc[2]
		}
		end := len(text)
		if i+1 < len(locs) {
			next := locs[i+1][0]
			if len(locs[i+1]) >= 4 && locs[i+1][2] >= 0 {
				next = locs[i+1][2]
			}
			if next < end {
				end = next
			}
		}
		if start < end {
			out = append(out, []byte(text[start:end]))
		}
	}
	if locs[0][0] > 0 {
		out = append([][]byte{[]byte(text[:locs[0][0]])}, out...)
	}
	return out
}

// splitSyslog handles RFC 6587 octet framing and newline-delimited syslog in one
// payload. Octet framing is "LEN SP SYSLOG-MSG", so a payload beginning with
// digits and a space is treated as framed.
func splitSyslog(payload []byte) [][]byte {
	if len(payload) == 0 {
		return nil
	}
	// Detect "123 <34>..." once; if the first frame declares a plausible
	// length, honor the framing for the whole payload.
	if n, rest, ok := parseOctetCount(payload); ok && n > 0 && n <= len(rest) {
		var out [][]byte
		cur := payload
		for {
			n, rest, ok := parseOctetCount(cur)
			if !ok || n <= 0 || n > len(rest) {
				break
			}
			out = append(out, rest[:n])
			cur = rest[n:]
			// Skip a single newline between frames, which many senders add.
			for len(cur) > 0 && (cur[0] == '\n' || cur[0] == '\r') {
				cur = cur[1:]
			}
			if len(cur) == 0 {
				break
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return splitLines(payload)
}

// parseOctetCount parses a leading "LEN SP" frame header.
func parseOctetCount(b []byte) (int, []byte, bool) {
	i := 0
	for i < len(b) && i < 10 && b[i] >= '0' && b[i] <= '9' {
		i++
	}
	if i == 0 || i >= len(b) || b[i] != ' ' {
		return 0, nil, false
	}
	n := 0
	for _, c := range b[:i] {
		n = n*10 + int(c-'0')
	}
	return n, b[i+1:], true
}

// looksJSON reports whether the payload is a single JSON value. It checks the
// first and last non-space bytes, then confirms with the parser: a log line
// that merely starts with "{" but is not JSON must still be framed as a line.
func looksJSON(payload []byte) bool {
	t := strings.TrimSpace(string(payload))
	if len(t) < 2 {
		return false
	}
	if (t[0] != '{' && t[0] != '[') || (t[len(t)-1] != '}' && t[len(t)-1] != ']') {
		return false
	}
	return json.Valid([]byte(t))
}

// trimEvent removes leading and trailing whitespace that carries no meaning.
// Interior bytes are untouched: _raw must stay byte-exact for rex and rex-like
// search-time extraction.
func trimEvent(b []byte) []byte {
	start := 0
	for start < len(b) && (b[start] == ' ' || b[start] == '\t' || b[start] == '\r' || b[start] == '\n' || b[start] == 0) {
		start++
	}
	end := len(b)
	for end > start && (b[end-1] == ' ' || b[end-1] == '\t' || b[end-1] == '\r' || b[end-1] == '\n' || b[end-1] == 0) {
		end--
	}
	return b[start:end]
}

// sanitizeUTF8 cuts b to at most n bytes without splitting a rune, then replaces
// any invalid UTF-8 lossily. Replacement is not optional: the journal encoder
// rejects invalid UTF-8, so an event carrying stray bytes would be dropped from
// the batch — losing a whole line to save three bytes is the wrong trade.
func sanitizeUTF8(b []byte, n int) []byte {
	if len(b) > n {
		cut := n
		for cut > 0 && !utf8.RuneStart(b[cut]) {
			cut--
		}
		b = b[:cut]
	}
	if utf8.Valid(b) {
		return b
	}
	return []byte(strings.ToValidUTF8(string(b), "\uFFFD"))
}

// ValidateRaw reports whether raw can be stored without loss. Ingest uses it to
// decide whether to log a _skew/replacement event rather than silently altering
// data.
func ValidateRaw(raw []byte) error {
	if utf8.Valid(raw) {
		return nil
	}
	return fmt.Errorf("pipeline: raw is not valid UTF-8")
}
