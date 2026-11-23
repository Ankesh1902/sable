package pipeline

import (
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func fixedClock(t time.Time) func() time.Time { return func() time.Time { return t } }

var testNow = time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)

func mustSet(t *testing.T, def StreamConfig, configs ...StreamConfig) *ConfigSet {
	t.Helper()
	set, err := NewConfigSet(def, configs)
	if err != nil {
		t.Fatalf("NewConfigSet: %v", err)
	}
	return set
}

func nginxConfig(t *testing.T) StreamConfig {
	t.Helper()
	return StreamConfig{
		Sourcetype: "access_combined",
		IndexedFields: []FieldSpec{
			{Name: "clientip", Pattern: MustCompileRegex(`^(\S+) `)},
			{Name: "status", Pattern: MustCompileRegex(`HTTP/1\.[01]" (\d{3}) `)},
			{Name: "bytes", Pattern: MustCompileRegex(`HTTP/1\.[01]" \d{3} (\d+)`)},
		},
	}
}

func TestProcessLineFramingAndTime(t *testing.T) {
	set := mustSet(t, StreamConfig{}, nginxConfig(t))
	p := NewProcessor(set, fixedClock(testNow))

	line := `10.0.1.5 - - [01/Mar/2025:00:04:21 +0000] "GET /item/261 HTTP/1.1" 201 3393`
	events, stats, err := p.Process(Ingest{
		Host:       "web-01",
		Source:     "/var/log/nginx/access.log",
		Sourcetype: "access_combined",
		Raw:        []byte(line),
	})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1", len(events))
	}
	ev := events[0]
	want := time.Date(2025, 3, 1, 0, 4, 21, 0, time.UTC).UnixMilli()
	if ev.TimeMs != want {
		t.Fatalf("_time = %d, want %d (%s)", ev.TimeMs, want, time.UnixMilli(ev.TimeMs).UTC())
	}
	if string(ev.Raw) != line {
		t.Fatalf("_raw changed:\n got %q\nwant %q", ev.Raw, line)
	}
	if v, ok := ev.Get("clientip"); !ok || v != "10.0.1.5" {
		t.Fatalf("clientip = %q, present=%v", v, ok)
	}
	if v, ok := ev.Get("status"); !ok || v != "201" {
		t.Fatalf("status = %q, present=%v", v, ok)
	}
	if stats.TimeFromLine != 1 {
		t.Fatalf("TimeFromLine = %d, want 1", stats.TimeFromLine)
	}
}

func TestProcessMultipleLines(t *testing.T) {
	set := mustSet(t, StreamConfig{})
	p := NewProcessor(set, fixedClock(testNow))
	raw := "2025-03-01T00:00:01Z first\n2025-03-01T00:00:02Z second\n2025-03-01T00:00:03Z third\n"
	events, stats, err := p.Process(Ingest{Source: "/x", Sourcetype: "t", Raw: []byte(raw)})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("got %d events, want 3 (trailing newline must not make an empty event)", len(events))
	}
	if string(events[0].Raw) != "2025-03-01T00:00:01Z first" {
		t.Fatalf("event 0 raw = %q", events[0].Raw)
	}
	if string(events[2].Raw) != "2025-03-01T00:00:03Z third" {
		t.Fatalf("event 2 raw = %q", events[2].Raw)
	}
	if stats.Events != 3 {
		t.Fatalf("stats.Events = %d", stats.Events)
	}
}

func TestJSONStaysOneEventInAutoMode(t *testing.T) {
	set := mustSet(t, StreamConfig{
		Extractions: "json",
		IndexedFields: []FieldSpec{
			{Name: "level"},
			{Name: "http.status"},
			{Name: "req_id"},
			// Declared explicitly: schema-on-read means the bare leaf name is
			// only extracted when the sourcetype asks for it.
			{Name: "status"},
		},
	})
	p := NewProcessor(set, fixedClock(testNow))
	// A pretty-printed JSON object contains newlines; naive line framing would
	// shred it into several invalid events.
	raw := `{
  "ts": "2025-03-01T00:00:05.123Z",
  "level": "warn",
  "http": {"status": 503},
  "req_id": "abc123"
}`
	events, _, err := p.Process(Ingest{Source: "/var/log/api.json", Sourcetype: "app_json", Raw: []byte(raw)})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events for a pretty-printed JSON object, want 1", len(events))
	}
	ev := events[0]
	if v, _ := ev.Get("level"); v != "warn" {
		t.Fatalf("level = %q", v)
	}
	if v, _ := ev.Get("http.status"); v != "503" {
		t.Fatalf("http.status = %q", v)
	}
	// The bare leaf name is exposed too when unambiguous.
	if v, ok := ev.Get("status"); !ok || v != "503" {
		t.Fatalf("bare status = %q, present=%v", v, ok)
	}
	if ev.TimeMs != time.Date(2025, 3, 1, 0, 0, 5, 123_000_000, time.UTC).UnixMilli() {
		t.Fatalf("_time = %s", time.UnixMilli(ev.TimeMs).UTC())
	}
}

func TestMissingFieldIsNotPresentNotEmpty(t *testing.T) {
	set := mustSet(t, StreamConfig{
		Extractions:   "json",
		IndexedFields: []FieldSpec{{Name: "level"}, {Name: "user"}},
	})
	p := NewProcessor(set, fixedClock(testNow))
	events, _, err := p.Process(Ingest{Source: "/x", Sourcetype: "t", Raw: []byte(`{"level":"info"}`)})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	ev := events[0]
	if v, ok := ev.Get("level"); !ok || v != "info" {
		t.Fatalf("level = %q present=%v", v, ok)
	}
	if v, ok := ev.Get("user"); ok || v != "" {
		t.Fatalf("absent user reported as %q present=%v; §5.4 needs missing != empty", v, ok)
	}
	// The slot still exists so the column layout is fixed.
	found := false
	for _, f := range ev.Fields {
		if f.Name == "user" {
			found = true
			if f.Present {
				t.Fatal("absent field marked Present")
			}
		}
	}
	if !found {
		t.Fatal("absent field has no slot in the field layout")
	}
}

func TestKVExtraction(t *testing.T) {
	set := mustSet(t, StreamConfig{
		Extractions:   "kv",
		IndexedFields: []FieldSpec{{Name: "src"}, {Name: "dst"}, {Name: "msg"}},
	})
	p := NewProcessor(set, fixedClock(testNow))
	raw := `2025-03-01T00:00:00Z fw src=10.0.0.1 dst=10.0.0.2 msg="connection reset by peer" action=drop`
	events, _, err := p.Process(Ingest{Source: "/fw", Sourcetype: "fw", Raw: []byte(raw)})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	ev := events[0]
	for name, want := range map[string]string{
		"src": "10.0.0.1",
		"dst": "10.0.0.2",
		"msg": "connection reset by peer",
	} {
		if v, ok := ev.Get(name); !ok || v != want {
			t.Fatalf("%s = %q present=%v, want %q", name, v, ok, want)
		}
	}
}

func TestNoTimestampFallsBackToIngestTime(t *testing.T) {
	set := mustSet(t, StreamConfig{})
	p := NewProcessor(set, fixedClock(testNow))
	events, stats, err := p.Process(Ingest{Source: "/x", Sourcetype: "t", Raw: []byte("no timestamp here at all")})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if events[0].TimeMs != testNow.UnixMilli() {
		t.Fatalf("_time = %d, want ingest time %d", events[0].TimeMs, testNow.UnixMilli())
	}
	if stats.TimeFromNow != 1 {
		t.Fatalf("TimeFromNow = %d, want 1", stats.TimeFromNow)
	}
}

func TestSuppliedTimeWins(t *testing.T) {
	set := mustSet(t, StreamConfig{})
	p := NewProcessor(set, fixedClock(testNow))
	supplied := int64(1700000000000)
	events, _, err := p.Process(Ingest{
		TimeMs: supplied, Source: "/x", Sourcetype: "t",
		Raw: []byte("2025-03-01T00:00:00Z text"),
	})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if events[0].TimeMs != supplied {
		t.Fatalf("_time = %d, want supplied %d", events[0].TimeMs, supplied)
	}
}

func TestTimePrefix(t *testing.T) {
	set := mustSet(t, StreamConfig{}, StreamConfig{
		Sourcetype: "prefixed",
		TimePrefix: "ts=",
		TimeFormat: "2006-01-02T15:04:05Z07:00",
	})
	p := NewProcessor(set, fixedClock(testNow))
	events, _, err := p.Process(Ingest{
		Source: "/x", Sourcetype: "prefixed",
		Raw: []byte("host=a ts=2025-03-01T00:00:07Z level=info"),
	})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if events[0].TimeMs != time.Date(2025, 3, 1, 0, 0, 7, 0, time.UTC).UnixMilli() {
		t.Fatalf("_time = %s", time.UnixMilli(events[0].TimeMs).UTC())
	}
}

func TestTimePrefixMissingFallsBack(t *testing.T) {
	set := mustSet(t, StreamConfig{}, StreamConfig{
		Sourcetype: "prefixed",
		TimePrefix: "ts=",
		TimeFormat: "2006-01-02T15:04:05Z07:00",
	})
	p := NewProcessor(set, fixedClock(testNow))
	events, _, err := p.Process(Ingest{Source: "/x", Sourcetype: "prefixed", Raw: []byte("no prefix 2025-03-01")})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if events[0].TimeMs != testNow.UnixMilli() {
		t.Fatalf("a missing TIME_PREFIX must fall back to ingest time, got %s",
			time.UnixMilli(events[0].TimeMs).UTC())
	}
}

func TestTransformsApplyBeforeExtraction(t *testing.T) {
	// A transform that normalises a masked value, then an extraction that
	// reads the normalised text: this ordering is the reason transforms run
	// first.
	mask := MaskTransform("mask-token", MustCompileRegex(`token=(\S+)`), "***")
	set := mustSet(t, StreamConfig{
		Transforms: []Transform{mask},
		IndexedFields: []FieldSpec{
			{Name: "token", Pattern: MustCompileRegex(`token=(\S+)`)},
		},
	})
	p := NewProcessor(set, fixedClock(testNow))
	events, _, err := p.Process(Ingest{Source: "/x", Sourcetype: "t", Raw: []byte("2025-03-01T00:00:00Z user=bob token=s3cr3t end")})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	ev := events[0]
	if strings.Contains(string(ev.Raw), "s3cr3t") {
		t.Fatalf("_raw still contains the secret: %q", ev.Raw)
	}
	if v, _ := ev.Get("token"); v != "***" {
		t.Fatalf("token = %q, want masked value", v)
	}
}

func TestParseTransformSpec(t *testing.T) {
	cases := []struct{ spec, in, want string }{
		{"mask:password=" + `(\S+)` + "=XXX", "password=hunter2 rest", "password=XXX rest"},
		{"strip:" + `\d{4}-\d{2}-\d{2} `, "2025-03-01 event", "event"},
		{"replace:foo=bar", "a foo b", "a bar b"},
		{"prefix:TAG ", "body", "TAG body"},
		{"lower", "MiXeD Case", "mixed case"},
	}
	for _, c := range cases {
		tr, err := ParseTransformSpec("t", c.spec)
		if err != nil {
			t.Fatalf("%s: %v", c.spec, err)
		}
		if got := string(tr.Apply([]byte(c.in))); got != c.want {
			t.Fatalf("%s: got %q want %q", c.spec, got, c.want)
		}
	}
	if _, err := ParseTransformSpec("t", "bogus"); err == nil {
		t.Fatal("a transform with no kind was accepted")
	}
	if _, err := ParseTransformSpec("t", "mask:no-group=XXX"); err == nil {
		t.Fatal("a mask transform with no capture group was accepted")
	}
}

func TestTruncatesLongEventOnRuneBoundary(t *testing.T) {
	set := mustSet(t, StreamConfig{
		Limits: Limits{MaxEventBytes: 10},
	})
	p := NewProcessor(set, fixedClock(testNow))
	// Multi-byte runes: 10 bytes lands inside the third "é" (2 bytes each).
	raw := []byte("éééééééé")
	events, stats, err := p.Process(Ingest{Source: "/x", Sourcetype: "t", Raw: raw})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	ev := events[0]
	if !ev.Truncated {
		t.Fatal("event was not marked Truncated")
	}
	if len(ev.Raw) > 10 {
		t.Fatalf("raw is %d bytes, limit 10", len(ev.Raw))
	}
	if !utf8Valid(ev.Raw) {
		t.Fatalf("truncation split a rune: %q", ev.Raw)
	}
	if stats.Truncated != 1 {
		t.Fatalf("stats.Truncated = %d", stats.Truncated)
	}
}

func utf8Valid(b []byte) bool { return utf8.Valid(b) }

func TestInvalidUTF8IsReplacedNotDropped(t *testing.T) {
	set := mustSet(t, StreamConfig{})
	p := NewProcessor(set, fixedClock(testNow))
	raw := []byte{'a', 0xff, 0xfe, 'b'}
	events, _, err := p.Process(Ingest{Source: "/x", Sourcetype: "t", Raw: raw})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("invalid UTF-8 dropped the event entirely; got %d events", len(events))
	}
	if !utf8Valid(events[0].Raw) {
		t.Fatalf("raw is still invalid UTF-8: %q", events[0].Raw)
	}
}

func TestLinePatternFraming(t *testing.T) {
	// A break on lines that start with a timestamp: continuation lines belong
	// to the event before them.
	re := MustCompileRegex(`(?m)^(\d{4}-\d{2}-\d{2})`)
	set := mustSet(t, StreamConfig{}, StreamConfig{
		Sourcetype:  "multiline",
		LinePattern: re,
	})
	p := NewProcessor(set, fixedClock(testNow))
	raw := "2025-03-01 00:00:00 first\n  continuation one\n  continuation two\n2025-03-01 00:00:01 second\n"
	events, _, err := p.Process(Ingest{Source: "/x", Sourcetype: "multiline", Raw: []byte(raw)})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2", len(events))
	}
	if !strings.Contains(string(events[0].Raw), "continuation two") {
		t.Fatalf("continuation lines were not attached to the first event: %q", events[0].Raw)
	}
	if !strings.HasPrefix(string(events[1].Raw), "2025-03-01 00:00:01") {
		t.Fatalf("second event = %q", events[1].Raw)
	}
}

func TestSyslogOctetFraming(t *testing.T) {
	set := mustSet(t, StreamConfig{}, StreamConfig{Sourcetype: "syslog", Framing: FramingSyslog})
	p := NewProcessor(set, fixedClock(testNow))
	msg1 := "<34>Mar  1 00:00:00 host app: first"
	msg2 := "<34>Mar  1 00:00:01 host app: second"
	raw := []byte(itoa(len(msg1)) + " " + msg1 + itoa(len(msg2)) + " " + msg2)
	events, _, err := p.Process(Ingest{Source: "/syslog", Sourcetype: "syslog", Raw: raw})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2", len(events))
	}
	if string(events[0].Raw) != msg1 || string(events[1].Raw) != msg2 {
		t.Fatalf("octet framing produced %q, %q", events[0].Raw, events[1].Raw)
	}
}

func TestSourceGlobOverridesSourcetype(t *testing.T) {
	set := mustSet(t, StreamConfig{}, nginxConfig(t))
	glob, err := GlobToRegex("/var/log/nginx/*.log")
	if err != nil {
		t.Fatalf("GlobToRegex: %v", err)
	}
	override := StreamConfig{
		Sourcetype: "access_combined",
		IndexedFields: []FieldSpec{
			{Name: "only_here", Pattern: MustCompileRegex(`(GET)`)},
		},
	}
	if err := set.AddSourceRule(glob, override); err != nil {
		t.Fatalf("AddSourceRule: %v", err)
	}
	cfg := set.For("/var/log/nginx/access.log", "access_combined")
	if len(cfg.IndexedFields) != 1 || cfg.IndexedFields[0].Name != "only_here" {
		t.Fatalf("source rule did not win: %s", cfg.describe())
	}
	// A different source still gets the sourcetype config.
	cfg = set.For("/var/log/other.log", "access_combined")
	if len(cfg.IndexedFields) != 3 {
		t.Fatalf("sourcetype config lost for unrelated source: %s", cfg.describe())
	}
}

func TestConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  StreamConfig
	}{
		{"line pattern without group", StreamConfig{Sourcetype: "x", LinePattern: MustCompileRegex(`^\d+`)}},
		{"bad time format", StreamConfig{Sourcetype: "x", TimeFormat: "not a layout %%"}},
		{"unknown extraction mode", StreamConfig{Sourcetype: "x", Extractions: "xml"}},
		{"duplicate field", StreamConfig{Sourcetype: "x", IndexedFields: []FieldSpec{{Name: "a"}, {Name: "a"}}}},
		{"empty field name", StreamConfig{Sourcetype: "x", IndexedFields: []FieldSpec{{Name: ""}}}},
		{"missing sourcetype", StreamConfig{}},
	}
	for _, c := range cases {
		if _, err := NewConfigSet(StreamConfig{}, []StreamConfig{c.cfg}); err == nil {
			t.Fatalf("%s: accepted an invalid config", c.name)
		}
	}
}

func TestRegexProgramLimit(t *testing.T) {
	// A pattern long enough to exceed the instruction cap must be refused at
	// config time rather than measured in the hot path.
	var b strings.Builder
	b.WriteString("(")
	for i := 0; i < 6000; i++ {
		b.WriteString("(?:ab|cd|ef|gh)")
	}
	b.WriteString(")")
	if _, err := CompileRegex(b.String()); err == nil {
		t.Fatal("oversized regex program was accepted")
	} else if !errors.Is(err, ErrConfig) {
		t.Fatalf("got %v, want ErrConfig", err)
	}
}

func TestGlobSemantics(t *testing.T) {
	cases := []struct {
		glob, path string
		want       bool
	}{
		{"/var/log/*.log", "/var/log/access.log", true},
		{"/var/log/*.log", "/var/log/sub/access.log", false},
		{"/var/log/**/*.log", "/var/log/sub/deep/access.log", true},
		{"/var/log/app?.log", "/var/log/app1.log", true},
		{"/var/log/app?.log", "/var/log/app12.log", false},
	}
	for _, c := range cases {
		re, err := GlobToRegex(c.glob)
		if err != nil {
			t.Fatalf("%s: %v", c.glob, err)
		}
		if got := re.MatchString(c.path); got != c.want {
			t.Fatalf("%s matching %s = %v, want %v", c.glob, c.path, got, c.want)
		}
	}
}

func TestSyslogYearResolved(t *testing.T) {
	// BSD syslog omits the year. The processor must supply the resolved year
	// rather than the current one, so a stream spanning New Year does not flip.
	set := mustSet(t, StreamConfig{}, StreamConfig{Sourcetype: "syslog"})
	p := NewProcessor(set, fixedClock(testNow))
	p.SetResolvedYear(2024)
	events, _, err := p.Process(Ingest{
		Source: "/syslog", Sourcetype: "syslog",
		Raw: []byte("<34>Mar  1 00:00:00 host app: message"),
	})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	want := time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	if events[0].TimeMs != want {
		t.Fatalf("_time = %s, want %s", time.UnixMilli(events[0].TimeMs).UTC(), time.UnixMilli(want).UTC())
	}
}

func TestEmptyInputProducesNoEvents(t *testing.T) {
	set := mustSet(t, StreamConfig{})
	p := NewProcessor(set, fixedClock(testNow))
	for _, raw := range [][]byte{nil, {}, []byte("\n"), []byte("   \n\t\n")} {
		events, stats, err := p.Process(Ingest{Source: "/x", Sourcetype: "t", Raw: raw})
		if err != nil {
			t.Fatalf("Process(%q): %v", raw, err)
		}
		if len(events) != 0 || stats.Events != 0 {
			t.Fatalf("Process(%q) produced %d events", raw, len(events))
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
