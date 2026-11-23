package searchhead

import (
	"regexp"
	"sort"
	"strings"

	"github.com/sable-oss/sable/internal/spl"
)

// Result analysis.
//
// A search result is more than its rows. An analyst needs the shape of the data
// before reading any of it: how the events spread over time, which fields are
// populated, what the common values are, and which log lines are the same event
// with different numbers in them. Computing that here, on the head, keeps the
// browser cheap and — more importantly — keeps the numbers consistent with the
// rows, because both come from the same merged slice.
//
// Everything below is derived from rows the shards already returned. It is
// therefore exact for the rows shown and honest about its limits: when a shard
// capped its output the analysis says so through Response.Truncated rather than
// implying a population it never counted.

// HistBucket is one bar of the timeline.
type HistBucket struct {
	StartMs int64 `json:"start_ms"`
	EndMs   int64 `json:"end_ms"`
	Count   int   `json:"count"`
}

// ValueCount pairs a field value with how often it appeared.
type ValueCount struct {
	Value string `json:"value"`
	Count int    `json:"count"`
	// Percent is Count divided by the field's total occurrences, so a value's
	// share adds up to 100 across the top list plus the remainder.
	Percent float64 `json:"percent"`
}

// FieldStat summarises one field across the result rows.
type FieldStat struct {
	Name string `json:"name"`
	// Count is how many rows carried the field with a non-empty value.
	Count int `json:"count"`
	// Distinct is the number of distinct values seen.
	Distinct int `json:"distinct"`
	// Coverage is Count divided by the number of rows analysed, 0..1.
	Coverage float64 `json:"coverage"`
	// Selected marks a field the reader treats as intrinsic: the four the
	// storage layer records on every event, plus _time and _raw.
	Selected bool `json:"selected"`
	// Internal marks a field that is bookkeeping rather than data: the bucket
	// and document ids exist so the head can deduplicate replica reads. They
	// are returned so a debugger can see them, but the sidebar hides them —
	// nobody filters a security investigation by bucket id.
	Internal bool `json:"internal,omitempty"`
	// Top holds the most frequent values, longest first, capped at ten.
	Top []ValueCount `json:"top"`
}

// Pattern is a log template with the variable parts masked out.
type Pattern struct {
	Template string `json:"template"`
	Count    int    `json:"count"`
	Sample   string `json:"sample"`
	FirstMs  int64  `json:"first_ms"`
	LastMs   int64  `json:"last_ms"`
	// Ratio is Count divided by the total rows analysed.
	Ratio float64 `json:"ratio"`
}

// Analysis is everything derived from a result's rows.
type Analysis struct {
	Histogram []HistBucket `json:"histogram"`
	Fields    []FieldStat  `json:"field_stats"`
	Patterns  []Pattern    `json:"patterns"`
	// RowsAnalysed is how many rows the analysis looked at. It can be smaller
	// than the rows returned when the row set is enormous and the analysis
	// sampled it; it is never silently zero.
	RowsAnalysed int `json:"rows_analysed"`
	// Truncated is true when the analysis ran on a prefix of the rows.
	Truncated bool `json:"truncated"`
	// Sampled is the fraction of rows analysed, 0..1.
	Sampled float64 `json:"sampled"`
}

// analysisRowLimit bounds the work. A million rows would take longer to summarise
// than to display, and the numbers would not change a decision at that point.
const analysisRowLimit = 50_000

// discoveryRowLimit bounds how many rows get full field extraction. Every row of
// a browse should contribute to the histogram, but parsing raw text for every
// field is the expensive part, and a sidebar does not change its mind after a
// few thousand events.
const discoveryRowLimit = 2_000

// TopValuesPerField is the size of a field's value list in the popover.
const TopValuesPerField = 10

// PatternsShown caps the pattern list. Beyond a few dozen a template list stops
// being scannable and starts being another log view.
const PatternsShown = 40

// selectedFields are the fields a Splunk analyst expects pinned by default: the
// ones every event carries. They are marked so the sidebar can split
// "Selected" from "Interesting" without the client hard-coding the list.
var selectedFields = map[string]bool{
	"host": true, "source": true, "sourcetype": true, "index": true,
}

// internalFields are storage bookkeeping. They ride on every row and would
// otherwise dominate the field list purely because they are always populated.
var internalFields = map[string]bool{
	"bucket_id": true, "doc_id": true,
}

// Analyse summarises rows. It is safe to call with an empty slice, which yields a
// zero Analysis rather than a panic, because a search that matched nothing is a
// normal outcome and the UI must render it.
func Analyse(rows []*spl.Row, isTimeSeries bool) Analysis {
	var a Analysis
	if len(rows) == 0 {
		return a
	}
	total := len(rows)
	sampled := rows
	if total > analysisRowLimit {
		// Stride rather than prefix: a prefix of a time-ordered result would
		// summarise only the oldest events, which is the one bias an analyst
		// would mistake for a trend.
		step := (total + analysisRowLimit - 1) / analysisRowLimit
		if step < 1 {
			step = 1
		}
		sampled = make([]*spl.Row, 0, analysisRowLimit)
		for i := 0; i < total; i += step {
			sampled = append(sampled, rows[i])
		}
		a.Truncated = true
	}
	a.RowsAnalysed = len(sampled)
	a.Sampled = float64(len(sampled)) / float64(total)

	// Discovery extraction: fill in the fields the query did not name, so the
	// sidebar can show what is available. It mutates the rows, which is correct
	// here — those fields are part of the event and the expanded row wants to
	// display them — and it is bounded, because the alternative is parsing a
	// million raw strings to populate a list of ten names.
	discovered := sampled
	if len(discovered) > discoveryRowLimit {
		discovered = discovered[:discoveryRowLimit]
	}
	for _, r := range discovered {
		if r.Fields == nil {
			continue
		}
		raw := r.Fields["_raw"]
		if raw == "" {
			continue
		}
		for name, val := range ExtractAll(raw) {
			if _, exists := r.Fields[name]; !exists {
				r.Fields[name] = val
			}
		}
	}

	a.Histogram = histogram(sampled, isTimeSeries)
	a.Fields = fieldStats(sampled)
	a.Patterns = patterns(sampled)
	return a
}

// histogram buckets rows by time.
//
// The span is chosen from the data rather than asked of the user: a timeline
// wants roughly 60 bars whether the window is a minute or a month, and a span
// snapped to a human unit keeps the axis labels readable. A result that is
// already a time series is bucketed by its own _time values, which are the
// chart's x-axis, so the timeline and the chart agree.
func histogram(rows []*spl.Row, isTimeSeries bool) []HistBucket {
	times := make([]int64, 0, len(rows))
	for _, r := range rows {
		if r.TimeMs > 0 {
			times = append(times, r.TimeMs)
		}
	}
	_ = isTimeSeries
	if len(times) < 2 {
		if len(times) == 1 {
			return []HistBucket{{StartMs: times[0], EndMs: times[0], Count: 1}}
		}
		return nil
	}
	min, max := times[0], times[0]
	for _, t := range times {
		if t < min {
			min = t
		}
		if t > max {
			max = t
		}
	}
	if max == min {
		return []HistBucket{{StartMs: min, EndMs: max, Count: len(times)}}
	}

	const targetBars = 60
	span := niceSpan((max - min) / targetBars)
	if span <= 0 {
		span = 1
	}
	// Align to the span so two queries over the same window produce the same
	// bars, which matters when a reader compares them side by side.
	start := min / span * span
	n := int((max-start)/span) + 1
	if n > 400 {
		// A pathological spread would otherwise allocate a bar per millisecond.
		span = niceSpan((max - min) / 200)
		start = min / span * span
		n = int((max-start)/span) + 1
	}
	buckets := make([]HistBucket, n)
	for i := 0; i < n; i++ {
		s := start + int64(i)*span
		buckets[i] = HistBucket{StartMs: s, EndMs: s + span - 1}
	}
	for _, t := range times {
		i := int((t - start) / span)
		if i < 0 {
			i = 0
		}
		if i >= n {
			i = n - 1
		}
		buckets[i].Count++
	}
	return buckets
}

// niceSpan rounds a duration to a unit an analyst reads without arithmetic:
// seconds, then minutes, then hours, then days.
func niceSpan(ms int64) int64 {
	if ms <= 0 {
		return 1
	}
	candidates := []int64{
		1, 5, 10, 25, 50, 100, 250, 500,
		1_000, 5_000, 10_000, 15_000, 30_000,
		60_000, 300_000, 600_000, 900_000, 1_800_000,
		3_600_000, 10_800_000, 21_600_000, 43_200_000,
		86_400_000, 604_800_000,
	}
	for _, c := range candidates {
		if c >= ms {
			return c
		}
	}
	return candidates[len(candidates)-1]
}

// fieldStats counts distinct values per field and keeps the top ten.
//
// Ordering is by coverage then name, so the sidebar shows the fields that are
// actually populated before the ones that appeared in one event out of ten
// thousand. Ties break on name to keep the list stable between runs.
func fieldStats(rows []*spl.Row) []FieldStat {
	type acc struct {
		counts map[string]int
		total  int
	}
	accs := make(map[string]*acc)
	for _, r := range rows {
		for name, val := range r.Fields {
			if val == "" {
				continue
			}
			a := accs[name]
			if a == nil {
				a = &acc{counts: make(map[string]int, 8)}
				accs[name] = a
			}
			a.counts[val]++
			a.total++
		}
	}
	out := make([]FieldStat, 0, len(accs))
	for name, a := range accs {
		if name == "" {
			continue
		}
		fs := FieldStat{
			Name:     name,
			Count:    a.total,
			Distinct: len(a.counts),
			Coverage: float64(a.total) / float64(len(rows)),
			Selected: selectedFields[name],
			Internal: internalFields[name],
		}
		vals := make([]ValueCount, 0, len(a.counts))
		for v, c := range a.counts {
			vals = append(vals, ValueCount{
				Value:   v,
				Count:   c,
				Percent: float64(c) / float64(a.total) * 100,
			})
		}
		sort.Slice(vals, func(i, j int) bool {
			if vals[i].Count != vals[j].Count {
				return vals[i].Count > vals[j].Count
			}
			return vals[i].Value < vals[j].Value
		})
		if len(vals) > TopValuesPerField {
			vals = vals[:TopValuesPerField]
		}
		fs.Top = vals
		out = append(out, fs)
	}
	sort.Slice(out, func(i, j int) bool {
		// Bookkeeping last, then metadata, then by coverage, then alphabetical
		// for stability.
		if out[i].Internal != out[j].Internal {
			return !out[i].Internal
		}
		mi, mj := strings.HasPrefix(out[i].Name, "_"), strings.HasPrefix(out[j].Name, "_")
		if mi != mj {
			return !mi
		}
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// patterns groups rows by log template.
//
// The masking rule is the useful one for operations data: numbers, hex ids,
// UUIDs, quoted strings, IPs and paths with digits are the parts that vary
// between two occurrences of the same event. What remains is the template. This
// is deliberately a tokenizer rather than a clustering algorithm — a clustering
// pass that needed several parameters would be unexplainable to the analyst
// looking at its output.
func patterns(rows []*spl.Row) []Pattern {
	type acc struct {
		p     Pattern
		count int
	}
	byTemplate := make(map[string]*acc)
	for _, r := range rows {
		raw := r.Fields["_raw"]
		if raw == "" {
			continue
		}
		tpl := MaskTemplate(raw)
		a := byTemplate[tpl]
		if a == nil {
			a = &acc{p: Pattern{Template: tpl, Sample: truncate(raw, 300), FirstMs: r.TimeMs, LastMs: r.TimeMs}}
			byTemplate[tpl] = a
		}
		a.count++
		if r.TimeMs > 0 {
			if a.p.FirstMs == 0 || r.TimeMs < a.p.FirstMs {
				a.p.FirstMs = r.TimeMs
			}
			if r.TimeMs > a.p.LastMs {
				a.p.LastMs = r.TimeMs
			}
		}
	}
	out := make([]Pattern, 0, len(byTemplate))
	for _, a := range byTemplate {
		p := a.p
		p.Count = a.count
		p.Ratio = float64(a.count) / float64(len(rows))
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Template < out[j].Template
	})
	if len(out) > PatternsShown {
		out = out[:PatternsShown]
	}
	return out
}

// MaskTemplate replaces the variable parts of a log line with a placeholder.
//
//	GET /item/261 status=500 duration_ms=312 -> GET /item/<*> status=<*> duration_ms=<*>
//
// The result is stable for the same shape of event and different for a
// different shape, which is exactly the grouping an operator wants.
// isoLike matches the timestamp shapes that appear at the head of a log line.
// They are masked as a unit rather than tokenised, because a scan of digits and
// separators would split "2026-11-22T13:00:01Z" into three pieces and produce a
// template that no longer reads like an event.
var isoLike = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?`)

func MaskTemplate(raw string) string {
	raw = strings.TrimSpace(raw)
	if loc := isoLike.FindStringIndex(raw); loc != nil && loc[0] == 0 {
		// Keep the timestamp out of the template: every event has one, so
		// including it would give every line a unique template.
		raw = raw[loc[1]:]
		raw = strings.TrimLeft(raw, " \t,;|[-")
		raw = "<*>" + raw
	}

	var b strings.Builder
	b.Grow(len(raw))
	i := 0
	for i < len(raw) {
		c := raw[i]
		switch {
		case c == '"' || c == '\'':
			quote := c
			j := i + 1
			for j < len(raw) && raw[j] != quote {
				if raw[j] == '\\' {
					j++
				}
				j++
			}
			inner := ""
			if j <= len(raw) {
				inner = raw[i+1 : j]
			}
			// A quoted string followed by a colon is a key: it names the shape
			// of the document, so it belongs in the template. A quoted string
			// in value position is a value and is masked.
			k := j + 1
			for k < len(raw) && (raw[k] == ' ' || raw[k] == '\t') {
				k++
			}
			if k < len(raw) && raw[k] == ':' && inner != "" {
				b.WriteString(inner)
			} else {
				b.WriteString("<*>")
			}
			if j < len(raw) {
				j++
			}
			i = j

		case isDigit(c) && (i == 0 || !isWordChar(raw[i-1])):
			j := i
			for j < len(raw) {
				ch := raw[j]
				if isDigit(ch) || isHexLetter(ch) {
					// A run of digits and hex letters is one value: 550e8400…
					// is an id, 2026 is a year, and both are masked the same.
					j++
					continue
				}
				if (ch == '.' || ch == ':') && j+1 < len(raw) && isDigit(raw[j+1]) {
					j++
					continue
				}
				break
			}
			b.WriteString("<*>")
			i = j

		case (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_'):
			// A word. Three things make it a value rather than a name:
			// a long hex-only run (a hash or bare uuid), a token that directly
			// follows `key=` or `key:`, and a word containing a digit
			// (`item42`). Everything else is part of the template.
			j := i
			hexOnly := true
			hasDigit := false
			for j < len(raw) && isWordChar(raw[j]) {
				if !isHexLetter(raw[j]) && !isDigit(raw[j]) {
					hexOnly = false
				}
				if isDigit(raw[j]) {
					hasDigit = true
				}
				j++
			}
			word := raw[i:j]
			inValuePosition := false
			if k := i - 1; k >= 0 {
				// Skip spaces back to the separator.
				for k >= 0 && (raw[k] == ' ' || raw[k] == '\t') {
					k--
				}
				if k >= 0 && (raw[k] == '=' || raw[k] == ':') {
					inValuePosition = true
				}
			}
			switch {
			case hexOnly && len(word) >= 8:
				b.WriteString("<*>")
			case inValuePosition:
				b.WriteString("<*>")
			case hasDigit:
				b.WriteString("<*>")
			default:
				b.WriteString(word)
			}
			i = j

		default:
			b.WriteByte(c)
			i++
		}
	}
	return strings.TrimSpace(b.String())
}

func isDigit(c byte) bool     { return c >= '0' && c <= '9' }
func isHexLetter(c byte) bool { return c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F' }
func isWordChar(c byte) bool {
	return isDigit(c) || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_'
}

func isAllHex(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isHexLetter(s[i]) && !isDigit(s[i]) {
			return false
		}
	}
	return true
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
