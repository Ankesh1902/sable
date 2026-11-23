// Package pipeline turns raw forwarded lines into indexed events.
//
// It is the only place where the decisions that shape a bucket are made: how a
// stream splits into events, what each event's _time is, which sourcetype rules
// apply, which fields are extracted into columns, and which transforms rewrite
// the text. Everything downstream — bucket assignment, postings, time.idx — is a
// function of what this package returns, so the tests here are the ones that
// decide whether a query finds an event.
//
// The pipeline is a pure function of (props config, input bytes) plus one piece
// of ambient state, the ingest clock. It holds no locks and shares no mutable
// state, so a server can run one goroutine per stream.
package pipeline

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Kind values for props rules. They map 1:1 to the keys accepted by props.conf;
// see docs/phase1/reference/props-conf.md.
const (
	// KindLineBreak sets how a stream splits into events.
	KindLineBreak = "LINE_BREAKER"
	// KindTimestamp sets where and how to read _time from the event text.
	KindTimestamp = "TIME_PREFIX"
	// KindTimeFormat sets the layout used for _time.
	KindTimeFormat = "TIME_FORMAT"
	// KindIndexedFields declares which fields to extract into columns.
	KindIndexedFields = "INDEXED_FIELDS"
	// KindIndexedExtractions declares a structured extraction mode.
	KindIndexedExtractions = "INDEXED_EXTRACTIONS"
	// KindTransform declares a text rewrite applied before indexing.
	KindTransform = "TRANSFORMS"
)

// Framing modes for StreamConfig.Framing.
type Framing int

// Framing modes. Auto is the default and picks per event from the first bytes.
const (
	FramingAuto Framing = iota
	FramingLine
	FramingJSON
	FramingSyslog
)

func (f Framing) String() string {
	switch f {
	case FramingLine:
		return "line"
	case FramingJSON:
		return "json"
	case FramingSyslog:
		return "syslog"
	case FramingAuto:
		return "auto"
	}
	return fmt.Sprintf("framing(%d)", int(f))
}

// Errors from config validation and extraction.
var (
	// ErrConfig means a props stanza is internally inconsistent. It is a
	// startup error, not a per-event one: a bad LINE_BREAKER would silently
	// frame every event wrongly, which is worse than refusing to start.
	ErrConfig = errors.New("pipeline: invalid sourcetype config")
	// ErrTooManyFields means a single event declared more indexed fields than
	// the configured cap, usually a JSON bomb.
	ErrTooManyFields = errors.New("pipeline: too many indexed fields")
)

// Limits bound the work one event may cause. They are deliberately generous for
// real logs and strict enough that a hostile event cannot make the indexer do
// unbounded work.
type Limits struct {
	// MaxEventBytes truncates _raw. The journal can store more, but a 10 MB
	// single line is almost always a stack trace that belongs in several
	// events, not one.
	MaxEventBytes int
	// MaxFields caps indexed-field extraction per event.
	MaxFields int
	// MaxTransformPasses caps how many rewrites one event may go through, so a
	// self-feeding transform chain terminates.
	MaxTransformPasses int
}

// DefaultLimits are the values production uses. They are exported so a caller
// can log the effective limits rather than guess them.
var DefaultLimits = Limits{
	MaxEventBytes:      1 << 20,
	MaxFields:          256,
	MaxTransformPasses: 8,
}

func (l Limits) withDefaults() Limits {
	if l.MaxEventBytes <= 0 {
		l.MaxEventBytes = DefaultLimits.MaxEventBytes
	}
	if l.MaxFields <= 0 {
		l.MaxFields = DefaultLimits.MaxFields
	}
	if l.MaxTransformPasses <= 0 {
		l.MaxTransformPasses = DefaultLimits.MaxTransformPasses
	}
	return l
}

// StreamConfig is the effective props configuration for one (source, sourcetype)
// pair. It is immutable after validation, so it is safe to share across
// goroutines without copying.
type StreamConfig struct {
	// Sourcetype is the name the config applies to.
	Sourcetype string
	// Framing selects the splitter. Auto inspects the first event.
	Framing Framing

	// LinePattern splits an event stream. The first capture group is the event
	// break. Nil means newline splitting.
	LinePattern *Regex

	// TimePrefix is literal text searched for before the timestamp; TimeFormat
	// is the layout parsed after it. Empty TimeFormat means "use the shared
	// layout table" (textnorm.TimeLayouts), which is what most sourcetypes
	// want.
	TimePrefix string
	TimeFormat string
	// TimeZone is the zone applied when the line carries no offset. Nil means
	// UTC.
	TimeZone *time.Location

	// IndexedFields names fields to extract into columns. Each entry is
	// "name" (extract by name from structured formats) or
	// "name:regex" (extract with that regex from raw text).
	IndexedFields []FieldSpec
	// Extractions is the structured mode: "", "json", "kv".
	Extractions string

	// Transforms are applied in order to _raw before field extraction, so a
	// transform can normalise what a later extraction matches.
	Transforms []Transform

	// Tokenizer overrides textnorm.Standard for this sourcetype.
	Tokenizer Tokenizer

	Limits Limits
}

// FieldSpec is one indexed-field declaration.
type FieldSpec struct {
	Name string
	// Pattern is nil for structured extraction by name.
	Pattern *Regex
}

// Tokenizer is the subset of textnorm.Tokenizer the pipeline needs, declared
// locally so this package's contract is visible and testable.
type Tokenizer struct {
	MinRunes int
	MaxBytes int
}

// Transform is one ordered rewrite.
//
// A Transform rewrites the event text; it does not add fields. Field-adding is
// what INDEXED_FIELDS is for, and keeping the two apart means a transform can
// never change which fields exist (and therefore which columns a bucket has)
// without a config change.
type Transform struct {
	Name  string
	Apply func(raw []byte) []byte
}

// ConfigSet is a validated collection of stream configs keyed by sourcetype,
// with the default that applies when nothing matches.
type ConfigSet struct {
	bySourcetype map[string]*StreamConfig
	bySourceGlob []sourceRule
	def          *StreamConfig
}

type sourceRule struct {
	pattern *Regex
	cfg     *StreamConfig
}

// NewConfigSet validates and freezes a set of configs. The default config applies
// when neither sourcetype nor source matches.
//
// Validation rejects a config that could not be applied safely: an uncompilable
// regex, a line pattern without a capture group (it would frame nothing), or an
// indexed field with no name.
func NewConfigSet(def StreamConfig, configs []StreamConfig) (*ConfigSet, error) {
	defCopy := def.withDefaults()
	set := &ConfigSet{
		bySourcetype: make(map[string]*StreamConfig, len(configs)),
		def:          &defCopy,
	}
	if err := set.def.validate(); err != nil {
		return nil, fmt.Errorf("default: %w", err)
	}
	for i := range configs {
		c := configs[i].withDefaults()
		if err := c.validate(); err != nil {
			return nil, fmt.Errorf("sourcetype %q: %w", c.Sourcetype, err)
		}
		if c.Sourcetype == "" {
			return nil, fmt.Errorf("%w: sourcetype name is required", ErrConfig)
		}
		if _, dup := set.bySourcetype[c.Sourcetype]; dup {
			return nil, fmt.Errorf("%w: duplicate sourcetype %q", ErrConfig, c.Sourcetype)
		}
		cp := c
		set.bySourcetype[c.Sourcetype] = &cp
	}
	return set, nil
}

// AddSourceRule registers a source-glob override. Globs are matched in
// registration order and take precedence over the sourcetype map, which is what
// lets an operator fix one noisy path without inventing a sourcetype for it.
func (s *ConfigSet) AddSourceRule(pattern *Regex, cfg StreamConfig) error {
	if pattern == nil {
		return fmt.Errorf("%w: source pattern is nil", ErrConfig)
	}
	c := cfg.withDefaults()
	if err := c.validate(); err != nil {
		return err
	}
	s.bySourceGlob = append(s.bySourceGlob, sourceRule{pattern: pattern, cfg: &c})
	return nil
}

// For returns the config for an event, preferring a source rule, then the
// sourcetype, then the default.
func (s *ConfigSet) For(source, sourcetype string) *StreamConfig {
	for _, r := range s.bySourceGlob {
		if r.pattern.MatchString(source) {
			return r.cfg
		}
	}
	if c, ok := s.bySourcetype[sourcetype]; ok {
		return c
	}
	return s.def
}

func (c *StreamConfig) withDefaults() StreamConfig {
	out := *c
	out.Limits = out.Limits.withDefaults()
	if out.Tokenizer.MinRunes == 0 && out.Tokenizer.MaxBytes == 0 {
		out.Tokenizer = Tokenizer{MinRunes: 2, MaxBytes: 128}
	}
	if out.TimeZone == nil {
		out.TimeZone = time.UTC
	}
	return out
}

func (c *StreamConfig) validate() error {
	switch c.Framing {
	case FramingAuto, FramingLine, FramingJSON, FramingSyslog:
	default:
		return fmt.Errorf("%w: unknown framing %d", ErrConfig, int(c.Framing))
	}
	if c.LinePattern != nil && c.LinePattern.NumSubexp() < 1 {
		return fmt.Errorf("%w: LINE_BREAKER needs one capture group for the break", ErrConfig)
	}
	if c.TimeFormat != "" {
		// Round-tripping Format then Parse catches a malformed layout only if
		// the layout actually varies with time. A layout made entirely of
		// literals ("not a layout %%") formats and parses successfully at any
		// input, so the round trip alone accepts it and every event silently
		// gets ingest time. Requiring the rendering to differ between two
		// distinct instants rejects that case while still allowing a
		// time-only layout like "15:04:05".
		probe := time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC)
		if probe.Format(c.TimeFormat) == (time.Time{}).Format(c.TimeFormat) {
			return fmt.Errorf("%w: TIME_FORMAT %q contains no time fields", ErrConfig, c.TimeFormat)
		}
		if _, err := time.ParseInLocation(c.TimeFormat, probe.Format(c.TimeFormat), time.UTC); err != nil {
			return fmt.Errorf("%w: TIME_FORMAT %q: %v", ErrConfig, c.TimeFormat, err)
		}
	}
	switch c.Extractions {
	case "", "json", "kv":
	default:
		return fmt.Errorf("%w: INDEXED_EXTRACTIONS %q", ErrConfig, c.Extractions)
	}
	seen := make(map[string]struct{}, len(c.IndexedFields))
	for _, f := range c.IndexedFields {
		if f.Name == "" {
			return fmt.Errorf("%w: indexed field with empty name", ErrConfig)
		}
		if _, dup := seen[f.Name]; dup {
			return fmt.Errorf("%w: duplicate indexed field %q", ErrConfig, f.Name)
		}
		seen[f.Name] = struct{}{}
	}
	return nil
}

// IndexedFieldNames returns the declared field names in sorted order, which is
// the order the manifest records them in.
func (c *StreamConfig) IndexedFieldNames() []string {
	out := make([]string, 0, len(c.IndexedFields))
	for _, f := range c.IndexedFields {
		out = append(out, f.Name)
	}
	sort.Strings(out)
	return out
}

// describe is used in error messages and tests to show which config matched.
func (c *StreamConfig) describe() string {
	parts := []string{"framing=" + c.Framing.String()}
	if c.LinePattern != nil {
		parts = append(parts, "line="+c.LinePattern.String())
	}
	if c.TimeFormat != "" {
		parts = append(parts, "timefmt="+c.TimeFormat)
	}
	if c.Extractions != "" {
		parts = append(parts, "extractions="+c.Extractions)
	}
	if len(c.IndexedFields) > 0 {
		parts = append(parts, "fields="+strings.Join(c.IndexedFieldNames(), ","))
	}
	return strings.Join(parts, " ")
}
