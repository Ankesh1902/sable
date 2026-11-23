package pipeline

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// extractFields produces the indexed fields for one event.
//
// Extraction is driven entirely by the sourcetype's INDEXED_FIELDS list: Sable
// is schema-on-read (invariant I4), so an event's structure never decides on its
// own that a new column exists. That is what keeps a bucket's column set stable
// and a `stats` query from silently changing shape when a new log line appears.
//
// Each entry may be:
//
//	"status"          take the value of key "status" from a structured format
//	                  (JSON when INDEXED_EXTRACTIONS=json, otherwise key=value)
//	"user:/user=(\\S+)/"  extract with a regex, first capture group
//
// A declared field that is absent yields Present=false, not an empty string:
// §5.4 requires the column reader to distinguish missing from empty.
func extractFields(cfg *StreamConfig, raw []byte) ([]Field, error) {
	if len(cfg.IndexedFields) == 0 && cfg.Extractions == "" {
		return nil, nil
	}

	// Structured values are parsed once and shared by every name-only spec.
	var structured map[string]string
	if cfg.Extractions == "json" || (cfg.Extractions == "" && looksJSON(raw)) {
		structured = jsonValues(raw)
	} else if cfg.Extractions == "kv" || cfg.Extractions == "" {
		structured = kvValues(raw)
	}

	out := make([]Field, 0, len(cfg.IndexedFields))
	for _, spec := range cfg.IndexedFields {
		if len(out) >= cfg.Limits.MaxFields {
			return nil, fmt.Errorf("%w: %d", ErrTooManyFields, len(cfg.IndexedFields))
		}
		if spec.Pattern != nil {
			f := Field{Name: spec.Name}
			if m := spec.Pattern.FindStringSubmatch(string(raw)); m != nil {
				// Group 1 when the pattern captures, else the whole match.
				if len(m) > 1 {
					f.Value = m[1]
				} else {
					f.Value = m[0]
				}
				f.Present = true
			}
			out = append(out, f)
			continue
		}
		if structured != nil {
			if v, ok := structured[spec.Name]; ok {
				out = append(out, Field{Name: spec.Name, Value: v, Present: true})
				continue
			}
		}
		out = append(out, Field{Name: spec.Name})
	}
	return out, nil
}

// jsonValues flattens a JSON object to dotted leaf paths, which is what makes
// `{"http":{"status":200}}` indexable as `http.status` and also as `status`
// when that name is unambiguous.
func jsonValues(raw []byte) map[string]string {
	out := make(map[string]string, 8)
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	flattenJSON("", obj, out)
	return out
}

func flattenJSON(prefix string, obj map[string]any, out map[string]string) {
	// Bounded recursion: a deeply nested JSON event must not recurse without
	// limit. Real log events nest a handful of levels.
	if depthOf(prefix) > 12 {
		return
	}
	for k, v := range obj {
		name := k
		if prefix != "" {
			name = prefix + "." + k
		}
		switch t := v.(type) {
		case map[string]any:
			flattenJSON(name, t, out)
		case []any:
			// Arrays are joined with commas: a column holds one value, and
			// comma-joining is what Splunk-compatible users expect from
			// multi-value fields at index time.
			parts := make([]string, 0, len(t))
			for _, item := range t {
				if s, ok := scalarString(item); ok {
					parts = append(parts, s)
				}
			}
			if len(parts) > 0 {
				out[name] = strings.Join(parts, ",")
			}
		default:
			if s, ok := scalarString(v); ok {
				out[name] = s
			}
		}
	}
	// Also expose leaf keys by their bare name when the name is unique, so a
	// user who declares "status" finds {"http":{"status":200}}. An ambiguous
	// bare name is left out rather than resolved arbitrarily.
	bare := make(map[string]string)
	ambiguous := make(map[string]struct{})
	for full, val := range out {
		leaf := full
		if i := strings.LastIndex(full, "."); i >= 0 {
			leaf = full[i+1:]
		}
		if leaf == full {
			continue
		}
		if _, dup := bare[leaf]; dup {
			ambiguous[leaf] = struct{}{}
			continue
		}
		bare[leaf] = val
	}
	for leaf, val := range bare {
		if _, amb := ambiguous[leaf]; amb {
			continue
		}
		if _, exists := out[leaf]; !exists {
			out[leaf] = val
		}
	}
}

func depthOf(prefix string) int {
	if prefix == "" {
		return 0
	}
	return strings.Count(prefix, ".") + 1
}

func scalarString(v any) (string, bool) {
	switch t := v.(type) {
	case string:
		return t, true
	case json.Number:
		return t.String(), true
	case bool:
		return strconv.FormatBool(t), true
	case nil:
		return "", true
	}
	return "", false
}

// kvValues extracts key=value and key="value with spaces" pairs.
//
// It is intentionally a small scanner rather than a regex: key=value pairs are
// the hottest extraction path for syslog and firewall logs, and the scanner does
// one pass with no allocations beyond the map.
func kvValues(raw []byte) map[string]string {
	out := make(map[string]string, 8)
	s := string(raw)
	i := 0
	for i < len(s) {
		// Find the start of a plausible key: at a word boundary.
		if i > 0 && s[i-1] != ' ' && s[i-1] != '\t' && s[i-1] != ',' && s[i-1] != ';' {
			i++
			continue
		}
		keyStart := i
		for i < len(s) && isKeyRune(s[i]) {
			i++
		}
		if i == keyStart || i >= len(s) || s[i] != '=' {
			i++
			continue
		}
		key := s[keyStart:i]
		i++ // '='
		var val string
		if i < len(s) && (s[i] == '"' || s[i] == '\'') {
			quote := s[i]
			i++
			vStart := i
			for i < len(s) && s[i] != quote {
				i++
			}
			val = s[vStart:i]
			if i < len(s) {
				i++ // closing quote
			}
		} else {
			vStart := i
			for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != ',' && s[i] != ';' {
				i++
			}
			val = s[vStart:i]
		}
		// First occurrence wins: a line that repeats a key is malformed, and
		// last-wins would let a trailing field overwrite a real value.
		if _, exists := out[key]; !exists {
			out[key] = val
		}
	}
	return out
}

func isKeyRune(c byte) bool {
	return c == '_' || c == '.' || c == '-' ||
		(c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// SortedKeys returns a map's keys sorted, for deterministic logging and tests.
func SortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
