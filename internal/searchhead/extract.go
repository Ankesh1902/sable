package searchhead

import (
	"strings"

	"github.com/sable-oss/sable/internal/spl"
)

// Search-time field extraction.
//
// A bucket stores the event's raw text and its metadata, not a column per
// extracted field. That is deliberate on the write path — an indexer accepting
// 500k events/s cannot afford to shred every event into columns whose names a
// config might change next week — but it means a query like `status=500` has no
// stored column to read.
//
// The answer is the one Splunk uses: extract at search time. A query names the
// fields it cares about, and only those are pulled out of _raw, once per row.
// This is not a stub for an index: a field that is not referenced costs nothing,
// and the extraction is the same key=value grammar the ingest pipeline uses, so
// a search sees the same values ingest saw.
//
// The alternative — extracting every pair on every row — would make an unfiltered
// browse pay for fields it never displays, which is the wrong trade for a search
// product where most queries touch a small part of the event.

// metadataFields are supplied by the reader and never need extraction.
var metadataFields = map[string]bool{
	"_raw": true, "host": true, "source": true, "sourcetype": true,
	"_time": true, "_indextime": true, "bucket_id": true,
}

// referencedFields walks a plan and returns every field name the query reads.
//
// Conservative on purpose: a name that appears anywhere is extracted, so a field
// used only inside an eval is available to it. Over-collecting costs a map entry;
// under-collecting silently returns nothing, which is the failure that made an
// earlier version of this searcher look like it had lost the data.
func referencedFields(plan *spl.Plan) map[string]bool {
	out := make(map[string]bool)
	add := func(name string) {
		if name != "" && !metadataFields[name] {
			out[name] = true
		}
	}
	var expr func(e spl.Expr)
	var node func(n spl.Node)
	expr = func(e spl.Expr) {
		switch v := e.(type) {
		case nil:
		case *spl.FieldExpr:
			add(v.Name)
		case *spl.CompareExpr:
			add(v.Field)
			expr(v.Value)
		case *spl.BinaryExpr:
			expr(v.Left)
			expr(v.Right)
		case *spl.NotExpr:
			expr(v.Inner)
		case *spl.ArithExpr:
			expr(v.Left)
			expr(v.Right)
		}
	}
	node = func(n spl.Node) {
		switch v := n.(type) {
		case *spl.SearchNode:
			expr(v.Expr)
		case *spl.WhereNode:
			expr(v.Expr)
		case *spl.EvalNode:
			for _, a := range v.Assignments {
				add(a.Field)
				expr(a.Expr)
			}
		case *spl.StatsNode:
			for _, a := range v.Aggs {
				add(a.Field)
			}
			for _, f := range v.By {
				add(f)
			}
		case *spl.TimechartNode:
			for _, a := range v.Aggs {
				add(a.Field)
			}
			add(v.By)
		case *spl.SortNode:
			for _, k := range v.Keys {
				add(k.Field)
			}
		}
	}
	for _, st := range plan.Map {
		node(st.Node)
	}
	for _, st := range plan.Reduce {
		node(st.Node)
	}
	return out
}

// extractFields pulls `name=value` pairs out of raw text for the requested names
// only. Values end at whitespace or a comma, which is what an access log, a
// key-value log and the ingest pipeline's own kv mode all do; a quoted value is
// recognised so a message containing spaces survives intact.
func extractFields(raw string, want map[string]bool, into map[string]string) {
	if len(want) == 0 || raw == "" {
		return
	}
	// JSON is the other shape a query commonly meets, and it separates with a
	// colon inside quotes. Trying it first costs one byte test on a document
	// that starts with '{' and a linear scan otherwise.
	if jsonFields(raw, want, into) {
		return
	}
	remaining := len(want)
	for i := 0; i < len(raw) && remaining > 0; {
		// Find the next '=' and take the identifier immediately before it.
		eq := strings.IndexByte(raw[i:], '=')
		if eq < 0 {
			return
		}
		eq += i
		start := eq
		for start > i && isIdentByte(raw[start-1]) {
			start--
		}
		if start == eq {
			// A leading '=' or one after a non-identifier: skip past it.
			i = eq + 1
			continue
		}
		name := raw[start:eq]
		valStart := eq + 1
		var val string
		if valStart < len(raw) && (raw[valStart] == '"' || raw[valStart] == '\'') {
			quote := raw[valStart]
			end := strings.IndexByte(raw[valStart+1:], quote)
			if end < 0 {
				val = raw[valStart+1:]
				i = len(raw)
			} else {
				val = raw[valStart+1 : valStart+1+end]
				i = valStart + 1 + end + 1
			}
		} else {
			end := valStart
			for end < len(raw) && !isValueEnd(raw[end]) {
				end++
			}
			val = raw[valStart:end]
			i = end
		}
		if want[name] {
			if _, exists := into[name]; !exists {
				into[name] = val
				remaining--
			}
		}
	}
}

// jsonFields extracts "name":value pairs from a JSON object. It returns whether
// the text looked like JSON at all, so the caller can fall back to key=value.
//
// A hand-rolled scanner rather than encoding/json: the input is one event, the
// output is a handful of strings, and unmarshalling into a map would allocate far
// more than the scan does while losing duplicate keys, which some event shapes
// rely on.
func jsonFields(raw string, want map[string]bool, into map[string]string) bool {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	remaining := len(want)
	for i := 0; i < len(trimmed) && remaining > 0; i++ {
		if trimmed[i] != '"' {
			continue
		}
		keyEnd := strings.IndexByte(trimmed[i+1:], '"')
		if keyEnd < 0 {
			return true
		}
		keyEnd += i + 1
		key := trimmed[i+1 : keyEnd]
		j := keyEnd + 1
		for j < len(trimmed) && (trimmed[j] == ' ' || trimmed[j] == '\t') {
			j++
		}
		if j >= len(trimmed) || trimmed[j] != ':' {
			i = keyEnd
			continue
		}
		j++
		for j < len(trimmed) && (trimmed[j] == ' ' || trimmed[j] == '\t') {
			j++
		}
		var val string
		if j < len(trimmed) && trimmed[j] == '"' {
			end := j + 1
			for end < len(trimmed) && trimmed[end] != '"' {
				if trimmed[end] == '\\' {
					end++
				}
				end++
			}
			if end > len(trimmed) {
				end = len(trimmed)
			}
			val = trimmed[j+1 : end]
			i = end
		} else {
			end := j
			for end < len(trimmed) && trimmed[end] != ',' && trimmed[end] != '}' && trimmed[end] != ' ' {
				end++
			}
			val = trimmed[j:end]
			i = end - 1
		}
		if want[key] {
			if _, exists := into[key]; !exists {
				into[key] = val
				remaining--
			}
		}
	}
	return true
}

func isIdentByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '.' || c == '-'
}

func isValueEnd(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == ',' || c == ']' || c == '}' || c == ')'
}

// ExtractAll pulls every `name=value` pair out of an event, for field
// discovery rather than for a query.
//
// A query knows which fields it wants, so extraction is limited to those and an
// unfiltered browse pays nothing. But the field sidebar and the expanded event
// row need the opposite: everything the event carries, so the analyst can see
// what is available before writing the query that names it. Discovery runs on a
// bounded sample for that reason — see Analyse.
func ExtractAll(raw string) map[string]string {
	out := make(map[string]string, 8)
	if raw == "" {
		return out
	}
	if strings.HasPrefix(strings.TrimSpace(raw), "{") {
		jsonAll(strings.TrimSpace(raw), out)
		return out
	}
	kvAll(raw, out)
	if len(out) == 0 {
		// Some events are logfmt with a different separator or a JSON array;
		// the JSON scanner is the only other shape worth trying.
		jsonAll(strings.TrimSpace(raw), out)
	}
	return out
}

// kvAll is the key=value scanner without a name filter.
func kvAll(raw string, into map[string]string) {
	for i := 0; i < len(raw); {
		eq := strings.IndexByte(raw[i:], '=')
		if eq < 0 {
			return
		}
		eq += i
		start := eq
		for start > i && isIdentByte(raw[start-1]) {
			start--
		}
		if start == eq {
			i = eq + 1
			continue
		}
		name := raw[start:eq]
		valStart := eq + 1
		var val string
		if valStart < len(raw) && (raw[valStart] == '"' || raw[valStart] == '\'') {
			quote := raw[valStart]
			end := strings.IndexByte(raw[valStart+1:], quote)
			if end < 0 {
				val = raw[valStart+1:]
				i = len(raw)
			} else {
				val = raw[valStart+1 : valStart+1+end]
				i = valStart + 1 + end + 1
			}
		} else {
			end := valStart
			for end < len(raw) && !isValueEnd(raw[end]) {
				end++
			}
			val = raw[valStart:end]
			i = end
		}
		if _, exists := into[name]; !exists {
			into[name] = val
		}
	}
}

// jsonAll extracts every top-level scalar from a JSON object. Nested objects
// and arrays are skipped rather than flattened: a nested key's bare name is
// ambiguous, and inventing a dotted path here would disagree with the wire
// format the ingest pipeline stores.
func jsonAll(raw string, into map[string]string) {
	if len(raw) < 2 || raw[0] != '{' {
		return
	}
	depth := 0
	for i := 1; i < len(raw); i++ {
		switch raw[i] {
		case '{', '[':
			depth++
			continue
		case '}', ']':
			depth--
			continue
		case '"':
		default:
			continue
		}
		if depth > 0 {
			continue
		}
		key, afterKey, ok := scanJSONString(raw, i)
		if !ok {
			return
		}
		j := afterKey
		for j < len(raw) && (raw[j] == ' ' || raw[j] == '\t') {
			j++
		}
		if j >= len(raw) || raw[j] != ':' {
			i = afterKey - 1
			continue
		}
		j++
		for j < len(raw) && (raw[j] == ' ' || raw[j] == '\t') {
			j++
		}
		if j >= len(raw) {
			return
		}
		switch raw[j] {
		case '"':
			val, after, ok := scanJSONString(raw, j)
			if !ok {
				return
			}
			if _, exists := into[key]; !exists {
				into[key] = val
			}
			i = after - 1
		case '{', '[':
			// Skip the nested value, tracking its own depth.
			inner := 0
			k := j
			for ; k < len(raw); k++ {
				switch raw[k] {
				case '{', '[':
					inner++
				case '}', ']':
					inner--
					if inner == 0 {
						k++
						goto done
					}
				}
			}
		done:
			i = k - 1
		default:
			start := j
			for j < len(raw) && raw[j] != ',' && raw[j] != '}' && raw[j] != '\n' {
				j++
			}
			val := strings.TrimSpace(raw[start:j])
			if val != "" && val != "null" {
				if _, exists := into[key]; !exists {
					into[key] = val
				}
			}
			i = j - 1
		}
	}
}

// scanJSONString reads a quoted string starting at raw[i] and returns its
// unescaped value and the index just past the closing quote.
func scanJSONString(raw string, i int) (string, int, bool) {
	if i >= len(raw) || raw[i] != '"' {
		return "", i, false
	}
	var b strings.Builder
	for j := i + 1; j < len(raw); j++ {
		switch raw[j] {
		case '\\':
			if j+1 < len(raw) {
				j++
				b.WriteByte(raw[j])
			}
		case '"':
			return b.String(), j + 1, true
		default:
			b.WriteByte(raw[j])
		}
	}
	return "", len(raw), false
}
