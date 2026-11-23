package spl

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Row is one result row: a bag of string fields plus the event identity it came
// from. Fields are strings for the same reason they are in SPL: a value that
// looks numeric in one event may be text in the next, and coercing at ingress
// would lose the original.
type Row struct {
	// TimeMs is _time. Kept separately because every stats-by-time path reads it.
	TimeMs int64 `json:"time_ms,omitempty"`
	// Bucket identifies the source bucket, so the search head can report which
	// shard served a row and can detect duplicate rows from replica reads.
	Bucket string `json:"bucket,omitempty"`
	// DocID is the doc id within Bucket.
	DocID uint32 `json:"doc_id,omitempty"`
	// Fields holds the row's values, keyed by field name.
	Fields map[string]string `json:"fields"`
}

// Clone returns a shallow copy with its own field map.
func (r *Row) Clone() *Row {
	f := make(map[string]string, len(r.Fields))
	for k, v := range r.Fields {
		f[k] = v
	}
	return &Row{TimeMs: r.TimeMs, Bucket: r.Bucket, DocID: r.DocID, Fields: f}
}

// Get returns a field, falling back to the event metadata.
func (r *Row) Get(name string) string {
	switch name {
	case "_time":
		return formatTime(r.TimeMs)
	case "_raw":
		return r.Fields["_raw"]
	}
	return r.Fields[name]
}

// Set writes a field.
func (r *Row) Set(name, value string) { r.Fields[name] = value }

// formatTime renders _time the way SPL displays it: ISO-8601 UTC with
// milliseconds, which sorts lexicographically in the same order as it sorts in
// time.
func formatTime(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z")
}

// Match evaluates a boolean expression against a row. A compile-time regex cache
// is per-call, so callers that evaluate many rows build the matcher once via
// Compile.
func Match(e Expr, r *Row) bool {
	switch v := e.(type) {
	case nil:
		return true
	case *MatchAllExpr:
		return true
	case *TermExpr:
		re, err := CompileTerm(v.Text)
		if err != nil {
			return false
		}
		return re.MatchString(r.Fields["_raw"])
	case *NotExpr:
		return !Match(v.Inner, r)
	case *BinaryExpr:
		if v.Op == "and" {
			return Match(v.Left, r) && Match(v.Right, r)
		}
		return Match(v.Left, r) || Match(v.Right, r)
	case *CompareExpr:
		return compareRow(v, r)
	}
	// A bare field reference in boolean position means "is present and truthy",
	// which SPL spells as `field` and which means what it does in a shell.
	if f, ok := e.(*FieldExpr); ok {
		val := r.Get(f.Name)
		return val != "" && val != "0" && !strings.EqualFold(val, "false")
	}
	return false
}

func compareRow(c *CompareExpr, r *Row) bool {
	left := r.Get(c.Field)
	right := exprValue(c.Value, r)

	lf, lerr := strconv.ParseFloat(left, 64)
	rf, rerr := strconv.ParseFloat(right, 64)
	if lerr == nil && rerr == nil {
		switch c.Op {
		case "=", "==":
			return lf == rf
		case "!=":
			return lf != rf
		case "<":
			return lf < rf
		case "<=":
			return lf <= rf
		case ">":
			return lf > rf
		case ">=":
			return lf >= rf
		}
	}
	switch c.Op {
	case "=", "==":
		if strings.Contains(right, "*") {
			re, err := CompileTerm(right)
			if err != nil {
				return false
			}
			return re.MatchString(left)
		}
		return left == right
	case "!=":
		return left != right
	case "<":
		return left < right
	case "<=":
		return left <= right
	case ">":
		return left > right
	case ">=":
		return left >= right
	}
	return false
}

// exprValue evaluates a value expression to a string.
func exprValue(e Expr, r *Row) string {
	switch v := e.(type) {
	case *TermExpr:
		return v.Text
	case *NumberExpr:
		return strconv.FormatFloat(v.Value, 'f', -1, 64)
	case *FieldExpr:
		return r.Get(v.Name)
	case *ArithExpr:
		l, lerr := strconv.ParseFloat(exprValue(v.Left, r), 64)
		rv, rerr := strconv.ParseFloat(exprValue(v.Right, r), 64)
		if lerr != nil || rerr != nil {
			return ""
		}
		switch v.Op {
		case "+":
			return strconv.FormatFloat(l+rv, 'f', -1, 64)
		case "-":
			return strconv.FormatFloat(l-rv, 'f', -1, 64)
		case "*":
			return strconv.FormatFloat(l*rv, 'f', -1, 64)
		case "/":
			if rv == 0 {
				return ""
			}
			return strconv.FormatFloat(l/rv, 'f', -1, 64)
		case "%":
			if rv == 0 {
				return ""
			}
			return strconv.FormatFloat(math.Mod(l, rv), 'f', -1, 64)
		}
	}
	return ""
}

// GroupKey builds the grouping key for a set of `by` fields. A separator that
// cannot occur in a value keeps ("a","bc") from colliding with ("ab","c").
func GroupKey(r *Row, by []string) string {
	if len(by) == 0 {
		return ""
	}
	var b strings.Builder
	for i, f := range by {
		if i > 0 {
			b.WriteByte(0x1e)
		}
		b.WriteString(r.Get(f))
	}
	return b.String()
}

// AggState is the running state of one aggregate in one group.
//
// Every supported function has a mergeable state, which is what makes shard-side
// partials exact: count sums, sum sums, min min, dc unions, and avg carries a sum
// and a count so the merge is a weighted mean rather than a mean of means.
type AggState struct {
	Sum   float64
	Count int64
	Min   float64
	Max   float64
	Have  bool
	// Set holds the distinct values for dc.
	Set map[string]struct{}
	// M2 is the sum of squared deviations from the mean, for stdev.
	M2 float64
}

// NewAggState returns a state initialised for the function.
func NewAggState(fn string) *AggState {
	st := &AggState{}
	if fn == "dc" {
		st.Set = make(map[string]struct{})
	}
	return st
}

// Add folds one row into the state.
func (s *AggState) Add(fn string, r *Row, field string) {
	switch fn {
	case "count":
		s.Count++
		if !s.Have {
			s.Min, s.Max, s.Have = 0, 0, true
		}
	case "dc":
		s.Set[r.Get(field)] = struct{}{}
		s.Count = int64(len(s.Set))
	case "sum":
		v, ok := numeric(r.Get(field))
		if ok {
			s.Sum += v
			s.Count++
			s.Have = true
		}
	case "avg":
		v, ok := numeric(r.Get(field))
		if ok {
			s.Count++
			// Welford, so the merge below can combine two partial means exactly.
			delta := v - s.Sum
			s.Sum += delta / float64(s.Count)
			s.M2 += delta * (v - s.Sum)
			s.Have = true
		}
	case "min":
		v, ok := numeric(r.Get(field))
		if ok {
			if !s.Have || v < s.Min {
				s.Min = v
			}
			s.Have = true
		}
	case "max":
		v, ok := numeric(r.Get(field))
		if ok {
			if !s.Have || v > s.Max {
				s.Max = v
			}
			s.Have = true
		}
	case "stdev":
		v, ok := numeric(r.Get(field))
		if ok {
			s.Count++
			delta := v - s.Sum
			s.Sum += delta / float64(s.Count)
			s.M2 += delta * (v - s.Sum)
			s.Have = true
		}
	}
}

// Merge folds another partial state into this one. This is the operation that
// makes distributed stats exact.
func (s *AggState) Merge(fn string, other *AggState) {
	switch fn {
	case "count":
		s.Count += other.Count
		s.Have = s.Have || other.Have
	case "dc":
		for k := range other.Set {
			s.Set[k] = struct{}{}
		}
		s.Count = int64(len(s.Set))
	case "sum", "min", "max":
		switch fn {
		case "sum":
			s.Sum += other.Sum
			s.Count += other.Count
		case "min":
			if other.Have && (!s.Have || other.Min < s.Min) {
				s.Min = other.Min
			}
		case "max":
			if other.Have && (!s.Have || other.Max > s.Max) {
				s.Max = other.Max
			}
		}
		s.Have = s.Have || other.Have
	case "avg", "stdev":
		// Chan's parallel variance update: combine two (count, mean, M2)
		// triples into one without revisiting the values.
		if other.Count == 0 {
			return
		}
		if s.Count == 0 {
			*s = *other
			return
		}
		n1, n2 := float64(s.Count), float64(other.Count)
		delta := other.Sum - s.Sum
		total := n1 + n2
		s.M2 += other.M2 + delta*delta*n1*n2/total
		s.Sum += delta * n2 / total
		s.Count += other.Count
		s.Have = true
	}
}

// Value renders the aggregate result as a string.
func (s *AggState) Value(fn string) string {
	switch fn {
	case "count":
		return strconv.FormatInt(s.Count, 10)
	case "dc":
		return strconv.FormatInt(int64(len(s.Set)), 10)
	case "sum":
		return strconv.FormatFloat(s.Sum, 'f', -1, 64)
	case "avg":
		if s.Count == 0 {
			return ""
		}
		return strconv.FormatFloat(s.Sum, 'f', -1, 64)
	case "min":
		if !s.Have {
			return ""
		}
		return strconv.FormatFloat(s.Min, 'f', -1, 64)
	case "max":
		if !s.Have {
			return ""
		}
		return strconv.FormatFloat(s.Max, 'f', -1, 64)
	case "stdev":
		if s.Count < 2 {
			return "0"
		}
		return strconv.FormatFloat(math.Sqrt(s.M2/float64(s.Count-1)), 'f', -1, 64)
	}
	return ""
}

func numeric(s string) (float64, bool) {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// Aggregate produces grouped rows. If by is empty the result is one row.
//
// The input is consumed once; the output order is by the group key's first
// appearance, then sorted by the grouping fields so a client sees a stable order
// without a sort stage.
func Aggregate(rows []*Row, aggs []Agg, by []string) []*Row {
	type group struct {
		key    string
		fields map[string]string
		states []*AggState
	}
	groups := make(map[string]*group)
	var order []string
	for _, r := range rows {
		key := GroupKey(r, by)
		g := groups[key]
		if g == nil {
			g = &group{key: key, fields: make(map[string]string, len(by))}
			for _, f := range by {
				g.fields[f] = r.Get(f)
			}
			g.states = make([]*AggState, len(aggs))
			for i, a := range aggs {
				g.states[i] = NewAggState(a.Func)
			}
			groups[key] = g
			order = append(order, key)
		}
		for i, a := range aggs {
			g.states[i].Add(a.Func, r, a.Field)
		}
	}
	if len(groups) == 0 && len(by) == 0 {
		// Aggregating nothing still yields one row of zeroes, which is what
		// `| stats count` must return so a dashboard shows 0 rather than no
		// data. Splunk does the same.
		g := &group{fields: map[string]string{}, states: make([]*AggState, len(aggs))}
		for i, a := range aggs {
			g.states[i] = NewAggState(a.Func)
		}
		groups[""] = g
		order = append(order, "")
	}

	out := make([]*Row, 0, len(groups))
	for _, key := range order {
		g := groups[key]
		fields := make(map[string]string, len(by)+len(aggs))
		for k, v := range g.fields {
			fields[k] = v
		}
		for i, a := range aggs {
			fields[a.As] = g.states[i].Value(a.Func)
		}
		out = append(out, &Row{Fields: fields})
	}
	if len(by) > 0 {
		sort.SliceStable(out, func(i, j int) bool {
			for _, f := range by {
				if out[i].Fields[f] != out[j].Fields[f] {
					return out[i].Fields[f] < out[j].Fields[f]
				}
			}
			return false
		})
	}
	return out
}

// PartialAgg is the shard-side output of a stats or timechart stage: one partial
// state per group, each mergeable into the head's final aggregate.
type PartialAgg struct {
	// Key is the group key, or the time bucket for timechart.
	Key    string
	TimeMs int64
	Fields map[string]string
	States []*AggState
}

// AggregatePartial computes partial states, the map half of a stats stage.
func AggregatePartial(rows []*Row, aggs []Agg, by []string) []*PartialAgg {
	index := make(map[string]*PartialAgg)
	var order []string
	for _, r := range rows {
		key := GroupKey(r, by)
		p := index[key]
		if p == nil {
			p = &PartialAgg{Key: key, Fields: make(map[string]string, len(by))}
			for _, f := range by {
				p.Fields[f] = r.Get(f)
			}
			p.States = make([]*AggState, len(aggs))
			for i, a := range aggs {
				p.States[i] = NewAggState(a.Func)
			}
			index[key] = p
			order = append(order, key)
		}
		for i, a := range aggs {
			p.States[i].Add(a.Func, r, a.Field)
		}
	}
	out := make([]*PartialAgg, 0, len(index))
	for _, k := range order {
		out = append(out, index[k])
	}
	return out
}

// MergePartials combines shard partials into final rows, the reduce half.
func MergePartials(partials []*PartialAgg, aggs []Agg, by []string) []*Row {
	index := make(map[string]*PartialAgg)
	var order []string
	for _, p := range partials {
		key := p.Key
		if p.TimeMs != 0 {
			key = strconv.FormatInt(p.TimeMs, 10)
		}
		cur := index[key]
		if cur == nil {
			clone := &PartialAgg{Key: p.Key, TimeMs: p.TimeMs, Fields: p.Fields, States: make([]*AggState, len(aggs))}
			for i := range aggs {
				clone.States[i] = NewAggState(aggs[i].Func)
			}
			index[key] = clone
			order = append(order, key)
			cur = clone
		}
		for i, a := range aggs {
			cur.States[i].Merge(a.Func, p.States[i])
		}
	}
	out := make([]*Row, 0, len(index))
	for _, key := range order {
		p := index[key]
		fields := make(map[string]string, len(p.Fields)+len(aggs))
		for k, v := range p.Fields {
			fields[k] = v
		}
		for i, a := range aggs {
			fields[a.As] = p.States[i].Value(a.Func)
		}
		row := &Row{Fields: fields}
		if p.TimeMs != 0 {
			row.TimeMs = p.TimeMs
			row.Fields["_time"] = formatTime(p.TimeMs)
		}
		out = append(out, row)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].TimeMs < out[j].TimeMs })
	return out
}

// Sort rows in place. Numeric values sort numerically when both sides parse, so
// a latency column does not order "100" before "9".
func Sort(rows []*Row, keys []SortKey, reverse bool) {
	sort.SliceStable(rows, func(i, j int) bool {
		for _, k := range keys {
			a, b := rows[i].Get(k.Field), rows[j].Get(k.Field)
			if a == b {
				continue
			}
			less := compareValues(a, b)
			if k.Desc {
				less = !less
			}
			return less
		}
		return false
	})
	if reverse {
		for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
			rows[i], rows[j] = rows[j], rows[i]
		}
	}
}

func compareValues(a, b string) bool {
	af, aerr := strconv.ParseFloat(a, 64)
	bf, berr := strconv.ParseFloat(b, 64)
	if aerr == nil && berr == nil {
		return af < bf
	}
	return a < b
}

// FormatTime exposes the _time rendering so a shard reader and a reduce stage
// agree on the format down to the millisecond.
func FormatTime(ms int64) string { return formatTime(ms) }
