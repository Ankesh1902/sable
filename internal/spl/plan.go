package spl

import (
	"fmt"
	"strings"
)

// StageKind is which side of the network a stage runs on.
type StageKind int

// Stage kinds.
const (
	// StageMap runs on every shard, next to the data.
	StageMap StageKind = iota
	// StageReduce runs once on the search head over the merged shard output.
	StageReduce
)

func (k StageKind) String() string {
	if k == StageMap {
		return "map"
	}
	return "reduce"
}

// Stage is one planned step.
type Stage struct {
	Kind StageKind
	Node Node
	// Partial marks a map-side aggregation: the shard emits PartialAgg values
	// rather than rows, and the reduce side is the matching MergePartials.
	Partial bool
	// Limit is a per-shard row cap imposed by a downstream head or sort
	// rewrite. Zero means no cap.
	Limit int
}

// Plan is a query ready to execute.
type Plan struct {
	Query *Query
	// Index is the index to search, empty if the query named none.
	Index string
	// Map runs on each shard.
	Map []Stage
	// Reduce runs once on the head, after merging.
	Reduce []Stage
	// Limit is the overall row cap the client asked for, zero if unbounded.
	Limit int
	// Aggs and By describe the final aggregation when the plan ends in stats.
	Aggs []Agg
	By   []string
	// Timechart, when non-nil, makes the output a time series.
	Timechart *TimechartNode
	// Explain is the human-readable split, for the UI's query inspector.
	Explain []string
}

// PlanQuery splits a parsed query into map and reduce stages.
//
// The algorithm walks the pipeline and decides, per stage, whether it can run
// per shard:
//
//   - search and where filter rows: map-safe.
//   - eval adds fields from the row: map-safe.
//   - table/fields project: map-safe.
//   - stats aggregates: map-safe as a partial; the head merges partials.
//   - timechart aggregates by time bucket: map-safe as a partial.
//   - sort/head/tail order rows: map-safe only as a per-shard top-N followed by
//     a head-side merge, which is exact for these three because they are
//     order-based selections and every shard's top-N contains its contribution
//     to the global top-N.
//
// A stage after an aggregation is *not* map-safe in general, because it operates
// on result rows rather than events: the head must do it. That is why the walk
// stops putting stages on the map side once a stats or timechart appears, apart
// from a final projection and head, which are pushed down with a limit.
func PlanQuery(q *Query) (*Plan, error) {
	p := &Plan{Query: q}
	p.Explain = append(p.Explain, "search: "+q.Raw)

	// Index pruning happens first: it is the largest win and it is static.
	// The index predicate is then removed from the row filter, because it has
	// already done its job by choosing which shards to ask. Leaving it in would
	// evaluate `index=main` against every row, and a row has no index field, so
	// the filter would reject all of them.
	for _, st := range q.Stages {
		if sn, ok := st.(*SearchNode); ok && sn.Index != "" {
			p.Index = sn.Index
			p.Explain = append(p.Explain, "index: "+sn.Index)
			sn.Expr = stripIndexPredicate(sn.Expr)
		}
	}

	aggregated := false
	for i, st := range q.Stages {
		switch n := st.(type) {
		case *SearchNode:
			p.Map = append(p.Map, Stage{Kind: StageMap, Node: n})
			p.Explain = append(p.Explain, fmt.Sprintf("map: %s", describeExpr(n.Expr)))

		case *WhereNode:
			if aggregated {
				p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
				p.Explain = append(p.Explain, fmt.Sprintf("reduce: %s", describeExpr(n.Expr)))
			} else {
				p.Map = append(p.Map, Stage{Kind: StageMap, Node: n})
				p.Explain = append(p.Explain, fmt.Sprintf("map: %s", describeExpr(n.Expr)))
			}

		case *EvalNode:
			if aggregated || n.Table {
				// A projection after aggregation is a head-side operation,
				// but a projection before it is a pure map win.
				if aggregated {
					p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
					p.Explain = append(p.Explain, "reduce: "+n.Name())
				} else {
					p.Map = append(p.Map, Stage{Kind: StageMap, Node: n})
					p.Explain = append(p.Explain, "map: "+n.Name())
				}
			} else {
				p.Map = append(p.Map, Stage{Kind: StageMap, Node: n})
				p.Explain = append(p.Explain, "map: eval")
			}

		case *StatsNode:
			if aggregated {
				return nil, fmt.Errorf("spl: stats after an aggregation is not supported; combine the aggregates")
			}
			aggregated = true
			p.Aggs = n.Aggs
			p.By = n.By
			p.Map = append(p.Map, Stage{Kind: StageMap, Node: n, Partial: true})
			p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
			p.Explain = append(p.Explain, fmt.Sprintf("map*: partial %s (merged on head)", describeAggs(n.Aggs)))

		case *TimechartNode:
			if aggregated {
				return nil, fmt.Errorf("spl: timechart after an aggregation is not supported")
			}
			aggregated = true
			p.Aggs = n.Aggs
			p.Timechart = n
			if n.By != "" {
				p.By = []string{n.By}
			}
			p.Map = append(p.Map, Stage{Kind: StageMap, Node: n, Partial: true})
			p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
			p.Explain = append(p.Explain, fmt.Sprintf("map*: partial timechart span=%dms", n.SpanMs))

		case *SortNode:
			// Push a top-N down if a head follows, because the head is the
			// only reason the full order matters. Without a head the client
			// asked for every row in order, so each shard still sorts (cheap,
			// local) and the head merges.
			limit := headAfter(q.Stages, i)
			if limit > 0 && !aggregated {
				p.Map = append(p.Map, Stage{Kind: StageMap, Node: n, Limit: limit})
				p.Explain = append(p.Explain, fmt.Sprintf("map: sort + top-%d", limit))
				p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
				p.Explain = append(p.Explain, "reduce: merge sorted shards")
			} else {
				p.Map = append(p.Map, Stage{Kind: StageMap, Node: n})
				p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
				p.Explain = append(p.Explain, "map: sort shard; reduce: merge sorted shards")
			}

		case *HeadNode:
			p.Limit = n.N
			if aggregated {
				// After an aggregation the rows are few: one head on the head.
				p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
				p.Explain = append(p.Explain, fmt.Sprintf("reduce: head %d", n.N))
			} else {
				p.Map = append(p.Map, Stage{Kind: StageMap, Node: n})
				p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
				p.Explain = append(p.Explain, fmt.Sprintf("map: head %d per shard; reduce: head %d", n.N, n.N))
			}

		case *TailNode:
			// Tail is the one ordering stage that cannot be pushed down: the
			// global last N rows may all come from one shard, so a per-shard
			// tail would drop rows the answer needs.
			if aggregated {
				p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
				p.Explain = append(p.Explain, fmt.Sprintf("reduce: tail %d", n.N))
			} else {
				p.Reduce = append(p.Reduce, Stage{Kind: StageReduce, Node: n})
				p.Explain = append(p.Explain, fmt.Sprintf("reduce: tail %d (cannot be pushed down; needs every row)", n.N))
			}

		default:
			return nil, fmt.Errorf("spl: unplanned stage %s", st.Name())
		}
	}

	// A plan that transfers raw rows and then only keeps the first N should say
	// so, because it is the difference between a fast search and a slow one.
	if p.Limit > 0 && !aggregated && len(p.Map) == 0 {
		p.Explain = append(p.Explain, "warning: no pushdown possible; every shard row is transferred")
	}
	return p, nil
}

// headAfter returns N if a head N stage appears after position i, so a sort can
// be rewritten into a top-N.
func headAfter(stages []Node, i int) int {
	for j := i + 1; j < len(stages); j++ {
		if h, ok := stages[j].(*HeadNode); ok {
			return h.N
		}
	}
	return 0
}

// stripIndexPredicate removes `index=...` from a conjunction. A disjunction keeps
// it: `index=a OR index=b` cannot be answered from one index, so the planner must
// not prune to either, and the row filter has to see the real predicate.
func stripIndexPredicate(e Expr) Expr {
	b, ok := e.(*BinaryExpr)
	if isIndexPredicate(e) {
		return nil
	}
	if !ok || b.Op != "and" {
		return e
	}
	left := stripIndexPredicate(b.Left)
	right := stripIndexPredicate(b.Right)
	if left == nil {
		return right
	}
	if right == nil {
		return left
	}
	return &BinaryExpr{Op: "and", Left: left, Right: right}
}

// isIndexPredicate reports whether e is exactly an index comparison.
func isIndexPredicate(e Expr) bool {
	c, ok := e.(*CompareExpr)
	return ok && c.Field == "index"
}

func describeAggs(aggs []Agg) string {
	parts := make([]string, len(aggs))
	for i, a := range aggs {
		if a.Field != "" {
			parts[i] = a.Func + "(" + a.Field + ")"
		} else {
			parts[i] = a.Func
		}
	}
	return strings.Join(parts, ", ")
}

func describeExpr(e Expr) string {
	switch v := e.(type) {
	case nil:
		return "*"
	case *MatchAllExpr:
		return "*"
	case *TermExpr:
		return "\"" + v.Text + "\""
	case *FieldExpr:
		return v.Name
	case *CompareExpr:
		return v.Field + " " + v.Op + " " + describeExpr(v.Value)
	case *BinaryExpr:
		return "(" + describeExpr(v.Left) + " " + strings.ToUpper(v.Op) + " " + describeExpr(v.Right) + ")"
	case *NotExpr:
		return "NOT " + describeExpr(v.Inner)
	}
	return "?"
}

// Compile is a convenience that parses and plans in one step.
func Compile(q string) (*Plan, error) {
	parsed, err := Parse(q)
	if err != nil {
		return nil, err
	}
	return PlanQuery(parsed)
}
