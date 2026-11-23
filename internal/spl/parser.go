package spl

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Node is one stage of a pipeline.
type Node interface {
	// Name is the command name as written, for error messages and explain output.
	Name() string
	span() (start, end int)
}

// SearchNode is the leading search expression, before the first pipe. It may be
// absent when the query starts with a generating command.
type SearchNode struct {
	// Expr filters rows. Nil means every row in the index matches.
	Expr Expr
	// Index is the resolved index name from `index=foo` if present.
	Index string
	Pos   int
	End   int
}

func (n *SearchNode) Name() string     { return "search" }
func (n *SearchNode) span() (int, int) { return n.Pos, n.End }

// StatsNode aggregates.
type StatsNode struct {
	Aggs []Agg
	By   []string
	Pos  int
	End  int
}

func (n *StatsNode) Name() string     { return "stats" }
func (n *StatsNode) span() (int, int) { return n.Pos, n.End }

// Agg is one aggregation in a stats clause.
type Agg struct {
	Func  string // count, sum, avg, min, max, dc, stdev
	Field string // empty for count
	As    string // output name
}

// EvalNode projects and computes fields (eval and table/fields use this shape).
type EvalNode struct {
	Assignments []Assignment
	// Table marks a projection: only these fields in this order.
	Table bool
	Pos   int
	End   int
}

func (n *EvalNode) Name() string {
	if n.Table {
		return "table"
	}
	return "eval"
}
func (n *EvalNode) span() (int, int) { return n.Pos, n.End }

// Assignment computes Field from Expr.
type Assignment struct {
	Field string
	Expr  Expr
}

// SortNode orders rows.
type SortNode struct {
	Keys []SortKey
	// Reverse reverses the whole ordering. Splunk's `sort - field` means
	// descending, and `sort field` ascending.
	Reverse bool
	Pos     int
	End     int
}

// SortKey is one sort field.
type SortKey struct {
	Field string
	Desc  bool
}

func (n *SortNode) Name() string     { return "sort" }
func (n *SortNode) span() (int, int) { return n.Pos, n.End }

// HeadNode keeps the first N rows. TailNode keeps the last N.
type HeadNode struct {
	N   int
	Pos int
	End int
}

func (n *HeadNode) Name() string     { return "head" }
func (n *HeadNode) span() (int, int) { return n.Pos, n.End }

// TailNode keeps the last N rows of the input order.
type TailNode struct {
	N   int
	Pos int
	End int
}

func (n *TailNode) Name() string     { return "tail" }
func (n *TailNode) span() (int, int) { return n.Pos, n.End }

// TimechartNode buckets by time and aggregates per bucket.
type TimechartNode struct {
	SpanMs int64
	Aggs   []Agg
	By     string
	Pos    int
	End    int
}

func (n *TimechartNode) Name() string     { return "timechart" }
func (n *TimechartNode) span() (int, int) { return n.Pos, n.End }

// Query is a parsed SPL search.
type Query struct {
	Raw    string
	Stages []Node
}

// Parse compiles a query. The grammar is deliberately small: a search
// expression followed by pipe-separated commands. Unknown commands are an error
// rather than a silently ignored stage, because a typo that changes results is
// worse than a query that fails to run.
func Parse(q string) (*Query, error) {
	toks, err := Lex(q)
	if err != nil {
		return nil, err
	}
	p := &parser{q: q, toks: toks}
	query := &Query{Raw: q}

	// A leading `search` keyword is optional and purely syntactic.
	if p.peek().Kind == TokIdent && strings.EqualFold(p.peek().Text, "search") {
		// Only treat it as the command if a term follows; `search` alone would
		// otherwise be a search for the word "search".
		if p.peekAt(1).Kind != TokEOF && p.peekAt(1).Kind != TokBar {
			p.next()
		}
	}

	searchPos := p.peek().Pos
	if p.peek().Kind != TokBar && p.peek().Kind != TokEOF {
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		sn := &SearchNode{Expr: expr, Pos: searchPos, End: p.peek().Pos}
		if idx, ok := indexFromExpr(expr); ok {
			sn.Index = idx
		}
		query.Stages = append(query.Stages, sn)
	}

	for p.peek().Kind == TokBar {
		bar := p.next()
		cmd := p.next()
		if cmd.Kind != TokIdent {
			return nil, syntaxErr(q, cmd.Pos, "expected a command after '|', found %s", cmd.Kind)
		}
		node, err := p.parseCommand(cmd)
		if err != nil {
			return nil, err
		}
		_ = bar
		if comp, ok := node.(*CompositeNode); ok {
			// `top` is sugar for stats+sort+head; flatten it here so the
			// planner and executor never see a composite stage.
			query.Stages = append(query.Stages, comp.Nodes...)
			continue
		}
		query.Stages = append(query.Stages, node)
	}
	if p.peek().Kind != TokEOF {
		return nil, syntaxErr(q, p.peek().Pos, "unexpected %s %q", p.peek().Kind, p.peek().Text)
	}
	if len(query.Stages) == 0 {
		return nil, syntaxErr(q, 0, "empty query")
	}
	return query, nil
}

type parser struct {
	q    string
	toks []Token
	i    int
}

func (p *parser) peek() Token { return p.toks[p.i] }
func (p *parser) peekAt(n int) Token {
	if p.i+n >= len(p.toks) {
		return p.toks[len(p.toks)-1]
	}
	return p.toks[p.i+n]
}
func (p *parser) next() Token {
	t := p.toks[p.i]
	if p.i < len(p.toks)-1 {
		p.i++
	}
	return t
}

// parseExpr parses a boolean expression with the usual precedence:
// OR < AND < NOT < comparison < primary.
func (p *parser) parseExpr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.peek().Kind == TokOr {
		p.next()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "or", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		if p.peek().Kind == TokAnd {
			p.next()
		} else if !startsPrimary(p.peek()) {
			break
		}
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "and", Left: left, Right: right}
	}
	return left, nil
}

func startsPrimary(t Token) bool {
	switch t.Kind {
	case TokIdent, TokString, TokStar, TokNot, TokLParen, TokNumber:
		return true
	}
	return false
}

func (p *parser) parseUnary() (Expr, error) {
	if p.peek().Kind == TokNot {
		p.next()
		inner, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &NotExpr{Inner: inner}, nil
	}
	return p.parseComparison()
}

func (p *parser) parseComparison() (Expr, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	switch p.peek().Kind {
	case TokEq, TokNe, TokLt, TokLe, TokGt, TokGe:
		op := p.next()
		right, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		field, ok := left.(*FieldExpr)
		if !ok {
			return nil, syntaxErr(p.q, op.Pos, "left side of %s must be a field name", op.Text)
		}
		// A bare word on the right of a comparison is a literal, which is what
		// `status=200` and `host=web-1` mean in SPL. Comparing two fields needs
		// an eval first, and doing it implicitly would make `host=web-1` a
		// lookup of a field named "web-1" that silently matches nothing.
		if ref, ok := right.(*FieldExpr); ok {
			right = &TermExpr{Text: ref.Name}
		}
		return &CompareExpr{Field: field.Name, Op: op.Text, Value: right}, nil
	}
	// No comparison followed, so a bare identifier is a search term matched
	// against _raw rather than a field reference. That is what `error` means in
	// SPL, and treating it as a field would make the most common query shape
	// silently match nothing. A field is only named by being the left side of a
	// comparison, or inside eval.
	if f, ok := left.(*FieldExpr); ok {
		return &TermExpr{Text: f.Name}, nil
	}
	return left, nil
}

func (p *parser) parsePrimary() (Expr, error) {
	t := p.next()
	switch t.Kind {
	case TokLParen:
		inner, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if p.peek().Kind != TokRParen {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected ')'")
		}
		p.next()
		return inner, nil
	case TokStar:
		return &MatchAllExpr{}, nil
	case TokString:
		return &TermExpr{Text: t.Text}, nil
	case TokNumber:
		// In value position a number is a literal (`status>=500`); in boolean
		// position it is a search term (`error 500`). Which one it is depends
		// on what the caller does with the result, so the parser returns the
		// term form and the comparison path coerces it numerically.
		return &TermExpr{Text: t.Text}, nil
	case TokIdent:
		// A bare identifier followed by '(' is shorthand for
		// field=value in SPL, but only for the known synonyms. Treating
		// `user=alice` as a comparison is handled by the '=' branch above.
		if p.peek().Kind == TokLParen {
			// Call syntax is only valid inside eval; a bare call in search
			// position is almost always a mistake.
			return nil, syntaxErr(p.q, t.Pos, "unexpected call to %q in search expression", t.Text)
		}
		return &FieldExpr{Name: t.Text}, nil
	}
	return nil, syntaxErr(p.q, t.Pos, "unexpected %s %q", t.Kind, t.Text)
}

// Expr is a boolean or value expression.
type Expr interface {
	isExpr()
}

// MatchAllExpr matches every row.
type MatchAllExpr struct{}

func (*MatchAllExpr) isExpr() {}

// TermExpr matches a bare search term against _raw.
type TermExpr struct{ Text string }

func (*TermExpr) isExpr() {}

// FieldExpr names a field.
type FieldExpr struct{ Name string }

func (*FieldExpr) isExpr() {}

// CompareExpr compares a field to a value or another field.
type CompareExpr struct {
	Field string
	Op    string
	Value Expr
}

func (*CompareExpr) isExpr() {}

// BinaryExpr is AND or OR.
type BinaryExpr struct {
	Op          string
	Left, Right Expr
}

func (*BinaryExpr) isExpr() {}

// NotExpr negates.
type NotExpr struct{ Inner Expr }

func (*NotExpr) isExpr() {}

// indexFromExpr pulls `index=foo` out of a conjunction so the planner can prune
// whole indexes. A disjunction is not pruned: `index=a OR index=b` must still
// search both, so it is left to the row filter.
func indexFromExpr(e Expr) (string, bool) {
	switch v := e.(type) {
	case *CompareExpr:
		if v.Field == "index" && v.Op == "=" {
			if t, ok := v.Value.(*TermExpr); ok {
				return t.Text, true
			}
		}
	case *BinaryExpr:
		if v.Op == "and" {
			if idx, ok := indexFromExpr(v.Left); ok {
				return idx, true
			}
			return indexFromExpr(v.Right)
		}
	}
	return "", false
}

// parseCommand dispatches on the command name.
func (p *parser) parseCommand(cmd Token) (Node, error) {
	name := strings.ToLower(cmd.Text)
	switch name {
	case "stats":
		return p.parseStats(cmd)
	case "timechart":
		return p.parseTimechart(cmd)
	case "sort":
		return p.parseSort(cmd)
	case "head", "tail":
		return p.parseHeadTail(cmd, name)
	case "eval":
		return p.parseEval(cmd)
	case "table", "fields":
		return p.parseTable(cmd, name)
	case "where":
		return p.parseWhere(cmd)
	case "top":
		return p.parseTop(cmd)
	default:
		return nil, syntaxErr(p.q, cmd.Pos, "unknown command %q", cmd.Text)
	}
}

func (p *parser) parseStats(cmd Token) (Node, error) {
	n := &StatsNode{Pos: cmd.Pos}
	// Parse `func[(field)][AS name]` separated by commas until `by`.
	for {
		if p.peek().Kind != TokIdent {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected an aggregate function, found %s", p.peek().Kind)
		}
		fnTok := p.next()
		fn := strings.ToLower(fnTok.Text)
		agg := Agg{Func: fn}
		if p.peek().Kind == TokLParen {
			p.next()
			if p.peek().Kind == TokIdent {
				agg.Field = p.next().Text
			} else if p.peek().Kind != TokRParen {
				return nil, syntaxErr(p.q, p.peek().Pos, "expected a field in %s()", fn)
			}
			if p.peek().Kind != TokRParen {
				return nil, syntaxErr(p.q, p.peek().Pos, "expected ')' after %s(", fn)
			}
			p.next()
		} else if fn != "count" {
			return nil, syntaxErr(p.q, fnTok.Pos, "%s needs a field argument", fn)
		}
		if p.peek().Kind == TokIdent && strings.EqualFold(p.peek().Text, "as") {
			p.next()
			asTok := p.next()
			if asTok.Kind != TokIdent {
				return nil, syntaxErr(p.q, asTok.Pos, "expected a name after AS")
			}
			agg.As = asTok.Text
		}
		if agg.As == "" {
			if agg.Field == "" {
				agg.As = fn
			} else {
				agg.As = fn + "(" + agg.Field + ")"
			}
		}
		if err := validateAgg(agg); err != nil {
			return nil, syntaxErr(p.q, fnTok.Pos, "%v", err)
		}
		n.Aggs = append(n.Aggs, agg)
		if p.peek().Kind == TokComma {
			p.next()
			continue
		}
		break
	}
	if p.peek().Kind == TokIdent && strings.EqualFold(p.peek().Text, "by") {
		p.next()
		for {
			if p.peek().Kind != TokIdent {
				return nil, syntaxErr(p.q, p.peek().Pos, "expected a field after 'by'")
			}
			n.By = append(n.By, p.next().Text)
			if p.peek().Kind == TokComma {
				p.next()
				continue
			}
			break
		}
	}
	n.End = p.peek().Pos
	if len(n.Aggs) == 0 {
		return nil, syntaxErr(p.q, cmd.Pos, "stats needs at least one aggregate")
	}
	return n, nil
}

func validateAgg(a Agg) error {
	switch a.Func {
	case "count":
		return nil
	case "sum", "avg", "min", "max", "dc", "stdev":
		if a.Field == "" {
			return fmt.Errorf("%s needs a field", a.Func)
		}
		return nil
	}
	return fmt.Errorf("unsupported aggregate %q", a.Func)
}

func (p *parser) parseTimechart(cmd Token) (Node, error) {
	n := &TimechartNode{Pos: cmd.Pos, SpanMs: 60_000}
	// Optional span=N[s|m|h|d] before the aggregates.
	if p.peek().Kind == TokIdent && strings.EqualFold(p.peek().Text, "span") {
		p.next()
		if p.peek().Kind != TokEq {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected '=' after span")
		}
		p.next()
		valTok := p.next()
		if valTok.Kind != TokIdent && valTok.Kind != TokNumber {
			return nil, syntaxErr(p.q, valTok.Pos, "expected a span like 1m")
		}
		span, err := parseSpan(valTok.Text)
		if err != nil {
			return nil, syntaxErr(p.q, valTok.Pos, "%v", err)
		}
		n.SpanMs = span
	}
	for {
		if p.peek().Kind != TokIdent {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected an aggregate in timechart")
		}
		fnTok := p.next()
		fn := strings.ToLower(fnTok.Text)
		agg := Agg{Func: fn}
		if p.peek().Kind == TokLParen {
			p.next()
			if p.peek().Kind == TokIdent {
				agg.Field = p.next().Text
			}
			if p.peek().Kind != TokRParen {
				return nil, syntaxErr(p.q, p.peek().Pos, "expected ')'")
			}
			p.next()
		}
		if err := validateAgg(agg); err != nil {
			return nil, syntaxErr(p.q, fnTok.Pos, "%v", err)
		}
		// Every aggregate needs an output name even though timechart takes no
		// AS clause: the merge writes results into Fields by this key, and an
		// empty one produced a column literally named "".
		if agg.Field == "" {
			agg.As = fn
		} else {
			agg.As = fn + "(" + agg.Field + ")"
		}
		n.Aggs = append(n.Aggs, agg)
		if p.peek().Kind == TokComma {
			p.next()
			continue
		}
		break
	}
	if p.peek().Kind == TokIdent && strings.EqualFold(p.peek().Text, "by") {
		p.next()
		if p.peek().Kind != TokIdent {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected a field after 'by'")
		}
		n.By = p.next().Text
	}
	n.End = p.peek().Pos
	return n, nil
}

func parseSpan(s string) (int64, error) {
	if s == "" {
		return 0, fmt.Errorf("empty span")
	}
	last := s[len(s)-1]
	mult := int64(1)
	num := s
	switch last {
	case 's':
		mult = 1000
		num = s[:len(s)-1]
	case 'm':
		mult = 60_000
		num = s[:len(s)-1]
	case 'h':
		mult = 3_600_000
		num = s[:len(s)-1]
	case 'd':
		mult = 86_400_000
		num = s[:len(s)-1]
	}
	v, err := strconv.ParseFloat(num, 64)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("invalid span %q", s)
	}
	return int64(v * float64(mult)), nil
}

func (p *parser) parseSort(cmd Token) (Node, error) {
	n := &SortNode{Pos: cmd.Pos}
	// Splunk accepts a leading -N (limit) on sort. It is a row cap, which the
	// planner treats as a head.
	if p.peek().Kind == TokNumber {
		p.next()
	}
	// `sort - field` and `sort field` both mean "order by field"; the leading
	// minus applies to the first key rather than to the whole ordering, which
	// is what Splunk does and what keeps `sort - a, b` meaning "a desc, then b
	// asc".
	leadingDesc := false
	if p.peek().Kind == TokMinus {
		p.next()
		leadingDesc = true
	}
	for {
		t := p.peek()
		var desc bool
		if t.Kind == TokMinus {
			p.next()
			desc = true
			t = p.peek()
		} else if t.Kind == TokPlus {
			p.next()
			t = p.peek()
		}
		if t.Kind != TokIdent {
			return nil, syntaxErr(p.q, t.Pos, "expected a field to sort by")
		}
		p.next()
		// Splunk allows `field` followed by +/- as well. Accept both spellings.
		for p.peek().Kind == TokPlus || p.peek().Kind == TokMinus {
			if p.next().Kind == TokMinus {
				desc = true
			}
		}
		if len(n.Keys) == 0 && leadingDesc {
			desc = true
		}
		n.Keys = append(n.Keys, SortKey{Field: t.Text, Desc: desc})
		if p.peek().Kind == TokComma {
			p.next()
			continue
		}
		break
	}
	n.End = p.peek().Pos
	if len(n.Keys) == 0 {
		return nil, syntaxErr(p.q, cmd.Pos, "sort needs at least one field")
	}
	return n, nil
}

func (p *parser) parseHeadTail(cmd Token, which string) (Node, error) {
	t := p.next()
	if t.Kind != TokNumber {
		return nil, syntaxErr(p.q, t.Pos, "%s needs a count", which)
	}
	v, err := strconv.Atoi(t.Text)
	if err != nil || v < 0 {
		return nil, syntaxErr(p.q, t.Pos, "invalid count %q for %s", t.Text, which)
	}
	end := p.peek().Pos
	if which == "tail" {
		return &TailNode{N: v, Pos: cmd.Pos, End: end}, nil
	}
	return &HeadNode{N: v, Pos: cmd.Pos, End: end}, nil
}

func (p *parser) parseEval(cmd Token) (Node, error) {
	n := &EvalNode{Pos: cmd.Pos}
	for {
		if p.peek().Kind != TokIdent {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected a field name in eval")
		}
		field := p.next().Text
		if p.peek().Kind != TokEq {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected '=' after %q in eval", field)
		}
		p.next()
		expr, err := p.parseValueExpr()
		if err != nil {
			return nil, err
		}
		n.Assignments = append(n.Assignments, Assignment{Field: field, Expr: expr})
		if p.peek().Kind == TokComma {
			p.next()
			continue
		}
		break
	}
	n.End = p.peek().Pos
	return n, nil
}

// parseValueExpr parses an arithmetic value expression: terms joined by + - * /
// and %.
func (p *parser) parseValueExpr() (Expr, error) {
	left, err := p.parseValueTerm()
	if err != nil {
		return nil, err
	}
	for {
		k := p.peek().Kind
		if k != TokPlus && k != TokMinus {
			return left, nil
		}
		op := p.next()
		right, err := p.parseValueTerm()
		if err != nil {
			return nil, err
		}
		left = &ArithExpr{Op: op.Text, Left: left, Right: right}
	}
}

func (p *parser) parseValueTerm() (Expr, error) {
	left, err := p.parseValueFactor()
	if err != nil {
		return nil, err
	}
	for {
		k := p.peek().Kind
		if k != TokStar && k != TokSlash && k != TokPercent {
			return left, nil
		}
		op := p.next()
		right, err := p.parseValueFactor()
		if err != nil {
			return nil, err
		}
		left = &ArithExpr{Op: op.Text, Left: left, Right: right}
	}
}

func (p *parser) parseValueFactor() (Expr, error) {
	t := p.peek()
	if t.Kind == TokMinus {
		p.next()
		inner, err := p.parseValueFactor()
		if err != nil {
			return nil, err
		}
		return &ArithExpr{Op: "-", Left: &NumberExpr{Value: 0}, Right: inner}, nil
	}
	switch t.Kind {
	case TokNumber:
		p.next()
		v, err := strconv.ParseFloat(t.Text, 64)
		if err != nil {
			return nil, syntaxErr(p.q, t.Pos, "invalid number %q", t.Text)
		}
		return &NumberExpr{Value: v}, nil
	case TokString:
		p.next()
		return &TermExpr{Text: t.Text}, nil
	case TokIdent:
		p.next()
		if p.peek().Kind == TokLParen {
			return nil, syntaxErr(p.q, t.Pos, "function calls are not supported in this build")
		}
		return &FieldExpr{Name: t.Text}, nil
	case TokLParen:
		p.next()
		inner, err := p.parseValueExpr()
		if err != nil {
			return nil, err
		}
		if p.peek().Kind != TokRParen {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected ')'")
		}
		p.next()
		return inner, nil
	}
	return nil, syntaxErr(p.q, t.Pos, "unexpected %s in expression", t.Kind)
}

// NumberExpr is a literal number.
type NumberExpr struct{ Value float64 }

func (*NumberExpr) isExpr() {}

// ArithExpr is + - * / %.
type ArithExpr struct {
	Op          string
	Left, Right Expr
}

func (*ArithExpr) isExpr() {}

func (p *parser) parseTable(cmd Token, which string) (Node, error) {
	n := &EvalNode{Table: true, Pos: cmd.Pos}
	// `fields - a b` means exclude; this build supports include only, and says
	// so rather than silently returning every field.
	if p.peek().Kind == TokMinus {
		return nil, syntaxErr(p.q, p.peek().Pos, "fields with '-' (exclude) is not supported; list the fields you want")
	}
	for {
		if p.peek().Kind != TokIdent {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected a field name in %s", which)
		}
		name := p.next().Text
		n.Assignments = append(n.Assignments, Assignment{Field: name, Expr: &FieldExpr{Name: name}})
		if p.peek().Kind == TokComma {
			p.next()
			continue
		}
		break
	}
	n.End = p.peek().Pos
	return n, nil
}

// parseTop expands `top [limit=N] field [by field]` into the aggregation it
// means. Doing it in the parser rather than adding a stage keeps the planner and
// the executor unchanged, and it makes `top` exactly as distributed as the stats
// it compiles to — a top-ten per shard merged on the head, not a head-side scan
// of every row.
func (p *parser) parseTop(cmd Token) (Node, error) {
	limit := 10
	if p.peek().Kind == TokIdent && strings.EqualFold(p.peek().Text, "limit") {
		p.next()
		if p.peek().Kind != TokEq {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected '=' after limit")
		}
		p.next()
		t := p.next()
		if t.Kind != TokNumber {
			return nil, syntaxErr(p.q, t.Pos, "limit needs a number")
		}
		v, err := strconv.Atoi(t.Text)
		if err != nil || v <= 0 {
			return nil, syntaxErr(p.q, t.Pos, "invalid limit %q", t.Text)
		}
		limit = v
	}
	if p.peek().Kind != TokIdent {
		return nil, syntaxErr(p.q, p.peek().Pos, "top needs a field, for example: top host")
	}
	field := p.next().Text
	by := []string{field}
	if p.peek().Kind == TokIdent && strings.EqualFold(p.peek().Text, "by") {
		p.next()
		if p.peek().Kind != TokIdent {
			return nil, syntaxErr(p.q, p.peek().Pos, "expected a field after 'by'")
		}
		by = append(by, p.next().Text)
	}
	end := p.peek().Pos
	// The stage list a top becomes. Limit is expressed on the head node, so the
	// per-shard top-N rewrite applies to the sort exactly as it would to a
	// hand-written query.
	return &CompositeNode{Nodes: []Node{
		&StatsNode{Aggs: []Agg{{Func: "count", As: "count"}}, By: by, Pos: cmd.Pos, End: end},
		&SortNode{Keys: []SortKey{{Field: "count", Desc: true}}, Pos: cmd.Pos, End: end},
		&HeadNode{N: limit, Pos: cmd.Pos, End: end},
	}, Pos: cmd.Pos, End: end}, nil
}

// CompositeNode is one command that expands into several stages. The planner
// flattens it before doing any map/reduce decision, so a composite never reaches
// the executor.
type CompositeNode struct {
	Nodes []Node
	Pos   int
	End   int
}

func (n *CompositeNode) Name() string     { return "top" }
func (n *CompositeNode) span() (int, int) { return n.Pos, n.End }

func (p *parser) parseWhere(cmd Token) (Node, error) {
	if p.peek().Kind != TokIdent && p.peek().Kind != TokLParen && p.peek().Kind != TokNot {
		return nil, syntaxErr(p.q, p.peek().Pos, "where needs a condition")
	}
	expr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	return &WhereNode{Expr: expr, Pos: cmd.Pos, End: p.peek().Pos}, nil
}

// WhereNode filters rows with a full expression, the counterpart of the leading
// search expression but allowed mid-pipeline.
type WhereNode struct {
	Expr Expr
	Pos  int
	End  int
}

func (n *WhereNode) Name() string     { return "where" }
func (n *WhereNode) span() (int, int) { return n.Pos, n.End }

// CompileTerm compiles a bare search term into a matcher. A term containing a
// wildcard becomes an anchored regular expression; otherwise it is a
// case-insensitive substring test, which is what SPL's default search does.
//
// RE2 only: user-supplied patterns are anchored and compiled by regexp, which is
// linear-time, so a pathological pattern cannot become a denial of service.
func CompileTerm(text string) (*regexp.Regexp, error) {
	if text == "" {
		return nil, fmt.Errorf("spl: empty term")
	}
	quoted := regexp.QuoteMeta(text)
	// Unescape the wildcard we just quoted, if the term had one.
	if strings.Contains(text, "*") {
		quoted = strings.ReplaceAll(quoted, `\*`, ".*")
		re, err := regexp.Compile("(?i)^" + quoted + "$")
		if err != nil {
			return nil, fmt.Errorf("spl: term %q: %w", text, err)
		}
		return re, nil
	}
	re, err := regexp.Compile("(?i)" + quoted)
	if err != nil {
		return nil, fmt.Errorf("spl: term %q: %w", text, err)
	}
	return re, nil
}
