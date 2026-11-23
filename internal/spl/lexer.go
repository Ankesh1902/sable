// Package spl implements Sable's SPL dialect: a Splunk-compatible surface with
// stricter semantics and RE2-only regular expressions (ADR 0004).
//
// The query is compiled into a Plan whose stages are split into a *map* half that
// runs on each indexer next to the data and a *reduce* half that runs once on the
// search head. The split is not cosmetic: a stats stage is decomposed into
// distributable partial aggregates so a search over forty buckets does not ship
// forty buckets' worth of events across the network, while a sort or head stage
// is rewritten into a per-shard top-N whose merge is exact.
//
// Two rules keep the split honest:
//
//   - A stage is only map-safe if applying it per shard and concatenating gives
//     the same rows, in some order, as applying it once to everything.
//   - Aggregations are decomposed only when every function in them is
//     distributive or algebraic (count, sum, min, max, dc, avg, stdev). A median
//     would need the whole column, so it forces row transfer instead of pretending
//     to be a partial.
package spl

import (
	"fmt"
	"strings"
)

// TokenKind is the kind of a lexical token.
type TokenKind int

// Token kinds.
const (
	TokEOF TokenKind = iota
	TokBar
	TokIdent
	TokString
	TokNumber
	TokComma
	TokLParen
	TokRParen
	TokLBrace
	TokRBrace
	TokStar
	TokEq
	TokNe
	TokLt
	TokLe
	TokGt
	TokGe
	TokAnd
	TokOr
	TokNot
	TokMinus
	TokPlus
	TokSlash
	TokPercent
)

func (k TokenKind) String() string {
	switch k {
	case TokEOF:
		return "end of query"
	case TokBar:
		return "|"
	case TokIdent:
		return "identifier"
	case TokString:
		return "string"
	case TokNumber:
		return "number"
	case TokComma:
		return ","
	case TokLParen:
		return "("
	case TokRParen:
		return ")"
	case TokLBrace:
		return "{"
	case TokRBrace:
		return "}"
	case TokStar:
		return "*"
	case TokEq:
		return "="
	case TokNe:
		return "!="
	case TokLt:
		return "<"
	case TokLe:
		return "<="
	case TokGt:
		return ">"
	case TokGe:
		return ">="
	case TokAnd:
		return "AND"
	case TokOr:
		return "OR"
	case TokNot:
		return "NOT"
	case TokMinus:
		return "-"
	case TokPlus:
		return "+"
	case TokSlash:
		return "/"
	case TokPercent:
		return "%"
	}
	return "unknown"
}

// Token is one lexical token with its byte offset in the query, so errors can
// point at the offending text rather than at a line number in a log message.
type Token struct {
	Kind TokenKind
	Text string
	Pos  int
}

// SyntaxError is a parse failure with a position.
type SyntaxError struct {
	Query string
	Pos   int
	Msg   string
}

func (e *SyntaxError) Error() string {
	// A caret under the offending byte beats a paragraph describing it.
	start := e.Pos
	if start > len(e.Query) {
		start = len(e.Query)
	}
	return fmt.Sprintf("spl: %s at offset %d:\n  %s\n  %s^", e.Msg, e.Pos, e.Query, strings.Repeat(" ", start))
}

func syntaxErr(q string, pos int, format string, args ...any) *SyntaxError {
	return &SyntaxError{Query: q, Pos: pos, Msg: fmt.Sprintf(format, args...)}
}

func isWordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_'
}

// Lex splits a query into tokens.
//
// SPL is whitespace-insensitive except that whitespace separates terms, so the
// lexer skips it but a bare term like `error` becomes an identifier that the
// parser treats as a search term. Quoted strings keep their quotes off and their
// escapes resolved.
func Lex(q string) ([]Token, error) {
	var out []Token
	i := 0
	for i < len(q) {
		c := q[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '|':
			out = append(out, Token{TokBar, "|", i})
			i++
		case c == ',':
			out = append(out, Token{TokComma, ",", i})
			i++
		case c == '(':
			out = append(out, Token{TokLParen, "(", i})
			i++
		case c == ')':
			out = append(out, Token{TokRParen, ")", i})
			i++
		case c == '{':
			out = append(out, Token{TokLBrace, "{", i})
			i++
		case c == '}':
			out = append(out, Token{TokRBrace, "}", i})
			i++
		case c == '*':
			out = append(out, Token{TokStar, "*", i})
			i++
		case c == '+':
			out = append(out, Token{TokPlus, "+", i})
			i++
		case c == '-':
			out = append(out, Token{TokMinus, "-", i})
			i++
		case c == '/':
			out = append(out, Token{TokSlash, "/", i})
			i++
		case c == '%':
			out = append(out, Token{TokPercent, "%", i})
			i++
		case c == '=':
			if i+1 < len(q) && q[i+1] == '=' {
				out = append(out, Token{TokEq, "==", i})
				i += 2
			} else {
				out = append(out, Token{TokEq, "=", i})
				i++
			}
		case c == '!':
			if i+1 < len(q) && q[i+1] == '=' {
				out = append(out, Token{TokNe, "!=", i})
				i += 2
				continue
			}
			return nil, syntaxErr(q, i, "unexpected '!' (did you mean != ?)")
		case c == '<':
			if i+1 < len(q) && q[i+1] == '=' {
				out = append(out, Token{TokLe, "<=", i})
				i += 2
			} else {
				out = append(out, Token{TokLt, "<", i})
				i++
			}
		case c == '>':
			if i+1 < len(q) && q[i+1] == '=' {
				out = append(out, Token{TokGe, ">=", i})
				i += 2
			} else {
				out = append(out, Token{TokGt, ">", i})
				i++
			}
		case c == '"':
			// A double-quoted string is a literal; no interior newlines.
			start := i
			i++
			var b strings.Builder
			closed := false
			for i < len(q) {
				if q[i] == '\\' && i+1 < len(q) {
					switch q[i+1] {
					case 'n':
						b.WriteByte('\n')
					case 't':
						b.WriteByte('\t')
					case '"':
						b.WriteByte('"')
					case '\\':
						b.WriteByte('\\')
					default:
						b.WriteByte(q[i+1])
					}
					i += 2
					continue
				}
				if q[i] == '"' {
					i++
					closed = true
					break
				}
				b.WriteByte(q[i])
				i++
			}
			if !closed {
				return nil, syntaxErr(q, start, "unterminated string")
			}
			out = append(out, Token{TokString, b.String(), start})
		case c >= '0' && c <= '9':
			start := i
			for i < len(q) && (q[i] >= '0' && q[i] <= '9' || q[i] == '.' || q[i] == 'e' || q[i] == 'E' || q[i] == '-' || q[i] == '+') {
				// A '-' or '+' is only part of the number when it follows an
				// exponent; otherwise it starts the next token.
				if (q[i] == '-' || q[i] == '+') && !(i > start && (q[i-1] == 'e' || q[i-1] == 'E')) {
					break
				}
				i++
			}
			// A span like 1h or 30m is a number with a unit suffix. Swallowing
			// the suffix keeps `span=1h` one token instead of a number followed
			// by a stray identifier.
			if i < len(q) && (q[i] == 's' || q[i] == 'm' || q[i] == 'h' || q[i] == 'd') {
				if i+1 >= len(q) || !isWordByte(q[i+1]) {
					i++
				}
			}
			out = append(out, Token{TokNumber, q[start:i], start})
		default:
			// Identifiers include characters that appear in index names,
			// wildcarded field values and quoted-ish terms, because SPL treats
			// an unquoted term as both a field name and a search term depending
			// on position.
			start := i
			for i < len(q) {
				ch := q[i]
				if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' ||
					ch == '|' || ch == ',' || ch == '(' || ch == ')' || ch == '{' || ch == '}' ||
					ch == '=' || ch == '!' || ch == '<' || ch == '>' || ch == '*' || ch == '"' {
					break
				}
				i++
			}
			word := q[start:i]
			switch strings.ToUpper(word) {
			case "AND":
				out = append(out, Token{TokAnd, word, start})
			case "OR":
				out = append(out, Token{TokOr, word, start})
			case "NOT":
				out = append(out, Token{TokNot, word, start})
			default:
				out = append(out, Token{TokIdent, word, start})
			}
		}
	}
	out = append(out, Token{TokEOF, "", len(q)})
	return out, nil
}
