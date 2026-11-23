package pipeline

import (
	"fmt"
	"regexp"
	"regexp/syntax"
	"strings"
)

// Regex is a compiled RE2 pattern with a bounded program size.
//
// ADR 0004 makes RE2 the only engine: linear time, no backreferences, no
// lookarounds. That removes catastrophic backtracking, but it does not remove
// the other way a config can hurt: a program with millions of instructions is
// linear and still slow, and it is linear *per event*. Compiling through
// regexp/syntax first lets us count instructions and refuse a pattern at config
// load rather than discovering it in the hot path.
type Regex struct {
	re  *regexp.Regexp
	src string
}

// MaxRegexProgram bounds a compiled pattern. 20 000 instructions is far above
// any real log pattern (a typical nginx line extraction is a few hundred) and
// far below the point where a per-event match becomes a throughput problem.
const MaxRegexProgram = 20_000

// CompileRegex compiles an RE2 pattern, refusing ones that are invalid or
// unreasonably large.
func CompileRegex(pattern string) (*Regex, error) {
	if pattern == "" {
		return nil, fmt.Errorf("%w: empty pattern", ErrConfig)
	}
	// Parse with Perl syntax: that is what regexp.Compile accepts, so the
	// instruction count we measure is the count that will run.
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return nil, fmt.Errorf("%w: %q: %v", ErrConfig, pattern, err)
	}
	if n := countProg(parsed.Simplify()); n > MaxRegexProgram {
		return nil, fmt.Errorf("%w: %q compiles to %d instructions (limit %d)",
			ErrConfig, pattern, n, MaxRegexProgram)
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("%w: %q: %v", ErrConfig, pattern, err)
	}
	return &Regex{re: re, src: pattern}, nil
}

// MustCompileRegex is for patterns that are part of the program, not user input.
func MustCompileRegex(pattern string) *Regex {
	re, err := CompileRegex(pattern)
	if err != nil {
		panic(err)
	}
	return re
}

// countProg walks the simplified syntax tree totalling instruction estimates.
// syntax.Prog is not reachable without compiling, and re.String() tells us
// nothing about size, so this sum over node kinds is the cheap approximation we
// can actually compute at config time. It is deliberately conservative.
func countProg(re *syntax.Regexp) int {
	n := 1
	for _, sub := range re.Sub {
		n += countProg(sub)
	}
	switch re.Op {
	case syntax.OpStar, syntax.OpPlus, syntax.OpQuest:
		n += 2
	case syntax.OpRepeat:
		n += 2 * re.Max
	case syntax.OpCapture:
		n += 2
	case syntax.OpLiteral, syntax.OpCharClass:
		n += len(re.Rune)
	}
	return n
}

// NumSubexp returns the number of capturing groups.
func (r *Regex) NumSubexp() int { return r.re.NumSubexp() }

// MatchString reports whether the pattern matches anywhere in s.
func (r *Regex) MatchString(s string) bool { return r.re.MatchString(s) }

// String returns the source pattern.
func (r *Regex) String() string { return r.src }

// FindStringSubmatch exposes capture groups.
func (r *Regex) FindStringSubmatch(s string) []string { return r.re.FindStringSubmatch(s) }

// FindAllStringSubmatch exposes all matches.
func (r *Regex) FindAllStringSubmatch(s string, n int) [][]string {
	return r.re.FindAllStringSubmatch(s, n)
}

// ReplaceAllString rewrites s.
func (r *Regex) ReplaceAllString(s, repl string) string { return r.re.ReplaceAllString(s, repl) }

// ReplaceAllLiteralString rewrites s without expanding $ in repl.
func (r *Regex) ReplaceAllLiteralString(s, repl string) string {
	return r.re.ReplaceAllLiteralString(s, repl)
}

// GlobToRegex converts a shell-style glob (*, ?, **) to an anchored RE2 pattern.
//
// Source paths arrive as globs from props.conf, and the difference between *
// and ** matters (one path segment versus any depth), so the conversion is
// explicit rather than relying on a library whose semantics we would have to
// document anyway.
func GlobToRegex(glob string) (*Regex, error) {
	if glob == "" {
		return nil, fmt.Errorf("%w: empty glob", ErrConfig)
	}
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(glob); i++ {
		c := glob[i]
		switch c {
		case '*':
			if i+1 < len(glob) && glob[i+1] == '*' {
				b.WriteString(".*")
				i++
			} else {
				// A single star does not cross a path separator.
				b.WriteString("[^/]*")
			}
		case '?':
			b.WriteString("[^/]")
		case '.', '+', '(', ')', '|', '[', ']', '{', '}', '^', '$', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteString("$")
	return CompileRegex(b.String())
}
