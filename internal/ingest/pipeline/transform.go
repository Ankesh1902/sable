package pipeline

import (
	"fmt"
	"strings"
)

// Transform constructors. Each returns a Transform whose Apply does exactly one
// documented rewrite, so a props.conf TRANSFORMS chain is a list of named
// primitives rather than an opaque function.
//
// All of them return the input unchanged when it does not match, and never
// return nil: a transform that produced nil would truncate an event to nothing
// and look like data loss downstream.

// ReplaceTransform replaces every match of re with repl. repl may use $1
// expansion.
func ReplaceTransform(name string, re *Regex, repl string) Transform {
	return Transform{
		Name: name,
		Apply: func(raw []byte) []byte {
			if !re.MatchString(string(raw)) {
				return raw
			}
			return []byte(re.ReplaceAllString(string(raw), repl))
		},
	}
}

// StripTransform removes every match of re.
func StripTransform(name string, re *Regex) Transform {
	return Transform{
		Name: name,
		Apply: func(raw []byte) []byte {
			if !re.MatchString(string(raw)) {
				return raw
			}
			return []byte(re.ReplaceAllString(string(raw), ""))
		},
	}
}

// MaskTransform replaces the first capture group of re with a fixed marker. It
// exists so redaction is a supported props feature rather than a `sed` hack: a
// masked value is gone before the journal is written, so it cannot leak from a
// sealed bucket that outlives the config.
func MaskTransform(name string, re *Regex, mask string) Transform {
	return Transform{
		Name: name,
		Apply: func(raw []byte) []byte {
			s := string(raw)
			m := re.re.FindStringSubmatchIndex(s)
			if m == nil || len(m) < 4 || m[2] < 0 {
				return raw
			}
			// Rebuild around the group so only the captured span is replaced.
			out := make([]byte, 0, len(s)+len(mask))
			out = append(out, s[:m[2]]...)
			out = append(out, mask...)
			out = append(out, s[m[3]:]...)
			return out
		},
	}
}

// LowerTransform lowercases the whole event. It is mostly a test and diagnostic
// tool; real logs are matched case-insensitively at search time.
func LowerTransform(name string) Transform {
	return Transform{
		Name:  name,
		Apply: func(raw []byte) []byte { return []byte(strings.ToLower(string(raw))) },
	}
}

// PrefixTransform prepends text. Used to tag events from a shared source that
// arrives without a distinguishing field.
func PrefixTransform(name, prefix string) Transform {
	return Transform{
		Name: name,
		Apply: func(raw []byte) []byte {
			out := make([]byte, 0, len(prefix)+len(raw))
			out = append(out, prefix...)
			return append(out, raw...)
		},
	}
}

// ParseTransformSpec builds the common transforms from a props.conf style
// "kind:arg" string, so config can be data rather than Go.
//
// Supported kinds:
//
//	mask:<regex>=<marker>     replace capture group 1 with marker
//	strip:<regex>             remove matches
//	replace:<regex>=<text>    replace matches
//	prefix:<text>             prepend text
//	lower                     lowercase the event
func ParseTransformSpec(name, spec string) (Transform, error) {
	kind, rest, hasArg := strings.Cut(spec, ":")
	if !hasArg {
		// A kind that takes no argument ("lower") is written without a colon,
		// so a plain Cut would reject it as malformed.
		kind, rest = spec, ""
	}
	switch kind {
	case "lower":
		return LowerTransform(name), nil
	case "prefix":
		return PrefixTransform(name, rest), nil
	case "mask", "strip", "replace":
		pat := rest
		arg := ""
		if eq := strings.LastIndex(rest, "="); eq >= 0 {
			pat = rest[:eq]
			arg = rest[eq+1:]
		}
		re, err := CompileRegex(pat)
		if err != nil {
			return Transform{}, fmt.Errorf("transform %s: %w", name, err)
		}
		switch kind {
		case "mask":
			if re.NumSubexp() < 1 {
				return Transform{}, fmt.Errorf("%w: mask transform %q needs a capture group", ErrConfig, name)
			}
			if arg == "" {
				arg = "[REDACTED]"
			}
			return MaskTransform(name, re, arg), nil
		case "strip":
			return StripTransform(name, re), nil
		default:
			return ReplaceTransform(name, re, arg), nil
		}
	}
	return Transform{}, fmt.Errorf("%w: unknown transform kind %q", ErrConfig, kind)
}
