package postgres

import (
	"strings"

	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
)

// likeEscape is appended to every LIKE, so `\` escapes `%`, `_` and itself in its pattern.
const likeEscape = ` ESCAPE '\'`

var wildcardEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`)

// EscapeWildcards escapes s so a filter reads it as itself, with no wildcard.
func EscapeWildcards(s string) string {
	return wildcardEscaper.Replace(s)
}

// DecodeWildcards resolves the escapes of a string filter value and reports whether it holds an
// unescaped `*`.
func DecodeWildcards(s string) (literal string, wildcard bool) {
	p := parsePattern(s)
	return p.literal, p.wildcard
}

// pattern is a string filter value read for wildcards. `\*` is a literal `*` and `\\` a literal `\`;
// any other `\` stands for itself.
type pattern struct {
	// literal is the value with its escapes resolved.
	literal string
	// like is the LIKE pattern: an unescaped `*` is `%`, and `%`, `_` and `\` are escaped.
	like string
	// wildcard is whether the value holds an unescaped `*`.
	wildcard bool
}

func parsePattern(s string) pattern {
	var literal, like strings.Builder
	var wildcard bool
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '\\' && i+1 < len(s) && (s[i+1] == '*' || s[i+1] == '\\'):
			i++
			c = s[i]
		case c == '*':
			wildcard = true
			literal.WriteByte(c)
			like.WriteByte('%')
			continue
		}
		literal.WriteByte(c)
		if c == '%' || c == '_' || c == '\\' {
			like.WriteByte('\\')
		}
		like.WriteByte(c)
	}
	return pattern{literal: literal.String(), like: like.String(), wildcard: wildcard}
}

// wildcardValue is the string constant e, when it holds an unescaped `*`.
func wildcardValue(e *expr.Expr) (pattern, bool) {
	value, ok := getStringConstValue(e)
	if !ok {
		return pattern{}, false
	}
	p := parsePattern(value)
	return p, p.wildcard
}

func getStringConstValue(e *expr.Expr) (string, bool) {
	if e.GetConstExpr() == nil {
		return "", false
	}
	strVal, ok := e.GetConstExpr().GetConstantKind().(*expr.Constant_StringValue)
	if !ok {
		return "", false
	}
	return strVal.StringValue, true
}
