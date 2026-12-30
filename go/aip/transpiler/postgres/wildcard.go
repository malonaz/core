package postgres

import (
	"strings"

	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
)

// LiteralAsterisk marks a `\*` escape inside a parsed string constant so
// wildcardValue does not mistake it for a wildcard; every non-wildcard use
// turns it back into `*`. NUL cannot appear in a parsed filter (ParseFilter
// rejects it), so it never collides with caller input.
const LiteralAsterisk = "\x00"

var likeEscaper = strings.NewReplacer(
	`\`, `\\`,
	`%`, `\%`,
	`_`, `\_`,
	LiteralAsterisk, `*`,
)

// UnescapeLiteralAsterisk restores LiteralAsterisk markers to `*`.
func UnescapeLiteralAsterisk(value string) string {
	return strings.ReplaceAll(value, LiteralAsterisk, "*")
}

// wildcardValue is the LIKE pattern for the string constant e, when it starts or ends with `*`. Any
// other `*` (and any `\*` marked with LiteralAsterisk) is a literal character.
func wildcardValue(e *expr.Expr) (like string, ok bool) {
	value, isString := rawStringConstValue(e)
	if !isString {
		return "", false
	}
	body, leading := strings.CutPrefix(value, "*")
	body, trailing := strings.CutSuffix(body, "*")
	if !leading && !trailing {
		return "", false
	}
	body = likeEscaper.Replace(body)
	if leading {
		body = "%" + body
	}
	if trailing {
		body += "%"
	}
	return body, true
}

func rawStringConstValue(e *expr.Expr) (string, bool) {
	if e.GetConstExpr() == nil {
		return "", false
	}
	strVal, ok := e.GetConstExpr().GetConstantKind().(*expr.Constant_StringValue)
	if !ok {
		return "", false
	}
	return strVal.StringValue, true
}

func getStringConstValue(e *expr.Expr) (string, bool) {
	value, ok := rawStringConstValue(e)
	if !ok {
		return "", false
	}
	return UnescapeLiteralAsterisk(value), true
}
