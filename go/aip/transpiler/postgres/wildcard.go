package postgres

import (
	"fmt"
	"strings"

	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
)

// likeEscape is appended to every LIKE, so `\` escapes `%`, `_` and itself in its pattern.
const likeEscape = ` ESCAPE '\'`

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// pattern is a string filter value read for wildcards. A `*` is a wildcard only as the first or last
// character of the value.
type pattern struct {
	// like is the LIKE pattern: a wildcard is `%`, and `%`, `_` and `\` are escaped.
	like string
	// wildcard is whether the value starts or ends with `*`.
	wildcard bool
}

// wildcardValue is the string constant e, when it starts or ends with `*`. A `*` anywhere else is an
// error.
func wildcardValue(e *expr.Expr) (pattern, bool, error) {
	value, ok := getStringConstValue(e)
	if !ok || !strings.Contains(value, "*") {
		return pattern{}, false, nil
	}
	body := strings.TrimSuffix(strings.TrimPrefix(value, "*"), "*")
	if len(value) == 1 {
		body = ""
	}
	if strings.Contains(body, "*") {
		return pattern{}, false, fmt.Errorf("a wildcard may only be the first or last character of %q", value)
	}
	like := likeEscaper.Replace(body)
	if strings.HasPrefix(value, "*") {
		like = "%" + like
	}
	if len(value) > 1 && strings.HasSuffix(value, "*") {
		like += "%"
	}
	return pattern{like: like, wildcard: true}, true, nil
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
