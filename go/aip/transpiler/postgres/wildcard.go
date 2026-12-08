package postgres

import (
	"strings"

	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
)

// wildcardValue is the LIKE pattern for the string constant e, when it starts or ends with `*`. Any
// other `*` is a literal character.
func wildcardValue(e *expr.Expr) (like string, ok bool) {
	value, isString := getStringConstValue(e)
	if !isString {
		return "", false
	}
	body, leading := strings.CutPrefix(value, "*")
	body, trailing := strings.CutSuffix(body, "*")
	if !leading && !trailing {
		return "", false
	}
	if leading {
		body = "%" + body
	}
	if trailing {
		body += "%"
	}
	return body, true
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
