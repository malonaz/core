package postgres

import (
	"fmt"
	"strings"

	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
)

// wildcardValue is the LIKE pattern for the string constant e, when it starts or ends with `*`. A `*`
// anywhere else is an error.
func wildcardValue(e *expr.Expr) (like string, ok bool, err error) {
	value, isString := getStringConstValue(e)
	if !isString || !strings.Contains(value, "*") {
		return "", false, nil
	}
	if strings.Contains(strings.TrimSuffix(strings.TrimPrefix(value, "*"), "*"), "*") {
		return "", false, fmt.Errorf("a wildcard may only be the first or last character of %q", value)
	}
	return strings.ReplaceAll(value, "*", "%"), true, nil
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
