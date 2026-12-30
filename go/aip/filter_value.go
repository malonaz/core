package aip

import (
	"strconv"
	"strings"
)

// QuoteFilterValue formats value as a double-quoted AIP-160 string literal that
// matches only value itself, escaping a leading or trailing `*` as `\*` so `=`
// and `:` do not read it as a wildcard.
func QuoteFilterValue(value string) string {
	quoted := strconv.Quote(value)
	inner := quoted[1 : len(quoted)-1]
	if strings.HasPrefix(inner, "*") {
		inner = `\*` + inner[1:]
		if len(value) > 1 && strings.HasSuffix(inner, "*") {
			inner = inner[:len(inner)-1] + `\*`
		}
	} else if strings.HasSuffix(inner, "*") {
		inner = inner[:len(inner)-1] + `\*`
	}
	return `"` + inner + `"`
}
