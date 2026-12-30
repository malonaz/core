package aip

import (
	"strconv"
	"strings"
)

// QuoteFilterValue formats value as a double-quoted AIP-160 string literal that
// matches only value itself. Every `*` is escaped, not only a leading or
// trailing one: canonicalizing an email address may strip the characters around it.
func QuoteFilterValue(value string) string {
	return strings.ReplaceAll(strconv.Quote(value), "*", `\*`)
}
