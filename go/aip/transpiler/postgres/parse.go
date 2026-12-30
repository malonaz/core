package postgres

import (
	"errors"
	"io"
	"strings"

	"go.einride.tech/aip/filtering"
)

var (
	escapeAsterisks   = strings.NewReplacer(`\\`, `\\`, `\*`, `\x00`)
	unescapeAsterisks = strings.NewReplacer(`\\`, `\\`, `\*`, `*`)
	errNUL            = errors.New("a filter cannot contain a NUL character")
)

// ParseFilter parses and type-checks a filter for TranspileFilter. It adds to
// filtering.ParseFilterString the `\*` escape (for matching a literal `*` at
// the start or end of a string without triggering a wildcard) and refuses NUL
// bytes, both raw and escaped.
func ParseFilter(filter string, declarations *filtering.Declarations) (filtering.Filter, error) {
	if filter == "" {
		return filtering.ParseFilterString("", declarations)
	}
	if strings.ContainsRune(filter, '\x00') {
		return filtering.Filter{}, errNUL
	}

	var lexer filtering.Lexer
	lexer.Init(filter)

	var rewritten strings.Builder
	rewritten.Grow(len(filter))
	var previous filtering.TokenType
	for {
		token, err := lexer.Lex()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return filtering.Filter{}, err
		}
		if token.Type == filtering.TokenTypeString {
			unescaped := unescapeAsterisks.Replace(token.Value)
			if unquoted, err := (filtering.Token{Type: filtering.TokenTypeString, Value: unescaped}).Unquote(); err == nil && strings.ContainsRune(unquoted, '\x00') {
				return filtering.Filter{}, errNUL
			}
			// Quoted map keys after `.` have no wildcard semantics.
			if previous == filtering.TokenTypeDot {
				rewritten.WriteString(unescaped)
			} else {
				rewritten.WriteString(escapeAsterisks.Replace(token.Value))
			}
		} else {
			rewritten.WriteString(token.Value)
		}
		if token.Type != filtering.TokenTypeWhitespace {
			previous = token.Type
		}
	}
	return filtering.ParseFilterString(rewritten.String(), declarations)
}
