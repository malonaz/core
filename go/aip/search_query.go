package aip

import (
	"strings"
	"unicode"
)

const (
	// maxSearchTokens caps the tokens of one alternative and maxSearchAlternatives the alternatives
	// of a query, keeping adversarial queries cheap for the database to evaluate.
	maxSearchTokens       = 8
	maxSearchAlternatives = 4
	// searchOrOperator separates alternatives when it stands between two terms.
	searchOrOperator = "OR"
)

// searchTerm is one term of a query: a word's tokens, a quoted phrase's, or the OR keyword.
type searchTerm struct {
	tokens []string
	phrase bool
	or     bool
}

// BuildPrefixTSQuery normalizes a free-text query into a postgres tsquery
// expression (to be passed as a parameter to to_tsquery(config, $n)):
//   - Words are lowercased and split on any non-alphanumeric rune, which also
//     decomposes emails and phone numbers the way search documents index them;
//     each token is prefix-matched and all are AND-ed: "John Smi" -> "john:* & smi:*".
//   - A "quoted phrase" matches whole words, adjacent and in order:
//     `"rollback plan"` -> "(rollback <-> plan)".
//   - OR between two terms separates alternatives, binding loosest:
//     "deploy freeze OR moratorium" -> "(deploy:* & freeze:*) | moratorium:*".
//     Anywhere else (or lowercase) it is a plain word.
//
// An alternative keeps its first maxSearchTokens tokens, a query its first
// maxSearchAlternatives alternatives. Returns "" when the query holds no token.
func BuildPrefixTSQuery(query string) string {
	terms := lexSearchQuery(query)
	var alternatives [][]string
	var operands []string
	tokenCount := 0
	for i, term := range terms {
		if term.or {
			if i > 0 && !terms[i-1].or && i+1 < len(terms) && !terms[i+1].or {
				alternatives = append(alternatives, operands)
				operands, tokenCount = nil, 0
				continue
			}
			term = searchTerm{tokens: []string{strings.ToLower(searchOrOperator)}}
		}
		tokens := term.tokens[:min(len(term.tokens), maxSearchTokens-tokenCount)]
		tokenCount += len(tokens)
		switch {
		case len(tokens) == 0:
		case !term.phrase:
			for _, token := range tokens {
				operands = append(operands, token+":*")
			}
		case len(tokens) == 1:
			operands = append(operands, tokens[0])
		default:
			operands = append(operands, "("+strings.Join(tokens, " <-> ")+")")
		}
	}
	alternatives = append(alternatives, operands)
	if len(alternatives) == 1 {
		return strings.Join(operands, " & ")
	}

	alternatives = alternatives[:min(len(alternatives), maxSearchAlternatives)]
	parts := make([]string, 0, len(alternatives))
	for _, operands := range alternatives {
		part := strings.Join(operands, " & ")
		if len(operands) > 1 {
			part = "(" + part + ")"
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, " | ")
}

// lexSearchQuery splits a query into its terms, dropping those without a token.
// Quotes alternate free text and phrases; an unclosed quote runs to the end.
func lexSearchQuery(query string) []searchTerm {
	var terms []searchTerm
	for i, segment := range strings.Split(query, `"`) {
		if i%2 == 1 {
			if tokens := searchTokens(segment); len(tokens) > 0 {
				terms = append(terms, searchTerm{tokens: tokens, phrase: true})
			}
			continue
		}
		for _, word := range strings.Fields(segment) {
			if word == searchOrOperator {
				terms = append(terms, searchTerm{or: true})
				continue
			}
			if tokens := searchTokens(word); len(tokens) > 0 {
				terms = append(terms, searchTerm{tokens: tokens})
			}
		}
	}
	return terms
}

// searchTokens lowercases text and splits it on any non-alphanumeric rune.
func searchTokens(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}
