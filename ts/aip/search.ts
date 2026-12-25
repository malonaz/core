// Mirrors BuildPrefixTSQuery (go/aip/search_query.go): a token is a run
// of letters (Go's unicode.IsLetter, \p{L}) or decimal digits (unicode.IsDigit,
// \p{Nd}); a query without one is InvalidArgument server-side.
const SEARCHABLE_CHARACTER = /[\p{L}\p{Nd}]/u;

// Whether a Search RPC can run on the term.
export const hasSearchTerm = (term: string): boolean =>
  SEARCHABLE_CHARACTER.test(term);

// The trimmed term to search for, or '' when it holds nothing searchable.
export const searchableTerm = (term: string): string =>
  hasSearchTerm(term) ? term.trim() : '';
