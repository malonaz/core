package aip

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
	"go.einride.tech/aip/filtering"

	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	librarypb "github.com/malonaz/core/genproto/test/library/v1"
)

func escapeDollar(s string) string {
	return strings.ReplaceAll(s, "$", "@")
}

func TestFilteringRequestParser_NewParser(t *testing.T) {
	tests := []struct {
		name         string
		createParser func() error
		wantErr      bool
	}{
		{
			name: "valid parser creation - Author",
			createParser: func() error {
				_, err := NewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())
				return err
			},
		},
		{
			name: "valid parser creation - Shelf",
			createParser: func() error {
				_, err := NewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())
				return err
			},
		},
		{
			name: "valid parser creation - Book",
			createParser: func() error {
				_, err := NewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())
				return err
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.createParser()
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestFilteringRequestParser_BasicFieldFilters(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
		wantErr        bool
	}{
		{
			name:           "string field equality",
			filter:         `display_name = "John Doe"`,
			expectedClause: "WHERE (author.display_name = $1)",
			expectedParams: []any{"John Doe"},
		},
		{
			name:           "string field with special characters",
			filter:         `email_address = "user@example.com"`,
			expectedClause: "WHERE (author.email_address = $1)",
			expectedParams: []any{"user@example.com"},
		},
		{
			name:           "empty filter",
			filter:         "",
			expectedClause: "",
			expectedParams: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestFilteringRequestParser_ComparisonOperators(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
		wantErr        bool
	}{
		{
			name:           "string equality",
			filter:         `title = "The Great Gatsby"`,
			expectedClause: "WHERE (book.title = $1)",
			expectedParams: []any{"The Great Gatsby"},
		},
		{
			name:           "string not equal",
			filter:         `title != "Excluded"`,
			expectedClause: "WHERE (book.title IS NULL OR book.title != $1)",
			expectedParams: []any{"Excluded"},
		},
		{
			name:           "integer greater than",
			filter:         `publication_year > 2000`,
			expectedClause: "WHERE (book.publication_year > $1)",
			expectedParams: []any{int64(2000)},
		},
		{
			name:           "integer less than",
			filter:         `publication_year < 2020`,
			expectedClause: "WHERE (book.publication_year IS NULL OR book.publication_year < $1)",
			expectedParams: []any{int64(2020)},
		},
		{
			name:           "integer greater than or equal",
			filter:         `publication_year >= 1990`,
			expectedClause: "WHERE (book.publication_year >= $1)",
			expectedParams: []any{int64(1990)},
		},
		{
			name:           "integer less than or equal",
			filter:         `publication_year <= 2010`,
			expectedClause: "WHERE (book.publication_year IS NULL OR book.publication_year <= $1)",
			expectedParams: []any{int64(2010)},
		},
		{
			name:           "integer equality",
			filter:         `publication_year = 1984`,
			expectedClause: "WHERE (book.publication_year = $1)",
			expectedParams: []any{int64(1984)},
		},
		{
			name:           "integer not equal",
			filter:         `publication_year != 1999`,
			expectedClause: "WHERE (book.publication_year IS NULL OR book.publication_year != $1)",
			expectedParams: []any{int64(1999)},
		},
		{
			name:           "string greater than (lexical)",
			filter:         `title > "A"`,
			expectedClause: "WHERE (book.title > $1)",
			expectedParams: []any{"A"},
		},
		{
			name:           "string less than (lexical)",
			filter:         `title < "Z"`,
			expectedClause: "WHERE (book.title IS NULL OR book.title < $1)",
			expectedParams: []any{"Z"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestFilteringRequestParser_LogicalOperators(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
		wantErr        bool
	}{
		{
			name:           "AND with two conditions",
			filter:         `display_name = "John" AND biography = "Author bio"`,
			expectedClause: "WHERE ((author.display_name = $1) AND (author.biography = $2))",
			expectedParams: []any{"John", "Author bio"},
		},
		{
			name:           "AND with three conditions",
			filter:         `display_name = "John" AND biography = "Bio" AND email_address = "john@test.com"`,
			expectedClause: "WHERE (((author.display_name = $1) AND (author.biography = $2)) AND (author.email_address = $3))",
			expectedParams: []any{"John", "Bio", "john@test.com"},
		},
		{
			name:           "OR with two conditions",
			filter:         `display_name = "John" OR display_name = "Jane"`,
			expectedClause: "WHERE ((author.display_name = $1) OR (author.display_name = $2))",
			expectedParams: []any{"John", "Jane"},
		},
		{
			name:           "OR with three conditions",
			filter:         `display_name = "A" OR display_name = "B" OR display_name = "C"`,
			expectedClause: "WHERE (((author.display_name = $1) OR (author.display_name = $2)) OR (author.display_name = $3))",
			expectedParams: []any{"A", "B", "C"},
		},
		{
			name:           "NOT with comparison",
			filter:         `NOT display_name = "Excluded"`,
			expectedClause: "WHERE (NOT COALESCE(author.display_name = $1, FALSE))",
			expectedParams: []any{"Excluded"},
		},
		{
			name:           "NOT with parentheses",
			filter:         `NOT (display_name = "A" OR display_name = "B")`,
			expectedClause: "WHERE (NOT COALESCE((author.display_name = $1) OR (author.display_name = $2), FALSE))",
			expectedParams: []any{"A", "B"},
		},
		{
			name:           "minus operator with comparison",
			filter:         `-display_name = "Excluded"`,
			expectedClause: "WHERE (NOT COALESCE(author.display_name = $1, FALSE))",
			expectedParams: []any{"Excluded"},
		},
		{
			name:           "AND and OR combined with parentheses",
			filter:         `(display_name = "John" OR display_name = "Jane") AND NOT email_address = "spam@test.com"`,
			expectedClause: "WHERE (((author.display_name = $1) OR (author.display_name = $2)) AND (NOT COALESCE(author.email_address = $3, FALSE)))",
			expectedParams: []any{"John", "Jane", "spam@test.com"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestFilteringRequestParser_OperatorPrecedence(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
	}{
		{
			name:           "OR has higher precedence than AND",
			filter:         `display_name = "A" AND display_name = "B" OR display_name = "C"`,
			expectedClause: "WHERE ((author.display_name = $1) AND ((author.display_name = $2) OR (author.display_name = $3)))",
			expectedParams: []any{"A", "B", "C"},
		},
		{
			name:           "explicit parentheses override precedence",
			filter:         `(display_name = "A" AND display_name = "B") OR display_name = "C"`,
			expectedClause: "WHERE (((author.display_name = $1) AND (author.display_name = $2)) OR (author.display_name = $3))",
			expectedParams: []any{"A", "B", "C"},
		},
		{
			name:           "multiple OR groups with AND",
			filter:         `display_name = "A" AND display_name = "B" OR display_name = "C" AND display_name = "D" OR display_name = "E"`,
			expectedClause: "WHERE (((author.display_name = $1) AND ((author.display_name = $2) OR (author.display_name = $3))) AND ((author.display_name = $4) OR (author.display_name = $5)))",
			expectedParams: []any{"A", "B", "C", "D", "E"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestFilteringRequestParser_TraversalOperator(t *testing.T) {
	t.Run("Author metadata", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
			wantErr        bool
		}{
			{
				name:           "nested string field",
				filter:         `metadata.country = "USA"`,
				expectedClause: "WHERE (author.metadata->>'country' = $1)",
				expectedParams: []any{"USA"},
			},
			{
				name:    "undefined nested field",
				filter:  `metadata.undefined_field = "test"`,
				wantErr: true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				if tc.wantErr {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("Shelf metadata with integer", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			{
				name:           "nested integer field equality",
				filter:         `metadata.capacity = 100`,
				expectedClause: "WHERE ((shelf.legacy_meta->>'capacity')::bigint = $1)",
				expectedParams: []any{int64(100)},
			},
			{
				name:           "nested integer field greater than",
				filter:         `metadata.capacity > 50`,
				expectedClause: "WHERE ((shelf.legacy_meta->>'capacity')::bigint > $1)",
				expectedParams: []any{int64(50)},
			},
			{
				name:           "nested integer field less than or equal",
				filter:         `metadata.capacity <= 200`,
				expectedClause: "WHERE (shelf.legacy_meta IS NOT NULL AND ((shelf.legacy_meta->>'capacity')::bigint IS NULL OR (shelf.legacy_meta->>'capacity')::bigint <= $1))",
				expectedParams: []any{int64(200)},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListShelvesRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("Book metadata strings", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			{
				name:           "nested summary field",
				filter:         `metadata.summary = "A great book"`,
				expectedClause: "WHERE (book.metadata->>'summary' = $1)",
				expectedParams: []any{"A great book"},
			},
			{
				name:           "nested language field",
				filter:         `metadata.language = "en"`,
				expectedClause: "WHERE (book.metadata->>'language' = $1)",
				expectedParams: []any{"en"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})
}

func TestFilteringRequestParser_HasOperator(t *testing.T) {
	t.Run("Author fields", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
			wantErr        bool
		}{
			{
				name:           "string field is present",
				filter:         `display_name:*`,
				expectedClause: "WHERE (author.display_name IS NOT NULL AND author.display_name != '')",
				expectedParams: []any{},
			},
			{
				name:           "string field is not present",
				filter:         `NOT display_name:*`,
				expectedClause: "WHERE (NOT (author.display_name IS NOT NULL AND author.display_name != ''))",
				expectedParams: []any{},
			},
			{
				name:           "nested message field is present",
				filter:         `metadata:*`,
				expectedClause: "WHERE (author.metadata IS NOT NULL)",
				expectedParams: []any{},
			},
			{
				name:           "nested message field is not present",
				filter:         `-metadata:*`,
				expectedClause: "WHERE (NOT (author.metadata IS NOT NULL))",
				expectedParams: []any{},
			},
			{
				name:           "repeated string contains value",
				filter:         `email_addresses:"john@example.com"`,
				expectedClause: "WHERE ($1 = ANY(author.email_addresses))",
				expectedParams: []any{"john@example.com"},
			},
			{
				name:           "repeated string contains value with NOT",
				filter:         `NOT email_addresses:"spam@example.com"`,
				expectedClause: "WHERE (NOT COALESCE($1 = ANY(author.email_addresses), FALSE))",
				expectedParams: []any{"spam@example.com"},
			},
			{
				name:           "repeated field is present",
				filter:         `email_addresses:*`,
				expectedClause: "WHERE (author.email_addresses IS NOT NULL AND COALESCE(array_length(author.email_addresses, 1), 0) > 0)",
				expectedParams: []any{},
			},
			{
				name:           "map contains key",
				filter:         `labels:"environment"`,
				expectedClause: "WHERE (COALESCE(author.labels, '{}') ? $1)",
				expectedParams: []any{"environment"},
			},
			{
				name:           "map does not contain key",
				filter:         `NOT labels:"deprecated"`,
				expectedClause: "WHERE (NOT (COALESCE(author.labels, '{}') ? $1))",
				expectedParams: []any{"deprecated"},
			},
			{
				name:           "map field is present",
				filter:         `labels:*`,
				expectedClause: "WHERE (author.labels IS NOT NULL AND author.labels != '{}'::jsonb)",
				expectedParams: []any{},
			},
			{
				name:           "map key has specific value",
				filter:         `labels.environment:"production"`,
				expectedClause: "WHERE (author.labels @> $1::jsonb)",
				expectedParams: []any{`{"environment":"production"}`},
			},
			{
				name:           "map key equals specific value",
				filter:         `labels.environment = "staging"`,
				expectedClause: "WHERE (author.labels @> $1::jsonb)",
				expectedParams: []any{`{"environment":"staging"}`},
			},
			{
				name:           "has combined with AND",
				filter:         `email_addresses:"john@example.com" AND display_name = "John"`,
				expectedClause: "WHERE (($1 = ANY(author.email_addresses)) AND (author.display_name = $2))",
				expectedParams: []any{"john@example.com", "John"},
			},
			{
				name:           "presence check combined with equality",
				filter:         `display_name:* AND display_name = "John"`,
				expectedClause: "WHERE ((author.display_name IS NOT NULL AND author.display_name != '') AND (author.display_name = $1))",
				expectedParams: []any{"John"},
			},
			{
				name:           "timestamp field is present",
				filter:         `create_time:*`,
				expectedClause: "WHERE (author.create_time IS NOT NULL)",
				expectedParams: []any{},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				if tc.wantErr {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("Shelf enum field", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			{
				name:           "enum field is present",
				filter:         `genre:*`,
				expectedClause: "WHERE (shelf.genre IS NOT NULL AND shelf.genre != 0)",
				expectedParams: []any{},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListShelvesRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("Book integer field", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			{
				name:           "integer field is present",
				filter:         `publication_year:*`,
				expectedClause: "WHERE (book.publication_year IS NOT NULL AND book.publication_year != 0)",
				expectedParams: []any{},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})
}

func TestFilteringRequestParser_WildcardStringMatching(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
		wantErr        bool
	}{
		{
			name:           "string starts with",
			filter:         `display_name = "John*"`,
			expectedClause: "WHERE (author.display_name LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"John%"},
		},
		{
			name:           "string ends with",
			filter:         `display_name = "*Smith"`,
			expectedClause: "WHERE (author.display_name LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"%Smith"},
		},
		{
			name:           "string contains",
			filter:         `display_name = "*middle*"`,
			expectedClause: "WHERE (author.display_name LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"%middle%"},
		},
		{
			name:           "nested string starts with",
			filter:         `metadata.country = "United*"`,
			expectedClause: "WHERE (author.metadata->>'country' LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"United%"},
		},
		{
			name:           "nested string starts with, by has",
			filter:         `metadata.country:"United*"`,
			expectedClause: "WHERE (author.metadata->>'country' LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"United%"},
		},
		{
			name:           "nested string ends with",
			filter:         `metadata.country = "*Kingdom"`,
			expectedClause: "WHERE (author.metadata->>'country' LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"%Kingdom"},
		},
		{
			name:           "wildcard in middle",
			filter:         `display_name = "pre*fix"`,
			expectedClause: "WHERE (author.display_name LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"pre%fix"},
		},
		{
			name:           "wildcard with AND",
			filter:         `display_name = "John*" AND email_address = "john@example.com"`,
			expectedClause: "WHERE ((author.display_name LIKE $1 ESCAPE '\\') AND (author.email_address = $2))",
			expectedParams: []any{"John%", "john@example.com"},
		},
		{
			name:           "wildcard with OR",
			filter:         `display_name = "John*" OR display_name = "Jane*"`,
			expectedClause: "WHERE ((author.display_name LIKE $1 ESCAPE '\\') OR (author.display_name LIKE $2 ESCAPE '\\'))",
			expectedParams: []any{"John%", "Jane%"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestFilteringRequestParser_Timestamps(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
		wantErr        bool
	}{
		{
			name:           "timestamp equals",
			filter:         `create_time = "2024-01-15T10:30:00Z"`,
			expectedClause: "WHERE (author.create_time = $1)",
			expectedParams: []any{time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC)},
		},
		{
			name:           "timestamp greater than",
			filter:         `create_time > "2024-01-01T00:00:00Z"`,
			expectedClause: "WHERE (author.create_time > $1)",
			expectedParams: []any{time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
		},
		{
			name:           "timestamp less than",
			filter:         `create_time < "2024-12-31T23:59:59Z"`,
			expectedClause: "WHERE (author.create_time < $1)",
			expectedParams: []any{time.Date(2024, 12, 31, 23, 59, 59, 0, time.UTC)},
		},
		{
			name:           "timestamp greater than or equal",
			filter:         `create_time >= "2024-06-01T00:00:00Z"`,
			expectedClause: "WHERE (author.create_time >= $1)",
			expectedParams: []any{time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)},
		},
		{
			name:           "timestamp less than or equal",
			filter:         `update_time <= "2024-06-30T23:59:59Z"`,
			expectedClause: "WHERE (author.update_time <= $1)",
			expectedParams: []any{time.Date(2024, 6, 30, 23, 59, 59, 0, time.UTC)},
		},
		{
			name:           "timestamp with positive UTC offset",
			filter:         `create_time > "2024-01-15T10:30:00+05:30"`,
			expectedClause: "WHERE (author.create_time > $1)",
			expectedParams: []any{time.Date(2024, 1, 15, 5, 0, 0, 0, time.UTC)},
		},
		{
			name:           "timestamp with negative UTC offset",
			filter:         `create_time < "2024-01-15T10:30:00-08:00"`,
			expectedClause: "WHERE (author.create_time < $1)",
			expectedParams: []any{time.Date(2024, 1, 15, 18, 30, 0, 0, time.UTC)},
		},
		{
			name:           "timestamp range with AND",
			filter:         `create_time >= "2024-01-01T00:00:00Z" AND create_time < "2024-02-01T00:00:00Z"`,
			expectedClause: "WHERE ((author.create_time >= $1) AND (author.create_time < $2))",
			expectedParams: []any{time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC)},
		},
		{
			name:           "timestamp field is present",
			filter:         `create_time:*`,
			expectedClause: "WHERE (author.create_time IS NOT NULL)",
			expectedParams: []any{},
		},
		{
			name:           "nullable timestamp delete_time",
			filter:         `delete_time:*`,
			expectedClause: "WHERE (author.delete_time IS NOT NULL)",
			expectedParams: []any{},
		},
		{
			name:    "invalid timestamp format",
			filter:  `create_time > "not-a-timestamp")`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestFilteringRequestParser_Dates(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())
	sep := pgtype.Date{Time: time.Date(2025, time.September, 1, 0, 0, 0, 0, time.UTC), Valid: true}
	oct := pgtype.Date{Time: time.Date(2025, time.October, 1, 0, 0, 0, 0, time.UTC), Valid: true}

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
		wantErr        bool
	}{
		{
			name:           "date equals",
			filter:         `opened_date = "2025-09-01"`,
			expectedClause: "WHERE (shelf.opened_date = $1)",
			expectedParams: []any{sep},
		},
		{
			// NULL is absent: it differs from every day.
			name:           "date not equals admits NULL",
			filter:         `opened_date != "2025-09-01"`,
			expectedClause: "WHERE (shelf.opened_date IS NULL OR shelf.opened_date != $1)",
			expectedParams: []any{sep},
		},
		{
			name:           "date range",
			filter:         `opened_date >= "2025-09-01" AND opened_date < "2025-10-01"`,
			expectedClause: "WHERE ((shelf.opened_date >= $1) AND (shelf.opened_date < $2))",
			expectedParams: []any{sep, oct},
		},
		{
			name:           "date presence",
			filter:         `opened_date:*`,
			expectedClause: "WHERE (shelf.opened_date IS NOT NULL)",
			expectedParams: []any{},
		},
		{
			name:    "malformed date",
			filter:  `opened_date = "2025--0-01"`,
			wantErr: true,
		},
		{
			name:    "timestamp is not a date",
			filter:  `opened_date = "2025-09-01T00:00:00Z"`,
			wantErr: true,
		},
		{
			name:    "wildcard is not a date",
			filter:  `opened_date = "2025-*"`,
			wantErr: true,
		},
		{
			name:    "number is not a date",
			filter:  `opened_date = 20250901`,
			wantErr: true,
		},
		{
			name:    "date has no value match",
			filter:  `opened_date:"2025-09-01"`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListShelvesRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestFilteringRequestParser_Enums(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
		wantErr        bool
	}{
		{
			name:           "enum equality - FICTION",
			filter:         `genre = SHELF_GENRE_FICTION`,
			expectedClause: "WHERE (shelf.genre = $1)",
			expectedParams: []any{int64(1)},
		},
		{
			name:           "enum equality - NON_FICTION",
			filter:         `genre = SHELF_GENRE_NON_FICTION`,
			expectedClause: "WHERE (shelf.genre = $1)",
			expectedParams: []any{int64(2)},
		},
		{
			name:           "enum equality - SCIENCE_FICTION",
			filter:         `genre = SHELF_GENRE_SCIENCE_FICTION`,
			expectedClause: "WHERE (shelf.genre = $1)",
			expectedParams: []any{int64(3)},
		},
		{
			name:           "enum equality - HISTORY",
			filter:         `genre = SHELF_GENRE_HISTORY`,
			expectedClause: "WHERE (shelf.genre = $1)",
			expectedParams: []any{int64(4)},
		},
		{
			name:           "enum equality - BIOGRAPHY",
			filter:         `genre = SHELF_GENRE_BIOGRAPHY`,
			expectedClause: "WHERE (shelf.genre = $1)",
			expectedParams: []any{int64(5)},
		},
		{
			name:           "enum unspecified matches NULL",
			filter:         `genre = SHELF_GENRE_UNSPECIFIED`,
			expectedClause: "WHERE (shelf.genre IS NULL OR shelf.genre = $1)",
			expectedParams: []any{int64(0)},
		},
		{
			name:           "enum not equal",
			filter:         `genre != SHELF_GENRE_FICTION`,
			expectedClause: "WHERE (shelf.genre IS NULL OR shelf.genre != $1)",
			expectedParams: []any{int64(1)},
		},
		{
			name:           "enum presence check",
			filter:         `genre:*`,
			expectedClause: "WHERE (shelf.genre IS NOT NULL AND shelf.genre != 0)",
			expectedParams: []any{},
		},
		{
			name:    "invalid enum value",
			filter:  `genre = INVALID_GENRE`,
			wantErr: true,
		},
		{
			name:           "enum with AND",
			filter:         `genre = SHELF_GENRE_FICTION AND display_name = "Fiction Shelf"`,
			expectedClause: "WHERE ((shelf.genre = $1) AND (shelf.display_name = $2))",
			expectedParams: []any{int64(1), "Fiction Shelf"},
		},
		{
			name:           "multiple enum conditions with OR",
			filter:         `genre = SHELF_GENRE_FICTION OR genre = SHELF_GENRE_SCIENCE_FICTION`,
			expectedClause: "WHERE ((shelf.genre = $1) OR (shelf.genre = $2))",
			expectedParams: []any{int64(1), int64(3)},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListShelvesRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestFilteringRequestParser_TypeValidation(t *testing.T) {
	t.Run("Author type mismatches", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

		tests := []struct {
			name   string
			filter string
		}{
			{
				name:   "string field with integer value",
				filter: `display_name = 123`,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
				_, err := parser.Parse(request)
				require.Error(t, err, "expected type mismatch error for: %s", tc.filter)
			})
		}
	})

	t.Run("Book type mismatches", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())

		tests := []struct {
			name   string
			filter string
		}{
			{
				name:   "integer field with string value",
				filter: `publication_year = "not_a_number"`,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				_, err := parser.Parse(request)
				require.Error(t, err, "expected type mismatch error for: %s", tc.filter)
			})
		}
	})

	t.Run("Shelf type mismatches", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())

		tests := []struct {
			name   string
			filter string
		}{
			{
				name:   "enum field with string value",
				filter: `genre = "FICTION"`,
			},
			{
				name:   "enum field with integer value",
				filter: `genre = 1`,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListShelvesRequest{Filter: tc.filter}
				_, err := parser.Parse(request)
				require.Error(t, err, "expected type mismatch error for: %s", tc.filter)
			})
		}
	})
}

func TestFilteringRequestParser_ErrorCases(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	tests := []struct {
		name   string
		filter string
	}{
		{
			name:   "undefined field",
			filter: `undefined_field = "value"`,
		},
		{
			name:   "undefined nested field",
			filter: `metadata.undefined = "value"`,
		},
		{
			name:   "missing value after operator",
			filter: `display_name =`,
		},
		{
			name:   "unbalanced parentheses - missing close",
			filter: `(display_name = "John"`,
		},
		{
			name:   "unbalanced parentheses - missing open",
			filter: `display_name = "John")`,
		},
		{
			name:   "invalid operator",
			filter: `display_name === "test"`,
		},
		{
			name:   "empty parentheses",
			filter: `()`,
		},
		{
			name:   "double operator",
			filter: `display_name = = "test"`,
		},
		{
			name:   "missing operand for AND",
			filter: `display_name = "test" AND`,
		},
		{
			name:   "missing operand for OR",
			filter: `OR display_name = "test"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
			_, err := parser.Parse(request)
			require.Error(t, err, "expected error for invalid filter: %s", tc.filter)
		})
	}
}

func TestFilteringRequestParser_ComplexFilters(t *testing.T) {
	t.Run("Author complex filters", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			{
				name:           "multi-condition query",
				filter:         `display_name = "John" AND email_address = "john@test.com" AND metadata.country = "USA"`,
				expectedClause: "WHERE (((author.display_name = $1) AND (author.email_address = $2)) AND (author.metadata->>'country' = $3))",
				expectedParams: []any{"John", "john@test.com", "USA"},
			},
			{
				name:           "presence checks combined",
				filter:         `display_name:* AND metadata:* AND email_addresses:*`,
				expectedClause: "WHERE (((author.display_name IS NOT NULL AND author.display_name != '') AND (author.metadata IS NOT NULL)) AND (author.email_addresses IS NOT NULL AND COALESCE(array_length(author.email_addresses, 1), 0) > 0))",
				expectedParams: []any{},
			},
			{
				name:           "wildcard string with map check",
				filter:         `display_name = "John*" AND labels:"env"`,
				expectedClause: "WHERE ((author.display_name LIKE $1 ESCAPE '\\') AND (COALESCE(author.labels, '{}') ? $2))",
				expectedParams: []any{"John%", "env"},
			},
			{
				name:           "repeated field with other conditions",
				filter:         `email_addresses:"john@test.com" AND display_name = "John"`,
				expectedClause: "WHERE (($1 = ANY(author.email_addresses)) AND (author.display_name = $2))",
				expectedParams: []any{"john@test.com", "John"},
			},
			{
				name:           "map key value and nested combined",
				filter:         `labels.env = "prod" AND metadata.country = "USA"`,
				expectedClause: "WHERE ((author.labels @> $1::jsonb) AND (author.metadata->>'country' = $2))",
				expectedParams: []any{`{"env":"prod"}`, "USA"},
			},
			{
				name:           "multiple OR groups",
				filter:         `(display_name = "John" OR display_name = "Jane") AND (email_address = "a@test.com" OR email_address = "b@test.com")`,
				expectedClause: "WHERE (((author.display_name = $1) OR (author.display_name = $2)) AND ((author.email_address = $3) OR (author.email_address = $4)))",
				expectedParams: []any{"John", "Jane", "a@test.com", "b@test.com"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("Shelf complex filters with enum", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			{
				name:           "enum with string and nested int",
				filter:         `genre = SHELF_GENRE_FICTION AND display_name = "My Shelf" AND metadata.capacity > 50`,
				expectedClause: "WHERE (((shelf.genre = $1) AND (shelf.display_name = $2)) AND ((shelf.legacy_meta->>'capacity')::bigint > $3))",
				expectedParams: []any{int64(1), "My Shelf", int64(50)},
			},
			{
				name:           "multiple enums with OR",
				filter:         `(genre = SHELF_GENRE_FICTION OR genre = SHELF_GENRE_NON_FICTION) AND metadata.capacity >= 100`,
				expectedClause: "WHERE (((shelf.genre = $1) OR (shelf.genre = $2)) AND ((shelf.legacy_meta->>'capacity')::bigint >= $3))",
				expectedParams: []any{int64(1), int64(2), int64(100)},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListShelvesRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("Book complex filters with integers", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			{
				name:           "integer range with string",
				filter:         `publication_year >= 2000 AND publication_year < 2020 AND title = "My Book*"`,
				expectedClause: "WHERE (((book.publication_year >= $1) AND (book.publication_year IS NULL OR book.publication_year < $2)) AND (book.title LIKE $3 ESCAPE '\\'))",
				expectedParams: []any{int64(2000), int64(2020), "My Book%"},
			},
			{
				name:           "nested metadata with labels",
				filter:         `metadata.language = "en" AND labels:"category"`,
				expectedClause: "WHERE ((book.metadata->>'language' = $1) AND (COALESCE(book.labels, '{}') ? $2))",
				expectedParams: []any{"en", "category"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})
}

func TestFilteringRequestParser_SelectivePaths(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())

	t.Run("allowed paths work", func(t *testing.T) {
		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			{
				name:           "title is allowed",
				filter:         `title = "The Book"`,
				expectedClause: "WHERE (book.title = $1)",
				expectedParams: []any{"The Book"},
			},
			{
				name:           "author is allowed",
				filter:         `author = "organizations/123/authors/456"`,
				expectedClause: "WHERE (book.author = $1)",
				expectedParams: []any{"organizations/123/authors/456"},
			},
			{
				name:           "isbn is allowed",
				filter:         `isbn = "978-3-16-148410-0"`,
				expectedClause: "WHERE (book.isbn = $1)",
				expectedParams: []any{"978-3-16-148410-0"},
			},
			{
				name:           "publication_year is allowed",
				filter:         `publication_year = 2024`,
				expectedClause: "WHERE (book.publication_year = $1)",
				expectedParams: []any{int64(2024)},
			},
			{
				name:           "metadata.summary via wildcard",
				filter:         `metadata.summary = "A summary"`,
				expectedClause: "WHERE (book.metadata->>'summary' = $1)",
				expectedParams: []any{"A summary"},
			},
			{
				name:           "metadata.language via wildcard",
				filter:         `metadata.language = "en"`,
				expectedClause: "WHERE (book.metadata->>'language' = $1)",
				expectedParams: []any{"en"},
			},
			{
				name:           "labels is allowed",
				filter:         `labels:"category"`,
				expectedClause: "WHERE (COALESCE(book.labels, '{}') ? $1)",
				expectedParams: []any{"category"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("disallowed paths fail", func(t *testing.T) {
		tests := []struct {
			name   string
			filter string
		}{
			{
				name:   "name is not in allowed paths",
				filter: `name = "organizations/123/shelves/456/books/789"`,
			},
			{
				name:   "create_time is not in allowed paths",
				filter: `create_time > "2024-01-01T00:00:00Z"`,
			},
			{
				name:   "page_count is not in allowed paths",
				filter: `page_count > 100`,
			},
			{
				name:   "etag is not in allowed paths",
				filter: `etag = "abc123"`,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				_, err := parser.Parse(request)
				require.Error(t, err, "expected error for disallowed path: %s", tc.filter)
			})
		}
	})

	t.Run("combined allowed fields", func(t *testing.T) {
		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			{
				name:           "multiple allowed fields combined",
				filter:         `title = "Book" AND publication_year >= 2000 AND metadata.language = "en"`,
				expectedClause: "WHERE (((book.title = $1) AND (book.publication_year >= $2)) AND (book.metadata->>'language' = $3))",
				expectedParams: []any{"Book", int64(2000), "en"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})
}

func TestApplyReplacement(t *testing.T) {
	tests := []struct {
		name        string
		clause      string
		field       string
		replacement string
		expected    string
	}{
		{
			name:        "simple field replacement",
			clause:      "hello = 1",
			field:       "hello",
			replacement: "h",
			expected:    "h = 1",
		},
		{
			name:        "field with underscore",
			clause:      "user_id = 123",
			field:       "user_id",
			replacement: "uid",
			expected:    "uid = 123",
		},
		{
			name:        "multiple occurrences",
			clause:      "count > 5 AND count < 10",
			field:       "count",
			replacement: "cnt",
			expected:    "cnt > 5 AND cnt < 10",
		},
		{
			name:        "short field doesn't match longer path",
			clause:      "hello.my.path = 1",
			field:       "hello",
			replacement: "h",
			expected:    "hello.my.path = 1",
		},
		{
			name:        "medium field doesn't match longer path",
			clause:      "hello.my.path = 1",
			field:       "hello.my",
			replacement: "hello@my",
			expected:    "hello.my.path = 1",
		},
		{
			name:        "only replaces exact field not substrings",
			clause:      "hello.my.path = 1 AND hello.my = 2 AND hello = 3",
			field:       "hello",
			replacement: "h",
			expected:    "hello.my.path = 1 AND hello.my = 2 AND h = 3",
		},
		{
			name:        "field part of larger word - prefix",
			clause:      "user_id = 123",
			field:       "id",
			replacement: "i",
			expected:    "user_id = 123",
		},
		{
			name:        "field not present in clause",
			clause:      "other_field = 1",
			field:       "missing_field",
			replacement: "mf",
			expected:    "other_field = 1",
		},
		{
			name:        "empty clause",
			clause:      "",
			field:       "field",
			replacement: "f",
			expected:    "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			node := &Node{
				Path:                  tc.field,
				ReplacementPath:       tc.replacement,
				ReplacementPathRegexp: getReplacementPathRegexp(tc.field),
			}
			result := node.ApplyReplacement(tc.clause)
			require.Equal(t, tc.expected, result)
		})
	}
}

func TestFilteringRequestParser_ColumnNameReplacement(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
	}{
		{
			name:           "external_id uses ext_id column",
			filter:         `external_id = "abc123"`,
			expectedClause: "WHERE (shelf.ext_id = $1)",
			expectedParams: []any{"abc123"},
		},
		{
			name:           "correlation_id_2 uses correlation_id column",
			filter:         `correlation_id_2 = "corr-456"`,
			expectedClause: "WHERE (shelf.correlation_id = $1)",
			expectedParams: []any{"corr-456"},
		},
		{
			name:           "external_id presence check",
			filter:         `external_id:*`,
			expectedClause: "WHERE (shelf.ext_id IS NOT NULL AND shelf.ext_id != '')",
			expectedParams: []any{},
		},
		{
			name:           "correlation_id_2 presence check",
			filter:         `correlation_id_2:*`,
			expectedClause: "WHERE (shelf.correlation_id IS NOT NULL AND shelf.correlation_id != '')",
			expectedParams: []any{},
		},
		{
			name:           "combined column replacements",
			filter:         `external_id = "ext" AND correlation_id_2 = "corr"`,
			expectedClause: "WHERE ((shelf.ext_id = $1) AND (shelf.correlation_id = $2))",
			expectedParams: []any{"ext", "corr"},
		},
		{
			name:           "nested field with parent column replacement",
			filter:         `metadata.capacity > 100`,
			expectedClause: "WHERE ((shelf.legacy_meta->>'capacity')::bigint > $1)",
			expectedParams: []any{int64(100)},
		},
		{
			name:           "mixed standard and renamed columns",
			filter:         `display_name = "Test" AND external_id = "ext123" AND metadata.capacity >= 50`,
			expectedClause: "WHERE (((shelf.display_name = $1) AND (shelf.ext_id = $2)) AND ((shelf.legacy_meta->>'capacity')::bigint >= $3))",
			expectedParams: []any{"Test", "ext123", int64(50)},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListShelvesRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestFilteringRequestParser_Duration(t *testing.T) {
	t.Run("Shelf nullable duration", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
			wantErr        bool
		}{
			{
				name:           "duration presence check",
				filter:         `duration:*`,
				expectedClause: "WHERE (shelf.duration IS NOT NULL)",
				expectedParams: []any{},
			},
			{
				name:           "duration not present",
				filter:         `NOT duration:*`,
				expectedClause: "WHERE (NOT (shelf.duration IS NOT NULL))",
				expectedParams: []any{},
			},
			{
				name:           "duration equals 5s",
				filter:         `duration = duration("5s")`,
				expectedClause: "WHERE (shelf.duration = $1)",
				expectedParams: []any{5 * time.Second},
			},
			{
				name:           "duration greater than 1m",
				filter:         `duration > duration("1m")`,
				expectedClause: "WHERE (shelf.duration > $1)",
				expectedParams: []any{time.Minute},
			},
			{
				name:           "duration less than or equal 30s",
				filter:         `duration <= duration("30s")`,
				expectedClause: "WHERE (shelf.duration <= $1)",
				expectedParams: []any{30 * time.Second},
			},
			{
				name:           "duration range with AND",
				filter:         `duration >= duration("10s") AND duration < duration("1h")`,
				expectedClause: "WHERE ((shelf.duration >= $1) AND (shelf.duration < $2))",
				expectedParams: []any{10 * time.Second, time.Hour},
			},
			{
				name:           "duration combined with other fields",
				filter:         `duration:* AND display_name = "Test"`,
				expectedClause: "WHERE ((shelf.duration IS NOT NULL) AND (shelf.display_name = $1))",
				expectedParams: []any{"Test"},
			},
			{
				name:    "invalid duration format",
				filter:  `duration = duration("not-a-duration")`,
				wantErr: true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListShelvesRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				if tc.wantErr {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("Book non-nullable duration", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
			wantErr        bool
		}{
			{
				name:           "duration presence check",
				filter:         `duration:*`,
				expectedClause: "WHERE (book.duration IS NOT NULL)",
				expectedParams: []any{},
			},
			{
				name:           "duration equals 5s",
				filter:         `duration = duration("5s")`,
				expectedClause: "WHERE (book.duration = $1)",
				expectedParams: []any{5 * time.Second},
			},
			{
				name:           "duration greater than 2h30m",
				filter:         `duration > duration("2h30m")`,
				expectedClause: "WHERE (book.duration > $1)",
				expectedParams: []any{2*time.Hour + 30*time.Minute},
			},
			{
				name:           "duration not equal",
				filter:         `duration != duration("0s")`,
				expectedClause: "WHERE (book.duration IS NULL OR book.duration != $1)",
				expectedParams: []any{time.Duration(0)},
			},
			{
				name:           "duration combined with title and publication_year",
				filter:         `duration > duration("1m") AND title = "MyBook" AND publication_year >= 2000`,
				expectedClause: "WHERE (((book.duration > $1) AND (book.title = $2)) AND (book.publication_year >= $3))",
				expectedParams: []any{time.Minute, "MyBook", int64(2000)},
			},
			{
				name:    "invalid duration format",
				filter:  `duration > duration("xyz")`,
				wantErr: true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				if tc.wantErr {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("Book nested duration in metadata", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
			wantErr        bool
		}{
			{
				name:           "nested duration presence check",
				filter:         `metadata.duration:*`,
				expectedClause: "WHERE ((REPLACE(book.metadata->>'duration', 's', ''))::double precision IS NOT NULL)",
				expectedParams: []any{},
			},
			{
				name:           "nested duration equals 5s",
				filter:         `metadata.duration = duration("5s")`,
				expectedClause: "WHERE ((REPLACE(book.metadata->>'duration', 's', ''))::double precision = $1)",
				expectedParams: []any{float64(5)},
			},
			{
				name:           "nested duration greater than 1m",
				filter:         `metadata.duration > duration("1m")`,
				expectedClause: "WHERE ((REPLACE(book.metadata->>'duration', 's', ''))::double precision > $1)",
				expectedParams: []any{float64(60)},
			},
			{
				name:           "nested duration less than or equal 2h30m",
				filter:         `metadata.duration <= duration("2h30m")`,
				expectedClause: "WHERE ((REPLACE(book.metadata->>'duration', 's', ''))::double precision <= $1)",
				expectedParams: []any{float64(9000)},
			},
			{
				name:           "nested duration range",
				filter:         `metadata.duration >= duration("10s") AND metadata.duration < duration("1h")`,
				expectedClause: "WHERE (((REPLACE(book.metadata->>'duration', 's', ''))::double precision >= $1) AND ((REPLACE(book.metadata->>'duration', 's', ''))::double precision < $2))",
				expectedParams: []any{float64(10), float64(3600)},
			},
			{
				name:           "nested duration combined with title",
				filter:         `metadata.duration > duration("30s") AND title = "MyBook"`,
				expectedClause: "WHERE (((REPLACE(book.metadata->>'duration', 's', ''))::double precision > $1) AND (book.title = $2))",
				expectedParams: []any{float64(30), "MyBook"},
			},
			{
				name:    "nested duration invalid format",
				filter:  `metadata.duration = duration("bad")`,
				wantErr: true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				if tc.wantErr {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})
}

func TestFilteringRequestParser_Canonicalization(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
	}{
		{
			name:           "email equality is canonicalized",
			filter:         `email_address = "First.Last+tag@GMAIL.com"`,
			expectedClause: "WHERE (author.email_address = $1)",
			expectedParams: []any{"firstlast@gmail.com"},
		},
		{
			name:           "email inequality is canonicalized",
			filter:         `email_address != "USER@Example.COM"`,
			expectedClause: "WHERE (author.email_address IS NULL OR author.email_address != $1)",
			expectedParams: []any{"user@example.com"},
		},
		{
			name:           "repeated email has operator is canonicalized",
			filter:         `email_addresses:"John.Doe@GoogleMail.com"`,
			expectedClause: "WHERE ($1 = ANY(author.email_addresses))",
			expectedParams: []any{"johndoe@gmail.com"},
		},
		{
			name:           "phone equality is canonicalized to E.164",
			filter:         `phone_number = "(202) 555-1234"`,
			expectedClause: "WHERE (author.phone_number = $1)",
			expectedParams: []any{"+12025551234"},
		},
		{
			name:           "repeated phone has operator is canonicalized",
			filter:         `phone_numbers:"202-555-1234"`,
			expectedClause: "WHERE ($1 = ANY(author.phone_numbers))",
			expectedParams: []any{"+12025551234"},
		},
		{
			name:           "nested repeated email is canonicalized",
			filter:         `metadata.email_addresses:"User+x@Gmail.com"`,
			expectedClause: "WHERE (EXISTS(SELECT 1 FROM jsonb_array_elements_text(author.metadata->'email_addresses') AS _elem WHERE _elem = $1::text))",
			expectedParams: []any{"user@gmail.com"},
		},
		{
			name:           "invalid phone value passes through unchanged",
			filter:         `phone_number = "not-a-phone"`,
			expectedClause: "WHERE (author.phone_number = $1)",
			expectedParams: []any{"not-a-phone"},
		},
		{
			name:           "wildcard email pattern is lowercased but not normalized",
			filter:         `email_address = "John.*@GMAIL.com"`,
			expectedClause: "WHERE (author.email_address LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"john.%@gmail.com"},
		},
		{
			name:           "wildcard phone pattern is untouched",
			filter:         `phone_number = "+1202*"`,
			expectedClause: "WHERE (author.phone_number LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"+1202%"},
		},
		{
			name:           "presence check is unaffected",
			filter:         `email_address:*`,
			expectedClause: "WHERE (author.email_address IS NOT NULL AND author.email_address != '')",
			expectedParams: []any{},
		},
		{
			name:           "non-canonicalized field is untouched",
			filter:         `display_name = "John DOE"`,
			expectedClause: "WHERE (author.display_name = $1)",
			expectedParams: []any{"John DOE"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := &libraryservicepb.ListAuthorsRequest{Filter: tc.filter}
			parsedRequest, err := parser.Parse(request)
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

// NULL semantics: the model stores a nullable scalar's zero value as NULL and
// protojson omits zero scalars, so a NULL column stands for the zero value the
// API renders (absent for timestamps/durations). Comparisons admit the NULL
// row exactly when the zero value satisfies them; NOT negates a match.
func TestFilteringRequestParser_NullSemantics(t *testing.T) {
	t.Run("Shelf", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			// Enums: NULL is UNSPECIFIED.
			{
				name:           "enum equals unspecified admits NULL",
				filter:         `genre = SHELF_GENRE_UNSPECIFIED`,
				expectedClause: "WHERE (shelf.genre IS NULL OR shelf.genre = $1)",
				expectedParams: []any{int64(0)},
			},
			{
				name:           "enum equals value excludes NULL",
				filter:         `genre = SHELF_GENRE_FICTION`,
				expectedClause: "WHERE (shelf.genre = $1)",
				expectedParams: []any{int64(1)},
			},
			{
				name:           "enum not equals value admits NULL",
				filter:         `genre != SHELF_GENRE_FICTION`,
				expectedClause: "WHERE (shelf.genre IS NULL OR shelf.genre != $1)",
				expectedParams: []any{int64(1)},
			},
			{
				name:           "enum not equals unspecified excludes NULL",
				filter:         `genre != SHELF_GENRE_UNSPECIFIED`,
				expectedClause: "WHERE (shelf.genre != $1)",
				expectedParams: []any{int64(0)},
			},
			{
				name:           "enum presence is a non-zero value",
				filter:         `genre:*`,
				expectedClause: "WHERE (shelf.genre IS NOT NULL AND shelf.genre != 0)",
				expectedParams: []any{},
			},
			{
				name:           "NOT of a NULL-admitting comparison is already strict",
				filter:         `NOT genre != SHELF_GENRE_FICTION`,
				expectedClause: "WHERE (NOT (shelf.genre IS NULL OR shelf.genre != $1))",
				expectedParams: []any{int64(1)},
			},
			{
				name:           "NOT of a NULL-excluding comparison is coalesced",
				filter:         `NOT genre = SHELF_GENRE_FICTION`,
				expectedClause: "WHERE (NOT COALESCE(shelf.genre = $1, FALSE))",
				expectedParams: []any{int64(1)},
			},
			// Strings: NULL is "".
			{
				name:           "string equals empty admits NULL",
				filter:         `display_name = ""`,
				expectedClause: "WHERE (shelf.display_name IS NULL OR shelf.display_name = $1)",
				expectedParams: []any{""},
			},
			{
				name:           "string not equals empty excludes NULL",
				filter:         `display_name != ""`,
				expectedClause: "WHERE (shelf.display_name != $1)",
				expectedParams: []any{""},
			},
			{
				name:           "string not equals value admits NULL",
				filter:         `external_id != "x"`,
				expectedClause: "WHERE (shelf.ext_id IS NULL OR shelf.ext_id != $1)",
				expectedParams: []any{"x"},
			},
			{
				name:           "wildcard never matches NULL",
				filter:         `display_name = "Fic*"`,
				expectedClause: "WHERE (shelf.display_name LIKE $1 ESCAPE '\\')",
				expectedParams: []any{"Fic%"},
			},
			{
				name:           "NOT wildcard admits NULL",
				filter:         `NOT display_name = "Fic*"`,
				expectedClause: "WHERE (NOT COALESCE(shelf.display_name LIKE $1 ESCAPE '\\', FALSE))",
				expectedParams: []any{"Fic%"},
			},
			// Durations: NULL is absent.
			{
				name:           "nullable duration equals zero excludes NULL",
				filter:         `duration = duration("0s")`,
				expectedClause: "WHERE (shelf.duration = $1)",
				expectedParams: []any{time.Duration(0)},
			},
			{
				name:           "nullable duration not equals admits NULL",
				filter:         `duration != duration("1h")`,
				expectedClause: "WHERE (shelf.duration IS NULL OR shelf.duration != $1)",
				expectedParams: []any{time.Hour},
			},
			{
				name:           "nullable duration less than excludes NULL",
				filter:         `duration < duration("1h")`,
				expectedClause: "WHERE (shelf.duration < $1)",
				expectedParams: []any{time.Hour},
			},
			// Timestamps: NULL is absent.
			{
				name:           "timestamp not equals admits NULL",
				filter:         `delete_time != timestamp("2024-01-01T00:00:00Z")`,
				expectedClause: "WHERE (shelf.delete_time IS NULL OR shelf.delete_time != $1)",
				expectedParams: []any{time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
			},
			{
				name:           "timestamp against string literal excludes NULL",
				filter:         `delete_time < "2024-01-01T00:00:00Z"`,
				expectedClause: "WHERE (shelf.delete_time < $1)",
				expectedParams: []any{time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
			},
			{
				name:           "timestamp against timestamp literal excludes NULL",
				filter:         `create_time >= timestamp("2024-01-01T00:00:00Z")`,
				expectedClause: "WHERE (shelf.create_time >= $1)",
				expectedParams: []any{time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
			},
			// Column against column: nothing is known statically.
			{
				name:           "column against column is untouched",
				filter:         `update_time > create_time`,
				expectedClause: "WHERE (shelf.update_time > shelf.create_time)",
				expectedParams: []any{},
			},
			// JSONB: a missing key is NULL and stands for zero, but AIP-160
			// traversal skips entries whose enclosing message is unset.
			{
				name:           "jsonb integer equals zero admits missing",
				filter:         `metadata.capacity = 0`,
				expectedClause: "WHERE (shelf.legacy_meta IS NOT NULL AND ((shelf.legacy_meta->>'capacity')::bigint IS NULL OR (shelf.legacy_meta->>'capacity')::bigint = $1))",
				expectedParams: []any{int64(0)},
			},
			{
				name:           "jsonb integer greater than zero excludes missing",
				filter:         `metadata.capacity > 0`,
				expectedClause: "WHERE ((shelf.legacy_meta->>'capacity')::bigint > $1)",
				expectedParams: []any{int64(0)},
			},
			{
				name:           "jsonb integer presence is a non-zero value",
				filter:         `metadata.capacity:*`,
				expectedClause: "WHERE ((shelf.legacy_meta->>'capacity')::bigint IS NOT NULL AND (shelf.legacy_meta->>'capacity')::bigint != 0)",
				expectedParams: []any{},
			},
			{
				name:           "jsonb string not equals admits missing",
				filter:         `metadata.dummy != "x"`,
				expectedClause: "WHERE (shelf.legacy_meta IS NOT NULL AND (shelf.legacy_meta->>'dummy' IS NULL OR shelf.legacy_meta->>'dummy' != $1))",
				expectedParams: []any{"x"},
			},
			{
				name:           "jsonb has on singular field is equality",
				filter:         `metadata.dummy:""`,
				expectedClause: "WHERE (shelf.legacy_meta IS NOT NULL AND (shelf.legacy_meta->>'dummy' IS NULL OR shelf.legacy_meta->>'dummy' = $1))",
				expectedParams: []any{""},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListShelvesRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})

	t.Run("Book", func(t *testing.T) {
		parser := MustNewFilteringRequestParser[*libraryservicepb.ListBooksRequest, *librarypb.Book](WithFQN())

		tests := []struct {
			name           string
			filter         string
			expectedClause string
			expectedParams []any
		}{
			// Integers: NULL is 0.
			{
				name:           "integer equals zero admits NULL",
				filter:         `publication_year = 0`,
				expectedClause: "WHERE (book.publication_year IS NULL OR book.publication_year = $1)",
				expectedParams: []any{int64(0)},
			},
			{
				name:           "integer not equals zero excludes NULL",
				filter:         `publication_year != 0`,
				expectedClause: "WHERE (book.publication_year != $1)",
				expectedParams: []any{int64(0)},
			},
			{
				name:           "integer greater than or equal zero admits NULL",
				filter:         `publication_year >= 0`,
				expectedClause: "WHERE (book.publication_year IS NULL OR book.publication_year >= $1)",
				expectedParams: []any{int64(0)},
			},
			{
				name:           "integer less than or equal zero admits NULL",
				filter:         `publication_year <= 0`,
				expectedClause: "WHERE (book.publication_year IS NULL OR book.publication_year <= $1)",
				expectedParams: []any{int64(0)},
			},
			{
				name:           "integer less than negative excludes NULL",
				filter:         `publication_year < -1`,
				expectedClause: "WHERE (book.publication_year < $1)",
				expectedParams: []any{int64(-1)},
			},
			{
				name:           "integer greater than negative admits NULL",
				filter:         `publication_year > -1`,
				expectedClause: "WHERE (book.publication_year IS NULL OR book.publication_year > $1)",
				expectedParams: []any{int64(-1)},
			},
			// Joined enum column.
			{
				name:           "joined enum not equals admits NULL",
				filter:         `shelf_genre != SHELF_GENRE_FICTION`,
				expectedClause: "WHERE (shelf.genre IS NULL OR shelf.genre != $1)",
				expectedParams: []any{int64(1)},
			},
			// Non-nullable duration column follows the type, not the schema.
			{
				name:           "duration not equals admits NULL",
				filter:         `duration != duration("0s")`,
				expectedClause: "WHERE (book.duration IS NULL OR book.duration != $1)",
				expectedParams: []any{time.Duration(0)},
			},
			// JSONB duration is stored as seconds; the literal keeps duration semantics.
			{
				name:           "jsonb duration equals zero excludes missing",
				filter:         `metadata.duration = duration("0s")`,
				expectedClause: "WHERE ((REPLACE(book.metadata->>'duration', 's', ''))::double precision = $1)",
				expectedParams: []any{float64(0)},
			},
			{
				name:           "jsonb duration not equals admits missing",
				filter:         `metadata.duration != duration("1.5s")`,
				expectedClause: "WHERE (book.metadata IS NOT NULL AND ((REPLACE(book.metadata->>'duration', 's', ''))::double precision IS NULL OR (REPLACE(book.metadata->>'duration', 's', ''))::double precision != $1))",
				expectedParams: []any{1.5},
			},
			// Maps: undefined keys are permitted and match like zero, with no
			// enclosing-message guard — unlabelled resources satisfy `!=`.
			{
				name:           "map value not equals admits missing key and unset map",
				filter:         `labels.env != "prod"`,
				expectedClause: "WHERE (book.labels->>'env' IS NULL OR book.labels->>'env' != $1)",
				expectedParams: []any{"prod"},
			},
			{
				name:           "map value equals excludes missing key",
				filter:         `labels.env = "prod"`,
				expectedClause: "WHERE (book.labels @> $1::jsonb)",
				expectedParams: []any{`{"env":"prod"}`},
			},
			// Containment is NULL on an unset map: NOT must still admit it.
			{
				name:           "NOT map value equals admits missing key and unset map",
				filter:         `NOT labels.env = "prod"`,
				expectedClause: "WHERE (NOT COALESCE(book.labels @> $1::jsonb, FALSE))",
				expectedParams: []any{`{"env":"prod"}`},
			},
			// The empty value also matches a missing key, which containment cannot express.
			{
				name:           "map value equals empty admits missing key",
				filter:         `labels.env = ""`,
				expectedClause: "WHERE (book.labels->>'env' IS NULL OR book.labels->>'env' = $1)",
				expectedParams: []any{""},
			},
			{
				name:           "map value has is containment",
				filter:         `labels.env:"prod"`,
				expectedClause: "WHERE (book.labels @> $1::jsonb)",
				expectedParams: []any{`{"env":"prod"}`},
			},
			{
				name:           "map key is bound, not inlined",
				filter:         `labels."it's" = "prod"`,
				expectedClause: "WHERE (book.labels @> $1::jsonb)",
				expectedParams: []any{`{"it's":"prod"}`},
			},
			// NOT over a compound operand.
			{
				name:           "NOT over AND is coalesced",
				filter:         `NOT (title = "a" AND publication_year > 2000)`,
				expectedClause: "WHERE (NOT COALESCE((book.title = $1) AND (book.publication_year > $2), FALSE))",
				expectedParams: []any{"a", int64(2000)},
			},
			{
				name:           "NOT over strict operands is not coalesced",
				filter:         `NOT (title:* AND labels.env:*)`,
				expectedClause: "WHERE (NOT ((book.title IS NOT NULL AND book.title != '') AND (book.labels->>'env' IS NOT NULL AND book.labels->>'env' != '')))",
				expectedParams: []any{},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				request := &libraryservicepb.ListBooksRequest{Filter: tc.filter}
				parsedRequest, err := parser.Parse(request)
				require.NoError(t, err)
				whereClause, whereParams := parsedRequest.GetSQLWhereClause()
				require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
				require.Equal(t, tc.expectedParams, whereParams)
			})
		}
	})
}

// A correlated row is read as columns: a tree reaching into nested or
// byte-serialized fields cannot be correlated.
func TestNewFilterDeclarations_CorrelatedRejectsNestedFields(t *testing.T) {
	bookTree, err := BuildResourceTree[*librarypb.Book](WithAllowedPaths([]string{"*"}))
	require.NoError(t, err)
	shelfTree, err := BuildResourceTree[*librarypb.Shelf](WithAllowedPaths([]string{"*"}))
	require.NoError(t, err)
	_, _, _, err = NewFilterDeclarations(bookTree, true, shelfTree)
	require.ErrorContains(t, err, "is not a top-level stored column")
}

// A top-level `this` field would read as the correlated row.
func TestNewFilterDeclarations_CorrelatedRejectsShadowingField(t *testing.T) {
	tree := &Tree{Nodes: []*Node{{Path: CorrelatedRoot, TableName: "book", ExprType: filtering.TypeString, AllowedPath: true}}}
	_, _, _, err := NewFilterDeclarations(tree, true, &Tree{})
	require.ErrorContains(t, err, `field "this" shadows the correlated row`)
}

func TestFilteringRequestParser_ReadsJoinedFields(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListShelvesRequest, *librarypb.Shelf](WithFQN())

	tests := []struct {
		name              string
		filter            string
		readsJoinedFields bool
	}{
		{name: "no filter", filter: "", readsJoinedFields: false},
		{name: "stored field", filter: `display_name = "Fiction"`, readsJoinedFields: false},
		{name: "query join", filter: `latest_book_title = "Dune"`, readsJoinedFields: true},
		{name: "reference join", filter: "best_book_page_count > 100", readsJoinedFields: true},
		{name: "presence of a joined field", filter: "NOT latest_book:*", readsJoinedFields: true},
		{name: "joined field beside a stored one", filter: `display_name = "Fiction" OR latest_book_title = "Dune"`, readsJoinedFields: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			filteringRequest, err := parser.Parse(&libraryservicepb.ListShelvesRequest{Filter: tc.filter})
			require.NoError(t, err)
			require.Equal(t, tc.readsJoinedFields, filteringRequest.ReadsJoinedFields())
		})
	}
}

func TestFilteringRequestParser_EscapedWildcards(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
	}{
		{
			name:           "an escaped star alone is a literal, not a presence check",
			filter:         `display_name = "\\*"`,
			expectedClause: "WHERE (author.display_name = $1)",
			expectedParams: []any{"*"},
		},
		{
			name:           "escaped backslash is a literal",
			filter:         `display_name = "a\\\\b"`,
			expectedClause: "WHERE (author.display_name = $1)",
			expectedParams: []any{`a\b`},
		},
		{
			name:           "trailing escaped backslash is a literal",
			filter:         `display_name = "a\\\\"`,
			expectedClause: "WHERE (author.display_name = $1)",
			expectedParams: []any{`a\`},
		},
		{
			name:           "a wildcard after an escaped star",
			filter:         `display_name = "*\\*"`,
			expectedClause: "WHERE (author.display_name LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"%*"},
		},
		{
			name:           "escaped star in a phone number is a literal",
			filter:         `phone_number = "\\*67"`,
			expectedClause: "WHERE (author.phone_number = $1)",
			expectedParams: []any{"*67"},
		},
		{
			name:           "not equals canonicalizes an email holding a star",
			filter:         `email_address != "B*@GMAIL.com"`,
			expectedClause: "WHERE (author.email_address IS NULL OR author.email_address != $1)",
			expectedParams: []any{"b*@gmail.com"},
		},
		{
			name:           "a star after an escaped star is a wildcard",
			filter:         `display_name = "b\\**"`,
			expectedClause: "WHERE (author.display_name LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"b*%"},
		},
		{
			name:           "pattern escapes the LIKE metacharacters",
			filter:         `display_name = "50%_off*"`,
			expectedClause: "WHERE (author.display_name LIKE $1 ESCAPE '\\')",
			expectedParams: []any{`50\%\_off%`},
		},
		{
			name:           "escapes are resolved for not equals",
			filter:         `display_name != "a\\*"`,
			expectedClause: "WHERE (author.display_name IS NULL OR author.display_name != $1)",
			expectedParams: []any{"a*"},
		},
		{
			name:           "escaped email is canonicalized as a literal",
			filter:         `email_address = "B\\*\\*@GMAIL.com"`,
			expectedClause: "WHERE (author.email_address = $1)",
			expectedParams: []any{"b**@gmail.com"},
		},
		{
			name:           "email pattern keeps its escapes",
			filter:         `email_address = "John\\**@GMAIL.com"`,
			expectedClause: "WHERE (author.email_address LIKE $1 ESCAPE '\\')",
			expectedParams: []any{"john*%@gmail.com"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parsedRequest, err := parser.Parse(&libraryservicepb.ListAuthorsRequest{Filter: tc.filter})
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar(tc.expectedClause), escapeDollar(whereClause))
			require.Equal(t, tc.expectedParams, whereParams)
		})
	}
}

func TestEscapeWildcards(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	for _, value := range []string{"plain", "b***@gmail.com", `a\b`, `a\*b`, `x\`, "50%_off", "*", "héllo*", "tab\t"} {
		t.Run(value, func(t *testing.T) {
			request := &libraryservicepb.ListAuthorsRequest{Filter: "display_name = " + strconv.Quote(EscapeWildcards(value))}
			parsedRequest, err := parser.Parse(request)
			require.NoError(t, err)
			whereClause, whereParams := parsedRequest.GetSQLWhereClause()
			require.Equal(t, escapeDollar("WHERE (author.display_name = $1)"), escapeDollar(whereClause))
			require.Equal(t, []any{value}, whereParams)
		})
	}
}
