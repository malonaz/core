package postgres

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.einride.tech/aip/filtering"
)

func testFilterDeclarations(t *testing.T) *filtering.Declarations {
	t.Helper()
	declarations, err := filtering.NewDeclarations(
		filtering.DeclareStandardFunctions(),
		filtering.DeclareIdent("name", filtering.TypeString),
		filtering.DeclareIdent("tags", filtering.TypeList(filtering.TypeString)),
		filtering.DeclareIdent("labels", filtering.TypeMap(filtering.TypeString, filtering.TypeString)),
		filtering.DeclareFunction(filtering.FunctionHas,
			filtering.NewFunctionOverload("has_tags_string", filtering.TypeBool, filtering.TypeList(filtering.TypeString), filtering.TypeString),
			filtering.NewFunctionOverload("has_labels_string", filtering.TypeBool, filtering.TypeMap(filtering.TypeString, filtering.TypeString), filtering.TypeString),
		),
	)
	require.NoError(t, err)
	return declarations
}

func TestParseFilter_EscapedAsteriskAndLike(t *testing.T) {
	declarations := testFilterDeclarations(t)

	tests := []struct {
		name           string
		filter         string
		expectedClause string
		expectedParams []any
	}{
		{
			name:           "escaped leading asterisk matches literally",
			filter:         `name = "\*foo"`,
			expectedClause: "WHERE (name = $1)",
			expectedParams: []any{"*foo"},
		},
		{
			name:           "escaped trailing asterisk matches literally",
			filter:         `name = "foo\*"`,
			expectedClause: "WHERE (name = $1)",
			expectedParams: []any{"foo*"},
		},
		{
			name:           "escaped single asterisk matches literally",
			filter:         `name = "\*"`,
			expectedClause: "WHERE (name = $1)",
			expectedParams: []any{"*"},
		},
		{
			name:           "escaped double asterisk matches literally",
			filter:         `name = "\*\*"`,
			expectedClause: "WHERE (name = $1)",
			expectedParams: []any{"**"},
		},
		{
			name:           "escaped backslash before wildcard stays wildcard",
			filter:         `name = "foo\\*"`,
			expectedClause: "WHERE (name LIKE $1)",
			expectedParams: []any{`foo\\%`},
		},
		{
			name:           "escaped backslash before escaped asterisk is literal",
			filter:         `name = "foo\\\*"`,
			expectedClause: "WHERE (name = $1)",
			expectedParams: []any{`foo\*`},
		},
		{
			name:           "wildcard escapes LIKE metacharacters",
			filter:         `name = "*100%_a\\b*"`,
			expectedClause: "WHERE (name LIKE $1)",
			expectedParams: []any{`%100\%\_a\\b%`},
		},
		{
			name:           "wildcard with escaped asterisk inside",
			filter:         `name = "*\**"`,
			expectedClause: "WHERE (name LIKE $1)",
			expectedParams: []any{`%*%`},
		},
		{
			name:           "single quoted string supports escaped asterisk",
			filter:         `name = '\*foo\*'`,
			expectedClause: "WHERE (name = $1)",
			expectedParams: []any{"*foo*"},
		},
		{
			name:           "map key unescapes asterisk directly",
			filter:         `labels."\*key\*" = "\*val\*"`,
			expectedClause: "WHERE (labels @> $1::jsonb)",
			expectedParams: []any{`{"*key*":"*val*"}`},
		},
		{
			name:           "has escaped asterisk on map checks key not presence",
			filter:         `labels:"\*"`,
			expectedClause: "WHERE (COALESCE(labels, '{}') ? $1)",
			expectedParams: []any{"*"},
		},
		{
			name:           "has bare asterisk on map stays presence",
			filter:         `labels:*`,
			expectedClause: "WHERE (labels IS NOT NULL AND labels != '{}'::jsonb)",
			expectedParams: []any{},
		},
		{
			name:           "has escaped asterisk on repeated checks literal element",
			filter:         `tags:"\*"`,
			expectedClause: "WHERE ($1 = ANY(tags))",
			expectedParams: []any{"*"},
		},
		{
			name:           "inequality with escaped asterisk",
			filter:         `name != "\*foo"`,
			expectedClause: "WHERE (name IS NULL OR name != $1)",
			expectedParams: []any{"*foo"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := ParseFilter(tc.filter, declarations)
			require.NoError(t, err)
			clause, params, err := TranspileFilter(parsed)
			require.NoError(t, err)
			require.Equal(t, tc.expectedClause, clause)
			require.Equal(t, tc.expectedParams, params)
		})
	}
}

func TestParseFilter_RefusesNUL(t *testing.T) {
	declarations := testFilterDeclarations(t)

	filters := []string{
		"name = \"a\x00b\"",
		`name = "a\x00b"`,
		`name = "a\X00b"`,
		`name = "a\u0000b"`,
		`name = "a\U00000000b"`,
		`name = "a\000b"`,
		`name = "\*\x00"`,
		`labels."a\x00b" = "x"`,
	}

	for _, filter := range filters {
		t.Run(filter, func(t *testing.T) {
			_, err := ParseFilter(filter, declarations)
			require.ErrorIs(t, err, errNUL)
		})
	}
}
