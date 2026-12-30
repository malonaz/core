package aip

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	librarypb "github.com/malonaz/core/genproto/test/library/v1"
)

func TestQuoteFilterValue(t *testing.T) {
	tests := []struct {
		value    string
		expected string
	}{
		{value: "", expected: `""`},
		{value: "hello", expected: `"hello"`},
		{value: "a*b", expected: `"a\*b"`},
		{value: "*", expected: `"\*"`},
		{value: "**", expected: `"\*\*"`},
		{value: "***", expected: `"\*\*\*"`},
		{value: "*a", expected: `"\*a"`},
		{value: "a*", expected: `"a\*"`},
		{value: "*a*", expected: `"\*a\*"`},
		{value: `\*`, expected: `"\\\*"`},
		{value: `*\`, expected: `"\*\\"`},
		{value: `"*`, expected: `"\"\*"`},
		{value: `*"`, expected: `"\*\""`},
		{value: "100%_test", expected: `"100%_test"`},
		{value: "line1\nline2", expected: `"line1\nline2"`},
		{value: "héllo*", expected: `"héllo\*"`},
	}

	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())
	for _, tc := range tests {
		t.Run(tc.value, func(t *testing.T) {
			quoted := QuoteFilterValue(tc.value)
			require.Equal(t, tc.expected, quoted)

			request := &libraryservicepb.ListAuthorsRequest{
				Filter: fmt.Sprintf("display_name = %s", quoted),
			}
			parsed, err := parser.Parse(request)
			require.NoError(t, err)
			whereClause, whereParams := parsed.GetSQLWhereClause()
			if tc.value == "" {
				require.Equal(t, "WHERE (author.display_name IS NULL OR author.display_name = $1)", whereClause)
			} else {
				require.Equal(t, "WHERE (author.display_name = $1)", whereClause)
			}
			require.Equal(t, []any{tc.value}, whereParams)
		})
	}
}

func TestFilteringRequestParser_CanonicalizedEscapedAsterisk(t *testing.T) {
	parser := MustNewFilteringRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author](WithFQN())

	emailTests := []struct {
		value    string
		expected string
	}{
		{value: "*Foo.Bar@GoogleMail.com", expected: "*foobar@gmail.com"},
		{value: ".*@gmail.com", expected: "*@gmail.com"},
		{value: ".*ane@gmail.com", expected: "*ane@gmail.com"},
		{value: "-*x@pm.me", expected: "*x@pm.me"},
		{value: " *@example.com", expected: "*@example.com"},
		{value: "a.*.b@gmail.com", expected: "a*b@gmail.com"},
		{value: "jane@*.", expected: "jane@*"},
	}
	for _, tc := range emailTests {
		t.Run("email "+tc.value, func(t *testing.T) {
			request := &libraryservicepb.ListAuthorsRequest{
				Filter: fmt.Sprintf("email_address = %s", QuoteFilterValue(tc.value)),
			}
			parsed, err := parser.Parse(request)
			require.NoError(t, err)
			whereClause, whereParams := parsed.GetSQLWhereClause()
			require.Equal(t, "WHERE (author.email_address = $1)", whereClause)
			require.Equal(t, []any{tc.expected}, whereParams)
		})
	}

	t.Run("phone with leading asterisk stays exact and does not become wildcard", func(t *testing.T) {
		request := &libraryservicepb.ListAuthorsRequest{
			Filter: fmt.Sprintf("phone_number = %s", QuoteFilterValue("*555-12*")),
		}
		parsed, err := parser.Parse(request)
		require.NoError(t, err)
		whereClause, whereParams := parsed.GetSQLWhereClause()
		require.Equal(t, "WHERE (author.phone_number = $1)", whereClause)
		require.Equal(t, []any{"*555-12*"}, whereParams)
	})

	t.Run("NUL byte refused", func(t *testing.T) {
		request := &libraryservicepb.ListAuthorsRequest{
			Filter: fmt.Sprintf("display_name = %s", QuoteFilterValue("bad\x00value")),
		}
		_, err := parser.Parse(request)
		require.Error(t, err)
	})
}
