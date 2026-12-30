package sat

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	librarypb "github.com/malonaz/core/genproto/test/library/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestFilter_QuotedValueMatchesOnlyItself(t *testing.T) {
	t.Parallel()
	parent := getOrganizationParent()

	values := []string{
		"*",
		"**",
		"*a",
		"a*",
		"*a*",
		"a",
		"ab",
		"ba",
		"a*b",
		"a%b",
		"a_b",
		"axb",
		`a\b`,
		`\*`,
		`*\`,
		`it"s`,
		"héllo*",
	}

	valueToAuthorName := make(map[string]string, len(values))
	for _, value := range values {
		author := createFilterAuthor(t, parent, func(a *librarypb.Author) {
			a.DisplayName = value
			a.Annotations = map[string]string{"exact": value}
			a.Metadata = &librarypb.AuthorMetadata{Country: value}
		})
		valueToAuthorName[value] = author.Name
	}

	t.Run("PlainColumn", func(t *testing.T) {
		t.Parallel()
		for _, value := range values {
			filter := fmt.Sprintf("display_name = %s", aip.QuoteFilterValue(value))
			authors := listAuthors(t, parent, filter)
			require.Len(t, authors, 1, "filter %s", filter)
			require.Equal(t, valueToAuthorName[value], authors[0].Name, "filter %s", filter)
		}
	})

	t.Run("MapValue", func(t *testing.T) {
		t.Parallel()
		for _, value := range values {
			filter := fmt.Sprintf("annotations.exact = %s", aip.QuoteFilterValue(value))
			authors := listAuthors(t, parent, filter)
			require.Len(t, authors, 1, "filter %s", filter)
			require.Equal(t, valueToAuthorName[value], authors[0].Name, "filter %s", filter)
		}
	})

	t.Run("NestedJSONBField", func(t *testing.T) {
		t.Parallel()
		for _, value := range values {
			filter := fmt.Sprintf("metadata.country = %s", aip.QuoteFilterValue(value))
			authors := listAuthors(t, parent, filter)
			require.Len(t, authors, 1, "filter %s", filter)
			require.Equal(t, valueToAuthorName[value], authors[0].Name, "filter %s", filter)
		}
	})

	t.Run("CanonicalizedAndRepeatedEmail", func(t *testing.T) {
		t.Parallel()
		emails := []string{
			"*star@example.com",
			".*@gmail.com",
			"jane@gmail.com",
			".*ane@gmail.com",
			"-*x@pm.me",
			"ax@pm.me",
			"star@example.com",
			"xstar@example.com",
		}
		emailToAuthorName := make(map[string]string, len(emails))
		for _, email := range emails {
			author := createFilterAuthor(t, parent, func(a *librarypb.Author) {
				a.DisplayName = "email-" + email
				a.EmailAddress = email
				a.EmailAddresses = []string{email}
			})
			emailToAuthorName[email] = author.Name
		}
		for _, email := range emails {
			eqFilter := fmt.Sprintf("email_address = %s", aip.QuoteFilterValue(email))
			authors := listAuthors(t, parent, eqFilter)
			require.Len(t, authors, 1, "filter %s", eqFilter)
			require.Equal(t, emailToAuthorName[email], authors[0].Name, "filter %s", eqFilter)

			hasFilter := fmt.Sprintf("email_addresses:%s", aip.QuoteFilterValue(email))
			authors = listAuthors(t, parent, hasFilter)
			require.Len(t, authors, 1, "filter %s", hasFilter)
			require.Equal(t, emailToAuthorName[email], authors[0].Name, "filter %s", hasFilter)
		}
	})

	t.Run("WildcardEscapesLikeMetacharacters", func(t *testing.T) {
		t.Parallel()
		authors := listAuthors(t, parent, `display_name = "a%*"`)
		require.Len(t, authors, 1)
		require.Equal(t, valueToAuthorName["a%b"], authors[0].Name)

		authors = listAuthors(t, parent, `display_name = "a_*"`)
		require.Len(t, authors, 1)
		require.Equal(t, valueToAuthorName["a_b"], authors[0].Name)

		authors = listAuthors(t, parent, `display_name = "a\\*"`)
		require.Len(t, authors, 1)
		require.Equal(t, valueToAuthorName[`a\b`], authors[0].Name)
	})
}

func TestFilter_RefusesNUL(t *testing.T) {
	t.Parallel()
	parent := getOrganizationParent()

	filters := []string{
		"display_name = \"a\x00b\"",
		`display_name = "a\x00b"`,
		`display_name = "a\u0000b"`,
		`display_name = "a\000b"`,
		fmt.Sprintf("display_name = %s", aip.QuoteFilterValue("a\x00b")),
	}

	for _, filter := range filters {
		listAuthorsRequest := &libraryservicepb.ListAuthorsRequest{
			Parent: parent,
			Filter: filter,
		}
		_, err := libraryServiceClient.ListAuthors(ctx, listAuthorsRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}
}
