package sat

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	librarypb "github.com/malonaz/core/genproto/test/library/v1"
)

// createSearchNote creates an organization-level note with the given content.
func createSearchNote(t *testing.T, parent, content string) *librarypb.Note {
	t.Helper()
	createNoteRequest := &libraryservicepb.CreateNoteRequest{
		Parent: parent,
		Note:   &librarypb.Note{DisplayName: "Memo", Content: content},
	}
	note, err := libraryServiceClient.CreateNote(ctx, createNoteRequest)
	require.NoError(t, err)
	return note
}

// searchNotes returns the names of the notes matching the query, in rank order.
func searchNotes(t *testing.T, parent, query string) []string {
	t.Helper()
	searchNotesRequest := &libraryservicepb.SearchNotesRequest{Parent: parent, Query: query, IncludeSnippets: true}
	response, err := libraryServiceClient.SearchNotes(ctx, searchNotesRequest)
	require.NoError(t, err, "query %q", query)
	names := make([]string, 0, len(response.GetNotes()))
	for _, note := range response.GetNotes() {
		names = append(names, note.GetName())
	}
	return names
}

func authorNames(authors []*librarypb.Author) []string {
	names := make([]string, 0, len(authors))
	for _, author := range authors {
		names = append(names, author.GetName())
	}
	return names
}

func TestSearch_Or(t *testing.T) {
	t.Parallel()
	parent := getOrganizationParent()
	melville := createSearchAuthor(t, parent, func(a *librarypb.Author) { a.DisplayName = "Herman Melville" })
	austen := createSearchAuthor(t, parent, func(a *librarypb.Author) { a.DisplayName = "Jane Austen" })
	twain := createSearchAuthor(t, parent, func(a *librarypb.Author) { a.DisplayName = "Mark Twain" })

	for _, tc := range []struct {
		query    string
		expected []string
	}{
		{"melville OR austen", []string{melville.Name, austen.Name}},
		// OR binds loosest: each side is a whole alternative.
		{"herman melv OR mark twa", []string{melville.Name, twain.Name}},
		{"herman twain OR jane", []string{austen.Name}},
		// Lowercase, it is a word like any other.
		{"melville or austen", nil},
	} {
		authors := searchAuthors(t, &libraryservicepb.SearchAuthorsRequest{Parent: parent, Query: tc.query})
		require.ElementsMatch(t, tc.expected, authorNames(authors), "query %q", tc.query)
	}
}

func TestSearch_Phrase(t *testing.T) {
	t.Parallel()
	parent := getOrganizationParent()
	adjacent := createSearchNote(t, parent, "We need a rollback plan before Friday.")
	apart := createSearchNote(t, parent, "Plan the rollback with the ops team.")
	createSearchNote(t, parent, "The planet is round.")

	require.ElementsMatch(t, []string{adjacent.Name, apart.Name}, searchNotes(t, parent, "rollback plan"))
	require.Equal(t, []string{adjacent.Name}, searchNotes(t, parent, `"rollback plan"`))
	// A quoted word is whole: "plan" does not find "planet" as the prefix plan:* does.
	require.ElementsMatch(t, []string{adjacent.Name, apart.Name}, searchNotes(t, parent, `"plan"`))
	require.Len(t, searchNotes(t, parent, "plan"), 3)
	// Phrases compose with words and alternatives.
	require.Equal(t, []string{adjacent.Name}, searchNotes(t, parent, `friday "rollback plan"`))
	require.ElementsMatch(t, []string{adjacent.Name, apart.Name}, searchNotes(t, parent, `"rollback plan" OR "ops team"`))
}

func TestSearch_TextSearchConfig(t *testing.T) {
	t.Parallel()
	parent := getOrganizationParent()
	note := createSearchNote(t, parent, "The pipes were freezing overnight.")

	t.Run("Stemmed", func(t *testing.T) {
		for _, query := range []string{"freeze", "freezes", "freezing pipe", `"pipe freeze"`, `"pipes were freezing"`} {
			expected := []string{note.Name}
			if query == `"pipe freeze"` {
				expected = []string{}
			}
			require.Equal(t, expected, searchNotes(t, parent, query), "query %q", query)
		}
	})

	t.Run("StopWordsOnly", func(t *testing.T) {
		// Postgres drops English stop words: a query of nothing else matches nothing, without failing.
		for _, query := range []string{"the", "OR the", "the OR were", `"the"`} {
			require.Empty(t, searchNotes(t, parent, query), "query %q", query)
		}
		// Beside other terms, they are ignored.
		require.Equal(t, []string{note.Name}, searchNotes(t, parent, "the freezing"))
	})

	t.Run("SimpleUnchanged", func(t *testing.T) {
		// Authors keep the simple configuration: no stemming.
		createSearchAuthor(t, parent, func(a *librarypb.Author) { a.DisplayName = "Freezing Moon" })
		require.Len(t, searchAuthors(t, &libraryservicepb.SearchAuthorsRequest{Parent: parent, Query: "freezing"}), 1)
		require.Empty(t, searchAuthors(t, &libraryservicepb.SearchAuthorsRequest{Parent: parent, Query: "freezes"}))
	})
}

// ts_rank: OR-ed alternatives score by the distinct terms a document holds, a repeated one
// saturating; AND-ed terms by their proximity.
func TestSearch_Ranking(t *testing.T) {
	t.Parallel()

	t.Run("DistinctTermsFirst", func(t *testing.T) {
		parent := getOrganizationParent()
		one := createSearchNote(t, parent, "The moratorium starts Friday.")
		repeated := createSearchNote(t, parent, "Deploy the pipeline, deploy each step, deploy again and deploy once more.")
		two := createSearchNote(t, parent, "Deploy freeze over the holidays.")
		three := createSearchNote(t, parent, "Deploy freeze, the release moratorium, starts Friday.")
		require.Equal(t,
			[]string{three.Name, two.Name, repeated.Name, one.Name},
			searchNotes(t, parent, "deploy OR freeze OR moratorium"))
	})

	t.Run("CloserTermsFirst", func(t *testing.T) {
		parent := getOrganizationParent()
		apart := createSearchNote(t, parent, "Freeze the schema"+strings.Repeat(" and review every table", 10)+", then deploy.")
		adjacent := createSearchNote(t, parent, "No deploy until the freeze lifts.")
		require.Equal(t, []string{adjacent.Name, apart.Name}, searchNotes(t, parent, "deploy freeze"))
	})
}
