package aip

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBuildPrefixTSQuery(t *testing.T) {
	t.Parallel()
	require.Equal(t, "", BuildPrefixTSQuery(""))
	require.Equal(t, "", BuildPrefixTSQuery("  \t &|!() \"\" "))
	require.Equal(t, "john:*", BuildPrefixTSQuery("John"))
	require.Equal(t, "john:* & smi:*", BuildPrefixTSQuery("john smi"))
	require.Equal(t, "john:* & gmail:* & com:*", BuildPrefixTSQuery("john@gmail.com"))
	require.Equal(t, "1:* & 415:* & 555:*", BuildPrefixTSQuery("+1 (415) 555"))
	// Sequential ids: "#" is a separator.
	require.Equal(t, "1042:*", BuildPrefixTSQuery("#1042"))
	require.Equal(t, "invoice:* & 1042:*", BuildPrefixTSQuery("Invoice #1042"))
	// Token cap.
	require.Equal(t,
		"a:* & b:* & c:* & d:* & e:* & f:* & g:* & h:*",
		BuildPrefixTSQuery("a b c d e f g h i j"))
}

func TestBuildPrefixTSQuery_Phrases(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		query    string
		expected string
	}{
		{`"rollback plan"`, "(rollback <-> plan)"},
		{`"Plan"`, "plan"},
		{`deploy "rollback plan"`, "deploy:* & (rollback <-> plan)"},
		{`"rollback-plan v2"`, "(rollback <-> plan <-> v2)"},
		// An unclosed quote runs to the end; an empty phrase is nothing.
		{`deploy "rollback plan`, "deploy:* & (rollback <-> plan)"},
		{`deploy "" plan`, "deploy:* & plan:*"},
		// Inside quotes, OR is a word.
		{`"this OR that"`, "(this <-> or <-> that)"},
		// Phrase tokens count towards the cap.
		{`a b c d e f "g h i j"`, "a:* & b:* & c:* & d:* & e:* & f:* & (g <-> h)"},
		{`a b c d e f g h "i j"`, "a:* & b:* & c:* & d:* & e:* & f:* & g:* & h:*"},
	} {
		require.Equal(t, tc.expected, BuildPrefixTSQuery(tc.query), tc.query)
	}
}

func TestBuildPrefixTSQuery_Or(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		query    string
		expected string
	}{
		{"freeze OR moratorium", "freeze:* | moratorium:*"},
		{"deploy freeze OR moratorium", "(deploy:* & freeze:*) | moratorium:*"},
		{`deploy freeze OR "release moratorium" OR halt`, "(deploy:* & freeze:*) | (release <-> moratorium) | halt:*"},
		// Only an uppercase OR between two terms is the operator.
		{"freeze or moratorium", "freeze:* & or:* & moratorium:*"},
		{"OR", "or:*"},
		{"OR freeze", "or:* & freeze:*"},
		{"freeze OR", "freeze:* & or:*"},
		{"freeze OR OR moratorium", "freeze:* & or:* & or:* & moratorium:*"},
		{"freeze OR # moratorium", "freeze:* | moratorium:*"},
		{"freeze OR #", "freeze:* & or:*"},
		// Each alternative has its own token cap; a query keeps its first alternatives.
		{"a b c d e f g h i OR j", "(a:* & b:* & c:* & d:* & e:* & f:* & g:* & h:*) | j:*"},
		{"a OR b OR c OR d OR e", "a:* | b:* | c:* | d:*"},
	} {
		require.Equal(t, tc.expected, BuildPrefixTSQuery(tc.query), tc.query)
	}
}
