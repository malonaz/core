package pbreflection

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTrimCommentLines(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "PlainComment",
			input: " First line.\n Second line.\n",
			want:  "First line.\nSecond line.",
		},
		{
			name:  "SingleLineInternalComment",
			input: " Creates a book.\n (-- api-linter: core::0133::http-body=disabled --)\n",
			want:  "Creates a book.",
		},
		{
			name:  "MultiLineInternalComment",
			input: " Creates a book.\n (-- api-linter: core::0133::http-body=disabled\n     aip.dev/not-precedent: legacy wire contract. --)\n See: https://google.aip.dev/133\n",
			want:  "Creates a book.\nSee: https://google.aip.dev/133",
		},
		{
			name:  "ParagraphBreakPreserved",
			input: " First paragraph.\n\n Second paragraph.\n",
			want:  "First paragraph.\n\nSecond paragraph.",
		},
		{
			name:  "OnlyInternalComment",
			input: " (-- api-linter: core::0141::forbidden-types=disabled --)\n",
			want:  "",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, trimCommentLines(test.input))
		})
	}
}
