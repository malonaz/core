package buildfile

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseSource(t *testing.T) {
	// Pads a file so its imports straddle the head niwa reads first.
	padding := "// " + strings.Repeat("x", headSize) + "\n"
	tests := []struct {
		name    string
		file    string
		content string
		want    *source
	}{
		{
			name:    "imports",
			file:    "a.go",
			content: "package a\n\nimport (\n\t\"fmt\"\n\tb \"example.com/b\"\n)\n",
			want:    &source{packageName: "a", imports: []string{"fmt", "example.com/b"}},
		},
		{
			name:    "imports past the head",
			file:    "a.go",
			content: "package a\n\nimport \"fmt\"\n" + padding + "import \"example.com/b\"\n",
			want:    &source{packageName: "a", imports: []string{"fmt", "example.com/b"}},
		},
		{
			name:    "imports ending in the head",
			file:    "a.go",
			content: "package a\n\nimport \"fmt\"\n\nfunc A() {}\n" + padding,
			want:    &source{packageName: "a", imports: []string{"fmt"}},
		},
		{
			name:    "excluded by its file name",
			file:    "a_windows.go",
			content: "package a\n",
		},
		{
			name:    "excluded by its build constraint",
			file:    "a.go",
			content: "//go:build ignore\n\npackage a\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), test.file)
			require.NoError(t, os.WriteFile(path, []byte(test.content), 0o644))
			source, err := parseSource(path)
			require.NoError(t, err)
			require.Equal(t, test.want, source)
		})
	}
}

func TestParseSourceSyntaxError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.go")
	require.NoError(t, os.WriteFile(path, []byte("package a\n\nimport (\n"), 0o644))
	_, err := parseSource(path)
	require.Error(t, err)
}
