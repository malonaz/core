package apilint

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/googleapis/api-linter/v2/lint"
	"github.com/googleapis/api-linter/v2/rules"
	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/tools/niwa/config"
	"github.com/malonaz/core/tools/niwa/repo"
)

const book = `syntax = "proto3";

package library.v1;

// A book.
message Book {
  // When the book was created.
  string create_time = 1;
  // When the book was last read.
  // (-- api-linter: core::0142::time-field-type=disabled --)
  string read_time = 2;
}
`

func TestLint(t *testing.T) {
	open := func(t *testing.T, apiLinter *config.APILinter, files map[string]string) *repo.Repo {
		root := t.TempDir()
		output, err := exec.Command("git", "init", "-q", root).CombinedOutput()
		require.NoError(t, err, string(output))
		files["go.mod"] = "module example.com/a\n"
		for file, content := range files {
			require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(root, file)), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(root, file), []byte(content), 0o644))
		}
		r, err := repo.Open(root, "go", "gofmt", "buf")
		require.NoError(t, err)
		r.Config.Lint.APILinter = apiLinter
		return r
	}
	run := func(t *testing.T, r *repo.Repo) []string {
		linter, err := newLinter(r)
		require.NoError(t, err)
		problems, err := Lint(context.Background(), linter, r.Root, []string{"library/v1/book.proto"})
		require.NoError(t, err)
		return problems
	}

	t.Run("Problems", func(t *testing.T) {
		r := open(t, &config.APILinter{}, map[string]string{"library/v1/book.proto": book})
		require.Equal(t, []string{
			"library/v1/book.proto:8:3: Fields representing timestamps should use `google.protobuf.Timestamp`. (core::0142::time-field-type)",
		}, run(t, r))
	})

	t.Run("RepositoryConfig", func(t *testing.T) {
		r := open(t, &config.APILinter{Config: "api-linter.yaml"}, map[string]string{
			"library/v1/book.proto": book,
			"api-linter.yaml":       "- included_paths: [\"library/**\"]\n  disabled_rules: [core::0142]\n",
		})
		require.Empty(t, run(t, r))
	})

	t.Run("CompileError", func(t *testing.T) {
		r := open(t, &config.APILinter{}, map[string]string{"library/v1/book.proto": "syntax = \"proto3\";\nmessage {\n"})
		linter, err := newLinter(r)
		require.NoError(t, err)
		_, err = Lint(context.Background(), linter, r.Root, []string{"library/v1/book.proto"})
		require.ErrorContains(t, err, "library/v1/book.proto:2:9")
	})
}

// TestDefaultConfig keeps the defaults naming rules that exist: a renamed rule would silently lint again.
func TestDefaultConfig(t *testing.T) {
	registry := lint.NewRuleRegistry()
	require.NoError(t, rules.Add(registry))
	configs, err := lint.ReadConfigsYAML(bytes.NewReader(defaultConfig))
	require.NoError(t, err)
	for _, c := range configs {
		for _, rule := range c.DisabledRules {
			_, ok := registry[lint.RuleName(rule)]
			require.True(t, ok, "unknown rule %s", rule)
		}
	}
}
