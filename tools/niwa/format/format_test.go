package format

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

func TestBufArgs(t *testing.T) {
	open := func(t *testing.T, files ...string) *repo.Repo {
		root := t.TempDir()
		output, err := exec.Command("git", "init", "-q", root).CombinedOutput()
		require.NoError(t, err, string(output))
		for _, file := range append([]string{"go.mod", "a.proto"}, files...) {
			require.NoError(t, os.WriteFile(filepath.Join(root, file), []byte("module example.com/a\n"), 0o644))
		}
		r, err := repo.Open(root, "go", "gofmt", "buf", "api-linter")
		require.NoError(t, err)
		return r
	}

	t.Run("DefaultConfig", func(t *testing.T) {
		r := open(t)
		files, args, err := bufArgs(context.Background(), r, "lint", "--error-format", "text")
		require.NoError(t, err)
		require.Equal(t, []string{"a.proto"}, files)
		require.Equal(t, []string{"lint", "--config", defaultBufConfig, "--exclude-path", "plz-out", "--error-format", "text", "--path", "a.proto"}, args)
	})

	t.Run("RepositoryConfig", func(t *testing.T) {
		r := open(t, "buf.yaml")
		_, args, err := bufArgs(context.Background(), r, "lint")
		require.NoError(t, err)
		require.Equal(t, []string{"lint", "--config", r.Path("buf.yaml"), "--exclude-path", "plz-out", "--path", "a.proto"}, args)
	})
}

func TestAPILint(t *testing.T) {
	t.Run("ExcludesTestdataAndResolvesConfig", func(t *testing.T) {
		root := t.TempDir()
		output, err := exec.Command("git", "init", "-q", root).CombinedOutput()
		require.NoError(t, err, string(output))
		writeFile(t, filepath.Join(root, "go.mod"), "module example.com/a\n")
		writeFile(t, filepath.Join(root, "a.proto"), "syntax = \"proto3\";\n")
		writeFile(t, filepath.Join(root, "tools/onyx/binary/testdata/fixture.proto"), "syntax = \"proto3\";\n")
		require.NoError(t, os.MkdirAll(filepath.Join(root, "plz-out/gen/third_party/proto"), 0o755))

		r, err := repo.Open(root, "go", "gofmt", "buf", "api-linter")
		require.NoError(t, err)

		files, err := apiLintFiles(context.Background(), r)
		require.NoError(t, err)
		require.Equal(t, []string{"a.proto"}, files)

		configPath, cleanup, err := resolveAPILinterConfig(r)
		require.NoError(t, err)
		defer cleanup()
		content, err := os.ReadFile(configPath)
		require.NoError(t, err)
		require.Equal(t, defaultAPILinterConfig, string(content))

		args := apiLintArgs(r, configPath, files)
		require.Equal(t, []string{
			"--config", configPath,
			"--output-format", "json",
			"-I", ".",
			"-I", filepath.Join("plz-out", "gen", "third_party", "proto"),
			"a.proto",
		}, args)
	})

	t.Run("RepositoryConfigAppendsToDefault", func(t *testing.T) {
		root := t.TempDir()
		writeFile(t, filepath.Join(root, "go.mod"), "module example.com/a\n")
		repoOverride := "- included_paths: [\"legacy/**/*.proto\"]\n  disabled_rules:\n    - core::0136::verb-noun\n"
		writeFile(t, filepath.Join(root, "api-linter.yaml"), repoOverride)

		r, err := repo.Open(root, "go", "gofmt", "buf", "api-linter")
		require.NoError(t, err)
		configPath, cleanup, err := resolveAPILinterConfig(r)
		require.NoError(t, err)
		defer cleanup()
		content, err := os.ReadFile(configPath)
		require.NoError(t, err)
		require.Equal(t, strings.TrimRight(defaultAPILinterConfig, "\n")+"\n"+repoOverride, string(content))
	})

	t.Run("FormatProblems", func(t *testing.T) {
		results := []apiLintFileResult{
			{
				FilePath: "foo/v1/foo.proto",
				Problems: []apiLintProblem{
					{
						RuleID:   "core::0136::http-uri-suffix",
						Message:  "Custom method should have a URI suffix.\nSecond line.",
						Location: apiLintLocation{StartPosition: apiLintPosition{LineNumber: 42}},
					},
				},
			},
		}
		require.Equal(t, "foo/v1/foo.proto:42: core::0136::http-uri-suffix: Custom method should have a URI suffix. Second line.", formatAPILintProblems(results))
		require.Equal(t, "", formatAPILintProblems([]apiLintFileResult{{FilePath: "clean.proto"}}))
	})

	t.Run("ReportsProblemsAsFailure", func(t *testing.T) {
		root := t.TempDir()
		output, err := exec.Command("git", "init", "-q", root).CombinedOutput()
		require.NoError(t, err, string(output))
		writeFile(t, filepath.Join(root, "go.mod"), "module example.com/a\n")
		writeFile(t, filepath.Join(root, "a.proto"), "syntax = \"proto3\";\n")

		fakeLinter := filepath.Join(root, "fake-api-linter.sh")
		writeExecutable(t, fakeLinter, "#!/bin/sh\necho '[{\"file_path\":\"a.proto\",\"problems\":[{\"rule_id\":\"core::0127::http-annotation\",\"message\":\"missing http\",\"location\":{\"start_position\":{\"line_number\":7}}}]}]'\n")

		r, err := repo.Open(root, "go", "gofmt", "buf", fakeLinter)
		require.NoError(t, err)
		err = pipeline.Run(context.Background(), APILintProto(r))
		require.Error(t, err)
	})
}

func TestBreakingProto(t *testing.T) {
	initGitRepo := func(t *testing.T) string {
		root := t.TempDir()
		runGit(t, root, "init", "-q", "-b", "master")
		runGit(t, root, "config", "user.email", "test@example.com")
		runGit(t, root, "config", "user.name", "Test")
		writeFile(t, filepath.Join(root, "go.mod"), "module example.com/a\n")
		writeFile(t, filepath.Join(root, "a.proto"), "syntax = \"proto3\";\npackage a.v1;\nmessage Foo { string bar = 1; }\n")
		runGit(t, root, "add", ".")
		runGit(t, root, "commit", "-q", "-m", "init")
		return root
	}

	t.Run("SkipsWhenNoProtosChanged", func(t *testing.T) {
		root := initGitRepo(t)
		writeFile(t, filepath.Join(root, "README.md"), "hello\n")
		runGit(t, root, "add", "README.md")
		runGit(t, root, "commit", "-q", "-m", "docs")

		// A failing fake buf proves buf is never invoked when no protos changed.
		fakeBuf := filepath.Join(root, "fake-buf.sh")
		writeExecutable(t, fakeBuf, "#!/bin/sh\nexit 99\n")

		r, err := repo.Open(root, "go", "gofmt", fakeBuf, "api-linter")
		require.NoError(t, err)
		require.NoError(t, pipeline.Run(context.Background(), BreakingProto(r, "HEAD~1")))
	})

	t.Run("BuildsBaseImageAndRunsBufBreaking", func(t *testing.T) {
		root := initGitRepo(t)
		writeFile(t, filepath.Join(root, "a.proto"), "syntax = \"proto3\";\npackage a.v1;\nmessage Foo { string bar = 1; string baz = 2; }\n")
		runGit(t, root, "add", "a.proto")
		runGit(t, root, "commit", "-q", "-m", "add field")

		logFile := filepath.Join(t.TempDir(), "buf.log")
		fakeBuf := filepath.Join(root, "fake-buf.sh")
		writeExecutable(t, fakeBuf, "#!/bin/sh\necho \"$1 $2 $4 $5 $6 $7 $8\" >> "+logFile+"\nif [ \"$1\" = \"build\" ]; then\n  touch \"$9\"\nfi\n")

		r, err := repo.Open(root, "go", "gofmt", fakeBuf, "api-linter")
		require.NoError(t, err)
		require.NoError(t, pipeline.Run(context.Background(), BreakingProto(r, "HEAD~1")))

		logBytes, err := os.ReadFile(logFile)
		require.NoError(t, err)
		lines := strings.Split(strings.TrimSpace(string(logBytes)), "\n")
		require.Len(t, lines, 2)
		require.Equal(t, "build --config --exclude-path plz-out --path a.proto -o", lines[0])
		require.Equal(t, "breaking --config --exclude-path plz-out --path a.proto --against", lines[1])
	})

	t.Run("FailsWhenBufBreakingFails", func(t *testing.T) {
		root := initGitRepo(t)
		writeFile(t, filepath.Join(root, "a.proto"), "syntax = \"proto3\";\npackage a.v1;\nmessage Foo { int32 bar = 1; }\n")
		runGit(t, root, "add", "a.proto")
		runGit(t, root, "commit", "-q", "-m", "break field type")

		fakeBuf := filepath.Join(root, "fake-buf.sh")
		writeExecutable(t, fakeBuf, "#!/bin/sh\nif [ \"$1\" = \"build\" ]; then exit 0; fi\necho 'a.proto:3:1:Field \"1\" changed type' >&2\nexit 100\n")

		r, err := repo.Open(root, "go", "gofmt", fakeBuf, "api-linter")
		require.NoError(t, err)
		require.Error(t, pipeline.Run(context.Background(), BreakingProto(r, "HEAD~1")))
		t.Setenv("CI", "")
		require.NoError(t, pipeline.Run(context.Background(), AdvisoryBreakingProto(r, "HEAD~1")))
	})
}

func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

func writeExecutable(t *testing.T, path, content string) {
	t.Helper()
	writeFile(t, path, content)
	require.NoError(t, os.Chmod(path, 0o755))
}
