package repo

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChangedFiles(t *testing.T) {
	root := t.TempDir()
	git := func(args ...string) {
		command := exec.Command("git", append([]string{"-c", "user.name=niwa", "-c", "user.email=niwa@test", "-c", "commit.gpgsign=false"}, args...)...)
		command.Dir = root
		output, err := command.CombinedOutput()
		require.NoError(t, err, string(output))
	}
	write := func(file string) {
		require.NoError(t, os.WriteFile(filepath.Join(root, file), []byte("package a\n// "+file+"\n"), 0o644))
	}
	git("init", "-q", "-b", "master")
	for _, file := range []string{"go.mod", "unchanged.go", "modified.go", "deleted.go"} {
		write(file)
	}
	require.NoError(t, os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.com/a\n"), 0o644))
	git("add", ".")
	git("commit", "-q", "-m", "master")
	git("update-ref", "refs/remotes/origin/master", "HEAD")
	git("checkout", "-q", "-b", "branch")
	write("committed.go")
	git("add", ".")
	git("commit", "-q", "-m", "branch")
	require.NoError(t, os.WriteFile(filepath.Join(root, "modified.go"), []byte("package a\n"), 0o644))
	write("untracked.go")
	require.NoError(t, os.Remove(filepath.Join(root, "deleted.go")))

	r, err := Open(root, "go", "gofmt", "buf", "api-linter")
	require.NoError(t, err)
	ctx := context.Background()

	t.Setenv("CI", "")
	files, err := r.ChangedFiles(ctx, "*.go")
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"committed.go", "modified.go", "untracked.go"}, files)

	t.Setenv("CI", "true")
	files, err = r.ChangedFiles(ctx, "*.go")
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"committed.go", "modified.go", "unchanged.go", "untracked.go"}, files, "CI checks every file")

	t.Setenv("CI", "")
	git("update-ref", "-d", "refs/remotes/origin/master")
	files, err = r.ChangedFiles(ctx, "*.go")
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"committed.go", "modified.go", "unchanged.go", "untracked.go"}, files, "no origin/master to compare against")
}

func TestResolveGo(t *testing.T) {
	writeScript := func(dir, name, body string) string {
		scriptPath := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(scriptPath, []byte("#!/bin/sh\n"+body+"\n"), 0o755))
		return scriptPath
	}

	t.Run("reuses matching host go without invoking plz", func(t *testing.T) {
		root := t.TempDir()
		binDir := t.TempDir()
		hostGo := writeScript(binDir, "go", `echo go1.27.3`)
		writeScript(binDir, "plz", `echo "plz should not run" >&2; exit 1`)
		versionFile := filepath.Join(root, "go_version")
		require.NoError(t, os.WriteFile(versionFile, []byte("go1.27.3\n"), 0o644))

		t.Setenv("PATH", binDir)
		resolved, err := ResolveGo(context.Background(), root, versionFile)
		require.NoError(t, err)
		require.Equal(t, hostGo, resolved)
	})

	t.Run("falls back to plz toolchain on version mismatch", func(t *testing.T) {
		root := t.TempDir()
		binDir := t.TempDir()
		toolchainDir := filepath.Join(root, "plz-out/bin/tools/go/toolchain")
		require.NoError(t, os.MkdirAll(filepath.Join(toolchainDir, "bin"), 0o755))
		writeScript(binDir, "go", `echo go1.25.0`)
		writeScript(binDir, "plz", `
if [ "$1" = "query" ]; then
  echo "//tools/go:toolchain|go"
  exit 0
fi
if [ "$1" = "build" ] && [ "$2" = "--download" ] && [ "$3" = "//tools/go:toolchain" ]; then
  echo "plz-out/bin/tools/go/toolchain"
  exit 0
fi
echo "unexpected plz args: $@" >&2
exit 1
`)
		versionFile := filepath.Join(root, "go_version")
		require.NoError(t, os.WriteFile(versionFile, []byte("go1.27.3\n"), 0o644))

		t.Setenv("PATH", binDir)
		resolved, err := ResolveGo(context.Background(), root, versionFile)
		require.NoError(t, err)
		require.Equal(t, filepath.Join(toolchainDir, "bin", "go"), resolved)
	})

	t.Run("falls back to plz toolchain when host go is missing", func(t *testing.T) {
		root := t.TempDir()
		binDir := t.TempDir()
		plzGo := writeScript(root, "custom-go", `echo go1.27.3`)
		writeScript(binDir, "plz", `
if [ "$1" = "query" ]; then
  echo "//tools/go:custom_go"
  exit 0
fi
if [ "$1" = "build" ]; then
  echo "custom-go"
  exit 0
fi
exit 1
`)
		versionFile := filepath.Join(root, "go_version")
		require.NoError(t, os.WriteFile(versionFile, []byte("go1.27.3\n"), 0o644))

		t.Setenv("PATH", binDir)
		resolved, err := ResolveGo(context.Background(), root, versionFile)
		require.NoError(t, err)
		require.Equal(t, plzGo, resolved)
	})

	t.Run("fails on missing version file or failing plz", func(t *testing.T) {
		root := t.TempDir()
		binDir := t.TempDir()
		writeScript(binDir, "plz", `echo "boom" >&2; exit 1`)

		t.Setenv("PATH", binDir)
		_, err := ResolveGo(context.Background(), root, filepath.Join(root, "missing"))
		require.Error(t, err)

		versionFile := filepath.Join(root, "go_version")
		require.NoError(t, os.WriteFile(versionFile, []byte("go1.27.3\n"), 0o644))
		_, err = ResolveGo(context.Background(), root, versionFile)
		require.Error(t, err)
	})

	t.Run("without version file reuses compatible host go and falls back when too old or missing", func(t *testing.T) {
		root := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.com/a\n\ngo 1.27\n"), 0o644))

		// Compatible host go on PATH is reused without running plz.
		goodBin := t.TempDir()
		hostGo := writeScript(goodBin, "go", `echo go1.27.5`)
		writeScript(goodBin, "plz", `echo "plz should not run" >&2; exit 1`)
		t.Setenv("PATH", goodBin)
		resolved, err := ResolveGo(context.Background(), root, "")
		require.NoError(t, err)
		require.Equal(t, hostGo, resolved)

		// Older host go falls back to plz toolchain.
		oldBin := t.TempDir()
		plzGo := writeScript(root, "fallback-go", `echo go1.27.5`)
		writeScript(oldBin, "go", `echo go1.26.2`)
		writeScript(oldBin, "plz", `
if [ "$1" = "query" ]; then
  echo "//tools/go:fallback_go"
  exit 0
fi
if [ "$1" = "build" ]; then
  echo "fallback-go"
  exit 0
fi
exit 1
`)
		t.Setenv("PATH", oldBin)
		resolved, err = ResolveGo(context.Background(), root, "")
		require.NoError(t, err)
		require.Equal(t, plzGo, resolved)

		// Missing host go also falls back to plz toolchain.
		noGoBin := t.TempDir()
		writeScript(noGoBin, "plz", `
if [ "$1" = "query" ]; then
  echo "//tools/go:fallback_go"
  exit 0
fi
if [ "$1" = "build" ]; then
  echo "fallback-go"
  exit 0
fi
exit 1
`)
		t.Setenv("PATH", noGoBin)
		resolved, err = ResolveGo(context.Background(), root, "")
		require.NoError(t, err)
		require.Equal(t, plzGo, resolved)
	})
}
