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

	r, err := Open(root, "go", "gofmt", "buf")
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
