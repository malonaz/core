package format

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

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
		r, err := repo.Open(root, "go", "gofmt", "buf")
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
