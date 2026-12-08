package diff_service

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGitCacheValidation(t *testing.T) {
	t.Parallel()

	require.NoError(t, ValidateRepository("shogun-hearth/onikisu"))
	require.NoError(t, ValidateRepository("malonaz/core"))
	require.Error(t, ValidateRepository("../escape/repo"))
	require.Error(t, ValidateRepository("shogun-hearth/onikisu.git"))
	require.Error(t, ValidateRepository("onlyone"))

	require.NoError(t, ValidateSHA(strings.Repeat("a", 40)))
	require.Error(t, ValidateSHA("not-a-sha"))
	require.Error(t, ValidateSHA("--upload-pack=evil"))

	require.NoError(t, ValidateGitPath("go/diff/diff_service/revision.go"))
	require.Error(t, ValidateGitPath("/abs/path"))
	require.Error(t, ValidateGitPath("../escape"))
	require.Error(t, ValidateGitPath("-flag"))
}

func TestGitCacheFetchDiffAndReadFile(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	upstreamRoot := t.TempDir()
	upstreamRepo := filepath.Join(upstreamRoot, "acme", "demo.git")
	require.NoError(t, os.MkdirAll(filepath.Dir(upstreamRepo), 0o755))
	mustGit(t, "", "init", "--bare", upstreamRepo)

	workDir := t.TempDir()
	mustGit(t, workDir, "init")
	mustGit(t, workDir, "config", "user.email", "test@example.com")
	mustGit(t, workDir, "config", "user.name", "Test")
	mustGit(t, workDir, "checkout", "-b", "master")

	require.NoError(t, os.WriteFile(filepath.Join(workDir, "hello.txt"), []byte("line1\nline2\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "img.bin"), []byte{0x89, 0x50, 0x4e, 0x47, 0x00, 0x01}, 0o644))
	mustGit(t, workDir, "add", ".")
	mustGit(t, workDir, "commit", "-m", "initial")
	baseSHA := strings.TrimSpace(mustGit(t, workDir, "rev-parse", "HEAD"))

	require.NoError(t, os.WriteFile(filepath.Join(workDir, "hello.txt"), []byte("line1\nline2-edited\nline3\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "added.go"), []byte("package demo\n"), 0o644))
	mustGit(t, workDir, "add", ".")
	mustGit(t, workDir, "commit", "-m", "feature")
	headSHA := strings.TrimSpace(mustGit(t, workDir, "rev-parse", "HEAD"))

	mustGit(t, workDir, "remote", "add", "origin", upstreamRepo)
	mustGit(t, workDir, "push", "origin", "master")

	cache, err := NewGitCache(t.TempDir(), "file://"+upstreamRoot, nil)
	require.NoError(t, err)

	// Full diff fetches commits on cache miss.
	patch, err := cache.Diff(ctx, "acme/demo", baseSHA, headSHA, nil)
	require.NoError(t, err)
	parsed, err := parseUnifiedDiff(patch)
	require.NoError(t, err)
	require.Equal(t, 2, len(parsed.files))

	// Filtered diff returns only requested path.
	filtered, err := cache.Diff(ctx, "acme/demo", baseSHA, headSHA, []string{"added.go"})
	require.NoError(t, err)
	filteredParsed, err := parseUnifiedDiff(filtered)
	require.NoError(t, err)
	require.Equal(t, 1, len(filteredParsed.files))
	require.Equal(t, "added.go", filteredParsed.files[0].GetPath())

	// ReadFile returns text and binary content cleanly.
	textBytes, isBin, err := cache.ReadFile(ctx, "acme/demo", headSHA, "hello.txt")
	require.NoError(t, err)
	require.False(t, isBin)
	require.Equal(t, "line1\nline2-edited\nline3\n", string(textBytes))

	baseBytes, isBin, err := cache.ReadFile(ctx, "acme/demo", baseSHA, "hello.txt")
	require.NoError(t, err)
	require.False(t, isBin)
	require.Equal(t, "line1\nline2\n", string(baseBytes))

	binBytes, isBin, err := cache.ReadFile(ctx, "acme/demo", headSHA, "img.bin")
	require.NoError(t, err)
	require.True(t, isBin)
	require.Equal(t, []byte{0x89, 0x50, 0x4e, 0x47, 0x00, 0x01}, binBytes)

	// Missing file returns ErrGitObjectNotFound.
	_, _, err = cache.ReadFile(ctx, "acme/demo", headSHA, "does-not-exist.go")
	require.ErrorIs(t, err, ErrGitObjectNotFound)
}

func TestGitCacheShallowFetch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	upstreamRoot := t.TempDir()
	upstreamRepo := filepath.Join(upstreamRoot, "acme", "shallow.git")
	require.NoError(t, os.MkdirAll(filepath.Dir(upstreamRepo), 0o755))
	mustGit(t, "", "init", "--bare", upstreamRepo)
	mustGit(t, upstreamRepo, "config", "uploadpack.allowAnySHA1InWant", "true")

	workDir := t.TempDir()
	mustGit(t, workDir, "init")
	mustGit(t, workDir, "config", "user.email", "test@example.com")
	mustGit(t, workDir, "config", "user.name", "Test")
	mustGit(t, workDir, "checkout", "-b", "master")

	require.NoError(t, os.WriteFile(filepath.Join(workDir, "f.txt"), []byte("v1\n"), 0o644))
	mustGit(t, workDir, "add", ".")
	mustGit(t, workDir, "commit", "-m", "ancestor")
	ancestorSHA := strings.TrimSpace(mustGit(t, workDir, "rev-parse", "HEAD"))

	require.NoError(t, os.WriteFile(filepath.Join(workDir, "f.txt"), []byte("v2\n"), 0o644))
	mustGit(t, workDir, "add", ".")
	mustGit(t, workDir, "commit", "-m", "base")
	baseSHA := strings.TrimSpace(mustGit(t, workDir, "rev-parse", "HEAD"))

	require.NoError(t, os.WriteFile(filepath.Join(workDir, "f.txt"), []byte("v3\n"), 0o644))
	mustGit(t, workDir, "add", ".")
	mustGit(t, workDir, "commit", "-m", "head")
	headSHA := strings.TrimSpace(mustGit(t, workDir, "rev-parse", "HEAD"))

	mustGit(t, workDir, "remote", "add", "origin", upstreamRepo)
	mustGit(t, workDir, "push", "origin", "master")

	cache, err := NewGitCache(t.TempDir(), "file://"+upstreamRoot, nil)
	require.NoError(t, err)

	patch, err := cache.Diff(ctx, "acme/shallow", baseSHA, headSHA, nil)
	require.NoError(t, err)
	require.Contains(t, patch, "-v2")
	require.Contains(t, patch, "+v3")

	// Shallow fetch must not pull ancestor history outside the requested commits.
	repoDir, err := cache.RepoDir("acme/shallow")
	require.NoError(t, err)
	require.Equal(t, []string{ancestorSHA}, missingCommits(ctx, repoDir, []string{ancestorSHA}))

	// Canceled context fails immediately without running the fallback fetch.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = cache.EnsureCommits(canceledCtx, "acme/shallow", ancestorSHA)
	require.ErrorIs(t, err, context.Canceled)
}

func TestGitCacheDiffExcludesLinguistGenerated(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	upstreamRoot := t.TempDir()
	upstreamRepo := filepath.Join(upstreamRoot, "acme", "generated.git")
	require.NoError(t, os.MkdirAll(filepath.Dir(upstreamRepo), 0o755))
	mustGit(t, "", "init", "--bare", upstreamRepo)

	workDir := t.TempDir()
	mustGit(t, workDir, "init")
	mustGit(t, workDir, "config", "user.email", "test@example.com")
	mustGit(t, workDir, "config", "user.name", "Test")
	mustGit(t, workDir, "checkout", "-b", "master")

	gitattributes := strings.Join([]string{
		"genproto/** linguist-generated",
		"gengo/** linguist-generated=true",
		"*.pb.go linguist-generated",
		"keep.pb.go linguist-generated=false",
	}, "\n") + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(workDir, ".gitattributes"), []byte(gitattributes), 0o644))
	require.NoError(t, os.MkdirAll(filepath.Join(workDir, "genproto"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(workDir, "gengo"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "genproto", "a.go"), []byte("v1\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "gengo", "b.go"), []byte("v1\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "skip.pb.go"), []byte("v1\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "keep.pb.go"), []byte("v1\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "real.go"), []byte("v1\n"), 0o644))
	mustGit(t, workDir, "add", ".")
	mustGit(t, workDir, "commit", "-m", "initial")
	baseSHA := strings.TrimSpace(mustGit(t, workDir, "rev-parse", "HEAD"))

	require.NoError(t, os.WriteFile(filepath.Join(workDir, "genproto", "a.go"), []byte("v2\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "gengo", "b.go"), []byte("v2\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "skip.pb.go"), []byte("v2\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "keep.pb.go"), []byte("v2\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "real.go"), []byte("v2\n"), 0o644))
	mustGit(t, workDir, "add", ".")
	mustGit(t, workDir, "commit", "-m", "update all")
	headSHA := strings.TrimSpace(mustGit(t, workDir, "rev-parse", "HEAD"))

	mustGit(t, workDir, "remote", "add", "origin", upstreamRepo)
	mustGit(t, workDir, "push", "origin", "master")

	cache, err := NewGitCache(t.TempDir(), "file://"+upstreamRoot, nil)
	require.NoError(t, err)

	// Default diff omits linguist-generated and linguist-generated=true, while honoring =false overrides.
	patch, err := cache.Diff(ctx, "acme/generated", baseSHA, headSHA, nil)
	require.NoError(t, err)
	parsed, err := parseUnifiedDiff(patch)
	require.NoError(t, err)
	gotPaths := make([]string, 0, len(parsed.files))
	for _, f := range parsed.files {
		gotPaths = append(gotPaths, f.GetPath())
	}
	require.Equal(t, []string{"keep.pb.go", "real.go"}, gotPaths)

	// Explicitly requested generated paths are still returned.
	explicitPatch, err := cache.Diff(ctx, "acme/generated", baseSHA, headSHA, []string{"genproto/a.go"})
	require.NoError(t, err)
	explicitParsed, err := parseUnifiedDiff(explicitPatch)
	require.NoError(t, err)
	require.Len(t, explicitParsed.files, 1)
	require.Equal(t, "genproto/a.go", explicitParsed.files[0].GetPath())
}

func mustGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v failed: %s", args, string(out))
	return string(out)
}
