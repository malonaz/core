package git_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/tools/ci/git"
	"github.com/malonaz/core/tools/ci/runner"
)

func TestParseOwnerRepo(t *testing.T) {
	type expectedResult struct {
		owner string
		repo  string
	}
	testCases := []struct {
		name     string
		input    string
		expected expectedResult
		wantErr  bool
	}{
		{
			name:     "https with .git",
			input:    "https://github.com/shogun-hearth/onikisu.git",
			expected: expectedResult{owner: "shogun-hearth", repo: "onikisu"},
		},
		{
			name:     "git-proxy https without .git",
			input:    "https://git.gethearth.com/shogun-hearth/onikisu",
			expected: expectedResult{owner: "shogun-hearth", repo: "onikisu"},
		},
		{
			name:     "ssh scp style",
			input:    "git@github.com:malonaz/core.git",
			expected: expectedResult{owner: "malonaz", repo: "core"},
		},
		{
			name:     "bare owner/repo",
			input:    "shogun-hearth/onikisu",
			expected: expectedResult{owner: "shogun-hearth", repo: "onikisu"},
		},
		{
			name:    "invalid url",
			input:   "https://github.com",
			wantErr: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			owner, repo, err := git.ParseOwnerRepo(testCase.input)
			if testCase.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, testCase.expected, expectedResult{owner: owner, repo: repo})
		})
	}
}

func TestSecondParentIfSameTree(t *testing.T) {
	ctx := context.Background()
	execRunner := runner.Exec{}
	repoDir := t.TempDir()

	runGit := func(args ...string) string {
		t.Helper()
		output, err := execRunner.Run(ctx, runner.Command{Name: "git", Args: args, Dir: repoDir})
		require.NoError(t, err)
		return output
	}

	runGit("init", "-b", "master")
	runGit("config", "user.name", "test")
	runGit("config", "user.email", "test@example.com")
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "a.txt"), []byte("one\n"), 0o644))
	runGit("add", "a.txt")
	runGit("commit", "-m", "base")

	// Branch feature from master and add b.txt.
	runGit("checkout", "-b", "feature")
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "b.txt"), []byte("two\n"), 0o644))
	runGit("add", "b.txt")
	runGit("commit", "-m", "feature")

	repository := git.NewRepository(execRunner, repoDir)
	featureSHA, err := repository.HeadSHA(ctx)
	require.NoError(t, err)

	// Non-merge commit returns empty string.
	parent, err := repository.SecondParentIfSameTree(ctx)
	require.NoError(t, err)
	require.Equal(t, "", parent)

	// Merge commit where master has not moved: HEAD^{tree} == HEAD^2^{tree}.
	runGit("checkout", "master")
	runGit("merge", "--no-ff", "feature", "-m", "merge feature")
	parent, err = repository.SecondParentIfSameTree(ctx)
	require.NoError(t, err)
	require.Equal(t, featureSHA, parent)

	// Merge commit where master DID move: trees differ, returns empty string.
	runGit("checkout", "-b", "feature2", "HEAD~1")
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "c.txt"), []byte("three\n"), 0o644))
	runGit("add", "c.txt")
	runGit("commit", "-m", "feature2")
	runGit("checkout", "master")
	runGit("merge", "--no-ff", "feature2", "-m", "merge feature2")
	parent, err = repository.SecondParentIfSameTree(ctx)
	require.NoError(t, err)
	require.Equal(t, "", parent)
}

func TestCheckoutFromMirrorColdAndWarm(t *testing.T) {
	ctx := context.Background()
	execRunner := runner.Exec{}

	// Create a local "upstream" repository with two commits.
	upstreamDir := t.TempDir()
	runUpstream := func(args ...string) string {
		t.Helper()
		output, err := execRunner.Run(ctx, runner.Command{Name: "git", Args: args, Dir: upstreamDir})
		require.NoError(t, err)
		return output
	}
	runUpstream("init", "-b", "master")
	runUpstream("config", "user.name", "test")
	runUpstream("config", "user.email", "test@example.com")
	require.NoError(t, os.WriteFile(filepath.Join(upstreamDir, "file.txt"), []byte("v1\n"), 0o644))
	runUpstream("add", "file.txt")
	runUpstream("commit", "-m", "v1")
	upstreamRepo := git.NewRepository(execRunner, upstreamDir)
	firstSHA, err := upstreamRepo.HeadSHA(ctx)
	require.NoError(t, err)

	mirrorDir := t.TempDir()
	workDirOne := filepath.Join(t.TempDir(), "work1")

	// Cold checkout populates the bare mirror and checks out firstSHA.
	require.NoError(t, git.CheckoutFromMirror(ctx, execRunner, git.MirrorCheckoutOptions{
		MirrorDir: mirrorDir,
		RepoURL:   upstreamDir,
		OwnerRepo: "shogun-hearth/onikisu",
		Ref:       firstSHA,
		WorkDir:   workDirOne,
	}))
	workRepoOne := git.NewRepository(execRunner, workDirOne)
	checkedOutOne, err := workRepoOne.HeadSHA(ctx)
	require.NoError(t, err)
	require.Equal(t, firstSHA, checkedOutOne)
	contentOne, err := os.ReadFile(filepath.Join(workDirOne, "file.txt"))
	require.NoError(t, err)
	require.Equal(t, "v1\n", string(contentOne))

	// Push a second commit to upstream and verify warm mirror fetch picks it up.
	require.NoError(t, os.WriteFile(filepath.Join(upstreamDir, "file.txt"), []byte("v2\n"), 0o644))
	runUpstream("add", "file.txt")
	runUpstream("commit", "-m", "v2")
	secondSHA, err := upstreamRepo.HeadSHA(ctx)
	require.NoError(t, err)

	workDirTwo := filepath.Join(t.TempDir(), "work2")
	require.NoError(t, git.CheckoutFromMirror(ctx, execRunner, git.MirrorCheckoutOptions{
		MirrorDir: mirrorDir,
		RepoURL:   upstreamDir,
		OwnerRepo: "shogun-hearth/onikisu",
		Ref:       secondSHA,
		WorkDir:   workDirTwo,
	}))
	workRepoTwo := git.NewRepository(execRunner, workDirTwo)
	checkedOutTwo, err := workRepoTwo.HeadSHA(ctx)
	require.NoError(t, err)
	require.Equal(t, secondSHA, checkedOutTwo)
	contentTwo, err := os.ReadFile(filepath.Join(workDirTwo, "file.txt"))
	require.NoError(t, err)
	require.Equal(t, "v2\n", string(contentTwo))
}

func TestGitDirReturnsCommonDirFromWorktree(t *testing.T) {
	ctx := context.Background()
	execRunner := runner.Exec{}

	repoDir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		_, err := execRunner.Run(ctx, runner.Command{Name: "git", Args: args, Dir: repoDir})
		require.NoError(t, err)
	}
	runGit("init", "-b", "master")
	runGit("config", "user.name", "test")
	runGit("config", "user.email", "test@example.com")
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "a.txt"), []byte("one\n"), 0o644))
	runGit("add", "a.txt")
	runGit("commit", "-m", "base")

	mainRepo := git.NewRepository(execRunner, repoDir)
	headSHA, err := mainRepo.HeadSHA(ctx)
	require.NoError(t, err)

	worktreeDir := filepath.Join(t.TempDir(), "wt")
	require.NoError(t, mainRepo.AddWorktree(ctx, worktreeDir, headSHA))
	t.Cleanup(func() {
		_ = mainRepo.RemoveWorktree(context.Background(), worktreeDir)
	})

	mainGitDir, err := mainRepo.GitDir(ctx)
	require.NoError(t, err)
	worktreeGitDir, err := git.NewRepository(execRunner, worktreeDir).GitDir(ctx)
	require.NoError(t, err)

	resolvedMain, err := filepath.EvalSymlinks(mainGitDir)
	require.NoError(t, err)
	resolvedWorktree, err := filepath.EvalSymlinks(worktreeGitDir)
	require.NoError(t, err)
	require.Equal(t, resolvedMain, resolvedWorktree)
}
