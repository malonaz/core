package diff_service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
)

const (
	mergeQueueCommitterName  = "Merge Queue"
	mergeQueueCommitterEmail = "merge-queue@malonaz.com"
)

// ErrNoChanges indicates that rebasing or squashing produced no changes relative to the target branch.
var ErrNoChanges = errors.New("no changes relative to target branch")

// FetchForLand fetches the latest targetBranch tip and ensures headSHA (with full ancestry for rebasing)
// exists in the local bare repository cache. Returns the bare repo directory and current target branch tip SHA.
func (c *GitCache) FetchForLand(ctx context.Context, repository, targetBranch, headSHA string) (string, string, error) {
	if err := ValidateSHA(headSHA); err != nil {
		return "", "", err
	}
	if targetBranch == "" || strings.HasPrefix(targetBranch, "-") || strings.ContainsAny(targetBranch, " \t\n\r") {
		return "", "", fmt.Errorf("invalid target branch %q", targetBranch)
	}
	repoDir, err := c.EnsureRepo(ctx, repository)
	if err != nil {
		return "", "", err
	}

	mu := c.repoMutex(repository)
	mu.Lock()
	defer mu.Unlock()

	upstreamURL, err := c.UpstreamURL(repository)
	if err != nil {
		return "", "", err
	}
	env, err := c.UpstreamGitEnv(ctx)
	if err != nil {
		return "", "", err
	}

	// If the bare cache was previously populated with shallow fetches (from PushRevision/Diff),
	// unshallow so merge-base and rebase have full ancestry.
	fetchArgs := []string{"fetch", "--no-tags"}
	if _, statErr := os.Stat(filepath.Join(repoDir, "shallow")); statErr == nil {
		fetchArgs = append(fetchArgs, "--unshallow")
	}
	targetRefSpec := fmt.Sprintf("+refs/heads/%s:refs/remotes/origin/%s", targetBranch, targetBranch)
	fetchArgs = append(fetchArgs, upstreamURL, targetRefSpec, "+refs/heads/*:refs/remotes/origin/*", "+refs/diffs/*:refs/diffs/*")
	if _, stderr, err := runGit(ctx, repoDir, env, fetchArgs...); err != nil {
		// Fall back to fetching just the target branch and branches if refs/diffs/* doesn't exist on upstream.
		fallbackArgs := []string{"fetch", "--no-tags"}
		if _, statErr := os.Stat(filepath.Join(repoDir, "shallow")); statErr == nil {
			fallbackArgs = append(fallbackArgs, "--unshallow")
		}
		fallbackArgs = append(fallbackArgs, upstreamURL, targetRefSpec, "+refs/heads/*:refs/remotes/origin/*")
		if _, fallbackStderr, fallbackErr := runGit(ctx, repoDir, env, fallbackArgs...); fallbackErr != nil {
			return "", "", fmt.Errorf("fetching %s for land: %w (%s; fallback: %s)", repository, fallbackErr, strings.TrimSpace(stderr), strings.TrimSpace(fallbackStderr))
		}
	}

	// Ensure headSHA itself is present (it may only be reachable by SHA on upstream).
	if len(missingCommits(ctx, repoDir, []string{headSHA})) > 0 {
		if _, stderr, err := runGit(ctx, repoDir, env, "fetch", "--no-tags", upstreamURL, headSHA); err != nil {
			return "", "", fmt.Errorf("%w: %s in %s (%s)", ErrGitObjectNotFound, headSHA, repository, strings.TrimSpace(stderr))
		}
	}

	targetTipBytes, stderr, err := runGit(ctx, repoDir, nil, "rev-parse", "--verify", "refs/remotes/origin/"+targetBranch+"^{commit}")
	if err != nil {
		return "", "", fmt.Errorf("resolving origin/%s: %w (%s)", targetBranch, err, strings.TrimSpace(stderr))
	}
	return repoDir, strings.TrimSpace(string(targetTipBytes)), nil
}

// IsAncestor reports whether ancestorSHA is an ancestor of descendantSHA in repoDir.
func (c *GitCache) IsAncestor(ctx context.Context, repoDir, ancestorSHA, descendantSHA string) (bool, error) {
	_, stderr, err := runGit(ctx, repoDir, nil, "merge-base", "--is-ancestor", ancestorSHA, descendantSHA)
	if err == nil {
		return true, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, nil
	}
	return false, fmt.Errorf("git merge-base --is-ancestor %s %s: %w (%s)", ancestorSHA, descendantSHA, err, strings.TrimSpace(stderr))
}

// CommitCount returns the number of commits reachable from headSHA but not from baseSHA.
func (c *GitCache) CommitCount(ctx context.Context, repoDir, baseSHA, headSHA string) (int, error) {
	stdout, stderr, err := runGit(ctx, repoDir, nil, "rev-list", "--count", baseSHA+".."+headSHA)
	if err != nil {
		return 0, fmt.Errorf("git rev-list --count %s..%s: %w (%s)", baseSHA, headSHA, err, strings.TrimSpace(stderr))
	}
	count, err := strconv.Atoi(strings.TrimSpace(string(stdout)))
	if err != nil {
		return 0, fmt.Errorf("parsing commit count %q: %w", strings.TrimSpace(string(stdout)), err)
	}
	return count, nil
}

// RebaseOrSquash replays headSHA onto targetTipSHA in a temporary worktree using mergeMethod.
// On merge/rebase conflict, returns conflicts (non-empty) and a nil error so the caller can fail with FAILED_PRECONDITION.
func (c *GitCache) RebaseOrSquash(
	ctx context.Context,
	repository, repoDir, targetTipSHA, headSHA string,
	mergeMethod pb.MergeMethod,
	commitMessage string,
) (string, []string, error) {
	worktreeParent, err := os.MkdirTemp("", "diff-land-*")
	if err != nil {
		return "", nil, fmt.Errorf("creating temp worktree dir: %w", err)
	}
	defer os.RemoveAll(worktreeParent)

	worktreeDir := filepath.Join(worktreeParent, "wt")
	mu := c.repoMutex(repository)
	mu.Lock()
	_, stderr, addErr := runGit(ctx, repoDir, nil, "worktree", "add", "--detach", worktreeDir, targetTipSHA)
	mu.Unlock()
	if addErr != nil {
		return "", nil, fmt.Errorf("adding temporary worktree: %w (%s)", addErr, strings.TrimSpace(stderr))
	}
	defer func() {
		mu.Lock()
		defer mu.Unlock()
		_, _, _ = runGit(context.Background(), repoDir, nil, "worktree", "remove", "--force", worktreeDir)
	}()

	committerEnv := append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_COMMITTER_NAME="+mergeQueueCommitterName,
		"GIT_COMMITTER_EMAIL="+mergeQueueCommitterEmail,
	)

	if mergeMethod == pb.MergeMethod_MERGE_METHOD_REBASE {
		// Omit GIT_AUTHOR_* so git rebase preserves each commit's original author and date.
		return rebaseInWorktree(ctx, worktreeDir, committerEnv, targetTipSHA, headSHA)
	}
	// Read author identity from headSHA so the squashed commit preserves attribution.
	authorName, authorEmail := readCommitAuthor(ctx, repoDir, headSHA)
	squashEnv := append(committerEnv,
		"GIT_AUTHOR_NAME="+authorName,
		"GIT_AUTHOR_EMAIL="+authorEmail,
	)
	return squashInWorktree(ctx, worktreeDir, squashEnv, headSHA, commitMessage)
}

func squashInWorktree(ctx context.Context, worktreeDir string, commitEnv []string, headSHA, commitMessage string) (string, []string, error) {
	if _, stderr, err := runGit(ctx, worktreeDir, commitEnv, "merge", "--squash", headSHA); err != nil {
		conflicts := listConflictingFiles(ctx, worktreeDir)
		if len(conflicts) > 0 {
			return "", conflicts, nil
		}
		return "", nil, fmt.Errorf("git merge --squash %s: %w (%s)", headSHA, err, strings.TrimSpace(stderr))
	}

	// Check whether anything is staged.
	if _, _, err := runGit(ctx, worktreeDir, commitEnv, "diff", "--cached", "--quiet"); err == nil {
		return "", nil, ErrNoChanges
	}

	message := strings.TrimSpace(commitMessage)
	if message == "" {
		message = "Land diff"
	}
	if _, stderr, err := runGit(ctx, worktreeDir, commitEnv, "commit", "-m", message); err != nil {
		return "", nil, fmt.Errorf("git commit squash: %w (%s)", err, strings.TrimSpace(stderr))
	}
	shaBytes, stderr, err := runGit(ctx, worktreeDir, commitEnv, "rev-parse", "HEAD")
	if err != nil {
		return "", nil, fmt.Errorf("rev-parse squashed HEAD: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(string(shaBytes)), nil, nil
}

func rebaseInWorktree(ctx context.Context, worktreeDir string, commitEnv []string, targetTipSHA, headSHA string) (string, []string, error) {
	mergeBaseBytes, stderr, err := runGit(ctx, worktreeDir, commitEnv, "merge-base", targetTipSHA, headSHA)
	if err != nil {
		return "", nil, fmt.Errorf("git merge-base %s %s: %w (%s)", targetTipSHA, headSHA, err, strings.TrimSpace(stderr))
	}
	mergeBase := strings.TrimSpace(string(mergeBaseBytes))

	if _, stderr, err := runGit(ctx, worktreeDir, commitEnv, "checkout", "--detach", headSHA); err != nil {
		return "", nil, fmt.Errorf("git checkout --detach %s: %w (%s)", headSHA, err, strings.TrimSpace(stderr))
	}
	if _, stderr, err := runGit(ctx, worktreeDir, commitEnv, "rebase", "--onto", targetTipSHA, mergeBase, "HEAD"); err != nil {
		conflicts := listConflictingFiles(ctx, worktreeDir)
		_, _, _ = runGit(ctx, worktreeDir, commitEnv, "rebase", "--abort")
		if len(conflicts) > 0 {
			return "", conflicts, nil
		}
		return "", nil, fmt.Errorf("git rebase --onto %s %s: %w (%s)", targetTipSHA, mergeBase, err, strings.TrimSpace(stderr))
	}
	shaBytes, stderr, err := runGit(ctx, worktreeDir, commitEnv, "rev-parse", "HEAD")
	if err != nil {
		return "", nil, fmt.Errorf("rev-parse rebased HEAD: %w (%s)", err, strings.TrimSpace(stderr))
	}
	testSHA := strings.TrimSpace(string(shaBytes))
	if testSHA == targetTipSHA {
		return "", nil, ErrNoChanges
	}
	return testSHA, nil, nil
}

func listConflictingFiles(ctx context.Context, worktreeDir string) []string {
	stdout, _, err := runGit(ctx, worktreeDir, nil, "diff", "--name-only", "--diff-filter=U")
	if err != nil {
		return nil
	}
	var conflicts []string
	for _, line := range strings.Split(strings.TrimSpace(string(stdout)), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			conflicts = append(conflicts, trimmed)
		}
	}
	return conflicts
}

func readCommitAuthor(ctx context.Context, repoDir, sha string) (string, string) {
	nameBytes, _, nameErr := runGit(ctx, repoDir, nil, "log", "-1", "--format=%an", sha)
	emailBytes, _, emailErr := runGit(ctx, repoDir, nil, "log", "-1", "--format=%ae", sha)
	name := strings.TrimSpace(string(nameBytes))
	email := strings.TrimSpace(string(emailBytes))
	if nameErr != nil || name == "" {
		name = mergeQueueCommitterName
	}
	if emailErr != nil || email == "" {
		email = mergeQueueCommitterEmail
	}
	return name, email
}

// PushRef pushes sha to remoteRef on upstream (force-updating if force is true).
func (c *GitCache) PushRef(ctx context.Context, repository, repoDir, sha, remoteRef string, force bool) error {
	upstreamURL, err := c.UpstreamURL(repository)
	if err != nil {
		return err
	}
	env, err := c.UpstreamGitEnv(ctx)
	if err != nil {
		return err
	}
	refSpec := sha + ":" + remoteRef
	if force {
		refSpec = "+" + refSpec
	}
	if _, stderr, err := runGit(ctx, repoDir, env, "push", upstreamURL, refSpec); err != nil {
		return fmt.Errorf("git push %s %s: %w (%s)", repository, refSpec, err, strings.TrimSpace(stderr))
	}
	return nil
}

// DeleteRemoteRef deletes remoteRef on upstream. Missing remote refs are ignored.
func (c *GitCache) DeleteRemoteRef(ctx context.Context, repository, repoDir, remoteRef string) error {
	upstreamURL, err := c.UpstreamURL(repository)
	if err != nil {
		return err
	}
	env, err := c.UpstreamGitEnv(ctx)
	if err != nil {
		return err
	}
	if _, stderr, err := runGit(ctx, repoDir, env, "push", upstreamURL, ":"+remoteRef); err != nil {
		if strings.Contains(stderr, "remote ref does not exist") || strings.Contains(stderr, "unable to delete") {
			return nil
		}
		return fmt.Errorf("git push %s :%s: %w (%s)", repository, remoteRef, err, strings.TrimSpace(stderr))
	}
	return nil
}

// PushFastForwardCAS atomically fast-forwards refs/heads/<targetBranch> from expectedBaseSHA to testSHA.
// Returns (true, nil) if the push was rejected because the target branch moved out-of-band.
func (c *GitCache) PushFastForwardCAS(ctx context.Context, repository, repoDir, targetBranch, expectedBaseSHA, testSHA string) (bool, error) {
	isAncestor, err := c.IsAncestor(ctx, repoDir, expectedBaseSHA, testSHA)
	if err != nil {
		return false, err
	}
	if !isAncestor {
		return false, fmt.Errorf("refusing non-fast-forward push: %s is not an ancestor of %s", expectedBaseSHA, testSHA)
	}

	upstreamURL, err := c.UpstreamURL(repository)
	if err != nil {
		return false, err
	}
	env, err := c.UpstreamGitEnv(ctx)
	if err != nil {
		return false, err
	}
	targetRef := "refs/heads/" + targetBranch
	lease := fmt.Sprintf("--force-with-lease=%s:%s", targetRef, expectedBaseSHA)
	if _, stderr, err := runGit(ctx, repoDir, env, "push", lease, upstreamURL, testSHA+":"+targetRef); err != nil {
		if isStaleLeaseStderr(stderr) {
			return true, nil
		}
		return false, fmt.Errorf("git push %s %s->%s: %w (%s)", repository, testSHA, targetRef, err, strings.TrimSpace(stderr))
	}
	return false, nil
}

func isStaleLeaseStderr(stderr string) bool {
	return strings.Contains(stderr, "stale info") ||
		strings.Contains(stderr, "non-fast-forward") ||
		strings.Contains(stderr, "fetch first") ||
		strings.Contains(stderr, "[rejected]")
}
