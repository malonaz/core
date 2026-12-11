// Package git provides repository inspection, rebase, and fast warm-mirror checkout helpers.
package git

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/malonaz/core/tools/ci/runner"
)

// Repository runs git operations against a working tree.
type Repository struct {
	runner runner.Runner
	dir    string
}

// NewRepository returns a Repository operating in dir.
func NewRepository(commandRunner runner.Runner, dir string) *Repository {
	return &Repository{
		runner: commandRunner,
		dir:    dir,
	}
}

func (repository *Repository) run(ctx context.Context, stream bool, args ...string) (string, error) {
	command := runner.Command{
		Name:   "git",
		Args:   args,
		Dir:    repository.dir,
		Stream: stream,
	}
	output, err := repository.runner.Run(ctx, command)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(output), nil
}

func (repository *Repository) runWithOutput(ctx context.Context, output io.Writer, args ...string) (string, error) {
	command := runner.Command{
		Name:   "git",
		Args:   args,
		Dir:    repository.dir,
		Output: output,
		Stream: output == nil,
	}
	stdout, err := repository.runner.Run(ctx, command)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(stdout), nil
}

// HeadSHA returns the commit SHA of HEAD.
func (repository *Repository) HeadSHA(ctx context.Context) (string, error) {
	return repository.run(ctx, false, "rev-parse", "HEAD")
}

// TreeSHA returns the tree SHA of the given ref (e.g. "HEAD").
func (repository *Repository) TreeSHA(ctx context.Context, ref string) (string, error) {
	return repository.run(ctx, false, "rev-parse", ref+"^{tree}")
}

// CommitExists reports whether ref resolves to a commit object in the repository.
func (repository *Repository) CommitExists(ctx context.Context, ref string) bool {
	_, err := repository.run(ctx, false, "cat-file", "-e", ref+"^{commit}")
	return err == nil
}

// ResolveCommit returns the commit SHA for ref.
func (repository *Repository) ResolveCommit(ctx context.Context, ref string) (string, error) {
	return repository.run(ctx, false, "rev-parse", ref+"^{commit}")
}

// MergeBase returns the common ancestor SHA of baseRef and headRef.
func (repository *Repository) MergeBase(ctx context.Context, baseRef string, headRef string) (string, error) {
	return repository.run(ctx, false, "merge-base", baseRef, headRef)
}

// IsClean reports whether the working tree has no uncommitted or untracked changes.
func (repository *Repository) IsClean(ctx context.Context) (bool, error) {
	output, err := repository.run(ctx, false, "status", "--porcelain")
	if err != nil {
		return false, err
	}
	return output == "", nil
}

// DiffExitCode returns an error if tracked files have unstaged modifications.
func (repository *Repository) DiffExitCode(ctx context.Context, output io.Writer) error {
	_, err := repository.runWithOutput(ctx, output, "diff", "--exit-code")
	return err
}

// ChangedFiles returns the list of file paths changed between baseRef and headRef.
func (repository *Repository) ChangedFiles(ctx context.Context, baseRef string, headRef string) ([]string, error) {
	output, err := repository.run(ctx, false, "diff", "--name-only", baseRef, headRef)
	if err != nil {
		return nil, err
	}
	if output == "" {
		return nil, nil
	}
	return strings.Split(output, "\n"), nil
}

// GitDir returns the absolute path to the repository's common .git directory,
// shared across linked worktrees so receipts survive temporary lint worktrees.
func (repository *Repository) GitDir(ctx context.Context) (string, error) {
	output, err := repository.run(ctx, false, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", err
	}
	if filepath.IsAbs(output) {
		return filepath.Clean(output), nil
	}
	return filepath.Join(repository.dir, output), nil
}

// Fetch fetches a ref from origin.
func (repository *Repository) Fetch(ctx context.Context, remote string, ref string, output io.Writer) error {
	_, err := repository.runWithOutput(ctx, output, "fetch", remote, ref)
	return err
}

// Rebase rebases HEAD onto targetRef, aborting cleanly if conflicts occur.
func (repository *Repository) Rebase(ctx context.Context, targetRef string, output io.Writer) error {
	if _, err := repository.runWithOutput(ctx, output, "-c", "user.name=ci", "-c", "user.email=ci@onikisu", "rebase", targetRef); err != nil {
		_, _ = repository.run(ctx, false, "rebase", "--abort")
		return fmt.Errorf("branch does not rebase cleanly onto %s: %w", targetRef, err)
	}
	return nil
}

// Push pushes the current branch to origin.
func (repository *Repository) Push(ctx context.Context) error {
	_, err := repository.run(ctx, true, "push")
	return err
}

// AddWorktree creates a detached worktree at path pointing to ref.
func (repository *Repository) AddWorktree(ctx context.Context, path string, ref string) error {
	_, err := repository.run(ctx, false, "worktree", "add", "--detach", path, ref)
	return err
}

// RemoveWorktree forcefully removes the worktree at path.
func (repository *Repository) RemoveWorktree(ctx context.Context, path string) error {
	_, err := repository.run(ctx, false, "worktree", "remove", "--force", path)
	return err
}

// SecondParentIfSameTree returns HEAD^2's SHA when HEAD is a merge commit whose
// tree matches HEAD^2's tree (GitHub Merge Queue fast-path when a PR is already
// up to date with master). Returns "" otherwise.
func (repository *Repository) SecondParentIfSameTree(ctx context.Context) (string, error) {
	secondParent, err := repository.run(ctx, false, "rev-parse", "--verify", "--quiet", "HEAD^2")
	if err != nil || secondParent == "" {
		return "", nil
	}
	headTree, err := repository.TreeSHA(ctx, "HEAD")
	if err != nil {
		return "", err
	}
	secondParentTree, err := repository.TreeSHA(ctx, secondParent)
	if err != nil {
		return "", err
	}
	if headTree != secondParentTree {
		return "", nil
	}
	return secondParent, nil
}

// InferOwnerRepo parses owner and repo from origin's remote URL (HTTPS or SSH).
func (repository *Repository) InferOwnerRepo(ctx context.Context) (string, string, error) {
	remoteURL, err := repository.run(ctx, false, "remote", "get-url", "origin")
	if err != nil {
		return "", "", err
	}
	return ParseOwnerRepo(remoteURL)
}

// ParseOwnerRepo extracts owner and repo from a GitHub-style remote URL or "owner/repo".
func ParseOwnerRepo(remoteURL string) (string, string, error) {
	trimmed := strings.TrimSpace(remoteURL)
	trimmed = strings.TrimSuffix(trimmed, ".git")
	trimmed = strings.TrimSuffix(trimmed, "/")

	// Handle scp-style git@host:owner/repo.
	if !strings.Contains(trimmed, "://") {
		if colonIndex := strings.LastIndex(trimmed, ":"); colonIndex != -1 {
			trimmed = trimmed[colonIndex+1:]
		}
	} else {
		schemeIndex := strings.Index(trimmed, "://")
		rest := trimmed[schemeIndex+3:]
		slashIndex := strings.Index(rest, "/")
		if slashIndex == -1 {
			return "", "", fmt.Errorf("cannot parse owner/repo from %q", remoteURL)
		}
		trimmed = rest[slashIndex+1:]
	}

	parts := strings.Split(strings.TrimPrefix(trimmed, "/"), "/")
	if len(parts) < 2 || parts[len(parts)-2] == "" || parts[len(parts)-1] == "" {
		return "", "", fmt.Errorf("cannot parse owner/repo from %q", remoteURL)
	}
	return parts[len(parts)-2], parts[len(parts)-1], nil
}

// MirrorCheckoutOptions configures a warm-mirror checkout on CI runners.
type MirrorCheckoutOptions struct {
	MirrorDir string
	RepoURL   string
	OwnerRepo string
	Ref       string
	WorkDir   string
}

// CheckoutFromMirror updates a shared bare git mirror (guarded by flock) and checks out
// Ref into WorkDir, avoiding full network clones on every CI job.
func CheckoutFromMirror(ctx context.Context, commandRunner runner.Runner, options MirrorCheckoutOptions) error {
	if options.MirrorDir == "" || options.RepoURL == "" || options.OwnerRepo == "" || options.Ref == "" || options.WorkDir == "" {
		return fmt.Errorf("mirror checkout requires mirror_dir, repo_url, owner_repo, ref, and work_dir")
	}
	mirrorPath := filepath.Join(options.MirrorDir, options.OwnerRepo+".git")
	if err := os.MkdirAll(filepath.Dir(mirrorPath), 0o755); err != nil {
		return fmt.Errorf("creating mirror parent dir: %w", err)
	}

	lockFile, err := os.OpenFile(mirrorPath+".lock", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("opening mirror lock: %w", err)
	}
	defer lockFile.Close()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("acquiring mirror lock: %w", err)
	}
	defer syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)

	// Self-heal any partial-clone mirror left by earlier versions: --shared clones
	// require full blobs in the mirror object store.
	if _, err := os.Stat(filepath.Join(mirrorPath, "HEAD")); err == nil {
		isPartial := false
		for _, configKey := range []string{"remote.origin.promisor", "extensions.partialclone"} {
			partialCheck := runner.Command{
				Name: "git",
				Args: []string{"config", "--get", configKey},
				Dir:  mirrorPath,
			}
			if partialOut, err := commandRunner.Run(ctx, partialCheck); err == nil && strings.TrimSpace(partialOut) != "" {
				isPartial = true
				break
			}
		}
		if isPartial {
			if err := os.RemoveAll(mirrorPath); err != nil {
				return fmt.Errorf("removing partial mirror: %w", err)
			}
		}
	}

	if _, err := os.Stat(filepath.Join(mirrorPath, "HEAD")); os.IsNotExist(err) {
		cloneCommand := runner.Command{
			Name:   "git",
			Args:   []string{"clone", "--bare", options.RepoURL, mirrorPath},
			Stream: true,
		}
		if _, err := commandRunner.Run(ctx, cloneCommand); err != nil {
			return fmt.Errorf("cloning bare mirror: %w", err)
		}
	} else {
		// Refresh origin URL so warm mirrors never reuse an expired GITHUB_TOKEN from a prior job.
		setMirrorURLCommand := runner.Command{
			Name: "git",
			Args: []string{"remote", "set-url", "origin", options.RepoURL},
			Dir:  mirrorPath,
		}
		if _, err := commandRunner.Run(ctx, setMirrorURLCommand); err != nil {
			return fmt.Errorf("updating mirror origin url: %w", err)
		}
		fetchCommand := runner.Command{
			Name:   "git",
			Args:   []string{"fetch", "--prune", "origin", "+refs/heads/*:refs/heads/*"},
			Dir:    mirrorPath,
			Stream: true,
		}
		if _, err := commandRunner.Run(ctx, fetchCommand); err != nil {
			return fmt.Errorf("fetching mirror: %w", err)
		}
	}

	// Ensure the target ref/SHA itself is present in the mirror (covers PR/merge-queue commits).
	checkCommand := runner.Command{
		Name: "git",
		Args: []string{"cat-file", "-e", options.Ref + "^{commit}"},
		Dir:  mirrorPath,
	}
	if _, err := commandRunner.Run(ctx, checkCommand); err != nil {
		fetchRefCommand := runner.Command{
			Name:   "git",
			Args:   []string{"fetch", "origin", options.Ref},
			Dir:    mirrorPath,
			Stream: true,
		}
		if _, err := commandRunner.Run(ctx, fetchRefCommand); err != nil {
			return fmt.Errorf("fetching target ref %s: %w", options.Ref, err)
		}
	}

	if err := os.MkdirAll(options.WorkDir, 0o755); err != nil {
		return fmt.Errorf("creating work dir: %w", err)
	}
	cloneWorkCommand := runner.Command{
		Name:   "git",
		Args:   []string{"clone", "--shared", "--no-checkout", mirrorPath, options.WorkDir},
		Stream: true,
	}
	if _, err := commandRunner.Run(ctx, cloneWorkCommand); err != nil {
		return fmt.Errorf("cloning from mirror: %w", err)
	}
	// Point origin back to the real upstream URL so subsequent git fetch/push work normally.
	setURLCommand := runner.Command{
		Name: "git",
		Args: []string{"remote", "set-url", "origin", options.RepoURL},
		Dir:  options.WorkDir,
	}
	if _, err := commandRunner.Run(ctx, setURLCommand); err != nil {
		return fmt.Errorf("setting origin url: %w", err)
	}
	checkoutCommand := runner.Command{
		Name:   "git",
		Args:   []string{"checkout", "--force", "--detach", options.Ref},
		Dir:    options.WorkDir,
		Stream: true,
	}
	if _, err := commandRunner.Run(ctx, checkoutCommand); err != nil {
		return fmt.Errorf("checking out %s: %w", options.Ref, err)
	}
	return nil
}
