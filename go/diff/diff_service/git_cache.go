package diff_service

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	gitCommandTimeout = 60 * time.Second
	binarySniffBytes  = 8192
)

var (
	// ErrGitObjectNotFound indicates the requested commit or blob does not exist in the repository.
	ErrGitObjectNotFound = errors.New("git object not found")

	repoPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)
	shaPattern  = regexp.MustCompile(`^[0-9a-fA-F]{40,64}$`)
)

// TokenProvider returns a bearer/access token for authenticating upstream git HTTP operations.
type TokenProvider func(ctx context.Context) (string, error)

// GitCache manages stateless per-pod bare git repositories backed by an authoritative upstream remote.
type GitCache struct {
	dir             string
	upstreamBaseURL string

	tokenMu       sync.RWMutex
	tokenProvider TokenProvider

	repoLocksMu sync.Mutex
	repoLocks   map[string]*sync.Mutex
}

// NewGitCache creates a bare repository cache rooted at dir.
// upstreamBaseURL (e.g. "https://github.com") is optional; when set, missing commits are fetched on demand.
func NewGitCache(dir, upstreamBaseURL string, tokenProvider TokenProvider) (*GitCache, error) {
	if dir == "" {
		return nil, fmt.Errorf("git cache directory is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("creating git cache directory %q: %w", dir, err)
	}
	return &GitCache{
		dir:             dir,
		upstreamBaseURL: strings.TrimRight(upstreamBaseURL, "/"),
		tokenProvider:   tokenProvider,
		repoLocks:       make(map[string]*sync.Mutex),
	}, nil
}

// SetTokenProvider replaces the token provider used for upstream git operations.
func (c *GitCache) SetTokenProvider(provider TokenProvider) {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	c.tokenProvider = provider
}

// TokenProvider returns the configured token provider, or nil if unset.
func (c *GitCache) TokenProvider() TokenProvider {
	c.tokenMu.RLock()
	defer c.tokenMu.RUnlock()
	return c.tokenProvider
}

// Dir returns the root directory holding cached bare repositories.
func (c *GitCache) Dir() string {
	return c.dir
}

// UpstreamBaseURL returns the configured upstream git host base URL.
func (c *GitCache) UpstreamBaseURL() string {
	return c.upstreamBaseURL
}

// ValidateRepository checks that repository is a safe "<owner>/<name>" identifier.
func ValidateRepository(repository string) error {
	if !repoPattern.MatchString(repository) {
		return fmt.Errorf("invalid repository %q: expected <owner>/<name>", repository)
	}
	if strings.HasSuffix(repository, ".git") {
		return fmt.Errorf("invalid repository %q: must not include .git suffix", repository)
	}
	for _, segment := range strings.Split(repository, "/") {
		if segment == "." || segment == ".." {
			return fmt.Errorf("invalid repository %q: path traversal not allowed", repository)
		}
	}
	return nil
}

// ValidateSHA checks that sha is a 40-64 character hexadecimal git object ID.
func ValidateSHA(sha string) error {
	if !shaPattern.MatchString(sha) {
		return fmt.Errorf("invalid git sha %q", sha)
	}
	return nil
}

// ValidateGitPath checks that p is a clean repo-relative file path.
func ValidateGitPath(p string) error {
	if p == "" || strings.ContainsRune(p, 0) {
		return fmt.Errorf("invalid file path %q", p)
	}
	if strings.HasPrefix(p, "/") || strings.HasPrefix(p, "-") {
		return fmt.Errorf("invalid file path %q", p)
	}
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || cleaned != p {
		return fmt.Errorf("invalid file path %q", p)
	}
	return nil
}

// RepoDir returns the local bare repository path for repository.
func (c *GitCache) RepoDir(repository string) (string, error) {
	if err := ValidateRepository(repository); err != nil {
		return "", err
	}
	return filepath.Join(c.dir, filepath.FromSlash(repository)+".git"), nil
}

// UpstreamURL returns the upstream git remote URL for repository.
func (c *GitCache) UpstreamURL(repository string) (string, error) {
	if err := ValidateRepository(repository); err != nil {
		return "", err
	}
	if c.upstreamBaseURL == "" {
		return "", fmt.Errorf("git upstream base URL is not configured")
	}
	return c.upstreamBaseURL + "/" + repository + ".git", nil
}

// UpstreamGitEnv returns environment variables for running git against the upstream remote
// without exposing credentials in argv or writing them to disk.
func (c *GitCache) UpstreamGitEnv(ctx context.Context) ([]string, error) {
	env := append(os.Environ(), "GIT_TERMINAL_PROMPT=0")

	c.tokenMu.RLock()
	provider := c.tokenProvider
	c.tokenMu.RUnlock()
	if provider == nil {
		return env, nil
	}

	token, err := provider(ctx)
	if err != nil {
		return nil, fmt.Errorf("resolving git upstream token: %w", err)
	}
	if token == "" {
		return env, nil
	}

	encoded := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + token))
	return append(env,
		"GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=http.extraheader",
		"GIT_CONFIG_VALUE_0=Authorization: Basic "+encoded,
	), nil
}

func (c *GitCache) repoMutex(repository string) *sync.Mutex {
	c.repoLocksMu.Lock()
	defer c.repoLocksMu.Unlock()
	mu, ok := c.repoLocks[repository]
	if !ok {
		mu = &sync.Mutex{}
		c.repoLocks[repository] = mu
	}
	return mu
}

// EnsureRepo initializes the local bare repository for repository if it does not yet exist.
func (c *GitCache) EnsureRepo(ctx context.Context, repository string) (string, error) {
	repoDir, err := c.RepoDir(repository)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(filepath.Join(repoDir, "HEAD")); err == nil {
		return repoDir, nil
	}

	mu := c.repoMutex(repository)
	mu.Lock()
	defer mu.Unlock()

	if _, err := os.Stat(filepath.Join(repoDir, "HEAD")); err == nil {
		return repoDir, nil
	}
	if err := os.MkdirAll(filepath.Dir(repoDir), 0o755); err != nil {
		return "", fmt.Errorf("creating repo parent dir: %w", err)
	}
	if _, stderr, err := runGit(ctx, "", nil, "init", "--bare", repoDir); err != nil {
		return "", fmt.Errorf("git init --bare %s: %w (%s)", repository, err, strings.TrimSpace(stderr))
	}
	// Disable auto-gc on receive-pack so pushes never stall or contend on packed-refs.lock.
	if _, stderr, err := runGit(ctx, repoDir, nil, "config", "gc.auto", "0"); err != nil {
		return "", fmt.Errorf("git config gc.auto: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return repoDir, nil
}

// EnsureCommits ensures every SHA in shas exists in the local bare cache, fetching from upstream on miss.
func (c *GitCache) EnsureCommits(ctx context.Context, repository string, shas ...string) (string, error) {
	for _, sha := range shas {
		if err := ValidateSHA(sha); err != nil {
			return "", err
		}
	}
	repoDir, err := c.EnsureRepo(ctx, repository)
	if err != nil {
		return "", err
	}

	missing := missingCommits(ctx, repoDir, shas)
	if len(missing) == 0 {
		return repoDir, nil
	}
	if c.upstreamBaseURL == "" {
		return "", fmt.Errorf("%w: %s in %s", ErrGitObjectNotFound, strings.Join(missing, ", "), repository)
	}

	mu := c.repoMutex(repository)
	mu.Lock()
	defer mu.Unlock()

	missing = missingCommits(ctx, repoDir, shas)
	if len(missing) == 0 {
		return repoDir, nil
	}

	upstreamURL, err := c.UpstreamURL(repository)
	if err != nil {
		return "", err
	}
	env, err := c.UpstreamGitEnv(ctx)
	if err != nil {
		return "", err
	}

	// Prefer a shallow direct SHA fetch (Diff and ReadFile only need the requested commit trees,
	// never parent history), falling back to branch and diff refs for remotes that disallow arbitrary SHA wants.
	fetchArgs := append([]string{"fetch", "--no-tags", "--depth=1", upstreamURL}, missing...)
	if _, stderr, fetchErr := runGit(ctx, repoDir, env, fetchArgs...); fetchErr != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("fetching %s from upstream: %w (%s)", repository, fetchErr, strings.TrimSpace(stderr))
		}
		if _, fallbackStderr, fallbackErr := runGit(ctx, repoDir, env,
			"fetch", "--no-tags", upstreamURL,
			"+refs/heads/*:refs/remotes/origin/*",
			"+refs/diffs/*:refs/diffs/*",
		); fallbackErr != nil {
			return "", fmt.Errorf("fetching %s from upstream: %w (%s)", repository, fallbackErr, strings.TrimSpace(fallbackStderr))
		}
	}

	if stillMissing := missingCommits(ctx, repoDir, shas); len(stillMissing) > 0 {
		return "", fmt.Errorf("%w: %s in %s", ErrGitObjectNotFound, strings.Join(stillMissing, ", "), repository)
	}
	return repoDir, nil
}

// Diff returns the unified git diff between baseSHA and headSHA, optionally filtered to paths.
// When paths is empty, files marked `linguist-generated` in `.gitattributes` at headSHA are excluded.
func (c *GitCache) Diff(ctx context.Context, repository, baseSHA, headSHA string, paths []string) (string, error) {
	for _, p := range paths {
		if err := ValidateGitPath(p); err != nil {
			return "", err
		}
	}
	repoDir, err := c.EnsureCommits(ctx, repository, baseSHA, headSHA)
	if err != nil {
		return "", err
	}

	var args []string
	if len(paths) == 0 {
		// Bare repos have no worktree, so read .gitattributes from headSHA's tree.
		// Git treats bare `linguist-generated` (set) separately from `linguist-generated=true` (string).
		args = []string{
			"--attr-source=" + headSHA,
			"diff", "--no-ext-diff", "--no-textconv", "--find-renames",
			baseSHA, headSHA,
			"--", ".",
			":(exclude,attr:linguist-generated)",
			":(exclude,attr:linguist-generated=true)",
		}
	} else {
		args = []string{"diff", "--no-ext-diff", "--no-textconv", "--find-renames", baseSHA, headSHA, "--"}
		args = append(args, paths...)
	}
	stdout, stderr, err := runGit(ctx, repoDir, nil, args...)
	if err != nil {
		return "", fmt.Errorf("git diff %s..%s: %w (%s)", baseSHA, headSHA, err, strings.TrimSpace(stderr))
	}
	return string(stdout), nil
}

// ReadFile returns the raw bytes of filePath at commit sha, along with git's binary heuristic.
func (c *GitCache) ReadFile(ctx context.Context, repository, sha, filePath string) ([]byte, bool, error) {
	if err := ValidateGitPath(filePath); err != nil {
		return nil, false, err
	}
	repoDir, err := c.EnsureCommits(ctx, repository, sha)
	if err != nil {
		return nil, false, err
	}

	spec := sha + ":" + filePath
	stdout, stderr, err := runGit(ctx, repoDir, nil, "cat-file", "blob", spec)
	if err != nil {
		if isMissingObjectStderr(stderr) {
			return nil, false, fmt.Errorf("%w: %s", ErrGitObjectNotFound, spec)
		}
		return nil, false, fmt.Errorf("git cat-file blob %s: %w (%s)", spec, err, strings.TrimSpace(stderr))
	}

	sniffLen := min(len(stdout), binarySniffBytes)
	binary := bytes.IndexByte(stdout[:sniffLen], 0) >= 0
	return stdout, binary, nil
}

func missingCommits(ctx context.Context, repoDir string, shas []string) []string {
	var missing []string
	seen := make(map[string]struct{}, len(shas))
	for _, sha := range shas {
		if _, dup := seen[sha]; dup {
			continue
		}
		seen[sha] = struct{}{}
		if _, _, err := runGit(ctx, repoDir, nil, "cat-file", "-e", sha+"^{commit}"); err != nil {
			missing = append(missing, sha)
		}
	}
	return missing
}

func isMissingObjectStderr(stderr string) bool {
	return strings.Contains(stderr, "Not a valid object name") ||
		strings.Contains(stderr, "does not exist") ||
		strings.Contains(stderr, "exists on disk, but not in")
}

func runGit(ctx context.Context, repoDir string, env []string, args ...string) ([]byte, string, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, gitCommandTimeout)
	defer cancel()

	fullArgs := args
	if repoDir != "" {
		fullArgs = append([]string{"-C", repoDir}, args...)
	}
	cmd := exec.CommandContext(cmdCtx, "git", fullArgs...)
	if env != nil {
		cmd.Env = env
	} else {
		cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	}

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.Bytes(), stderr.String(), err
}
