// Package engine implements CI suite execution, fingerprinting, and GitHub workspace attestation.
package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/malonaz/core/tools/ci/git"
	"github.com/malonaz/core/tools/ci/github"
	"github.com/malonaz/core/tools/ci/runner"
)

const (
	// SuiteCI runs changed-target plz builds and tests.
	SuiteCI = "ci"
	// SuiteLint runs plz lint and verifies the working tree remains clean.
	SuiteLint = "lint"
)

var fullBuildPatterns = []*regexp.Regexp{
	regexp.MustCompile(`^\.plzconfig`),
	regexp.MustCompile(`^\.github/workflows/ci\.yaml$`),
	regexp.MustCompile(`^niwa\.yaml$`),
}

// Engine executes CI suites and coordinates workspace attestations.
type Engine struct {
	runner       runner.Runner
	repository   *git.Repository
	statusClient github.StatusClient
	dir          string
	output       io.Writer
}

// New creates an Engine operating on dir.
func New(commandRunner runner.Runner, statusClient github.StatusClient, dir string, output io.Writer) *Engine {
	if output == nil {
		output = os.Stderr
	}
	return &Engine{
		runner:       commandRunner,
		repository:   git.NewRepository(commandRunner, dir),
		statusClient: statusClient,
		dir:          dir,
		output:       output,
	}
}

// RunOptions configures execution of a single CI suite.
type RunOptions struct {
	Suite           string
	Owner           string
	Repo            string
	BaseRef         string
	Profile         string
	Rebase          bool
	SkipIfAttested  bool
	Attest          bool
	AllowDirty      bool
	AllowedActorSet map[string]struct{}
	PrebuildProtos  bool
}

// RunResult summarizes the outcome of a suite run.
type RunResult struct {
	Suite       string
	Skipped     bool
	AttestedBy  string
	Attested    bool
	Targets     []string
	FullBuild   bool
	Attestation github.Attestation
}

// NormalizeProfile strips runner-only transport suffixes (such as "k8s") so
// workspace VMs and ARC runners produce identical fingerprints for the same CAS.
func NormalizeProfile(profile string) string {
	if profile == "" {
		return ""
	}
	parts := strings.Split(profile, ";")
	normalized := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" || trimmed == "k8s" {
			continue
		}
		normalized = append(normalized, trimmed)
	}
	return strings.Join(normalized, ";")
}

// IsBaseSensitive reports whether a suite's outcome depends on baseSHA.
func IsBaseSensitive(suite string) bool {
	return suite == SuiteCI
}

// ComputeAttestation builds a deterministic SHA-256 Attestation for a suite run.
func ComputeAttestation(ownerRepo string, suite string, treeSHA string, baseSHA string, profile string) github.Attestation {
	normalizedProfile := NormalizeProfile(profile)
	configDigest := sha256Hex("v1|" + suite + "|" + normalizedProfile)

	effectiveBase := ""
	if IsBaseSensitive(suite) {
		effectiveBase = baseSHA
	}
	fingerprint := sha256Hex(strings.Join([]string{
		"v1",
		ownerRepo,
		suite,
		treeSHA,
		effectiveBase,
		configDigest,
	}, "|"))

	return github.Attestation{
		Fingerprint: fingerprint,
		TreeSHA:     treeSHA,
		BaseSHA:     effectiveBase,
		ConfigHash:  configDigest,
	}
}

func sha256Hex(input string) string {
	sum := sha256.Sum256([]byte(input))
	return hex.EncodeToString(sum[:])
}

// RunSuite executes a single suite ("ci" or "lint"), short-circuiting when a
// matching GitHub workspace attestation already exists.
func (engine *Engine) RunSuite(ctx context.Context, options RunOptions) (*RunResult, error) {
	if options.Suite != SuiteCI && options.Suite != SuiteLint {
		return nil, fmt.Errorf("unknown suite %q (supported: %s, %s)", options.Suite, SuiteCI, SuiteLint)
	}
	if options.BaseRef == "" {
		options.BaseRef = "origin/master"
	}

	owner, repo, err := engine.resolveOwnerRepo(ctx, options.Owner, options.Repo)
	if err != nil {
		return nil, fmt.Errorf("resolving owner/repo: %w", err)
	}
	ownerRepo := owner + "/" + repo

	isClean, err := engine.repository.IsClean(ctx)
	if err != nil {
		return nil, fmt.Errorf("checking working tree: %w", err)
	}
	if !isClean && !options.AllowDirty {
		return nil, fmt.Errorf("working tree has uncommitted changes (commit first or pass --allow-dirty for local runs)")
	}

	// Fast-path check before rebase/plz.
	if options.SkipIfAttested && isClean {
		if match, attestation, ok := engine.checkAttestation(ctx, owner, repo, options); ok {
			fmt.Fprintf(engine.output, "[tools/ci] skipped %s: attested in workspace by %s on %s (%s)\n",
				options.Suite, match.Creator, match.SHA[:min(12, len(match.SHA))], match.Description)
			return &RunResult{
				Suite:       options.Suite,
				Skipped:     true,
				AttestedBy:  match.Creator,
				Attestation: attestation,
			}, nil
		}
	}

	result := &RunResult{Suite: options.Suite}
	switch options.Suite {
	case SuiteCI:
		if err := engine.runCI(ctx, owner, repo, options, result); err != nil {
			return nil, err
		}
	case SuiteLint:
		if err := engine.runLint(ctx, options); err != nil {
			return nil, err
		}
	}

	if result.Skipped {
		return result, nil
	}

	// Compute final attestation on the tested commit and persist receipt / post status.
	headSHA, err := engine.repository.HeadSHA(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading HEAD: %w", err)
	}
	treeSHA, err := engine.repository.TreeSHA(ctx, "HEAD")
	if err != nil {
		return nil, fmt.Errorf("reading HEAD tree: %w", err)
	}
	baseSHA := engine.resolveBaseSHA(ctx, options.BaseRef)
	attestation := ComputeAttestation(ownerRepo, options.Suite, treeSHA, baseSHA, options.Profile)
	result.Attestation = attestation

	if isClean {
		if gitDir, err := engine.repository.GitDir(ctx); err == nil {
			receipt := Receipt{
				Suite:       options.Suite,
				Owner:       owner,
				Repo:        repo,
				HeadSHA:     headSHA,
				Attestation: attestation,
				CreatedAt:   time.Now().UTC(),
			}
			if err := SaveReceipt(gitDir, receipt); err != nil {
				fmt.Fprintf(engine.output, "[tools/ci] warning: saving local receipt: %v\n", err)
			}
		}
		if options.Attest && engine.statusClient != nil {
			if err := engine.statusClient.PostAttestation(ctx, owner, repo, headSHA, options.Suite, attestation); err != nil {
				fmt.Fprintf(engine.output, "[tools/ci] warning: posting workspace attestation to GitHub: %v\n", err)
			} else {
				result.Attested = true
				fmt.Fprintf(engine.output, "[tools/ci] attested %s on %s (%s)\n",
					options.Suite, headSHA[:min(12, len(headSHA))], attestation.FormatDescription())
			}
		}
	}
	return result, nil
}

func (engine *Engine) runCI(ctx context.Context, owner string, repo string, options RunOptions, result *RunResult) error {
	if options.Rebase {
		remote, branch := splitRemoteBranch(options.BaseRef)
		if err := engine.repository.Fetch(ctx, remote, branch); err != nil {
			return fmt.Errorf("fetching %s %s: %w", remote, branch, err)
		}
		if err := engine.repository.Rebase(ctx, options.BaseRef); err != nil {
			return err
		}
		// Re-check attestation in case rebase was a no-op or matched an attested tree.
		if options.SkipIfAttested {
			if match, attestation, ok := engine.checkAttestation(ctx, owner, repo, options); ok {
				fmt.Fprintf(engine.output, "[tools/ci] skipped %s after rebase: attested by %s on %s (%s)\n",
					options.Suite, match.Creator, match.SHA[:min(12, len(match.SHA))], match.Description)
				result.Skipped = true
				result.AttestedBy = match.Creator
				result.Attestation = attestation
				return nil
			}
		}
	}

	targets, fullBuild, err := engine.FindChangedTargets(ctx, options.BaseRef, options.Profile)
	if err != nil {
		return err
	}
	result.Targets = targets
	result.FullBuild = fullBuild

	if len(targets) == 0 {
		fmt.Fprintf(engine.output, "[tools/ci] no changed targets since %s\n", options.BaseRef)
		return nil
	}

	if err := os.RemoveAll(filepath.Join(engine.dir, "plz-out", "tmp")); err != nil {
		return fmt.Errorf("cleaning plz-out/tmp: %w", err)
	}

	fmt.Fprintf(engine.output, "[tools/ci] running plz test on %d target(s)\n", len(targets))
	testCommand := runner.Command{
		Name:   "plz",
		Args:   []string{"test", "--keep_workdirs", "-"},
		Dir:    engine.dir,
		Env:    plzEnv(options.Profile),
		Stdin:  strings.Join(targets, "\n") + "\n",
		Stream: true,
	}
	if _, err := engine.runner.Run(ctx, testCommand); err != nil {
		return fmt.Errorf("plz test failed: %w", err)
	}
	return nil
}

func (engine *Engine) runLint(ctx context.Context, options RunOptions) error {
	if options.PrebuildProtos {
		protoSourceDir := filepath.Join(engine.dir, "third_party", "proto")
		protoOutputDir := filepath.Join(engine.dir, "plz-out", "gen", "third_party", "proto")
		if _, err := os.Stat(protoSourceDir); err == nil {
			if _, err := os.Stat(protoOutputDir); os.IsNotExist(err) {
				prebuildCommand := runner.Command{
					Name:   "plz",
					Args:   []string{"build", "--download", "//third_party/proto/..."},
					Dir:    engine.dir,
					Env:    plzEnv(options.Profile),
					Stream: true,
				}
				if _, err := engine.runner.Run(ctx, prebuildCommand); err != nil {
					return fmt.Errorf("prebuilding third_party/proto: %w", err)
				}
			}
		}
	}

	lintCommand := runner.Command{
		Name:   "plz",
		Args:   []string{"lint"},
		Dir:    engine.dir,
		Env:    plzEnv(options.Profile),
		Stream: true,
	}
	if _, err := engine.runner.Run(ctx, lintCommand); err != nil {
		return fmt.Errorf("plz lint failed: %w", err)
	}
	if err := engine.repository.DiffExitCode(ctx); err != nil {
		return fmt.Errorf("plz lint rewrote tracked files; run 'plz lint' locally and commit the result: %w", err)
	}
	return nil
}

// FindChangedTargets computes the list of Please targets affected since baseRef.
func (engine *Engine) FindChangedTargets(ctx context.Context, baseRef string, profile string) ([]string, bool, error) {
	if !engine.repository.CommitExists(ctx, baseRef) {
		fmt.Fprintf(engine.output, "[tools/ci] full build: base %s not found\n", baseRef)
		return []string{"//..."}, true, nil
	}

	changedFiles, err := engine.repository.ChangedFiles(ctx, baseRef, "HEAD")
	if err != nil {
		return nil, false, fmt.Errorf("listing changed files: %w", err)
	}
	for _, changedFile := range changedFiles {
		for _, pattern := range fullBuildPatterns {
			if pattern.MatchString(changedFile) {
				fmt.Fprintf(engine.output, "[tools/ci] full build: %s changed\n", changedFile)
				return []string{"//..."}, true, nil
			}
		}
	}

	queryCommand := runner.Command{
		Name: "plz",
		Args: []string{"query", "changes", "--since", baseRef, "--level", "-1", "--include_subrepos", "-p"},
		Dir:  engine.dir,
		Env:  plzEnv(profile),
	}
	output, err := engine.runner.Run(ctx, queryCommand)
	if err != nil {
		return nil, false, fmt.Errorf("plz query changes failed: %w", err)
	}

	var targets []string
	for _, line := range strings.Split(output, "\n") {
		target := strings.TrimSpace(line)
		if target == "" || strings.Contains(target, ":_") || strings.HasPrefix(target, "///") {
			continue
		}
		targets = append(targets, target)
	}
	return targets, false, nil
}

// ReportReceipts uploads cached local receipts for HEAD's tree to GitHub Commit Statuses.
func (engine *Engine) ReportReceipts(ctx context.Context, owner string, repo string) ([]string, error) {
	if engine.statusClient == nil {
		return nil, fmt.Errorf("github status client is not configured (set GITHUB_TOKEN)")
	}
	headSHA, err := engine.repository.HeadSHA(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading HEAD: %w", err)
	}
	treeSHA, err := engine.repository.TreeSHA(ctx, "HEAD")
	if err != nil {
		return nil, fmt.Errorf("reading HEAD tree: %w", err)
	}
	gitDir, err := engine.repository.GitDir(ctx)
	if err != nil {
		return nil, fmt.Errorf("locating git dir: %w", err)
	}
	receipts, err := LoadReceipts(gitDir, treeSHA)
	if err != nil {
		return nil, err
	}
	if len(receipts) == 0 {
		return nil, nil
	}

	var reported []string
	for _, receipt := range receipts {
		targetOwner := owner
		targetRepo := repo
		if targetOwner == "" || targetRepo == "" {
			targetOwner = receipt.Owner
			targetRepo = receipt.Repo
		}
		if err := engine.statusClient.PostAttestation(ctx, targetOwner, targetRepo, headSHA, receipt.Suite, receipt.Attestation); err != nil {
			return reported, fmt.Errorf("posting attestation for %s: %w", receipt.Suite, err)
		}
		reported = append(reported, receipt.Suite)
	}
	return reported, nil
}

func (engine *Engine) checkAttestation(ctx context.Context, owner string, repo string, options RunOptions) (*github.AttestationMatch, github.Attestation, bool) {
	if engine.statusClient == nil {
		return nil, github.Attestation{}, false
	}
	headSHA, err := engine.repository.HeadSHA(ctx)
	if err != nil {
		return nil, github.Attestation{}, false
	}
	treeSHA, err := engine.repository.TreeSHA(ctx, "HEAD")
	if err != nil {
		return nil, github.Attestation{}, false
	}
	baseSHA := engine.resolveBaseSHA(ctx, options.BaseRef)
	expected := ComputeAttestation(owner+"/"+repo, options.Suite, treeSHA, baseSHA, options.Profile)

	candidateSHAs := []string{headSHA}
	if secondParent, err := engine.repository.SecondParentIfSameTree(ctx); err == nil && secondParent != "" {
		candidateSHAs = append(candidateSHAs, secondParent)
	}

	match, ok, err := engine.statusClient.FindAttestation(
		ctx,
		owner,
		repo,
		candidateSHAs,
		options.Suite,
		expected,
		IsBaseSensitive(options.Suite),
		options.AllowedActorSet,
	)
	if err != nil {
		fmt.Fprintf(engine.output, "[tools/ci] warning: checking workspace attestation failed (continuing with full run): %v\n", err)
		return nil, expected, false
	}
	return match, expected, ok
}

func (engine *Engine) resolveOwnerRepo(ctx context.Context, owner string, repo string) (string, string, error) {
	if owner != "" && repo != "" {
		return owner, repo, nil
	}
	return engine.repository.InferOwnerRepo(ctx)
}

func (engine *Engine) resolveBaseSHA(ctx context.Context, baseRef string) string {
	if baseSHA, err := engine.repository.ResolveCommit(ctx, baseRef); err == nil {
		return baseSHA
	}
	if mergeBase, err := engine.repository.MergeBase(ctx, baseRef, "HEAD"); err == nil {
		return mergeBase
	}
	return ""
}

func splitRemoteBranch(baseRef string) (string, string) {
	if remote, branch, ok := strings.Cut(baseRef, "/"); ok {
		return remote, branch
	}
	return "origin", baseRef
}

func plzEnv(profile string) []string {
	if profile == "" {
		return nil
	}
	return []string{"PLZ_CONFIG_PROFILE=" + profile}
}
