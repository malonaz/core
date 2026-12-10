// Package engine implements CI suite execution, fingerprinting, and GitHub workspace attestation.
package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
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
	regexp.MustCompile(`^plugins/`),
	regexp.MustCompile(`^\.github/workflows/ci\.yaml$`),
	regexp.MustCompile(`^niwa\.yaml$`),
}

var terraformPatterns = []*regexp.Regexp{
	regexp.MustCompile(`^\.plzconfig`),
	regexp.MustCompile(`^\.github/workflows/ci\.yaml$`),
	regexp.MustCompile(`(^|/)infra/`),
	regexp.MustCompile(`^cmd/shared/`),
	regexp.MustCompile(`^scripts/terraform_(plan|apply)\.sh$`),
	regexp.MustCompile(`^\.github/workflows/terraform\.yaml$`),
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

// RunOptions configures execution of one or more CI suites.
type RunOptions struct {
	Suite           string
	Owner           string
	Repo            string
	BaseRef         string
	Profile         string
	Rebase          bool
	Parallel        bool
	SkipIfAttested  bool
	Attest          bool
	AllowDirty      bool
	AllowedActorSet map[string]struct{}
	PrebuildProtos  bool
	TerraformPlan   bool
	PRNumber        string
}

// RunSuites executes the requested suites, running lint concurrently with ci in an
// isolated detached worktree when Parallel is true and the working tree is clean.
func (engine *Engine) RunSuites(ctx context.Context, suites []string, options RunOptions) ([]*RunResult, error) {
	if len(suites) == 0 {
		return nil, fmt.Errorf("no suites specified")
	}
	if len(suites) == 1 || !options.Parallel || options.AllowDirty {
		results := make([]*RunResult, 0, len(suites))
		for _, suite := range suites {
			suiteOptions := options
			suiteOptions.Suite = suite
			result, err := engine.RunSuite(ctx, suiteOptions)
			if err != nil {
				return results, err
			}
			results = append(results, result)
		}
		return results, nil
	}

	// Verify tree cleanliness once before spawning a detached worktree for lint.
	isClean, err := engine.repository.IsClean(ctx)
	if err != nil {
		return nil, fmt.Errorf("checking working tree: %w", err)
	}
	if !isClean {
		return nil, fmt.Errorf("working tree has uncommitted changes (commit first or pass --allow-dirty for local runs)")
	}

	// Ensure baseRef is fetched once before parallel execution so git object store isn't mutated concurrently.
	if options.BaseRef == "" {
		options.BaseRef = "origin/master"
	}
	engine.ensureBaseFetched(ctx, options.BaseRef)

	headSHA, err := engine.repository.HeadSHA(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading HEAD: %w", err)
	}

	results := make([]*RunResult, len(suites))
	errs := make([]error, len(suites))
	var waitGroup sync.WaitGroup

	for index, suite := range suites {
		suiteOptions := options
		suiteOptions.Suite = suite

		if suite == SuiteLint {
			waitGroup.Add(1)
			go func(idx int, opts RunOptions) {
				defer waitGroup.Done()
				results[idx], errs[idx] = engine.runLintInIsolatedWorktree(ctx, headSHA, opts)
			}(index, suiteOptions)
			continue
		}

		waitGroup.Add(1)
		go func(idx int, opts RunOptions) {
			defer waitGroup.Done()
			results[idx], errs[idx] = engine.RunSuite(ctx, opts)
		}(index, suiteOptions)
	}

	waitGroup.Wait()
	return results, errors.Join(errs...)
}

func (engine *Engine) runLintInIsolatedWorktree(ctx context.Context, headSHA string, options RunOptions) (*RunResult, error) {
	// Fast-path: check GitHub attestation before paying for a worktree.
	owner, repo, err := engine.resolveOwnerRepo(ctx, options.Owner, options.Repo)
	if err != nil {
		return nil, fmt.Errorf("resolving owner/repo: %w", err)
	}
	if options.SkipIfAttested {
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

	worktreeDir, err := os.MkdirTemp("", "tools-ci-lint-*")
	if err != nil {
		return nil, fmt.Errorf("creating temp dir for lint worktree: %w", err)
	}
	// git worktree add expects the target directory not to exist yet.
	if err := os.Remove(worktreeDir); err != nil {
		return nil, fmt.Errorf("preparing lint worktree path: %w", err)
	}
	if err := engine.repository.AddWorktree(ctx, worktreeDir, headSHA); err != nil {
		return nil, fmt.Errorf("creating lint worktree: %w", err)
	}
	defer func() {
		_ = engine.repository.RemoveWorktree(context.Background(), worktreeDir)
		_ = os.RemoveAll(worktreeDir)
	}()

	worktreeEngine := New(engine.runner, engine.statusClient, worktreeDir, engine.output)
	// Skip re-checking attestation since we just checked it above.
	options.SkipIfAttested = false
	options.Owner = owner
	options.Repo = repo
	return worktreeEngine.RunSuite(ctx, options)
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
	engine.ensureBaseFetched(ctx, options.BaseRef)
	if options.SkipIfAttested && isClean {
		if match, attestation, ok := engine.checkAttestation(ctx, owner, repo, options); ok {
			fmt.Fprintf(engine.output, "[tools/ci] skipped %s: attested in workspace by %s on %s (%s)\n",
				options.Suite, match.Creator, match.SHA[:min(12, len(match.SHA))], match.Description)
			if options.Suite == SuiteCI && options.TerraformPlan {
				if err := engine.runTerraformPlan(ctx, options); err != nil {
					return nil, err
				}
			}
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
				if options.TerraformPlan {
					if err := engine.runTerraformPlan(ctx, options); err != nil {
						return err
					}
				}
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

	// Run terraform plan concurrently with plz test (even if plz test fails, plan still finishes).
	var terraformErr error
	var waitGroup sync.WaitGroup
	if options.TerraformPlan {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			terraformErr = engine.runTerraformPlan(ctx, options)
		}()
	}

	var testErr error
	if len(targets) == 0 {
		fmt.Fprintf(engine.output, "[tools/ci] no changed targets since %s\n", options.BaseRef)
	} else {
		if err := os.RemoveAll(filepath.Join(engine.dir, "plz-out", "tmp")); err != nil {
			testErr = fmt.Errorf("cleaning plz-out/tmp: %w", err)
		} else {
			fmt.Fprintf(engine.output, "[tools/ci] running plz test on %d target(s)\n", len(targets))
			testCommand := runner.Command{
				Name:   "plz",
				Args:   []string{"test", "-p", "-v", "notice", "--keep_workdirs", "-"},
				Dir:    engine.dir,
				Env:    plzEnv(options.Profile),
				Stdin:  strings.Join(targets, "\n") + "\n",
				Stream: true,
			}
			if _, err := engine.runPlzWithCASRetry(ctx, testCommand); err != nil {
				testErr = fmt.Errorf("plz test failed: %w", err)
			}
		}
	}

	waitGroup.Wait()
	return errors.Join(testErr, terraformErr)
}

func (engine *Engine) runTerraformPlan(ctx context.Context, options RunOptions) error {
	scriptPath := filepath.Join(engine.dir, "scripts", "terraform_plan.sh")
	if _, err := os.Stat(scriptPath); os.IsNotExist(err) {
		return nil
	}

	needsPlan := !engine.repository.CommitExists(ctx, options.BaseRef)
	if !needsPlan {
		changedFiles, err := engine.repository.ChangedFiles(ctx, options.BaseRef, "HEAD")
		if err != nil {
			return fmt.Errorf("listing changed files for terraform plan: %w", err)
		}
		for _, changedFile := range changedFiles {
			for _, pattern := range terraformPatterns {
				if pattern.MatchString(changedFile) {
					needsPlan = true
					break
				}
			}
			if needsPlan {
				break
			}
		}
	}

	planFile, err := os.CreateTemp("", "tools-ci-tfplan-*.md")
	if err != nil {
		return fmt.Errorf("creating terraform plan file: %w", err)
	}
	planPath := planFile.Name()
	_ = planFile.Close()
	defer os.Remove(planPath)

	affected := false
	var planErr error
	if needsPlan {
		planCommand := runner.Command{
			Name:   "bash",
			Args:   []string{scriptPath, "--since", options.BaseRef, "--markdown", planPath},
			Dir:    engine.dir,
			Stream: true,
		}
		if _, err := engine.runner.Run(ctx, planCommand); err != nil {
			planErr = fmt.Errorf("terraform_plan.sh failed: %w", err)
		}
		if info, err := os.Stat(planPath); err == nil && info.Size() > 0 {
			affected = true
		}
	}

	if options.PRNumber != "" {
		commentScript := filepath.Join(engine.dir, "scripts", "preview_comment.sh")
		if _, err := os.Stat(commentScript); err == nil {
			if !affected {
				_ = os.WriteFile(planPath, []byte("### Terraform plan\n\nNo terraform changes.\n"), 0o644)
			}
			mode := "update"
			if affected {
				mode = "replace"
			}
			commentCommand := runner.Command{
				Name:   "bash",
				Args:   []string{commentScript, mode, options.PRNumber, planPath},
				Dir:    engine.dir,
				Env:    []string{"COMMENT_MARKER=<!-- terraform-plan -->"},
				Stream: true,
			}
			if _, err := engine.runner.Run(ctx, commentCommand); err != nil {
				fmt.Fprintf(engine.output, "[tools/ci] warning: updating terraform plan comment: %v\n", err)
			}
		}
	}
	return planErr
}

func (engine *Engine) runPlzWithCASRetry(ctx context.Context, command runner.Command) (string, error) {
	output, err := engine.runner.Run(ctx, command)
	if err != nil && strings.Contains(err.Error(), "action input missing from CAS") {
		fmt.Fprintf(engine.output, "[tools/ci] transient NativeLink CAS eviction detected, retrying once...\n")
		return engine.runner.Run(ctx, command)
	}
	return output, err
}

func (engine *Engine) ensureBaseFetched(ctx context.Context, baseRef string) {
	if !strings.HasPrefix(baseRef, "origin/") || engine.repository.CommitExists(ctx, baseRef) {
		return
	}
	remote, branch := splitRemoteBranch(baseRef)
	_ = engine.repository.Fetch(ctx, remote, branch)
}

func (engine *Engine) runLint(ctx context.Context, options RunOptions) error {
	if options.PrebuildProtos {
		protoSourceDir := filepath.Join(engine.dir, "third_party", "proto")
		protoOutputDir := filepath.Join(engine.dir, "plz-out", "gen", "third_party", "proto")
		if _, err := os.Stat(protoSourceDir); err == nil {
			if _, err := os.Stat(protoOutputDir); os.IsNotExist(err) {
				prebuildCommand := runner.Command{
					Name:   "plz",
					Args:   []string{"build", "-p", "-v", "notice", "--download", "//third_party/proto/..."},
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
	if _, err := engine.runPlzWithCASRetry(ctx, lintCommand); err != nil {
		return fmt.Errorf("plz lint failed: %w", err)
	}
	if err := engine.repository.DiffExitCode(ctx); err != nil {
		return fmt.Errorf("plz lint rewrote tracked files; run 'plz lint' locally and commit the result: %w", err)
	}
	isClean, err := engine.repository.IsClean(ctx)
	if err != nil {
		return fmt.Errorf("checking working tree after lint: %w", err)
	}
	if !isClean {
		return fmt.Errorf("plz lint created untracked files; run 'plz lint' locally and commit the result")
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
		// core_version.build_defs stays incremental via plz query changes --include_subrepos.
		if changedFile == "plugins/core_version.build_defs" {
			continue
		}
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
