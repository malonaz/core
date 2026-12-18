package engine_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/tools/ci/engine"
	"github.com/malonaz/core/tools/ci/github"
	"github.com/malonaz/core/tools/ci/runner"
)

type fakeStatusClient struct {
	posted      []postedCall
	findMatch   *github.AttestationMatch
	findOK      bool
	findErr     error
	postErr     error
	lastChecked []string
}

type postedCall struct {
	owner       string
	repo        string
	sha         string
	suite       string
	attestation github.Attestation
}

func (fake *fakeStatusClient) PostAttestation(_ context.Context, owner string, repo string, sha string, suite string, attestation github.Attestation) error {
	if fake.postErr != nil {
		return fake.postErr
	}
	fake.posted = append(fake.posted, postedCall{
		owner:       owner,
		repo:        repo,
		sha:         sha,
		suite:       suite,
		attestation: attestation,
	})
	return nil
}

func (fake *fakeStatusClient) FindAttestation(
	_ context.Context,
	_ string,
	_ string,
	candidateSHAs []string,
	_ string,
	_ github.Attestation,
	_ bool,
	_ map[string]struct{},
) (*github.AttestationMatch, bool, error) {
	fake.lastChecked = candidateSHAs
	if fake.findErr != nil {
		return nil, false, fake.findErr
	}
	return fake.findMatch, fake.findOK, nil
}

func initTestRepo(t *testing.T) (string, string) {
	t.Helper()
	ctx := context.Background()
	execRunner := runner.Exec{}
	repoDir := t.TempDir()

	runGit := func(args ...string) string {
		t.Helper()
		output, err := execRunner.Run(ctx, runner.Command{Name: "git", Args: args, Dir: repoDir})
		require.NoError(t, err)
		return strings.TrimSpace(output)
	}

	runGit("init", "-b", "master")
	runGit("config", "user.name", "test")
	runGit("config", "user.email", "test@example.com")
	runGit("remote", "add", "origin", "https://github.com/shogun-hearth/onikisu.git")
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644))
	runGit("add", "README.md")
	runGit("commit", "-m", "initial")
	baseSHA := runGit("rev-parse", "HEAD")
	runGit("update-ref", "refs/remotes/origin/master", baseSHA)

	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "main.go"), []byte("package main\n"), 0o644))
	runGit("add", "main.go")
	runGit("commit", "-m", "add main")
	return repoDir, baseSHA
}

func TestNormalizeProfileMatchesVMAndARC(t *testing.T) {
	require.Equal(t, "ci;pr;remote", engine.NormalizeProfile("ci;pr;remote;k8s"))
	require.Equal(t, "ci;pr;remote", engine.NormalizeProfile("ci;pr;remote"))

	vmAttestation := engine.ComputeAttestation("shogun-hearth/onikisu", engine.SuiteCI, "tree1", "base1", "ci;pr;remote")
	arcAttestation := engine.ComputeAttestation("shogun-hearth/onikisu", engine.SuiteCI, "tree1", "base1", "ci;pr;remote;k8s")
	require.Equal(t, vmAttestation, arcAttestation)

	// Lint is base-insensitive: different baseSHA produces identical attestation.
	lintOne := engine.ComputeAttestation("shogun-hearth/onikisu", engine.SuiteLint, "tree1", "base1", "ci;pr;remote")
	lintTwo := engine.ComputeAttestation("shogun-hearth/onikisu", engine.SuiteLint, "tree1", "base2", "ci;pr;remote")
	require.Equal(t, lintOne, lintTwo)
}

func TestRunCISkipsWhenAttested(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}
	plzCalled := false

	hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
		if command.Name == "plz" {
			plzCalled = true
			return "", errors.New("plz should not run when attested")
		}
		return execRunner.Run(ctx, command)
	})

	statusClient := &fakeStatusClient{
		findOK: true,
		findMatch: &github.AttestationMatch{
			SHA:         "abcdef123456",
			Creator:     "jackscott",
			Description: "v1 fp=1 tree=2 base=3 cfg=4",
		},
	}

	var output bytes.Buffer
	ciEngine := engine.New(hybridRunner, statusClient, repoDir, &output)
	result, err := ciEngine.RunSuite(ctx, engine.RunOptions{
		Suite:          engine.SuiteCI,
		BaseRef:        "origin/master",
		Profile:        "ci;pr;remote;k8s",
		SkipIfAttested: true,
	})
	require.NoError(t, err)
	require.False(t, plzCalled)
	require.True(t, result.Skipped)
	require.Equal(t, "jackscott", result.AttestedBy)
}

func TestRunCIExecutesAndAttestsOnMissAndFallbackOnLookupError(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}

	var plzCommands []string
	hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
		if command.Name == "plz" {
			plzCommands = append(plzCommands, strings.Join(command.Args, " "))
			if len(command.Args) >= 2 && command.Args[0] == "query" {
				return "//pkg/a:test\n//pkg/a:_hidden\n///core//pkg/b:test\n", nil
			}
			require.Equal(t, "//pkg/a:test\n", command.Stdin)
			return "", nil
		}
		return execRunner.Run(ctx, command)
	})

	// Simulate a transient GitHub lookup error: CI must fall through and run, then post attestation.
	statusClient := &fakeStatusClient{
		findErr: errors.New("github 502"),
	}

	var output bytes.Buffer
	ciEngine := engine.New(hybridRunner, statusClient, repoDir, &output)
	result, err := ciEngine.RunSuite(ctx, engine.RunOptions{
		Suite:          engine.SuiteCI,
		BaseRef:        "origin/master",
		Profile:        "ci;pr;remote",
		SkipIfAttested: true,
		Attest:         true,
	})
	require.NoError(t, err)
	require.False(t, result.Skipped)
	require.True(t, result.Attested)
	require.Equal(t, []string{"//pkg/a:test"}, result.Targets)
	require.Equal(t, []string{
		"query changes --since origin/master --level -1 --include_subrepos -p",
		"test -p -v notice --keep_workdirs -",
	}, plzCommands)
	require.Len(t, statusClient.posted, 1)
	require.Equal(t, "ci", statusClient.posted[0].suite)
}

func TestRunLintFailsWhenTreeModified(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}

	hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
		if command.Name == "plz" && len(command.Args) == 1 && command.Args[0] == "lint" {
			require.NoError(t, os.WriteFile(filepath.Join(repoDir, "main.go"), []byte("package main // formatted\n"), 0o644))
			return "", nil
		}
		return execRunner.Run(ctx, command)
	})

	ciEngine := engine.New(hybridRunner, &fakeStatusClient{}, repoDir, &bytes.Buffer{})
	_, err := ciEngine.RunSuite(ctx, engine.RunOptions{
		Suite: engine.SuiteLint,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "plz lint rewrote tracked files")
}

func TestReportReceiptsPostsSavedReceipt(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}

	hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
		if command.Name == "plz" {
			return "", nil
		}
		return execRunner.Run(ctx, command)
	})

	statusClient := &fakeStatusClient{}
	ciEngine := engine.New(hybridRunner, statusClient, repoDir, &bytes.Buffer{})

	// Run lint locally without attesting immediately (e.g. before git push).
	_, err := ciEngine.RunSuite(ctx, engine.RunOptions{
		Suite:   engine.SuiteLint,
		Profile: "ci;pr;remote",
		Attest:  false,
	})
	require.NoError(t, err)
	require.Empty(t, statusClient.posted)

	// Later, report uploads the saved receipt.
	reported, err := ciEngine.ReportReceipts(ctx, "", "")
	require.NoError(t, err)
	require.Equal(t, []string{engine.SuiteLint}, reported)
	require.Len(t, statusClient.posted, 1)
}

func TestReportReceiptsPostsBothSuitesAfterParallelRun(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}

	hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
		if command.Name == "plz" {
			if len(command.Args) >= 2 && command.Args[0] == "query" && command.Args[1] == "changes" {
				return "//pkg:test\n", nil
			}
			return "", nil
		}
		return execRunner.Run(ctx, command)
	})

	statusClient := &fakeStatusClient{}
	ciEngine := engine.New(hybridRunner, statusClient, repoDir, &bytes.Buffer{})

	// Run ci and lint in parallel (lint runs in a temporary detached worktree that is
	// removed before RunSuites returns). Both receipts must survive for ReportReceipts.
	_, err := ciEngine.RunSuites(ctx, []string{engine.SuiteCI, engine.SuiteLint}, engine.RunOptions{
		Profile:  "ci;pr;remote",
		Parallel: true,
		Attest:   false,
	})
	require.NoError(t, err)
	require.Empty(t, statusClient.posted)

	reported, err := ciEngine.ReportReceipts(ctx, "", "")
	require.NoError(t, err)
	require.Equal(t, []string{engine.SuiteCI, engine.SuiteLint}, reported)
	require.Len(t, statusClient.posted, 2)
}

func TestFindChangedTargetsFullBuildOnPlzconfigChange(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}

	require.NoError(t, os.WriteFile(filepath.Join(repoDir, ".plzconfig.ci"), []byte("[build]\n"), 0o644))
	_, err := execRunner.Run(ctx, runner.Command{Name: "git", Args: []string{"add", ".plzconfig.ci"}, Dir: repoDir})
	require.NoError(t, err)
	_, err = execRunner.Run(ctx, runner.Command{Name: "git", Args: []string{"commit", "-m", "update plzconfig"}, Dir: repoDir})
	require.NoError(t, err)

	ciEngine := engine.New(execRunner, &fakeStatusClient{}, repoDir, &bytes.Buffer{})
	targets, fullBuild, err := ciEngine.FindChangedTargets(ctx, "origin/master", "ci;pr;remote")
	require.NoError(t, err)
	require.True(t, fullBuild)
	require.Equal(t, []string{"//..."}, targets)
}

func TestFindChangedTargetsCoreVersionBumpStaysIncremental(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}

	pluginsDir := filepath.Join(repoDir, "plugins")
	require.NoError(t, os.MkdirAll(pluginsDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(pluginsDir, "core_version.build_defs"), []byte("CORE_REVISION = \"abc\"\n"), 0o644))
	_, err := execRunner.Run(ctx, runner.Command{Name: "git", Args: []string{"add", "plugins/core_version.build_defs"}, Dir: repoDir})
	require.NoError(t, err)
	_, err = execRunner.Run(ctx, runner.Command{Name: "git", Args: []string{"commit", "-m", "bump core"}, Dir: repoDir})
	require.NoError(t, err)

	hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
		if command.Name == "plz" {
			return "//pkg/a:test\n", nil
		}
		return execRunner.Run(ctx, command)
	})

	ciEngine := engine.New(hybridRunner, &fakeStatusClient{}, repoDir, &bytes.Buffer{})
	targets, fullBuild, err := ciEngine.FindChangedTargets(ctx, "origin/master", "ci;pr;remote")
	require.NoError(t, err)
	require.False(t, fullBuild)
	require.Equal(t, []string{"//pkg/a:test"}, targets)

	// Other files under plugins/ (such as plugins/BUILD) still trigger a full build.
	require.NoError(t, os.WriteFile(filepath.Join(pluginsDir, "BUILD"), []byte("plugin_repo(name = \"core\")\n"), 0o644))
	_, err = execRunner.Run(ctx, runner.Command{Name: "git", Args: []string{"add", "plugins/BUILD"}, Dir: repoDir})
	require.NoError(t, err)
	_, err = execRunner.Run(ctx, runner.Command{Name: "git", Args: []string{"commit", "-m", "update plugins/BUILD"}, Dir: repoDir})
	require.NoError(t, err)

	targets, fullBuild, err = ciEngine.FindChangedTargets(ctx, "origin/master", "ci;pr;remote")
	require.NoError(t, err)
	require.True(t, fullBuild)
	require.Equal(t, []string{"//..."}, targets)
}

func TestRunCIFailsFastOnDirtyTree(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "untracked.txt"), []byte("dirty\n"), 0o644))

	ciEngine := engine.New(runner.Exec{}, &fakeStatusClient{}, repoDir, &bytes.Buffer{})
	_, err := ciEngine.RunSuite(ctx, engine.RunOptions{
		Suite: engine.SuiteCI,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "uncommitted changes")
}

func TestRunSuitesParallelRunsLintInIsolatedWorktreeAndRetriesCASEviction(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}

	lintDir := ""
	ciDir := ""
	testAttempts := 0
	hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
		if command.Name == "plz" {
			switch command.Args[0] {
			case "lint":
				lintDir = command.Dir
				return "", nil
			case "query":
				return "//pkg/a:test\n", nil
			case "test":
				ciDir = command.Dir
				testAttempts++
				if testAttempts == 1 {
					return "", errors.New("rpc error: action input missing from CAS")
				}
				return "", nil
			}
		}
		return execRunner.Run(ctx, command)
	})

	ciEngine := engine.New(hybridRunner, &fakeStatusClient{}, repoDir, &bytes.Buffer{})
	results, err := ciEngine.RunSuites(ctx, []string{engine.SuiteLint, engine.SuiteCI}, engine.RunOptions{
		BaseRef:  "origin/master",
		Profile:  "ci;pr;remote",
		Parallel: true,
	})
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.Equal(t, 2, testAttempts)
	require.Equal(t, repoDir, ciDir)
	require.NotEmpty(t, lintDir)
	require.NotEqual(t, repoDir, lintDir)
}

func TestRunSuitesGitHubActionsOutputAndLocalFailureOutput(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}

	t.Run("github actions wraps verbose output in collapsible groups", func(t *testing.T) {
		t.Setenv("GITHUB_ACTIONS", "true")
		t.Setenv("NO_COLOR", "")

		hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
			if command.Name == "plz" {
				switch command.Args[0] {
				case "query":
					return "//pkg/a:test\n", nil
				case "test":
					if command.Output != nil {
						_, _ = command.Output.Write([]byte("NOTICE: Build running for 10s...\n1 test target and 3 tests run in 0.8s; 3 passed.\n"))
					}
					return "", nil
				case "lint":
					if command.Output != nil {
						_, _ = command.Output.Write([]byte("✓ buf format\n✓ gofmt\n"))
					}
					return "", nil
				}
			}
			return execRunner.Run(ctx, command)
		})

		var output bytes.Buffer
		ciEngine := engine.New(hybridRunner, &fakeStatusClient{}, repoDir, &output)
		_, err := ciEngine.RunSuites(ctx, []string{engine.SuiteCI, engine.SuiteLint}, engine.RunOptions{
			BaseRef:  "origin/master",
			Parallel: false,
		})
		require.NoError(t, err)

		rendered := output.String()
		require.Contains(t, rendered, "\x1b[32m✓\x1b[0m")
		require.Contains(t, rendered, "1 test target and 3 tests run in 0.8s; 3 passed.")
		require.Contains(t, rendered, "::group::ci output (")
		require.Contains(t, rendered, "::group::lint output (")
		require.Contains(t, rendered, "::endgroup::")
		require.Contains(t, rendered, "all suites passed")
	})

	t.Run("local failure prints captured output without group markers", func(t *testing.T) {
		t.Setenv("GITHUB_ACTIONS", "")
		t.Setenv("NO_COLOR", "1")

		hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
			if command.Name == "plz" {
				switch command.Args[0] {
				case "query":
					return "//pkg/a:test\n", nil
				case "test":
					if command.Output != nil {
						_, _ = command.Output.Write([]byte("--- FAIL: TestBroken (0.01s)\n    broken_test.go:12: boom\n"))
					}
					return "", errors.New("exit status 1")
				}
			}
			return execRunner.Run(ctx, command)
		})

		var output bytes.Buffer
		ciEngine := engine.New(hybridRunner, &fakeStatusClient{}, repoDir, &output)
		_, err := ciEngine.RunSuites(ctx, []string{engine.SuiteCI}, engine.RunOptions{
			BaseRef: "origin/master",
		})
		require.Error(t, err)

		rendered := output.String()
		require.NotContains(t, rendered, "\x1b[")
		require.NotContains(t, rendered, "::group::")
		require.Contains(t, rendered, "✗ ci  ")
		require.Contains(t, rendered, "plz test failed")
		require.Contains(t, rendered, "--- FAIL: TestBroken (0.01s)")
		require.Contains(t, rendered, "✗ suites failed  ")
	})
}

func TestParallelLintReusesDeterministicWorktreePath(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	execRunner := runner.Exec{}

	var lintDirs []string
	hybridRunner := runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
		if command.Name == "plz" {
			if len(command.Args) == 1 && command.Args[0] == "lint" {
				lintDirs = append(lintDirs, command.Dir)
				return "", nil
			}
			if len(command.Args) >= 2 && command.Args[0] == "query" && command.Args[1] == "changes" {
				return "", nil
			}
			return "", nil
		}
		return execRunner.Run(ctx, command)
	})

	ciEngine := engine.New(hybridRunner, &fakeStatusClient{}, repoDir, &bytes.Buffer{})
	for range 2 {
		_, err := ciEngine.RunSuites(ctx, []string{engine.SuiteCI, engine.SuiteLint}, engine.RunOptions{
			BaseRef:  "origin/master",
			Parallel: true,
		})
		require.NoError(t, err)
	}
	require.Len(t, lintDirs, 2)
	require.Equal(t, lintDirs[0], lintDirs[1])
	require.NotEqual(t, repoDir, lintDirs[0])
}
