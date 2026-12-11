// Command ci runs repository CI suites identically in workspace VMs and GitHub Actions,
// attesting passing VM runs to GitHub Commit Statuses so CI does not repeat identical work.
package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/malonaz/core/go/flags"
	"github.com/malonaz/core/tools/ci/engine"
	"github.com/malonaz/core/tools/ci/git"
	"github.com/malonaz/core/tools/ci/github"
	"github.com/malonaz/core/tools/ci/runner"
)

type options struct {
	Run      runCommand      `command:"run" description:"Run one or more CI suites (ci, lint) with optional GitHub workspace attestation."`
	Checkout checkoutCommand `command:"checkout" description:"Fast checkout using a shared bare git mirror on CI runners."`
	Report   reportCommand   `command:"report" description:"Upload cached local CI receipts for HEAD to GitHub Commit Statuses."`
	Plan     planCommand     `command:"plan" description:"Print the Please targets that would be built/tested since base."`
}

type runCommand struct {
	Suites         string   `long:"suite" default:"ci,lint" description:"Comma-separated suites to run (ci, lint)."`
	BaseRef        string   `long:"base" default:"origin/master" description:"Base ref for changed-target selection and rebase."`
	Profile        string   `long:"profile" env:"PLZ_CONFIG_PROFILE" description:"PLZ_CONFIG_PROFILE value."`
	Repo           string   `long:"repo" env:"GITHUB_REPOSITORY" description:"GitHub owner/repo (inferred from origin if empty)."`
	Rebase         bool     `long:"rebase" description:"Rebase onto --base before running ci."`
	NoParallel     bool     `long:"no-parallel" description:"Run multiple suites sequentially instead of in parallel."`
	Push           bool     `long:"push" description:"Run git push after suites pass, then attest on GitHub."`
	Attest         bool     `long:"attest" description:"Post passing workspace attestation to GitHub Commit Statuses."`
	SkipIfAttested bool     `long:"skip-if-attested" description:"Skip running a suite if a matching passing GitHub workspace attestation exists."`
	AllowDirty     bool     `long:"allow-dirty" description:"Allow running with uncommitted changes (never attests)."`
	AllowedActors  []string `long:"allowed-actor" description:"Restrict accepted workspace attestation creators to these GitHub logins."`
	PrebuildProtos bool     `long:"prebuild-protos" description:"Build //third_party/proto/... before lint when missing from plz-out."`
	TerraformPlan  bool     `long:"terraform-plan" description:"Run scripts/terraform_plan.sh in parallel with ci when infra paths changed."`
	PRNumber       string   `long:"pr-number" description:"GitHub PR number for posting the terraform plan comment."`
	GitHubToken    string   `long:"github-token" env:"GITHUB_TOKEN" description:"GitHub token for reading/writing commit statuses."`
	GitHubAPIURL   string   `long:"github-api-url" env:"GITHUB_API_URL" description:"Override GitHub REST API base URL."`
}

type checkoutCommand struct {
	MirrorDir string `long:"mirror-dir" default:"/home/runner/.cache/git" description:"Shared directory holding bare git mirrors."`
	RepoURL   string `long:"repo-url" required:"true" description:"Upstream git clone URL."`
	OwnerRepo string `long:"repo" env:"GITHUB_REPOSITORY" required:"true" description:"owner/repo identifier."`
	Ref       string `long:"ref" required:"true" description:"Commit SHA or ref to check out."`
	Dir       string `long:"dir" default:"." description:"Destination working directory."`
}

type reportCommand struct {
	Repo         string `long:"repo" env:"GITHUB_REPOSITORY" description:"GitHub owner/repo (inferred from origin if empty)."`
	GitHubToken  string `long:"github-token" env:"GITHUB_TOKEN" description:"GitHub token for writing commit statuses."`
	GitHubAPIURL string `long:"github-api-url" env:"GITHUB_API_URL" description:"Override GitHub REST API base URL."`
}

type planCommand struct {
	BaseRef string `long:"base" default:"origin/master" description:"Base ref for changed-target selection."`
	Profile string `long:"profile" env:"PLZ_CONFIG_PROFILE" description:"PLZ_CONFIG_PROFILE value."`
}

func (command *runCommand) Execute(_ []string) error {
	ctx := context.Background()
	workDir, err := os.Getwd()
	if err != nil {
		return err
	}
	commandRunner := runner.Exec{}
	token := resolveGitHubToken(ctx, commandRunner, command.GitHubToken)

	var statusClient github.StatusClient
	if token != "" {
		statusClient = github.NewHTTPClient(token, command.GitHubAPIURL)
	}
	owner, repo, err := splitOptionalOwnerRepo(command.Repo)
	if err != nil {
		return err
	}
	allowedActorSet := make(map[string]struct{}, len(command.AllowedActors))
	for _, actor := range command.AllowedActors {
		if trimmed := strings.TrimSpace(actor); trimmed != "" {
			allowedActorSet[trimmed] = struct{}{}
		}
	}

	outputWriter := os.Stderr
	if os.Getenv("GITHUB_ACTIONS") == "true" {
		outputWriter = os.Stdout
	}
	ciEngine := engine.New(commandRunner, statusClient, workDir, outputWriter)
	suites := parseSuites(command.Suites)
	if len(suites) == 0 {
		return fmt.Errorf("no suites specified")
	}

	// Defer GitHub status posting until after --push so the commit exists on GitHub first.
	attestDuringRun := command.Attest && !command.Push
	runOptions := engine.RunOptions{
		Owner:           owner,
		Repo:            repo,
		BaseRef:         command.BaseRef,
		Profile:         command.Profile,
		Rebase:          command.Rebase,
		Parallel:        !command.NoParallel,
		SkipIfAttested:  command.SkipIfAttested,
		Attest:          attestDuringRun,
		AllowDirty:      command.AllowDirty,
		AllowedActorSet: allowedActorSet,
		PrebuildProtos:  command.PrebuildProtos,
		TerraformPlan:   command.TerraformPlan,
		PRNumber:        command.PRNumber,
	}
	if _, err := ciEngine.RunSuites(ctx, suites, runOptions); err != nil {
		return err
	}

	if command.Push {
		repository := git.NewRepository(commandRunner, workDir)
		if err := repository.Push(ctx); err != nil {
			return fmt.Errorf("git push failed: %w", err)
		}
		if command.Attest {
			reported, err := ciEngine.ReportReceipts(ctx, owner, repo)
			if err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "[tools/ci] pushed and attested suites: %s\n", strings.Join(reported, ", "))
		}
	}
	return nil
}

func (command *checkoutCommand) Execute(_ []string) error {
	ctx := context.Background()
	checkoutOptions := git.MirrorCheckoutOptions{
		MirrorDir: command.MirrorDir,
		RepoURL:   command.RepoURL,
		OwnerRepo: command.OwnerRepo,
		Ref:       command.Ref,
		WorkDir:   command.Dir,
	}
	return git.CheckoutFromMirror(ctx, runner.Exec{}, checkoutOptions)
}

func (command *reportCommand) Execute(_ []string) error {
	ctx := context.Background()
	workDir, err := os.Getwd()
	if err != nil {
		return err
	}
	commandRunner := runner.Exec{}
	token := resolveGitHubToken(ctx, commandRunner, command.GitHubToken)
	if token == "" {
		return fmt.Errorf("GITHUB_TOKEN is not set and `gh auth token` failed")
	}
	owner, repo, err := splitOptionalOwnerRepo(command.Repo)
	if err != nil {
		return err
	}
	statusClient := github.NewHTTPClient(token, command.GitHubAPIURL)
	ciEngine := engine.New(commandRunner, statusClient, workDir, os.Stderr)
	reported, err := ciEngine.ReportReceipts(ctx, owner, repo)
	if err != nil {
		return err
	}
	if len(reported) == 0 {
		fmt.Fprintln(os.Stderr, "[tools/ci] no cached receipts found for HEAD")
		return nil
	}
	fmt.Fprintf(os.Stderr, "[tools/ci] attested suites on GitHub: %s\n", strings.Join(reported, ", "))
	return nil
}

func (command *planCommand) Execute(_ []string) error {
	ctx := context.Background()
	workDir, err := os.Getwd()
	if err != nil {
		return err
	}
	ciEngine := engine.New(runner.Exec{}, nil, workDir, os.Stderr)
	targets, _, err := ciEngine.FindChangedTargets(ctx, command.BaseRef, command.Profile)
	if err != nil {
		return err
	}
	for _, target := range targets {
		fmt.Println(target)
	}
	return nil
}

func resolveGitHubToken(ctx context.Context, commandRunner runner.Runner, flagToken string) string {
	if flagToken != "" {
		return flagToken
	}
	output, err := commandRunner.Run(ctx, runner.Command{Name: "gh", Args: []string{"auth", "token"}})
	if err != nil {
		return ""
	}
	return strings.TrimSpace(output)
}

func splitOptionalOwnerRepo(ownerRepo string) (string, string, error) {
	if ownerRepo == "" {
		return "", "", nil
	}
	return git.ParseOwnerRepo(ownerRepo)
}

func parseSuites(raw string) []string {
	var suites []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			suites = append(suites, trimmed)
		}
	}
	return suites
}

func main() {
	var opts options
	if err := flags.Parse(&opts); err != nil {
		os.Exit(1)
	}
}
