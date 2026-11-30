// Package pipeline detects what changed since each deployed tag, pushes service images, applies
// clusters with their images pinned, and records what is live.
package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	deploypb "github.com/malonaz/core/genproto/deploy/v1"
	"github.com/malonaz/core/tools/deploy/runner"
)

var log = slog.Default().With("package", "pipeline")

// Deployer deploys a repository's config, run from its root.
type Deployer struct {
	configuration *deploypb.DeployConfig
	runner        runner.Runner
	registry      Registry
}

// New returns a Deployer of the config.
func New(configuration *deploypb.DeployConfig, runner runner.Runner, registry Registry) *Deployer {
	return &Deployer{configuration: configuration, runner: runner, registry: registry}
}

// git runs git and returns its trimmed stdout.
func (d *Deployer) git(ctx context.Context, args ...string) (string, error) {
	command := runner.Command{Name: "git", Args: args}
	stdout, err := d.runner.Run(ctx, command)
	return strings.TrimSpace(stdout), err
}

// fetchTag fetches the tag from origin, moved or not, and returns its commit, or false if there is
// none.
func (d *Deployer) fetchTag(ctx context.Context, tag string) (string, bool, error) {
	ref := "refs/tags/" + tag
	fetch := runner.Command{Name: "git", Args: []string{"fetch", "-q", "--force", "origin", ref + ":" + ref}, Quiet: true}
	// A tag never pushed fails the fetch: rev-parse tells.
	_, _ = d.runner.Run(ctx, fetch)
	revParse := runner.Command{Name: "git", Args: []string{"rev-parse", "-q", "--verify", ref + "^{commit}"}, Quiet: true}
	stdout, err := d.runner.Run(ctx, revParse)
	if err != nil {
		return "", false, nil
	}
	return strings.TrimSpace(stdout), true, nil
}

// build builds the labels, from the repository's plz.
func (d *Deployer) build(ctx context.Context, labels ...string) error {
	command := runner.Command{Name: "plz", Args: append([]string{"build", "-p"}, labels...)}
	_, err := d.runner.Run(ctx, command)
	return err
}

// output returns the only output of the label, built.
func (d *Deployer) output(ctx context.Context, label string) (string, error) {
	command := runner.Command{Name: "plz", Args: []string{"query", "outputs", label}}
	stdout, err := d.runner.Run(ctx, command)
	if err != nil {
		return "", err
	}
	outputs := strings.Fields(stdout)
	if len(outputs) != 1 {
		return "", fmt.Errorf("%s: %d outputs, want 1", label, len(outputs))
	}
	return outputs[0], nil
}

// clusterTag is the tag of the commit the cluster's environment is deployed at.
func clusterTag(cluster, environment string) string {
	return cluster + "-eks/deployed/" + environment
}

// serviceTag is the tag of the commit the service's environment is deployed at.
func serviceTag(service, environment string) string {
	return service + "/deployed/" + environment
}

// imageTag is the tag of the service's image built at the commit.
func imageTag(service, sha string) string {
	return service + "-" + sha
}
