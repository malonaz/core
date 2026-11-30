package pipeline

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/malonaz/core/tools/deploy/config"
	"github.com/malonaz/core/tools/deploy/runner"
)

// RecordRequest is a successful apply of a cluster's environment, and the services it rolled.
type RecordRequest struct {
	Cluster     string
	Environment string
	SHA         string
	Services    []string
}

// Record moves the cluster's and the services' deployed tags to the commit. Only after a successful
// apply: a tag only ever points at a live commit, so a failed apply leaves its services changed for
// the next deploy. Forced, as the tags move forward.
func (d *Deployer) Record(ctx context.Context, request RecordRequest) error {
	cluster, err := config.Cluster(d.configuration, request.Cluster)
	if err != nil {
		return err
	}
	if _, err := config.Environment(cluster, request.Environment); err != nil {
		return err
	}
	serviceNameSet := map[string]struct{}{}
	for _, service := range config.Services(d.configuration, cluster.GetName(), request.Environment) {
		serviceNameSet[service.GetName()] = struct{}{}
	}
	refs := []string{request.SHA + ":refs/tags/" + clusterTag(cluster.GetName(), request.Environment)}
	for _, service := range request.Services {
		if _, ok := serviceNameSet[service]; !ok {
			return fmt.Errorf("cluster %s does not run service %s in %s", cluster.GetName(), service, request.Environment)
		}
		refs = append(refs, request.SHA+":refs/tags/"+serviceTag(service, request.Environment))
	}
	_, err = d.git(ctx, append([]string{"push", "--force", "origin"}, refs...)...)
	return err
}

// CheckSuperseded fails if a descendant of the commit is already deployed to the cluster's
// environment: a re-run of an older deploy must never roll back a newer one.
func (d *Deployer) CheckSuperseded(ctx context.Context, cluster, environment, sha string) error {
	deployedSHA, ok, err := d.fetchTag(ctx, clusterTag(cluster, environment))
	if err != nil || !ok || deployedSHA == sha {
		return err
	}
	command := runner.Command{Name: "git", Args: []string{"merge-base", "--is-ancestor", sha, deployedSHA}, Quiet: true}
	if _, err := d.runner.Run(ctx, command); err != nil {
		// Not an ancestor: the commit is newer, or on another line.
		return nil
	}
	return fmt.Errorf("%s, which contains %s, is already deployed to %s %s; dispatch the deploy to roll back on purpose", deployedSHA, sha, cluster, environment)
}

// Image pushes the service's image and tags it `<name>-<sha>` in the registry, for an apply at the
// commit to pin.
func (d *Deployer) Image(ctx context.Context, name, sha string) error {
	service, err := config.Service(d.configuration, name)
	if err != nil {
		return err
	}
	push := runner.Command{Name: "plz", Args: []string{"run", "-p", service.GetImage() + "_push"}}
	if _, err := d.runner.Run(ctx, push); err != nil {
		return fmt.Errorf("service %s: %w", name, err)
	}
	// By name: a remote build downloads only the targets asked for.
	fqnLabel := service.GetImage() + "_fqn"
	if err := d.build(ctx, fqnLabel); err != nil {
		return fmt.Errorf("service %s: %w", name, err)
	}
	fqnPath, err := d.output(ctx, fqnLabel)
	if err != nil {
		return fmt.Errorf("service %s: %w", name, err)
	}
	fqn, err := os.ReadFile(fqnPath)
	if err != nil {
		return fmt.Errorf("service %s: %w", name, err)
	}
	// Retags the content-hash FQN with the deploy tag, in the registry.
	tag := runner.Command{Name: "plz", Args: []string{"run", "-p", d.configuration.GetCrane(), "--", "tag", strings.TrimSpace(string(fqn)), imageTag(name, sha)}}
	if _, err := d.runner.Run(ctx, tag); err != nil {
		return fmt.Errorf("service %s: %w", name, err)
	}
	return nil
}
