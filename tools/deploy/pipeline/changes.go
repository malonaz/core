package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"

	deploypb "github.com/malonaz/core/genproto/deploy/v1"
	"github.com/malonaz/core/tools/deploy/config"
	"github.com/malonaz/core/tools/deploy/runner"
)

// Output is a `key=value` line of $GITHUB_OUTPUT.
type Output struct {
	Key   string
	Value string
}

// Changes returns what the branch deploys: every unit's `<unit>=true|false`, and per cluster its
// changed services `<cluster>_services` and whether it applies `<cluster>_eks`, then every changed
// service as the JSON `matrix` of deploy.yaml's build job. Each is diffed against its own deployed
// tag; the forced services deploy whatever changed.
func (d *Deployer) Changes(ctx context.Context, branch string, forced []string) ([]Output, error) {
	forcedSet := map[string]struct{}{}
	for _, name := range forced {
		if _, err := config.Service(d.configuration, name); err != nil {
			return nil, err
		}
		forcedSet[name] = struct{}{}
	}
	detector := &detector{deployer: d, shaToTargets: map[string]string{}}

	var outputs []Output
	for _, unit := range d.configuration.GetUnits() {
		changed := false
		if tag, ok := unit.GetTags()[branch]; ok {
			var err error
			if changed, err = detector.changed(ctx, unit.GetName(), tag, unit.GetChange()); err != nil {
				return nil, err
			}
		}
		outputs = append(outputs, Output{Key: unit.GetName(), Value: fmt.Sprint(changed)})
	}

	matrix := []string{}
	for _, cluster := range d.configuration.GetClusters() {
		environment, ok := config.EnvironmentOfBranch(cluster, branch)
		var changedServices []string
		applies := false
		if ok {
			for _, service := range config.Services(d.configuration, cluster.GetName(), environment) {
				changed := true
				if _, ok := forcedSet[service.GetName()]; ok {
					log.InfoContext(ctx, "forced", "service", service.GetName())
				} else {
					var err error
					if changed, err = detector.changed(ctx, service.GetName(), serviceTag(service.GetName(), environment), service.GetChange()); err != nil {
						return nil, err
					}
				}
				if changed {
					changedServices = append(changedServices, service.GetName())
				}
			}
			applies = len(changedServices) > 0
			if !applies {
				var err error
				if applies, err = detector.changed(ctx, cluster.GetName()+"-eks", clusterTag(cluster.GetName(), environment), cluster.GetChange()); err != nil {
					return nil, err
				}
			}
		}
		matrix = append(matrix, changedServices...)
		outputs = append(outputs,
			Output{Key: cluster.GetName() + "_services", Value: strings.Join(changedServices, " ")},
			Output{Key: cluster.GetName() + "_eks", Value: fmt.Sprint(applies)},
		)
	}
	matrixJSON, err := json.Marshal(matrix)
	if err != nil {
		return nil, err
	}
	outputs = append(outputs, Output{Key: "matrix", Value: string(matrixJSON)})
	return outputs, nil
}

// WriteOutputs appends the outputs to the file, or prints them if there is none.
func WriteOutputs(filename string, outputs []Output) error {
	var builder strings.Builder
	for _, output := range outputs {
		fmt.Fprintf(&builder, "%s=%s\n", output.Key, output.Value)
	}
	if filename == "" {
		_, err := os.Stdout.WriteString(builder.String())
		return err
	}
	file, err := os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.WriteString(builder.String()); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

// detector diffs what each service, cluster and unit is built from against its tag, querying plz
// once per distinct tag commit.
type detector struct {
	deployer     *Deployer
	shaToTargets map[string]string
}

// changed returns whether anything the change names changed since the tag, or true if there is no
// tag.
func (d *detector) changed(ctx context.Context, name, tag string, change *deploypb.Change) (bool, error) {
	sha, ok, err := d.deployer.fetchTag(ctx, tag)
	if err != nil {
		return false, err
	}
	if !ok {
		log.InfoContext(ctx, "no deployed tag, deploying unconditionally", "name", name, "tag", tag)
		return true, nil
	}
	if change.GetTargets() != "" {
		targets, err := d.targets(ctx, sha)
		if err != nil {
			return false, err
		}
		// Validated by config.Validate.
		regex := regexp.MustCompile(change.GetTargets())
		for target := range strings.FieldsSeq(targets) {
			if regex.MatchString(target) {
				log.InfoContext(ctx, "affected", "name", name, "tag", tag, "sha", sha, "target", target)
				return true, nil
			}
		}
	}
	if len(change.GetPaths()) > 0 {
		args := append([]string{"diff", "--name-only", sha, "HEAD", "--"}, change.GetPaths()...)
		diff, err := d.deployer.git(ctx, args...)
		if err != nil {
			return false, err
		}
		if diff != "" {
			log.InfoContext(ctx, "affected", "name", name, "tag", tag, "sha", sha, "path", strings.Fields(diff)[0])
			return true, nil
		}
	}
	log.InfoContext(ctx, "unchanged", "name", name, "tag", tag, "sha", sha)
	return false, nil
}

// targets returns the targets changed since the commit, transitive dependents included.
func (d *detector) targets(ctx context.Context, sha string) (string, error) {
	if targets, ok := d.shaToTargets[sha]; ok {
		return targets, nil
	}
	command := runner.Command{Name: "plz", Args: []string{"query", "changes", "--since", sha, "--level=-1"}}
	targets, err := d.deployer.runner.Run(ctx, command)
	if err != nil {
		return "", err
	}
	fmt.Fprintf(os.Stderr, "::group::Changed targets since %s\n%s::endgroup::\n", sha, targets)
	d.shaToTargets[sha] = targets
	return targets, nil
}
