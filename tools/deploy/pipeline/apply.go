package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"

	deploypb "github.com/malonaz/core/genproto/deploy/v1"
	"github.com/malonaz/core/tools/deploy/config"
	"github.com/malonaz/core/tools/deploy/pin"
	"github.com/malonaz/core/tools/deploy/runner"
)

// ApplyRequest is a cluster's environment to apply at a commit.
type ApplyRequest struct {
	Cluster     string
	Environment string
	SHA         string
	// DryRun prints the pinned manifests and applies them with `--dry-run=server`.
	DryRun bool
}

// image is the image a service is deployed with.
type image struct {
	service *deploypb.Service
	// sha is the commit the image was built at: the applied one, or the service's deployed one if
	// that commit did not rebuild it.
	sha    string
	digest string
}

// applySetParent is the custom resource kind parenting the applysets.
type applySetParent struct {
	group   string
	version string
	kind    string
	plural  string
}

// Apply applies the cluster's applysets to the environment, its services' images pinned by digest,
// and waits for their rollouts.
func (d *Deployer) Apply(ctx context.Context, request ApplyRequest) error {
	cluster, err := config.Cluster(d.configuration, request.Cluster)
	if err != nil {
		return err
	}
	environment, err := config.Environment(cluster, request.Environment)
	if err != nil {
		return err
	}
	labels := []string{d.configuration.GetKubectl()}
	for _, applySet := range cluster.GetApplysets() {
		labels = append(labels, config.Manifests(applySet, request.Environment))
	}
	if err := d.build(ctx, labels...); err != nil {
		return err
	}
	kubectlPath, err := d.output(ctx, d.configuration.GetKubectl())
	if err != nil {
		return err
	}
	kubectl := &kubectl{runner: d.runner, path: kubectlPath, context: environment.GetEksCluster()}

	updateKubeconfig := runner.Command{
		Name: "aws",
		Args: []string{
			"eks", "update-kubeconfig", "--region", config.Region(d.configuration),
			"--name", environment.GetEksCluster(), "--alias", environment.GetEksCluster(),
		},
	}
	if _, err := d.runner.Run(ctx, updateKubeconfig); err != nil {
		return err
	}

	var images []*image
	for _, service := range config.Services(d.configuration, cluster.GetName(), request.Environment) {
		image, err := d.image(ctx, service, request.Environment, request.SHA)
		if err != nil {
			return fmt.Errorf("cluster %s: %w", cluster.GetName(), err)
		}
		images = append(images, image)
	}
	imagePins, envPins := d.pins(images)

	parent, err := readApplySetParent(d.configuration.GetApplysetCrd())
	if err != nil {
		return err
	}
	if !request.DryRun {
		if err := kubectl.ensureApplySetCRD(ctx, d.configuration.GetApplysetCrd(), parent); err != nil {
			return err
		}
	}
	for _, applySet := range cluster.GetApplysets() {
		if err := d.applySet(ctx, kubectl, parent, applySet, request, imagePins, envPins); err != nil {
			return fmt.Errorf("cluster %s: applyset %s: %w", cluster.GetName(), applySet.GetName(), err)
		}
	}
	if request.DryRun {
		return nil
	}

	var rollouts []*deploypb.Workload
	for _, image := range images {
		rollouts = append(rollouts, image.service.GetWorkloads()...)
	}
	rollouts = append(rollouts, cluster.GetRollouts()...)
	for _, workload := range rollouts {
		if err := kubectl.rolloutStatus(ctx, workload); err != nil {
			return fmt.Errorf("cluster %s: %w", cluster.GetName(), err)
		}
	}

	summaries := make([]string, 0, len(images))
	for _, image := range images {
		rolled := "kept"
		if image.sha == request.SHA {
			rolled = "rolled"
		}
		summaries = append(summaries, fmt.Sprintf("%s@%s (%s)", image.service.GetName(), image.sha, rolled))
	}
	log.InfoContext(ctx, "deployed", "cluster", cluster.GetName(), "environment", request.Environment, "sha", request.SHA, "services", strings.Join(summaries, ", "))
	return nil
}

// image returns the service's image at the commit, else its deployed one.
func (d *Deployer) image(ctx context.Context, service *deploypb.Service, environment, sha string) (*image, error) {
	digest, ok, err := d.registry.Digest(ctx, imageTag(service.GetName(), sha))
	if err != nil {
		return nil, fmt.Errorf("service %s: %w", service.GetName(), err)
	}
	if ok {
		return &image{service: service, sha: sha, digest: digest}, nil
	}
	tag := serviceTag(service.GetName(), environment)
	deployedSHA, ok, err := d.fetchTag(ctx, tag)
	if err != nil {
		return nil, fmt.Errorf("service %s: %w", service.GetName(), err)
	}
	if !ok {
		return nil, fmt.Errorf("service %s: no image %s and no %s tag", service.GetName(), imageTag(service.GetName(), sha), tag)
	}
	log.InfoContext(ctx, "no image at this commit, keeping the deployed one", "service", service.GetName(), "sha", sha, "deployed", deployedSHA)
	digest, ok, err = d.registry.Digest(ctx, imageTag(service.GetName(), deployedSHA))
	if err != nil {
		return nil, fmt.Errorf("service %s: %w", service.GetName(), err)
	}
	if !ok {
		return nil, fmt.Errorf("service %s: no image %s nor %s", service.GetName(), imageTag(service.GetName(), sha), imageTag(service.GetName(), deployedSHA))
	}
	return &image{service: service, sha: deployedSHA, digest: digest}, nil
}

// pins returns the images and env vars pinned into an applyset: each service's digest on its
// workloads, their Sentry release, and its env pins.
func (d *Deployer) pins(images []*image) ([]pin.Image, []pin.Env) {
	var imagePins []pin.Image
	var envPins []pin.Env
	for _, image := range images {
		reference := d.configuration.GetRepository() + "@" + image.digest
		for _, workload := range image.service.GetWorkloads() {
			kind, name, _ := strings.Cut(workload.GetWorkload(), "/")
			imagePins = append(imagePins, pin.Image{Name: name, Reference: reference})
			if image.service.GetSentryProject() == "" {
				continue
			}
			// The release only changes with the image, so it rolls nothing else.
			envPins = append(envPins, pin.Env{
				Kind:      pin.Kinds[kind],
				Namespace: workload.GetNamespace(),
				Name:      name,
				Container: name,
				Env:       "SENTRY_RELEASE",
				Value:     image.service.GetName() + "@" + image.sha,
			})
		}
		for _, envPin := range image.service.GetEnvPins() {
			kind, name, _ := strings.Cut(envPin.GetWorkload(), "/")
			envPins = append(envPins, pin.Env{
				Kind:      pin.Kinds[kind],
				Namespace: envPin.GetNamespace(),
				Name:      name,
				Container: envPin.GetContainer(),
				Env:       envPin.GetEnv(),
				Value:     reference,
			})
		}
	}
	return imagePins, envPins
}

// applySet applies the applyset's manifests, pruning what it applied last time and no longer
// renders.
func (d *Deployer) applySet(
	ctx context.Context, kubectl *kubectl, parent *applySetParent, applySet *deploypb.ApplySet, request ApplyRequest,
	imagePins []pin.Image, envPins []pin.Env,
) error {
	if len(applySet.GetWaitForCrds()) > 0 {
		args := []string{"wait", "--for", "condition=established", "--timeout=2m"}
		for _, crd := range applySet.GetWaitForCrds() {
			args = append(args, "crd/"+crd)
		}
		if _, err := kubectl.run(ctx, runner.Command{Args: args}); err != nil {
			return err
		}
	}
	manifestsPath, err := d.output(ctx, config.Manifests(applySet, request.Environment))
	if err != nil {
		return err
	}
	manifests, err := os.ReadFile(manifestsPath)
	if err != nil {
		return err
	}
	if applySet.GetPinImages() {
		if manifests, err = pin.Pin(manifests, imagePins, envPins); err != nil {
			return err
		}
	}

	prune := true
	if request.DryRun {
		fmt.Fprintf(os.Stdout, "# applyset %s\n%s", applySet.GetName(), manifests)
		// Nothing is created on a dry run: without its parent, the apply cannot show what it prunes.
		exists, err := kubectl.exists(ctx, parent.resource(applySet.GetName()))
		if err != nil {
			return err
		}
		prune = exists
	} else if err := kubectl.ensureApplySet(ctx, parent, applySet.GetName()); err != nil {
		return err
	}

	args := []string{"apply", "--server-side"}
	if applySet.GetForceConflicts() {
		// The manifest wins over a manual `rollout undo` or `set image`, whose manager otherwise keeps
		// the field and fails every later apply with "Apply failed with conflicts".
		args = append(args, "--force-conflicts")
	}
	if prune {
		args = append(args, "--prune", "--applyset="+parent.resource(applySet.GetName()))
	}
	if request.DryRun {
		args = append(args, "--dry-run=server")
	}
	args = append(args, "-f", "-")
	command := runner.Command{Args: args, Env: []string{"KUBECTL_APPLYSET=true"}, Stdin: manifests}
	stdout, err := kubectl.run(ctx, command)
	fmt.Fprint(os.Stderr, stdout)
	return err
}

// readApplySetParent reads the group, kind and plural of the ApplySet CustomResourceDefinition.
func readApplySetParent(filename string) (*applySetParent, error) {
	bytes, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	var crd struct {
		Spec struct {
			Group    string `yaml:"group"`
			Versions []struct {
				Name string `yaml:"name"`
			} `yaml:"versions"`
			Names struct {
				Kind   string `yaml:"kind"`
				Plural string `yaml:"plural"`
			} `yaml:"names"`
		} `yaml:"spec"`
	}
	if err := yaml.Unmarshal(bytes, &crd); err != nil {
		return nil, fmt.Errorf("%s: %w", filename, err)
	}
	if crd.Spec.Group == "" || len(crd.Spec.Versions) == 0 || crd.Spec.Names.Kind == "" || crd.Spec.Names.Plural == "" {
		return nil, fmt.Errorf("%s: no group, version, kind or plural", filename)
	}
	applySetParent := &applySetParent{
		group:   crd.Spec.Group,
		version: crd.Spec.Versions[0].Name,
		kind:    crd.Spec.Names.Kind,
		plural:  crd.Spec.Names.Plural,
	}
	return applySetParent, nil
}

// resource returns the `<plural>.<group>/<name>` of the named parent.
func (p *applySetParent) resource(name string) string {
	return p.plural + "." + p.group + "/" + name
}

// id returns kubectl's ApplySet id of the named cluster scoped parent:
// base64url(sha256(<name>.<namespace>.<kind>.<group>)), unpadded.
func (p *applySetParent) id(name string) string {
	sum := sha256.Sum256([]byte(name + ".." + p.kind + "." + p.group))
	return "applyset-" + base64.RawURLEncoding.EncodeToString(sum[:]) + "-v1"
}

// kubectl runs kubectl against an environment's cluster.
type kubectl struct {
	runner  runner.Runner
	path    string
	context string
}

// run runs kubectl with the command's args.
func (k *kubectl) run(ctx context.Context, command runner.Command) (string, error) {
	command.Name = k.path
	command.Args = append([]string{"--context", k.context}, command.Args...)
	return k.runner.Run(ctx, command)
}

// exists returns whether the resource exists.
func (k *kubectl) exists(ctx context.Context, resource string) (bool, error) {
	command := runner.Command{Args: []string{"get", resource, "--ignore-not-found", "-o", "name"}}
	stdout, err := k.run(ctx, command)
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(stdout) != "", nil
}

// ensureApplySetCRD applies the ApplySet CustomResourceDefinition and waits for it.
func (k *kubectl) ensureApplySetCRD(ctx context.Context, filename string, parent *applySetParent) error {
	apply := runner.Command{Args: []string{"apply", "--server-side", "-f", filename}}
	if _, err := k.run(ctx, apply); err != nil {
		return err
	}
	wait := runner.Command{Args: []string{"wait", "--for=condition=Established", "crd/" + parent.plural + "." + parent.group}}
	_, err := k.run(ctx, wait)
	return err
}

// ensureApplySet creates the named ApplySet parent if it does not exist. kubectl only adopts a
// custom resource parent carrying its id label and annotations, whose values it then keeps: created
// once, never reapplied.
func (k *kubectl) ensureApplySet(ctx context.Context, parent *applySetParent, name string) error {
	exists, err := k.exists(ctx, parent.resource(name))
	if err != nil || exists {
		return err
	}
	manifest := fmt.Sprintf(`apiVersion: %s/%s
kind: %s
metadata:
  name: %s
  labels:
    applyset.kubernetes.io/id: %s
  annotations:
    applyset.kubernetes.io/tooling: kubectl/v0.0.0
    applyset.kubernetes.io/contains-group-kinds: ""
`, parent.group, parent.version, parent.kind, name, parent.id(name))
	command := runner.Command{Args: []string{"apply", "--server-side", "--field-manager=kubectl-applyset", "-f", "-"}, Stdin: []byte(manifest)}
	_, err = k.run(ctx, command)
	return err
}

// rolloutStatus waits for the workload's rollout.
func (k *kubectl) rolloutStatus(ctx context.Context, workload *deploypb.Workload) error {
	timeout := config.Timeout(workload)
	command := runner.Command{Args: []string{"-n", workload.GetNamespace(), "rollout", "status", workload.GetWorkload(), fmt.Sprintf("--timeout=%s", timeout)}}
	_, err := k.run(ctx, command)
	return err
}
