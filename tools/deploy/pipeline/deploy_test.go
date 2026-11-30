package pipeline

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	deploypb "github.com/malonaz/core/genproto/deploy/v1"
	"github.com/malonaz/core/tools/deploy/config"
	"github.com/malonaz/core/tools/deploy/runner"
)

const testdata = "tools/deploy/testdata/"

func load(t *testing.T) *deploypb.DeployConfig {
	t.Helper()
	configuration, err := config.Load(testdata + "deploy.yaml")
	require.NoError(t, err)
	return configuration
}

// registry is a fake Registry of tag to digest.
type registry map[string]string

func (r registry) Digest(_ context.Context, tag string) (string, bool, error) {
	digest, ok := r[tag]
	return digest, ok, nil
}

// repository is a git repository in a temporary directory, the test's working directory.
type repository struct {
	t       *testing.T
	commits int
}

func newRepository(t *testing.T) *repository {
	t.Helper()
	t.Chdir(t.TempDir())
	t.Setenv("GIT_CONFIG_GLOBAL", "/dev/null")
	t.Setenv("GIT_AUTHOR_NAME", "test")
	t.Setenv("GIT_AUTHOR_EMAIL", "test@example.com")
	t.Setenv("GIT_COMMITTER_NAME", "test")
	t.Setenv("GIT_COMMITTER_EMAIL", "test@example.com")
	r := &repository{t: t}
	r.git("init", "-q", "-b", "master")
	return r
}

// git runs git and returns its trimmed stdout.
func (r *repository) git(args ...string) string {
	r.t.Helper()
	command := runner.Command{Name: "git", Args: args}
	stdout, err := runner.Exec{}.Run(context.Background(), command)
	require.NoError(r.t, err)
	return strings.TrimSpace(stdout)
}

// commit writes the files and commits them, returning the commit.
func (r *repository) commit(files ...string) string {
	r.t.Helper()
	r.commits++
	for _, file := range files {
		require.NoError(r.t, os.MkdirAll(filepath.Dir(file), 0o755))
		require.NoError(r.t, os.WriteFile(file, []byte(fmt.Sprint(r.commits)), 0o644))
	}
	r.git("add", "-A")
	r.git("commit", "-q", "--allow-empty", "-m", "commit")
	return r.git("rev-parse", "HEAD")
}

// changesRunner runs git, and answers `plz query changes` with targets, counting the queries.
func changesRunner(targets string, queries *int) runner.Runner {
	return runner.Func(func(ctx context.Context, command runner.Command) (string, error) {
		if command.Name == "plz" {
			*queries++
			return targets, nil
		}
		return runner.Exec{}.Run(ctx, command)
	})
}

func TestChanges(t *testing.T) {
	// The temporary repository is the working directory: load the config first.
	configuration := load(t)
	r := newRepository(t)
	deployed := r.commit("cmd/web/index.html", "infra/k8s/kustomization.yaml", "reports/report.sql")
	for _, tag := range []string{"server/deployed/staging", "web/deployed/staging", "main-eks/deployed/staging", "grafana/deployed"} {
		r.git("tag", tag, deployed)
	}
	r.commit("cmd/web/app.js")

	queries := 0
	deployer := New(configuration, changesRunner("//cmd/server:server\n//cmd/server:image\n", &queries), registry{})
	outputs, err := deployer.Changes(context.Background(), "master", nil)
	require.NoError(t, err)
	expected := []Output{
		{Key: "grafana", Value: "false"},
		// Production's only.
		{Key: "reports", Value: "false"},
		// server by its targets, web by its paths.
		{Key: "main_services", Value: "server web"},
		{Key: "main_eks", Value: "true"},
		// No tags: deployed unconditionally.
		{Key: "workers_services", Value: "manager sandbox"},
		{Key: "workers_eks", Value: "true"},
		{Key: "matrix", Value: `["server","web","manager","sandbox"]`},
	}
	require.Equal(t, expected, outputs)
	// Every tag is at the same commit.
	require.Equal(t, 1, queries)
}

func TestChangesClusterOnly(t *testing.T) {
	configuration := load(t)
	r := newRepository(t)
	deployed := r.commit("infra/k8s/kustomization.yaml", "reports/report.sql")
	for _, tag := range []string{"server/deployed/production", "web/deployed/production", "admin/deployed/production", "main-eks/deployed/production", "reports/deployed/production"} {
		r.git("tag", tag, deployed)
	}
	r.commit("infra/k8s/kustomization.yaml", "reports/report.sql")

	queries := 0
	deployer := New(configuration, changesRunner("//infra/k8s:production\n", &queries), registry{})
	outputs, err := deployer.Changes(context.Background(), "production", []string{"admin"})
	require.NoError(t, err)
	expected := []Output{
		// Master's only.
		{Key: "grafana", Value: "false"},
		{Key: "reports", Value: "true"},
		{Key: "main_services", Value: "admin"},
		{Key: "main_eks", Value: "true"},
		// No production environment.
		{Key: "workers_services", Value: ""},
		{Key: "workers_eks", Value: "false"},
		{Key: "matrix", Value: `["admin"]`},
	}
	require.Equal(t, expected, outputs)

	_, err = deployer.Changes(context.Background(), "production", []string{"missing"})
	require.EqualError(t, err, "unknown service missing")
}

func TestCheckSuperseded(t *testing.T) {
	configuration := load(t)
	r := newRepository(t)
	older := r.commit("a")
	deployed := r.commit("b")
	newer := r.commit("c")
	deployer := New(configuration, runner.Exec{}, registry{})
	ctx := context.Background()

	// No tag yet.
	require.NoError(t, deployer.CheckSuperseded(ctx, "main", "staging", older))
	r.git("tag", "main-eks/deployed/staging", deployed)
	require.NoError(t, deployer.CheckSuperseded(ctx, "main", "staging", deployed))
	require.NoError(t, deployer.CheckSuperseded(ctx, "main", "staging", newer))
	err := deployer.CheckSuperseded(ctx, "main", "staging", older)
	require.EqualError(t, err, deployed+", which contains "+older+", is already deployed to main staging; dispatch the deploy to roll back on purpose")
}

// applyRunner fakes plz, git and kubectl for an apply, recording every command and the stdin of
// each kubectl apply.
type applyRunner struct {
	commands []string
	stdins   []string
}

func (a *applyRunner) Run(_ context.Context, command runner.Command) (string, error) {
	line := strings.Join(append(append([]string{}, command.Env...), command.String()), " ")
	a.commands = append(a.commands, line)
	if command.Stdin != nil {
		a.stdins = append(a.stdins, string(command.Stdin))
	}
	switch {
	case strings.HasPrefix(line, "plz query outputs "):
		labelToOutput := map[string]string{
			"//tools/k8s:kubectl":         "plz-out/bin/tools/k8s/kubectl",
			"//infra/k8s:cluster_staging": testdata + "cluster.yaml",
			"//infra/k8s:staging":         testdata + "services.yaml",
			"//infra/workers:staging":     testdata + "workers.yaml",
		}
		return labelToOutput[command.Args[2]] + "\n", nil
	case line == "git rev-parse -q --verify refs/tags/web/deployed/staging^{commit}":
		return "deployedsha\n", nil
	}
	return "", nil
}

func TestApply(t *testing.T) {
	applyRunner := &applyRunner{}
	images := registry{"server-newsha": "sha256:server", "web-deployedsha": "sha256:web"}
	deployer := New(load(t), applyRunner, images)
	applyRequest := ApplyRequest{Cluster: "main", Environment: "staging", SHA: "newsha"}
	require.NoError(t, deployer.Apply(context.Background(), applyRequest))

	kubectl := "plz-out/bin/tools/k8s/kubectl --context staging-main "
	expected := []string{
		"plz build -p //tools/k8s:kubectl //infra/k8s:cluster_staging //infra/k8s:staging",
		"plz query outputs //tools/k8s:kubectl",
		"aws eks update-kubeconfig --region us-west-2 --name staging-main --alias staging-main",
		// web has no image at newsha: its deployed one.
		"git fetch -q --force origin refs/tags/web/deployed/staging:refs/tags/web/deployed/staging",
		"git rev-parse -q --verify refs/tags/web/deployed/staging^{commit}",
		kubectl + "apply --server-side -f " + testdata + "applyset.yaml",
		kubectl + "wait --for=condition=Established crd/applysets.example.com",
		"plz query outputs //infra/k8s:cluster_staging",
		kubectl + "get applysets.example.com/cluster --ignore-not-found -o name",
		kubectl + "apply --server-side --field-manager=kubectl-applyset -f -",
		"KUBECTL_APPLYSET=true " + kubectl + "apply --server-side --prune --applyset=applysets.example.com/cluster -f -",
		kubectl + "wait --for condition=established --timeout=2m crd/externalsecrets.external-secrets.io",
		"plz query outputs //infra/k8s:staging",
		kubectl + "get applysets.example.com/services --ignore-not-found -o name",
		kubectl + "apply --server-side --field-manager=kubectl-applyset -f -",
		"KUBECTL_APPLYSET=true " + kubectl + "apply --server-side --force-conflicts --prune --applyset=applysets.example.com/services -f -",
		kubectl + "-n app rollout status deployment/server --timeout=15m0s",
		kubectl + "-n app rollout status deployment/frontend --timeout=5m0s",
		kubectl + "-n logging rollout status daemonset/fluent-bit --timeout=10m0s",
	}
	require.Equal(t, expected, applyRunner.commands)

	clusterManifests, err := os.ReadFile(testdata + "cluster.yaml")
	require.NoError(t, err)
	servicesGolden := testdata + "apply_services.yaml"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(servicesGolden, []byte(applyRunner.stdins[3]), 0o644))
	}
	servicesManifests, err := os.ReadFile(servicesGolden)
	require.NoError(t, err)
	expectedStdins := []string{
		parentManifest("cluster", "applyset-gBjj26FpmFOKeQmoKeaq09S8LyqhIvfww_hE-YuF9k4-v1"),
		string(clusterManifests),
		parentManifest("services", "applyset-Kcp6VGdCFy_BK-VxbD6hCHGA6hYUNQKEmxfuwfIeJSg-v1"),
		string(servicesManifests),
	}
	require.Equal(t, expectedStdins, applyRunner.stdins)
}

func TestApplyWorkers(t *testing.T) {
	applyRunner := &applyRunner{}
	images := registry{"manager-newsha": "sha256:manager", "sandbox-newsha": "sha256:sandbox"}
	deployer := New(load(t), applyRunner, images)
	applyRequest := ApplyRequest{Cluster: "workers", Environment: "staging", SHA: "newsha"}
	require.NoError(t, deployer.Apply(context.Background(), applyRequest))

	// manager's image, and sandbox's in its env.
	golden := testdata + "apply_workers.yaml"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(golden, []byte(applyRunner.stdins[1]), 0o644))
	}
	expected, err := os.ReadFile(golden)
	require.NoError(t, err)
	require.Equal(t, string(expected), applyRunner.stdins[1])
}

func TestApplyNoImage(t *testing.T) {
	deployer := New(load(t), &applyRunner{}, registry{"server-newsha": "sha256:server"})
	applyRequest := ApplyRequest{Cluster: "main", Environment: "staging", SHA: "newsha"}
	err := deployer.Apply(context.Background(), applyRequest)
	require.EqualError(t, err, "cluster main: service web: no image web-newsha nor web-deployedsha")
}

func TestRecord(t *testing.T) {
	applyRunner := &applyRunner{}
	deployer := New(load(t), applyRunner, registry{})
	recordRequest := RecordRequest{Cluster: "main", Environment: "staging", SHA: "newsha", Services: []string{"server", "web"}}
	require.NoError(t, deployer.Record(context.Background(), recordRequest))
	expected := []string{
		"git push --force origin newsha:refs/tags/main-eks/deployed/staging newsha:refs/tags/server/deployed/staging newsha:refs/tags/web/deployed/staging",
	}
	require.Equal(t, expected, applyRunner.commands)

	recordRequest.Services = []string{"admin"}
	err := deployer.Record(context.Background(), recordRequest)
	require.EqualError(t, err, "cluster main does not run service admin in staging")
}

func parentManifest(name, id string) string {
	return `apiVersion: example.com/v1
kind: ApplySet
metadata:
  name: ` + name + `
  labels:
    applyset.kubernetes.io/id: ` + id + `
  annotations:
    applyset.kubernetes.io/tooling: kubectl/v0.0.0
    applyset.kubernetes.io/contains-group-kinds: ""
`
}
