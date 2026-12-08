package sat

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/stretchr/testify/require"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/prometheus"
	"github.com/malonaz/core/go/sat"
	"github.com/malonaz/core/go/uuid"
)

var (
	ctx               = context.Background()
	diffServiceClient diffservicepb.DiffServiceClient
	operationsClient  longrunningpb.OperationsClient
	satEnvironment    *sat.SAT
	gitUpstreamRoot   string

	sampleRepoSlug = "hearth/sat-shared"
	sampleBaseSHA  string
	sampleRev1SHA  string
	sampleRev2SHA  string
)

const (
	diffServiceName = "diff-service"
	diffServicePath = "cmd/diff-service/diff-service"
	diffServiceHost = "localhost"
	diffServicePort = 9091

	schedulerServiceName           = "scheduler-service"
	schedulerServicePath           = "cmd/scheduler-service/scheduler-service"
	schedulerServicePort           = 9092
	schedulerServiceHealthPort     = 4042
	schedulerServicePrometheusPort = 13436

	postgresHost = "localhost"
	postgresPort = 5432
)

var environmentVariables = map[string]string{
	"POSTGRES_HOST":     postgresHost,
	"POSTGRES_PORT":     strconv.Itoa(postgresPort),
	"POSTGRES_DATABASE": "postgres",
	"POSTGRES_USER":     "postgres",
	"POSTGRES_PASSWORD": "postgres",

	"DIFF_POSTGRES_HOST":     postgresHost,
	"DIFF_POSTGRES_PORT":     strconv.Itoa(postgresPort),
	"DIFF_POSTGRES_DATABASE": "diff",
	"DIFF_POSTGRES_USER":     "diff",
	"DIFF_POSTGRES_PASSWORD": "diff",

	"SCHEDULER_POSTGRES_HOST":     postgresHost,
	"SCHEDULER_POSTGRES_PORT":     strconv.Itoa(postgresPort),
	"SCHEDULER_POSTGRES_DATABASE": "scheduler",
	"SCHEDULER_POSTGRES_USER":     "scheduler",
	"SCHEDULER_POSTGRES_PASSWORD": "scheduler",
}

func migrationJob(mode, dir, namespace string) sat.SUT {
	return sat.SUT{
		Name: namespace + "-database-" + mode,
		Path: "cmd/postgres-migrator/postgres-migrator",
		Args: []string{"--mode", mode, "--dir", dir, "--target-namespace", namespace},
	}
}

func TestMain(m *testing.M) {
	cleanup, err := run(context.Background())
	if err != nil {
		panic(err)
	}
	defer cleanup()
	os.Exit(m.Run())
}

func run(ctx context.Context) (func(), error) {
	var cleanupFns []func()
	cleanup := func() {
		for _, fn := range cleanupFns {
			fn()
		}
	}

	var err error
	gitUpstreamRoot, err = os.MkdirTemp("", "diff-sat-upstream-*")
	if err != nil {
		return cleanup, err
	}
	cleanupFns = append(cleanupFns, func() { _ = os.RemoveAll(gitUpstreamRoot) })

	if err := seedSharedRepo(gitUpstreamRoot); err != nil {
		return cleanup, err
	}

	gitCacheDir, err := os.MkdirTemp("", "diff-sat-cache-*")
	if err != nil {
		return cleanup, err
	}
	cleanupFns = append(cleanupFns, func() { _ = os.RemoveAll(gitCacheDir) })

	config := &sat.Config{
		SUTS: []sat.SUT{
			{
				Name: diffServiceName,
				Path: diffServicePath,
				Port: diffServicePort,
				Args: []string{
					"--diff-service-grpc.port", strconv.Itoa(diffServicePort),
					"--diff-service-grpc.disable-tls",
					"--diff-service-grpc.enable-reflection",
					"--scheduler-service-grpc.host", diffServiceHost,
					"--scheduler-service-grpc.port", strconv.Itoa(schedulerServicePort),
					"--scheduler-service-grpc.disable-tls",
					"--diff-service.git-cache-dir", gitCacheDir,
					"--diff-service.git-upstream-base-url", "file://" + gitUpstreamRoot,
					"--diff-service.land-noop-tester",
					"--diff-service.land-poll-interval", "10ms",
				},
			},
			{
				Name: schedulerServiceName,
				Path: schedulerServicePath,
				Port: schedulerServicePort,
				Args: []string{
					"--scheduler-service-external-grpc.port", strconv.Itoa(schedulerServicePort),
					"--scheduler-service-external-grpc.disable-tls",
					"--health.port", strconv.Itoa(schedulerServiceHealthPort),
					"--prometheus.port", strconv.Itoa(schedulerServicePrometheusPort),
					"--scheduler-dispatcher.endpoint", fmt.Sprintf("http://%s:%d", diffServiceHost, diffServicePort),
				},
			},
		},
		PostgresServerConfig: sat.PostgresServerConfig{
			Host:     postgresHost,
			Port:     postgresPort,
			User:     "postgres",
			Password: "postgres",
		},
		Databases: []sat.Database{
			{
				Initializer: migrationJob("init", "go/diff/migrations", "diff"),
				Migrator:    migrationJob("migrate", "go/diff/migrations", "diff"),
			},
			{
				Initializer: migrationJob("init", "go/scheduler/migrations", "scheduler"),
				Migrator:    migrationJob("migrate", "go/scheduler/migrations", "scheduler"),
			},
		},
		EnvironmentVariables: environmentVariables,
	}
	satEnvironment = sat.New(config)
	if err := satEnvironment.Start(ctx); err != nil {
		return cleanup, err
	}
	cleanupFns = append(cleanupFns, satEnvironment.Cleanup)

	connection, err := grpc.NewConnection(&grpc.ClientOpts{Host: diffServiceHost, Port: diffServicePort, DisableTLS: true}, nil, &prometheus.Opts{})
	if err != nil {
		return cleanup, err
	}
	if err := connection.Connect(ctx); err != nil {
		return cleanup, err
	}
	cleanupFns = append(cleanupFns, func() { connection.Close() })
	diffServiceClient = diffservicepb.NewDiffServiceClient(connection.Get())
	operationsClient = longrunningpb.NewOperationsClient(connection.Get())
	return cleanup, nil
}

func seedSharedRepo(upstreamRoot string) error {
	upstreamRepo := filepath.Join(upstreamRoot, filepath.FromSlash(sampleRepoSlug)+".git")
	if err := os.MkdirAll(filepath.Dir(upstreamRepo), 0o755); err != nil {
		return err
	}
	if _, err := execGit("", "init", "--bare", upstreamRepo); err != nil {
		return err
	}
	workDir, err := os.MkdirTemp("", "diff-sat-seed-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(workDir)

	if _, err := execGit(workDir, "init"); err != nil {
		return err
	}
	if _, err := execGit(workDir, "config", "user.email", "sat@example.com"); err != nil {
		return err
	}
	if _, err := execGit(workDir, "config", "user.name", "SAT"); err != nil {
		return err
	}
	if _, err := execGit(workDir, "checkout", "-b", "master"); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(workDir, "README.md"), []byte("# Project\nold doc\n"), 0o644); err != nil {
		return err
	}
	if _, err := execGit(workDir, "add", "."); err != nil {
		return err
	}
	if _, err := execGit(workDir, "commit", "-m", "base"); err != nil {
		return err
	}
	sampleBaseSHA, err = execGit(workDir, "rev-parse", "HEAD")
	if err != nil {
		return err
	}

	if _, err := execGit(workDir, "checkout", "-b", "feature"); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(workDir, "main.go"), []byte("package main\n\nfunc main() {\n}\n"), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(workDir, "README.md"), []byte("# Project\nnew doc\n"), 0o644); err != nil {
		return err
	}
	if _, err := execGit(workDir, "add", "."); err != nil {
		return err
	}
	if _, err := execGit(workDir, "commit", "-m", "rev 1"); err != nil {
		return err
	}
	sampleRev1SHA, err = execGit(workDir, "rev-parse", "HEAD")
	if err != nil {
		return err
	}

	if err := os.WriteFile(filepath.Join(workDir, "main.go"), []byte("package main\n\nfunc main() {\n\tprintln(\"hello\")\n}\n"), 0o644); err != nil {
		return err
	}
	if _, err := execGit(workDir, "add", "."); err != nil {
		return err
	}
	if _, err := execGit(workDir, "commit", "-m", "rev 2"); err != nil {
		return err
	}
	sampleRev2SHA, err = execGit(workDir, "rev-parse", "HEAD")
	if err != nil {
		return err
	}

	if _, err := execGit(workDir, "remote", "add", "origin", upstreamRepo); err != nil {
		return err
	}
	_, err = execGit(workDir, "push", "origin", "master", "feature")
	return err
}

func execGit(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("git %v: %w (%s)", args, err, string(out))
	}
	return strings.TrimSpace(string(out)), nil
}

func newOrganization() string {
	return "organizations/" + uuid.MustNewV7().String()
}

func organizationOf(t *testing.T, diffName string) string {
	t.Helper()
	diffRn, err := diffpb.ParseDiffRn(diffName)
	require.NoError(t, err)
	return "organizations/" + diffRn.Organization
}

func userOf(t *testing.T, diffName, user string) string {
	t.Helper()
	return organizationOf(t, diffName) + "/users/" + user
}

func createDiff(t *testing.T, organization string, diff *diffpb.Diff) *diffpb.Diff {
	t.Helper()
	if diff.GetRepository() == "" {
		diff.Repository = sampleRepoSlug
	}
	createDiffRequest := &diffservicepb.CreateDiffRequest{
		Parent: organization,
		Diff:   diff,
	}
	created, err := diffServiceClient.CreateDiff(ctx, createDiffRequest)
	require.NoError(t, err)
	return created
}

func createRevision(t *testing.T, diffName string, revision *diffpb.Revision) *diffpb.Revision {
	t.Helper()
	if revision.GetBaseSha() == "" {
		revision.BaseSha = sampleBaseSHA
	}
	if revision.GetHeadSha() == "" {
		revision.HeadSha = sampleRev1SHA
	}
	pushRevisionRequest := &diffservicepb.PushRevisionRequest{
		Parent:   diffName,
		Revision: revision,
	}
	created, err := diffServiceClient.PushRevision(ctx, pushRevisionRequest)
	require.NoError(t, err)
	return created
}

func getDiff(t *testing.T, name string) *diffpb.Diff {
	t.Helper()
	getDiffRequest := &diffservicepb.GetDiffRequest{Name: name}
	diff, err := diffServiceClient.GetDiff(ctx, getDiffRequest)
	require.NoError(t, err)
	return diff
}

func getRevision(t *testing.T, name string) *diffpb.Revision {
	t.Helper()
	getRevisionRequest := &diffservicepb.GetRevisionRequest{Name: name}
	revision, err := diffServiceClient.GetRevision(ctx, getRevisionRequest)
	require.NoError(t, err)
	return revision
}
