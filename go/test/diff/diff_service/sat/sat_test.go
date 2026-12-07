package sat

import (
	"context"
	"os"
	"strconv"
	"testing"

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
	satEnvironment    *sat.SAT
	gitUpstreamRoot   string
)

const (
	diffServiceName = "diff-service"
	diffServicePath = "cmd/diff-service/diff-service"
	diffServiceHost = "localhost"
	diffServicePort = 9091

	postgresHost = "localhost"
	postgresPort = 5432

	samplePatchRev1 = `diff --git a/main.go b/main.go
new file mode 100644
index 0000000..1111111
--- /dev/null
+++ b/main.go
@@ -0,0 +1,4 @@
+package main
+
+func main() {
+}
diff --git a/README.md b/README.md
index 2222222..3333333 100644
--- a/README.md
+++ b/README.md
@@ -1,2 +1,2 @@
 # Project
-old doc
+new doc
`

	samplePatchRev2Full = `diff --git a/main.go b/main.go
new file mode 100644
index 0000000..4444444
--- /dev/null
+++ b/main.go
@@ -0,0 +1,5 @@
+package main
+
+func main() {
+	println("hello")
+}
diff --git a/README.md b/README.md
index 2222222..3333333 100644
--- a/README.md
+++ b/README.md
@@ -1,2 +1,2 @@
 # Project
-old doc
+new doc
`

	samplePatchRev2Incremental = `diff --git a/main.go b/main.go
index 1111111..4444444 100644
--- a/main.go
+++ b/main.go
@@ -1,4 +1,5 @@
 package main
 
 func main() {
+	println("hello")
 }
`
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
}

func migrationJob(mode string) sat.SUT {
	return sat.SUT{
		Name: "diff-database-" + mode,
		Path: "cmd/postgres-migrator/postgres-migrator",
		Args: []string{"--mode", mode, "--dir", "go/diff/migrations", "--target-namespace", "diff"},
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
					"--diff-service.git-cache-dir", gitCacheDir,
					"--diff-service.git-upstream-base-url", "file://" + gitUpstreamRoot,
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
			{Initializer: migrationJob("init"), Migrator: migrationJob("migrate")},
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
	return cleanup, nil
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
	createDiffRequest := &diffservicepb.CreateDiffRequest{
		Parent: organization,
		Diff:   diff,
	}
	created, err := diffServiceClient.CreateDiff(ctx, createDiffRequest)
	require.NoError(t, err)
	return created
}

func createRevision(t *testing.T, diffName string, revision *diffpb.Revision, patch, incrementalPatch string) *diffpb.Revision {
	t.Helper()
	pushRevisionRequest := &diffservicepb.PushRevisionRequest{
		Parent:           diffName,
		Revision:         revision,
		Patch:            patch,
		IncrementalPatch: incrementalPatch,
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
