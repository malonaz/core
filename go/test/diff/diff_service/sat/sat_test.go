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

	"github.com/stretchr/testify/require"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/sat"
	"github.com/malonaz/core/go/uuid"
)

var (
	ctx               = context.Background()
	diffServiceClient diffservicepb.DiffServiceClient
	gitUpstreamRoot   string

	sampleRepoSlug = "hearth/sat-shared"
	sampleBaseSHA  string
	sampleRev1SHA  string
	sampleRev2SHA  string
)

const diffServicePort = 9091

func TestMain(m *testing.M) {
	// Made before Main, since the service is pointed at them; the sandbox removes them.
	var err error
	if gitUpstreamRoot, err = os.MkdirTemp("", "diff-sat-upstream-*"); err != nil {
		panic(err)
	}
	if err := seedSharedRepo(gitUpstreamRoot); err != nil {
		panic(err)
	}
	gitCacheDir, err := os.MkdirTemp("", "diff-sat-cache-*")
	if err != nil {
		panic(err)
	}

	config := &sat.Config{
		SUTS: []sat.SUT{{
			Name: "diff-service",
			Path: "cmd/diff-service/diff-service",
			Port: diffServicePort,
			Args: []string{
				"--diff-service-grpc.port", strconv.Itoa(diffServicePort),
				"--diff-service-grpc.disable-tls",
				"--diff-service.git-cache-dir", gitCacheDir,
				"--diff-service.git-upstream-base-url", "file://" + gitUpstreamRoot,
			},
		}},
		Databases: []sat.Database{{Namespace: "diff", Directory: "go/diff/migrations"}},
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		diffServiceClient = diffservicepb.NewDiffServiceClient(s.MustConnect(diffServicePort))
		return nil
	})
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
