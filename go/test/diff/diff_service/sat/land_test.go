package sat

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/uuid"
)

func seedLandRepo(t *testing.T, slug string) (upstreamRepo, workDir, baseSHA string) {
	t.Helper()
	upstreamRepo = filepath.Join(gitUpstreamRoot, filepath.FromSlash(slug)+".git")
	require.NoError(t, os.MkdirAll(filepath.Dir(upstreamRepo), 0o755))
	_, err := execGit("", "init", "--bare", upstreamRepo)
	require.NoError(t, err)

	workDir = t.TempDir()
	_, err = execGit(workDir, "init")
	require.NoError(t, err)
	_, err = execGit(workDir, "config", "user.email", "sat@example.com")
	require.NoError(t, err)
	_, err = execGit(workDir, "config", "user.name", "SAT")
	require.NoError(t, err)
	_, err = execGit(workDir, "checkout", "-b", "master")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "README.md"), []byte("# Demo\ninitial\n"), 0o644))
	_, err = execGit(workDir, "add", ".")
	require.NoError(t, err)
	_, err = execGit(workDir, "commit", "-m", "initial")
	require.NoError(t, err)
	baseSHA, err = execGit(workDir, "rev-parse", "HEAD")
	require.NoError(t, err)
	_, err = execGit(workDir, "remote", "add", "origin", upstreamRepo)
	require.NoError(t, err)
	_, err = execGit(workDir, "push", "origin", "master")
	require.NoError(t, err)
	return upstreamRepo, workDir, baseSHA
}

func TestLandDiff_EndToEnd(t *testing.T) {
	t.Parallel()
	org := newOrganization()
	slug := "hearth/land-" + uuid.MustNewV7().String()[:8]
	upstreamRepo, workDir, baseSHA := seedLandRepo(t, slug)

	_, err := execGit(workDir, "checkout", "-b", "feature-land")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "hello.txt"), []byte("hello merge queue\n"), 0o644))
	_, err = execGit(workDir, "add", ".")
	require.NoError(t, err)
	_, err = execGit(workDir, "commit", "-m", "add hello")
	require.NoError(t, err)
	headSHA, err := execGit(workDir, "rev-parse", "HEAD")
	require.NoError(t, err)
	_, err = execGit(workDir, "push", "origin", "feature-land")
	require.NoError(t, err)

	diff := createDiff(t, org, &diffpb.Diff{
		Title:      "Land hello.txt",
		Repository: slug,
		Branch:     "feature-land",
		BaseRef:    "origin/master",
	})
	createRevision(t, diff.GetName(), &diffpb.Revision{
		BaseRef: "origin/master",
		BaseSha: baseSHA,
		HeadRef: "feature-land",
		HeadSha: headSHA,
	})

	landDiffRequest := &diffservicepb.LandDiffRequest{
		Name:        diff.GetName(),
		MergeMethod: diffservicepb.MergeMethod_MERGE_METHOD_SQUASH,
	}
	operation, err := diffServiceClient.LandDiff(ctx, landDiffRequest)
	require.NoError(t, err)
	require.NotEmpty(t, operation.GetName())

	waitOperationRequest := &longrunningpb.WaitOperationRequest{
		Name:    operation.GetName(),
		Timeout: durationpb.New(30 * time.Second),
	}
	done, err := operationsClient.WaitOperation(ctx, waitOperationRequest)
	require.NoError(t, err)
	require.True(t, done.GetDone())
	require.Nil(t, done.GetError())

	landResponse := &diffservicepb.LandDiffResponse{}
	require.NoError(t, done.GetResponse().UnmarshalTo(landResponse))
	require.Equal(t, headSHA, landResponse.GetMergedSha())
	require.Equal(t, diffpb.DiffState_DIFF_STATE_CLOSED, landResponse.GetDiff().GetState())

	// Upstream master was fast-forwarded and source branch remains intact.
	masterTip, err := execGit(upstreamRepo, "rev-parse", "refs/heads/master")
	require.NoError(t, err)
	require.Equal(t, headSHA, masterTip)
	branchTip, err := execGit(upstreamRepo, "rev-parse", "refs/heads/feature-land")
	require.NoError(t, err)
	require.Equal(t, headSHA, branchTip)

	// ListOperations under the organization includes the finished operation.
	listOperationsRequest := &longrunningpb.ListOperationsRequest{
		Name:   org,
		Filter: "done",
	}
	listed, err := operationsClient.ListOperations(ctx, listOperationsRequest)
	require.NoError(t, err)
	require.Len(t, listed.GetOperations(), 1)
	require.Equal(t, operation.GetName(), listed.GetOperations()[0].GetName())
}

func TestLandDiff_ConflictEjection(t *testing.T) {
	t.Parallel()
	org := newOrganization()
	slug := "hearth/conflict-" + uuid.MustNewV7().String()[:8]
	_, workDir, baseSHA := seedLandRepo(t, slug)

	_, err := execGit(workDir, "checkout", "-b", "feature-conflict")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "README.md"), []byte("# Demo\nfeature\n"), 0o644))
	_, err = execGit(workDir, "add", ".")
	require.NoError(t, err)
	_, err = execGit(workDir, "commit", "-m", "feature edit")
	require.NoError(t, err)
	headSHA, err := execGit(workDir, "rev-parse", "HEAD")
	require.NoError(t, err)
	_, err = execGit(workDir, "push", "origin", "feature-conflict")
	require.NoError(t, err)

	_, err = execGit(workDir, "checkout", "master")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "README.md"), []byte("# Demo\nmaster\n"), 0o644))
	_, err = execGit(workDir, "add", ".")
	require.NoError(t, err)
	_, err = execGit(workDir, "commit", "-m", "master edit")
	require.NoError(t, err)
	_, err = execGit(workDir, "push", "origin", "master")
	require.NoError(t, err)

	diff := createDiff(t, org, &diffpb.Diff{
		Title:      "Conflicting diff",
		Repository: slug,
		Branch:     "feature-conflict",
		BaseRef:    "origin/master",
	})
	createRevision(t, diff.GetName(), &diffpb.Revision{
		BaseRef: "origin/master",
		BaseSha: baseSHA,
		HeadRef: "feature-conflict",
		HeadSha: headSHA,
	})

	landDiffRequest := &diffservicepb.LandDiffRequest{
		Name:        diff.GetName(),
		MergeMethod: diffservicepb.MergeMethod_MERGE_METHOD_SQUASH,
	}
	operation, err := diffServiceClient.LandDiff(ctx, landDiffRequest)
	require.NoError(t, err)

	waitOperationRequest := &longrunningpb.WaitOperationRequest{
		Name:    operation.GetName(),
		Timeout: durationpb.New(30 * time.Second),
	}
	done, err := operationsClient.WaitOperation(ctx, waitOperationRequest)
	require.NoError(t, err)
	require.True(t, done.GetDone())
	require.NotNil(t, done.GetError())
	require.Equal(t, int32(codes.FailedPrecondition), done.GetError().GetCode())
	require.Contains(t, done.GetError().GetMessage(), "README.md")

	// Diff remains open after ejection.
	stillOpen := getDiff(t, diff.GetName())
	require.Equal(t, diffpb.DiffState_DIFF_STATE_OPEN, stillOpen.GetState())
}
