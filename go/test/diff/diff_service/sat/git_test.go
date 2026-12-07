package sat

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestRevision_GitBackedAndFetchFile(t *testing.T) {
	t.Parallel()

	// Seed a bare upstream repo under gitUpstreamRoot.
	repoSlug := "hearth/sat-git-demo"
	upstreamRepo := filepath.Join(gitUpstreamRoot, filepath.FromSlash(repoSlug)+".git")
	require.NoError(t, os.MkdirAll(filepath.Dir(upstreamRepo), 0o755))
	mustRunGit(t, "", "init", "--bare", upstreamRepo)

	workDir := t.TempDir()
	mustRunGit(t, workDir, "init")
	mustRunGit(t, workDir, "config", "user.email", "sat@example.com")
	mustRunGit(t, workDir, "config", "user.name", "SAT")
	mustRunGit(t, workDir, "checkout", "-b", "master")

	require.NoError(t, os.WriteFile(filepath.Join(workDir, "app.go"), []byte("package app\n\nfunc Version() int { return 1 }\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "logo.bin"), []byte{0x00, 0x01, 0x02}, 0o644))
	mustRunGit(t, workDir, "add", ".")
	mustRunGit(t, workDir, "commit", "-m", "base")
	baseSHA := strings.TrimSpace(mustRunGit(t, workDir, "rev-parse", "HEAD"))

	mustRunGit(t, workDir, "checkout", "-b", "feat/git-backed")
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "app.go"), []byte("package app\n\nfunc Version() int { return 2 }\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "notes.txt"), []byte("rev 1\n"), 0o644))
	mustRunGit(t, workDir, "add", ".")
	mustRunGit(t, workDir, "commit", "-m", "rev 1")
	rev1SHA := strings.TrimSpace(mustRunGit(t, workDir, "rev-parse", "HEAD"))

	require.NoError(t, os.WriteFile(filepath.Join(workDir, "notes.txt"), []byte("rev 1\nrev 2\n"), 0o644))
	mustRunGit(t, workDir, "add", ".")
	mustRunGit(t, workDir, "commit", "-m", "rev 2")
	rev2SHA := strings.TrimSpace(mustRunGit(t, workDir, "rev-parse", "HEAD"))

	mustRunGit(t, workDir, "remote", "add", "origin", upstreamRepo)
	mustRunGit(t, workDir, "push", "origin", "master", "feat/git-backed")

	organization := newOrganization()
	diff := createDiff(t, organization, &diffpb.Diff{
		Title:      "Git-backed diff",
		Repository: repoSlug,
		Branch:     "feat/git-backed",
		BaseRef:    "master",
	})
	author := userOf(t, diff.GetName(), "jack")

	// Push revision 1 with no raw patch bytes.
	rev1, err := diffServiceClient.PushRevision(ctx, &diffservicepb.PushRevisionRequest{
		Parent: diff.GetName(),
		Revision: &diffpb.Revision{
			Author:  author,
			Message: "rev 1",
			BaseRef: "master",
			BaseSha: baseSHA,
			HeadRef: "feat/git-backed",
			HeadSha: rev1SHA,
		},
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, rev1.GetNumber())
	require.EqualValues(t, 2, rev1.GetFileCount())
	require.EqualValues(t, 2, rev1.GetAdditions())
	require.EqualValues(t, 1, rev1.GetDeletions())

	// Push revision 2 with no raw patch bytes: incremental stats computed automatically from rev1..rev2.
	rev2, err := diffServiceClient.PushRevision(ctx, &diffservicepb.PushRevisionRequest{
		Parent: diff.GetName(),
		Revision: &diffpb.Revision{
			Author:  author,
			Message: "rev 2",
			BaseRef: "master",
			BaseSha: baseSHA,
			HeadRef: "feat/git-backed",
			HeadSha: rev2SHA,
		},
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, rev2.GetNumber())
	require.Equal(t, rev1.GetName(), rev2.GetBaseRevision())
	require.Equal(t, diffpb.IncrementalBasis_INCREMENTAL_BASIS_CLEAN, rev2.GetIncrementalBasis())
	require.EqualValues(t, 1, rev2.GetIncrementalFileCount())
	require.EqualValues(t, 1, rev2.GetIncrementalAdditions())
	require.EqualValues(t, 0, rev2.GetIncrementalDeletions())

	// FetchRevisionPatch serves full, incremental, and path-filtered diffs from git.
	fullResp, err := diffServiceClient.FetchRevisionPatch(ctx, &diffservicepb.FetchRevisionPatchRequest{
		Name: rev2.GetName(),
	})
	require.NoError(t, err)
	require.Contains(t, fullResp.GetPatch(), "diff --git a/app.go b/app.go")
	require.Contains(t, fullResp.GetPatch(), "diff --git a/notes.txt b/notes.txt")
	require.Len(t, fullResp.GetFiles(), 2)

	incResp, err := diffServiceClient.FetchRevisionPatch(ctx, &diffservicepb.FetchRevisionPatchRequest{
		Name: rev2.GetName(),
		Kind: diffpb.PatchKind_PATCH_KIND_INCREMENTAL,
	})
	require.NoError(t, err)
	require.Contains(t, incResp.GetPatch(), "+rev 2")
	require.NotContains(t, incResp.GetPatch(), "app.go")
	require.Len(t, incResp.GetFiles(), 1)

	filteredResp, err := diffServiceClient.FetchRevisionPatch(ctx, &diffservicepb.FetchRevisionPatchRequest{
		Name:  rev2.GetName(),
		Paths: []string{"app.go"},
	})
	require.NoError(t, err)
	require.Contains(t, filteredResp.GetPatch(), "app.go")
	require.NotContains(t, filteredResp.GetPatch(), "notes.txt")
	require.Len(t, filteredResp.GetFiles(), 1)

	// FetchRevisionFile returns HEAD, BASE, binary flag, and NotFound for missing files.
	headFile, err := diffServiceClient.FetchRevisionFile(ctx, &diffservicepb.FetchRevisionFileRequest{
		Name: rev2.GetName(),
		Path: "app.go",
	})
	require.NoError(t, err)
	require.True(t, proto.Equal(&diffservicepb.FetchRevisionFileResponse{
		Content: []byte("package app\n\nfunc Version() int { return 2 }\n"),
		Binary:  false,
	}, headFile))

	baseFile, err := diffServiceClient.FetchRevisionFile(ctx, &diffservicepb.FetchRevisionFileRequest{
		Name: rev2.GetName(),
		Path: "app.go",
		Side: diffservicepb.RevisionFileSide_REVISION_FILE_SIDE_BASE,
	})
	require.NoError(t, err)
	require.True(t, proto.Equal(&diffservicepb.FetchRevisionFileResponse{
		Content: []byte("package app\n\nfunc Version() int { return 1 }\n"),
		Binary:  false,
	}, baseFile))

	binFile, err := diffServiceClient.FetchRevisionFile(ctx, &diffservicepb.FetchRevisionFileRequest{
		Name: rev2.GetName(),
		Path: "logo.bin",
	})
	require.NoError(t, err)
	require.True(t, proto.Equal(&diffservicepb.FetchRevisionFileResponse{
		Content: []byte{0x00, 0x01, 0x02},
		Binary:  true,
	}, binFile))

	_, err = diffServiceClient.FetchRevisionFile(ctx, &diffservicepb.FetchRevisionFileRequest{
		Name: rev2.GetName(),
		Path: "missing.go",
	})
	grpcrequire.Error(t, codes.NotFound, err)
}

func mustRunGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v failed: %s", args, string(out))
	return string(out)
}
