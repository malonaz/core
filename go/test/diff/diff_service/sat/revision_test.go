package sat

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

func TestRevision_NumberingPatchesAndJoins(t *testing.T) {
	t.Parallel()
	organization := newOrganization()
	diff := createDiff(t, organization, &diffpb.Diff{Title: "Revision test"})
	author := userOf(t, diff.GetName(), "jack")

	// Revision 1 rejects incremental_patch.
	badRev1Request := &diffservicepb.PushRevisionRequest{
		Parent:           diff.GetName(),
		Revision:         &diffpb.Revision{Author: author},
		Patch:            samplePatchRev1,
		IncrementalPatch: samplePatchRev2Incremental,
	}
	_, err := diffServiceClient.PushRevision(ctx, badRev1Request)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// ValidateOnly previews revision 1 without bumping revision_sequence.
	previewRequest := &diffservicepb.PushRevisionRequest{
		Parent:       diff.GetName(),
		Revision:     &diffpb.Revision{Author: author, Message: "dry run"},
		Patch:        samplePatchRev1,
		ValidateOnly: true,
	}
	preview, err := diffServiceClient.PushRevision(ctx, previewRequest)
	require.NoError(t, err)
	require.Equal(t, diff.GetName()+"/revisions/1", preview.GetName())
	require.EqualValues(t, 1, preview.GetNumber())
	require.EqualValues(t, 2, preview.GetFileCount())
	require.Zero(t, getDiff(t, diff.GetName()).GetRevisionCount())

	// Push revision 1 with idempotent request_id.
	rev1RequestID := uuid.MustNewV7().String()
	pushRev1Request := &diffservicepb.PushRevisionRequest{
		Parent:    diff.GetName(),
		RequestId: rev1RequestID,
		Revision: &diffpb.Revision{
			Author:           author,
			Message:          "initial push",
			BaseRef:          "origin/master",
			BaseSha:          "aaaa1111",
			HeadRef:          "feature",
			HeadSha:          "bbbb2222",
			TreeSha:          "cccc3333",
			WorkingTreeDirty: false,
			OmittedPaths:     []string{"pnpm-lock.yaml"},
		},
		Patch: samplePatchRev1,
	}
	rev1, err := diffServiceClient.PushRevision(ctx, pushRev1Request)
	require.NoError(t, err)
	require.Equal(t, diff.GetName()+"/revisions/1", rev1.GetName())
	require.EqualValues(t, 1, rev1.GetNumber())
	require.EqualValues(t, 2, rev1.GetFileCount())
	require.EqualValues(t, 5, rev1.GetAdditions())
	require.EqualValues(t, 1, rev1.GetDeletions())
	require.EqualValues(t, len(samplePatchRev1), rev1.GetPatchSizeBytes())
	require.Len(t, rev1.GetFiles(), 2)
	require.Equal(t, []string{"pnpm-lock.yaml"}, rev1.GetOmittedPaths())

	// Replay with same request_id returns rev 1 and does not bump sequence.
	rev1Replay, err := diffServiceClient.PushRevision(ctx, pushRev1Request)
	require.NoError(t, err)
	require.Equal(t, rev1.GetName(), rev1Replay.GetName())
	require.EqualValues(t, 1, getDiff(t, diff.GetName()).GetRevisionCount())

	// Revision 1 has full patch, no incremental patch.
	rev1FullPatch, err := diffServiceClient.FetchRevisionPatch(ctx, &diffservicepb.FetchRevisionPatchRequest{
		Name: rev1.GetName(),
	})
	require.NoError(t, err)
	require.Equal(t, samplePatchRev1, rev1FullPatch.GetPatch())
	require.Len(t, rev1FullPatch.GetFiles(), 2)

	_, err = diffServiceClient.FetchRevisionPatch(ctx, &diffservicepb.FetchRevisionPatchRequest{
		Name: rev1.GetName(),
		Kind: diffpb.PatchKind_PATCH_KIND_INCREMENTAL,
	})
	grpcrequire.Error(t, codes.NotFound, err)

	// Push revision 2 with full + incremental patch (base_revision defaults to rev 1).
	rev2 := createRevision(t, diff.GetName(), &diffpb.Revision{
		Author:           author,
		Message:          "add println",
		BaseSha:          "aaaa1111",
		HeadSha:          "dddd4444",
		TreeSha:          "eeee5555",
		IncrementalBasis: diffpb.IncrementalBasis_INCREMENTAL_BASIS_CLEAN,
	}, samplePatchRev2Full, samplePatchRev2Incremental)
	require.Equal(t, diff.GetName()+"/revisions/2", rev2.GetName())
	require.EqualValues(t, 2, rev2.GetNumber())
	require.Equal(t, rev1.GetName(), rev2.GetBaseRevision())
	require.EqualValues(t, 2, rev2.GetFileCount())
	require.EqualValues(t, 6, rev2.GetAdditions())
	require.EqualValues(t, 1, rev2.GetDeletions())
	require.EqualValues(t, 1, rev2.GetIncrementalFileCount())
	require.EqualValues(t, 1, rev2.GetIncrementalAdditions())
	require.EqualValues(t, 0, rev2.GetIncrementalDeletions())
	require.Len(t, rev2.GetIncrementalFiles(), 1)

	// Verify Diff read-time joins reflect latest revision (rev 2).
	gotDiff := getDiff(t, diff.GetName())
	require.Equal(t, rev2.GetName(), gotDiff.GetLatestRevision())
	require.EqualValues(t, 2, gotDiff.GetLatestRevisionNumber())
	require.Equal(t, rev2.GetCreateTime(), gotDiff.GetLatestRevisionTime())
	require.EqualValues(t, 2, gotDiff.GetFileCount())
	require.EqualValues(t, 6, gotDiff.GetAdditions())
	require.EqualValues(t, 1, gotDiff.GetDeletions())
	require.EqualValues(t, 2, gotDiff.GetRevisionCount())

	// FetchRevisionPatch with kind=INCREMENTAL and with paths filter.
	incPatchResponse, err := diffServiceClient.FetchRevisionPatch(ctx, &diffservicepb.FetchRevisionPatchRequest{
		Name: rev2.GetName(),
		Kind: diffpb.PatchKind_PATCH_KIND_INCREMENTAL,
	})
	require.NoError(t, err)
	require.Equal(t, samplePatchRev2Incremental, incPatchResponse.GetPatch())
	require.Len(t, incPatchResponse.GetFiles(), 1)

	filteredPatchResponse, err := diffServiceClient.FetchRevisionPatch(ctx, &diffservicepb.FetchRevisionPatchRequest{
		Name:  rev2.GetName(),
		Kind:  diffpb.PatchKind_PATCH_KIND_FULL,
		Paths: []string{"README.md"},
	})
	require.NoError(t, err)
	require.Len(t, filteredPatchResponse.GetFiles(), 1)
	require.Equal(t, "README.md", filteredPatchResponse.GetFiles()[0].GetPath())
	require.Contains(t, filteredPatchResponse.GetPatch(), "diff --git a/README.md b/README.md")
	require.NotContains(t, filteredPatchResponse.GetPatch(), "main.go")

	// ListRevisions defaults to number desc and supports diffs/- wildcard + head_sha filter.
	listRevisionsResponse, err := diffServiceClient.ListRevisions(ctx, &diffservicepb.ListRevisionsRequest{
		Parent: diff.GetName(),
	})
	require.NoError(t, err)
	require.Len(t, listRevisionsResponse.GetRevisions(), 2)
	require.EqualValues(t, 2, listRevisionsResponse.GetRevisions()[0].GetNumber())
	require.EqualValues(t, 1, listRevisionsResponse.GetRevisions()[1].GetNumber())

	wildcardListResponse, err := diffServiceClient.ListRevisions(ctx, &diffservicepb.ListRevisionsRequest{
		Parent: organization + "/diffs/-",
		Filter: `head_sha = "dddd4444" AND NOT working_tree_dirty`,
	})
	require.NoError(t, err)
	require.Len(t, wildcardListResponse.GetRevisions(), 1)
	require.Equal(t, rev2.GetName(), wildcardListResponse.GetRevisions()[0].GetName())

	batchGetResponse, err := diffServiceClient.BatchGetRevisions(ctx, &diffservicepb.BatchGetRevisionsRequest{
		Parent: diff.GetName(),
		Names:  []string{rev1.GetName(), rev2.GetName()},
	})
	require.NoError(t, err)
	require.Len(t, batchGetResponse.GetRevisions(), 2)

	// Verify NATS outbox event published for rev 1.
	diffRn, err := diffpb.ParseDiffRn(diff.GetName())
	require.NoError(t, err)
	subject := diffpb.GetRevisionStream().GetCreatedSubject().
		WithOrganization(diffRn.Organization).
		WithDiff(diffRn.Diff).
		MustGet().
		Name()
	event := satEnvironment.NatsStore.Require(t, subject)
	published, err := aip.ParseEventResource[*diffpb.Revision](event)
	require.NoError(t, err)
	require.Contains(t, []string{rev1.GetName(), rev2.GetName()}, published.GetName())
}

func TestRevision_ValidationAndSizeLimits(t *testing.T) {
	t.Parallel()
	organization := newOrganization()
	diffA := createDiff(t, organization, &diffpb.Diff{Title: "Diff A"})
	diffB := createDiff(t, organization, &diffpb.Diff{Title: "Diff B"})
	revA1 := createRevision(t, diffA.GetName(), &diffpb.Revision{}, samplePatchRev1, "")
	createRevision(t, diffB.GetName(), &diffpb.Revision{}, samplePatchRev1, "")

	t.Run("MalformedPatchRejected", func(t *testing.T) {
		_, err := diffServiceClient.PushRevision(ctx, &diffservicepb.PushRevisionRequest{
			Parent:   diffA.GetName(),
			Revision: &diffpb.Revision{},
			Patch:    "not a unified diff at all",
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("CrossDiffBaseRevisionRejected", func(t *testing.T) {
		_, err := diffServiceClient.PushRevision(ctx, &diffservicepb.PushRevisionRequest{
			Parent:           diffB.GetName(),
			Revision:         &diffpb.Revision{},
			Patch:            samplePatchRev2Full,
			IncrementalPatch: samplePatchRev2Incremental,
			BaseRevision:     revA1.GetName(),
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("CombinedPatchExceeds16MiBRejected", func(t *testing.T) {
		// Two valid ~9 MiB patches each within 10 MiB individually, but > 16 MiB combined.
		bigLine := "+" + strings.Repeat("a", 9*1024*1024) + "\n"
		bigPatch := "diff --git a/big.txt b/big.txt\nnew file mode 100644\n--- /dev/null\n+++ b/big.txt\n@@ -0,0 +1 @@\n" + bigLine
		_, err := diffServiceClient.PushRevision(ctx, &diffservicepb.PushRevisionRequest{
			Parent:           diffA.GetName(),
			Revision:         &diffpb.Revision{},
			Patch:            bigPatch,
			IncrementalPatch: bigPatch,
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}
