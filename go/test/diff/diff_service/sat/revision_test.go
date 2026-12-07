package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

func TestRevision_NumberingPatchesAndJoins(t *testing.T) {
	t.Parallel()
	organization := newOrganization()
	diff := createDiff(t, organization, &diffpb.Diff{Title: "Revision test"})
	author := userOf(t, diff.GetName(), "jack")

	// ValidateOnly previews revision 1 without bumping revision_sequence.
	previewRequest := &diffservicepb.PushRevisionRequest{
		Parent: diff.GetName(),
		Revision: &diffpb.Revision{
			Author:  author,
			Message: "dry run",
			BaseSha: sampleBaseSHA,
			HeadSha: sampleRev1SHA,
		},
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
			Author:  author,
			Message: "initial push",
			BaseRef: "origin/master",
			BaseSha: sampleBaseSHA,
			HeadRef: "feature",
			HeadSha: sampleRev1SHA,
		},
	}
	rev1, err := diffServiceClient.PushRevision(ctx, pushRev1Request)
	require.NoError(t, err)
	require.Equal(t, diff.GetName()+"/revisions/1", rev1.GetName())
	require.EqualValues(t, 1, rev1.GetNumber())
	require.EqualValues(t, 2, rev1.GetFileCount())
	require.EqualValues(t, 5, rev1.GetAdditions())
	require.EqualValues(t, 1, rev1.GetDeletions())
	require.Len(t, rev1.GetFiles(), 2)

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
	require.Contains(t, rev1FullPatch.GetPatch(), "diff --git a/main.go b/main.go")
	require.Contains(t, rev1FullPatch.GetPatch(), "diff --git a/README.md b/README.md")
	require.Len(t, rev1FullPatch.GetFiles(), 2)

	_, err = diffServiceClient.FetchRevisionPatch(ctx, &diffservicepb.FetchRevisionPatchRequest{
		Name: rev1.GetName(),
		Kind: diffpb.PatchKind_PATCH_KIND_INCREMENTAL,
	})
	grpcrequire.Error(t, codes.NotFound, err)

	// Push revision 2: incremental stats computed automatically from rev1..rev2.
	rev2 := createRevision(t, diff.GetName(), &diffpb.Revision{
		Author:  author,
		Message: "add println",
		BaseSha: sampleBaseSHA,
		HeadSha: sampleRev2SHA,
	})
	require.Equal(t, diff.GetName()+"/revisions/2", rev2.GetName())
	require.EqualValues(t, 2, rev2.GetNumber())
	require.Equal(t, rev1.GetName(), rev2.GetBaseRevision())
	require.Equal(t, diffpb.IncrementalBasis_INCREMENTAL_BASIS_CLEAN, rev2.GetIncrementalBasis())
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
	require.Contains(t, incPatchResponse.GetPatch(), `println("hello")`)
	require.NotContains(t, incPatchResponse.GetPatch(), "README.md")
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
		Filter: `head_sha = "` + sampleRev2SHA + `" AND NOT working_tree_dirty`,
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
}

func TestRevision_Validation(t *testing.T) {
	t.Parallel()
	organization := newOrganization()
	diffA := createDiff(t, organization, &diffpb.Diff{Title: "Diff A"})
	diffB := createDiff(t, organization, &diffpb.Diff{Title: "Diff B"})
	revA1 := createRevision(t, diffA.GetName(), &diffpb.Revision{})
	createRevision(t, diffB.GetName(), &diffpb.Revision{})

	t.Run("MissingSHAsRejected", func(t *testing.T) {
		_, err := diffServiceClient.PushRevision(ctx, &diffservicepb.PushRevisionRequest{
			Parent:   diffA.GetName(),
			Revision: &diffpb.Revision{},
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("CrossDiffBaseRevisionRejected", func(t *testing.T) {
		_, err := diffServiceClient.PushRevision(ctx, &diffservicepb.PushRevisionRequest{
			Parent: diffB.GetName(),
			Revision: &diffpb.Revision{
				BaseSha: sampleBaseSHA,
				HeadSha: sampleRev2SHA,
			},
			BaseRevision: revA1.GetName(),
		})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}
