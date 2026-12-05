package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

func TestDiff_CRUDAndSearch(t *testing.T) {
	t.Parallel()
	organization := newOrganization()
	creator := organization + "/users/jack/agents/eng-1"

	requestID := uuid.MustNewV7().String()
	createDiffRequest := &diffservicepb.CreateDiffRequest{
		Parent:    organization,
		DiffId:    "diffs-2",
		RequestId: requestID,
		Diff: &diffpb.Diff{
			Title:       "Implement core diff service",
			Description: "Adds Diff, Revision, Comment, Review, and Check resources",
			Repository:  "malonaz/core",
			Branch:      "diffs-2-core-diff-service",
			BaseRef:     "origin/master",
			Creator:     creator,
			ExternalUrl: "https://github.com/malonaz/core/pull/999",
		},
	}
	created, err := diffServiceClient.CreateDiff(ctx, createDiffRequest)
	require.NoError(t, err)
	require.Equal(t, organization+"/diffs/diffs-2", created.GetName())
	require.Equal(t, diffpb.DiffState_DIFF_STATE_OPEN, created.GetState())
	require.Equal(t, "https://github.com/malonaz/core/pull/999", created.GetExternalUrl())
	require.Zero(t, created.GetRevisionCount())
	require.Zero(t, created.GetCommentCount())

	// Replay with same request_id returns the existing diff.
	replayed, err := diffServiceClient.CreateDiff(ctx, createDiffRequest)
	require.NoError(t, err)
	require.Equal(t, created.GetName(), replayed.GetName())

	second := createDiff(t, organization, &diffpb.Diff{
		Title:      "Refactor parser",
		Repository: "shogun-hearth/onikisu",
		Branch:     "refactor-parser",
		BaseRef:    "origin/master",
	})

	batchGetRequest := &diffservicepb.BatchGetDiffsRequest{
		Parent: organization,
		Names:  []string{created.GetName(), second.GetName()},
	}
	batchGetResponse, err := diffServiceClient.BatchGetDiffs(ctx, batchGetRequest)
	require.NoError(t, err)
	require.Len(t, batchGetResponse.GetDiffs(), 2)
	require.Equal(t, created.GetName(), batchGetResponse.GetDiffs()[0].GetName())
	require.Equal(t, second.GetName(), batchGetResponse.GetDiffs()[1].GetName())

	listDiffsRequest := &diffservicepb.ListDiffsRequest{
		Parent: organization,
		Filter: `repository = "malonaz/core" AND state = DIFF_STATE_OPEN`,
	}
	listDiffsResponse, err := diffServiceClient.ListDiffs(ctx, listDiffsRequest)
	require.NoError(t, err)
	require.Len(t, listDiffsResponse.GetDiffs(), 1)
	require.Equal(t, created.GetName(), listDiffsResponse.GetDiffs()[0].GetName())

	searchDiffsRequest := &diffservicepb.SearchDiffsRequest{
		Parent: organization,
		Query:  "diffs core",
	}
	searchDiffsResponse, err := diffServiceClient.SearchDiffs(ctx, searchDiffsRequest)
	require.NoError(t, err)
	require.NotEmpty(t, searchDiffsResponse.GetDiffs())
	require.Equal(t, created.GetName(), searchDiffsResponse.GetDiffs()[0].GetName())

	// UpdateDiff updates state and external_url; rejects unsetting state.
	unsetStateRequest := &diffservicepb.UpdateDiffRequest{
		Diff:       &diffpb.Diff{Name: created.GetName(), State: diffpb.DiffState_DIFF_STATE_UNSPECIFIED},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	}
	_, err = diffServiceClient.UpdateDiff(ctx, unsetStateRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	updateDiffRequest := &diffservicepb.UpdateDiffRequest{
		Diff: &diffpb.Diff{
			Name:        created.GetName(),
			Etag:        created.GetEtag(),
			State:       diffpb.DiffState_DIFF_STATE_CLOSED,
			ExternalUrl: "https://github.com/malonaz/core/pull/1000",
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state", "external_url"}},
	}
	updated, err := diffServiceClient.UpdateDiff(ctx, updateDiffRequest)
	require.NoError(t, err)
	require.Equal(t, diffpb.DiffState_DIFF_STATE_CLOSED, updated.GetState())
	require.Equal(t, "https://github.com/malonaz/core/pull/1000", updated.GetExternalUrl())
}

func TestDiff_DeleteGuardsAndCascades(t *testing.T) {
	t.Parallel()
	organization := newOrganization()

	// Diff with revisions and checks (but no comments/reviews) deletes cleanly without force.
	unreviewed := createDiff(t, organization, &diffpb.Diff{Title: "Unreviewed"})
	rev := createRevision(t, unreviewed.GetName(), &diffpb.Revision{Message: "initial"}, samplePatchRev1, "")
	reportCheckRequest := &diffservicepb.ReportCheckRequest{
		Parent:  rev.GetName(),
		CheckId: "lint",
		Check:   &diffpb.Check{DisplayName: "lint", State: diffpb.CheckState_CHECK_STATE_PASSED},
	}
	_, err := diffServiceClient.ReportCheck(ctx, reportCheckRequest)
	require.NoError(t, err)

	deleteUnreviewedRequest := &diffservicepb.DeleteDiffRequest{Name: unreviewed.GetName()}
	_, err = diffServiceClient.DeleteDiff(ctx, deleteUnreviewedRequest)
	require.NoError(t, err)

	// Diff with a comment refuses DeleteDiff unless force = true.
	commented := createDiff(t, organization, &diffpb.Diff{Title: "Commented"})
	commentedRev := createRevision(t, commented.GetName(), &diffpb.Revision{}, samplePatchRev1, "")
	createCommentRequest := &diffservicepb.CreateCommentRequest{
		Parent:  commented.GetName(),
		Comment: &diffpb.Comment{Revision: commentedRev.GetName(), Body: "Looks good"},
	}
	_, err = diffServiceClient.CreateComment(ctx, createCommentRequest)
	require.NoError(t, err)

	deleteCommentedRequest := &diffservicepb.DeleteDiffRequest{Name: commented.GetName()}
	_, err = diffServiceClient.DeleteDiff(ctx, deleteCommentedRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	forceDeleteRequest := &diffservicepb.DeleteDiffRequest{Name: commented.GetName(), Force: true}
	_, err = diffServiceClient.DeleteDiff(ctx, forceDeleteRequest)
	require.NoError(t, err)

	// AllowMissing succeeds on deleted diff; without AllowMissing returns NotFound.
	allowMissingRequest := &diffservicepb.DeleteDiffRequest{Name: commented.GetName(), AllowMissing: true}
	_, err = diffServiceClient.DeleteDiff(ctx, allowMissingRequest)
	require.NoError(t, err)

	missingRequest := &diffservicepb.DeleteDiffRequest{Name: commented.GetName()}
	_, err = diffServiceClient.DeleteDiff(ctx, missingRequest)
	grpcrequire.Error(t, codes.NotFound, err)

	// Diff with a review also refuses DeleteDiff unless force = true.
	reviewed := createDiff(t, organization, &diffpb.Diff{Title: "Reviewed"})
	reviewedRev := createRevision(t, reviewed.GetName(), &diffpb.Revision{}, samplePatchRev1, "")
	createReviewRequest := &diffservicepb.CreateReviewRequest{
		Parent: reviewed.GetName(),
		Review: &diffpb.Review{
			Revision: reviewedRev.GetName(),
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED,
		},
	}
	_, err = diffServiceClient.CreateReview(ctx, createReviewRequest)
	require.NoError(t, err)

	deleteReviewedRequest := &diffservicepb.DeleteDiffRequest{Name: reviewed.GetName()}
	_, err = diffServiceClient.DeleteDiff(ctx, deleteReviewedRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	forceDeleteReviewedRequest := &diffservicepb.DeleteDiffRequest{Name: reviewed.GetName(), Force: true}
	_, err = diffServiceClient.DeleteDiff(ctx, forceDeleteReviewedRequest)
	require.NoError(t, err)
}
