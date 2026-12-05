package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestReview_NumberingVerdictJoinsAndEvents(t *testing.T) {
	t.Parallel()
	organization := newOrganization()
	diff := createDiff(t, organization, &diffpb.Diff{Title: "Review flow"})
	otherDiff := createDiff(t, organization, &diffpb.Diff{Title: "Other diff"})
	rev1 := createRevision(t, diff.GetName(), &diffpb.Revision{}, samplePatchRev1, "")
	otherRev := createRevision(t, otherDiff.GetName(), &diffpb.Revision{}, samplePatchRev1, "")
	reviewer := userOf(t, diff.GetName(), "jack")

	// Client-supplied review_id is rejected by CEL.
	_, err := diffServiceClient.CreateReview(ctx, &diffservicepb.CreateReviewRequest{
		Parent:   diff.GetName(),
		ReviewId: "custom",
		Review: &diffpb.Review{
			Revision: rev1.GetName(),
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_COMMENTED,
		},
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Cross-diff revision is rejected.
	_, err = diffServiceClient.CreateReview(ctx, &diffservicepb.CreateReviewRequest{
		Parent: diff.GetName(),
		Review: &diffpb.Review{
			Revision: otherRev.GetName(),
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED,
		},
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Review 1: CHANGES_REQUESTED on rev 1.
	review1, err := diffServiceClient.CreateReview(ctx, &diffservicepb.CreateReviewRequest{
		Parent: diff.GetName(),
		Review: &diffpb.Review{
			Revision: rev1.GetName(),
			Author:   reviewer,
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_CHANGES_REQUESTED,
			Body:     "Please add println.",
		},
	})
	require.NoError(t, err)
	require.Equal(t, diff.GetName()+"/reviews/1", review1.GetName())

	gotDiff := getDiff(t, diff.GetName())
	require.Equal(t, review1.GetName(), gotDiff.GetLatestReview())
	require.Equal(t, diffpb.ReviewVerdict_REVIEW_VERDICT_CHANGES_REQUESTED, gotDiff.GetLatestVerdict())
	require.Equal(t, rev1.GetName(), gotDiff.GetLatestReviewRevision())

	// Push rev 2: latest_review_revision is still rev 1 (stale verdict detectable).
	rev2 := createRevision(t, diff.GetName(), &diffpb.Revision{}, samplePatchRev2Full, samplePatchRev2Incremental)
	gotDiff = getDiff(t, diff.GetName())
	require.Equal(t, rev2.GetName(), gotDiff.GetLatestRevision())
	require.Equal(t, rev1.GetName(), gotDiff.GetLatestReviewRevision())

	// Review 2: APPROVED on rev 2.
	review2, err := diffServiceClient.CreateReview(ctx, &diffservicepb.CreateReviewRequest{
		Parent: diff.GetName(),
		Review: &diffpb.Review{
			Revision: rev2.GetName(),
			Author:   reviewer,
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED,
			Body:     "LGTM!",
		},
	})
	require.NoError(t, err)
	require.Equal(t, diff.GetName()+"/reviews/2", review2.GetName())

	gotDiff = getDiff(t, diff.GetName())
	require.Equal(t, review2.GetName(), gotDiff.GetLatestReview())
	require.Equal(t, diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED, gotDiff.GetLatestVerdict())
	require.Equal(t, rev2.GetName(), gotDiff.GetLatestReviewRevision())

	// BatchGetReviews and ListReviews.
	batchGet, err := diffServiceClient.BatchGetReviews(ctx, &diffservicepb.BatchGetReviewsRequest{
		Parent: diff.GetName(),
		Names:  []string{review1.GetName(), review2.GetName()},
	})
	require.NoError(t, err)
	require.Len(t, batchGet.GetReviews(), 2)

	listReviews, err := diffServiceClient.ListReviews(ctx, &diffservicepb.ListReviewsRequest{
		Parent: organization + "/diffs/-",
	})
	require.NoError(t, err)
	require.Len(t, listReviews.GetReviews(), 2)

	// Verify NATS outbox event with verdict subject field.
	diffRn, err := diffpb.ParseDiffRn(diff.GetName())
	require.NoError(t, err)
	subject := diffpb.GetReviewStream().GetCreatedSubject().
		WithOrganization(diffRn.Organization).
		WithDiff(diffRn.Diff).
		WithVerdict(diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED).
		MustGet().
		Name()
	event := satEnvironment.NatsStore.Require(t, subject)
	published, err := aip.ParseEventResource[*diffpb.Review](event)
	require.NoError(t, err)
	require.Equal(t, review2.GetName(), published.GetName())
}
