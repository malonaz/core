package diff_service

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/diff/model"
	"github.com/malonaz/core/gengo/diff/store"
	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/postgres"
	testserver "github.com/malonaz/core/go/postgres/test_server"
	"github.com/malonaz/core/go/uuid"
)

const diffMigrationsDirectory = "go/diff/migrations"

var testPostgresClient *postgres.Client

func TestMain(m *testing.M) {
	testserver.RunWithPostgres(context.Background(), m, slog.Default(), &testPostgresClient, nil, "", os.ReadFile, diffMigrationsDirectory)
}

func newTestService(t *testing.T) (*Service, *store.Store, string) {
	t.Helper()
	diffStore := store.New(testPostgresClient)
	service, err := New(&Opts{}, diffStore)
	require.NoError(t, err)
	cleanup, err := service.Start(context.Background(), nil)
	require.NoError(t, err)
	t.Cleanup(cleanup)

	organization := "organizations/test-" + uuid.MustNewV7().String()
	return service, diffStore, organization
}

func createTestDiff(t *testing.T, service *Service, organization, title string) *diffpb.Diff {
	t.Helper()
	createDiffRequest := &pb.CreateDiffRequest{
		Parent: organization,
		Diff: &diffpb.Diff{
			Title:      title,
			Repository: "malonaz/core",
			Branch:     "test-branch",
			BaseRef:    "origin/master",
		},
	}
	diff, err := service.CreateDiff(context.Background(), createDiffRequest)
	require.NoError(t, err)
	return diff
}

func insertTestRevision(t *testing.T, diffStore *store.Store, diffName string) *diffpb.Revision {
	t.Helper()
	diffRn, err := diffpb.ParseDiffRn(diffName)
	require.NoError(t, err)
	inserted, err := diffStore.InsertRevision(
		context.Background(),
		diffRn.Organization,
		diffRn.Diff,
		uuid.MustNewV7().String(),
		func(number int32) (*model.Revision, error) {
			revision := &diffpb.Revision{
				Name:       diffRn.RevisionRn(strconv.Itoa(int(number))).String(),
				CreateTime: timestamppb.Now(),
				Number:     number,
				BaseSha:    "aaaaaaa",
				HeadSha:    "bbbbbbb",
			}
			return model.RevisionFromPb(revision)
		},
	)
	require.NoError(t, err)
	revision, err := inserted.ToPb()
	require.NoError(t, err)
	return revision
}

func TestComment_ProtovalidateInvariants(t *testing.T) {
	baseRevision := "organizations/org/diffs/diff-1/revisions/1"
	validInline := &diffpb.Comment{
		Revision:  baseRevision,
		Path:      "go/diff/comment.go",
		Side:      diffpb.CommentSide_COMMENT_SIDE_ADDITIONS,
		Line:      42,
		StartLine: 40,
		Body:      "Consider extracting this helper.",
	}
	require.NoError(t, protovalidate.Validate(validInline))

	validFile := &diffpb.Comment{
		Revision: baseRevision,
		Path:     "go/diff/comment.go",
		Body:     "File-level note.",
	}
	require.NoError(t, protovalidate.Validate(validFile))

	validDiff := &diffpb.Comment{
		Revision: baseRevision,
		Body:     "Diff-level note.",
	}
	require.NoError(t, protovalidate.Validate(validDiff))

	validReply := &diffpb.Comment{
		Revision:      baseRevision,
		ParentComment: "organizations/org/diffs/diff-1/comments/root-1",
		Body:          "Done!",
		State:         diffpb.CommentState_COMMENT_STATE_OPEN,
	}
	require.NoError(t, protovalidate.Validate(validReply))

	cases := []struct {
		name    string
		comment *diffpb.Comment
	}{
		{
			name: "line without path",
			comment: &diffpb.Comment{
				Revision: baseRevision,
				Side:     diffpb.CommentSide_COMMENT_SIDE_ADDITIONS,
				Line:     10,
				Body:     "missing path",
			},
		},
		{
			name: "line without side",
			comment: &diffpb.Comment{
				Revision: baseRevision,
				Path:     "foo.go",
				Line:     10,
				Body:     "missing side",
			},
		},
		{
			name: "side without line",
			comment: &diffpb.Comment{
				Revision: baseRevision,
				Path:     "foo.go",
				Side:     diffpb.CommentSide_COMMENT_SIDE_DELETIONS,
				Body:     "missing line",
			},
		},
		{
			name: "start_line greater than line",
			comment: &diffpb.Comment{
				Revision:  baseRevision,
				Path:      "foo.go",
				Side:      diffpb.CommentSide_COMMENT_SIDE_ADDITIONS,
				Line:      10,
				StartLine: 15,
				Body:      "invalid range",
			},
		},
		{
			name: "reply with path",
			comment: &diffpb.Comment{
				Revision:      baseRevision,
				ParentComment: "organizations/org/diffs/diff-1/comments/root-1",
				Path:          "foo.go",
				Body:          "reply should not set path",
			},
		},
		{
			name: "reply with patch_kind",
			comment: &diffpb.Comment{
				Revision:      baseRevision,
				ParentComment: "organizations/org/diffs/diff-1/comments/root-1",
				PatchKind:     diffpb.PatchKind_PATCH_KIND_FULL,
				Body:          "reply should not set patch_kind",
			},
		},
		{
			name: "reply created resolved",
			comment: &diffpb.Comment{
				Revision:      baseRevision,
				ParentComment: "organizations/org/diffs/diff-1/comments/root-1",
				State:         diffpb.CommentState_COMMENT_STATE_RESOLVED,
				Body:          "reply cannot be resolved",
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			require.Error(t, protovalidate.Validate(testCase.comment))
		})
	}
}

func TestComment_CRUDAndInvariants(t *testing.T) {
	ctx := context.Background()
	service, diffStore, organization := newTestService(t)

	diff1 := createTestDiff(t, service, organization, "First diff")
	rev1 := insertTestRevision(t, diffStore, diff1.GetName())
	diff2 := createTestDiff(t, service, organization, "Second diff")
	rev2 := insertTestRevision(t, diffStore, diff2.GetName())

	// Inline comment defaults state=OPEN and patch_kind=FULL.
	createInlineRequest := &pb.CreateCommentRequest{
		Parent: diff1.GetName(),
		Comment: &diffpb.Comment{
			Revision:  rev1.GetName(),
			Path:      "go/diff/comment.go",
			Side:      diffpb.CommentSide_COMMENT_SIDE_ADDITIONS,
			Line:      42,
			StartLine: 40,
			Author:    "organizations/hearth/users/jackscott",
			Body:      "Nit: simplify this check.",
		},
	}
	inlineComment, err := service.CreateComment(ctx, createInlineRequest)
	require.NoError(t, err)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_OPEN, inlineComment.GetState())
	require.Equal(t, diffpb.PatchKind_PATCH_KIND_FULL, inlineComment.GetPatchKind())
	require.Equal(t, int32(42), inlineComment.GetLine())
	require.Equal(t, int32(40), inlineComment.GetStartLine())

	// File-level draft comment.
	createDraftRequest := &pb.CreateCommentRequest{
		Parent: diff1.GetName(),
		Comment: &diffpb.Comment{
			Revision: rev1.GetName(),
			Path:     "go/diff/review.go",
			Body:     "Draft suggestion for review.go",
			State:    diffpb.CommentState_COMMENT_STATE_DRAFT,
		},
	}
	draftComment, err := service.CreateComment(ctx, createDraftRequest)
	require.NoError(t, err)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_DRAFT, draftComment.GetState())
	require.Equal(t, diffpb.PatchKind_PATCH_KIND_FULL, draftComment.GetPatchKind())

	// Diff-level comment.
	createDiffCommentRequest := &pb.CreateCommentRequest{
		Parent: diff1.GetName(),
		Comment: &diffpb.Comment{
			Revision:  rev1.GetName(),
			PatchKind: diffpb.PatchKind_PATCH_KIND_INCREMENTAL,
			Body:      "Overall looks great!",
		},
	}
	diffComment, err := service.CreateComment(ctx, createDiffCommentRequest)
	require.NoError(t, err)
	require.Equal(t, diffpb.PatchKind_PATCH_KIND_INCREMENTAL, diffComment.GetPatchKind())

	// 1-level reply does not default patch_kind.
	createReplyRequest := &pb.CreateCommentRequest{
		Parent: diff1.GetName(),
		Comment: &diffpb.Comment{
			Revision:      rev1.GetName(),
			ParentComment: inlineComment.GetName(),
			Body:          "Good catch, fixed!",
		},
	}
	replyComment, err := service.CreateComment(ctx, createReplyRequest)
	require.NoError(t, err)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_OPEN, replyComment.GetState())
	require.Equal(t, diffpb.PatchKind_PATCH_KIND_UNSPECIFIED, replyComment.GetPatchKind())

	// Reply to a reply must fail with InvalidArgument.
	createNestedReplyRequest := &pb.CreateCommentRequest{
		Parent: diff1.GetName(),
		Comment: &diffpb.Comment{
			Revision:      rev1.GetName(),
			ParentComment: replyComment.GetName(),
			Body:          "Nested reply not allowed",
		},
	}
	_, err = service.CreateComment(ctx, createNestedReplyRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	// Revision from another diff must fail with InvalidArgument.
	crossDiffRevRequest := &pb.CreateCommentRequest{
		Parent: diff1.GetName(),
		Comment: &diffpb.Comment{
			Revision: rev2.GetName(),
			Body:     "Wrong diff revision",
		},
	}
	_, err = service.CreateComment(ctx, crossDiffRevRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	// Nonexistent revision must fail with NotFound.
	missingRevRequest := &pb.CreateCommentRequest{
		Parent: diff1.GetName(),
		Comment: &diffpb.Comment{
			Revision: diff1.GetName() + "/revisions/999",
			Body:     "Missing revision",
		},
	}
	_, err = service.CreateComment(ctx, missingRevRequest)
	require.True(t, status.HasCode(err, codes.NotFound), "expected NotFound, got %v", err)

	// Parent comment from another diff must fail with InvalidArgument.
	otherDiffCommentRequest := &pb.CreateCommentRequest{
		Parent: diff2.GetName(),
		Comment: &diffpb.Comment{
			Revision: rev2.GetName(),
			Body:     "Diff 2 root",
		},
	}
	otherDiffComment, err := service.CreateComment(ctx, otherDiffCommentRequest)
	require.NoError(t, err)
	crossDiffParentRequest := &pb.CreateCommentRequest{
		Parent: diff1.GetName(),
		Comment: &diffpb.Comment{
			Revision:      rev1.GetName(),
			ParentComment: otherDiffComment.GetName(),
			Body:          "Cross-diff parent",
		},
	}
	_, err = service.CreateComment(ctx, crossDiffParentRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	// UpdateComment: DRAFT -> OPEN -> RESOLVED.
	updateDraftRequest := &pb.UpdateCommentRequest{
		Comment: &diffpb.Comment{
			Name:   draftComment.GetName(),
			Body:   "Edited and accepted comment",
			State:  diffpb.CommentState_COMMENT_STATE_OPEN,
			Labels: map[string]string{"severity": "nit"},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"body", "state", "labels"}},
	}
	openedComment, err := service.UpdateComment(ctx, updateDraftRequest)
	require.NoError(t, err)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_OPEN, openedComment.GetState())
	require.Equal(t, "Edited and accepted comment", openedComment.GetBody())
	require.Equal(t, "nit", openedComment.GetLabels()["severity"])

	resolveRootRequest := &pb.UpdateCommentRequest{
		Comment: &diffpb.Comment{
			Name:  openedComment.GetName(),
			State: diffpb.CommentState_COMMENT_STATE_RESOLVED,
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	}
	resolvedComment, err := service.UpdateComment(ctx, resolveRootRequest)
	require.NoError(t, err)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_RESOLVED, resolvedComment.GetState())

	// UpdateComment: rejecting RESOLVED on a reply.
	resolveReplyRequest := &pb.UpdateCommentRequest{
		Comment: &diffpb.Comment{
			Name:  replyComment.GetName(),
			State: diffpb.CommentState_COMMENT_STATE_RESOLVED,
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	}
	_, err = service.UpdateComment(ctx, resolveReplyRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	// UpdateComment: rejecting UNSPECIFIED state.
	unsetStateRequest := &pb.UpdateCommentRequest{
		Comment: &diffpb.Comment{
			Name:  inlineComment.GetName(),
			State: diffpb.CommentState_COMMENT_STATE_UNSPECIFIED,
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	}
	_, err = service.UpdateComment(ctx, unsetStateRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	// BatchCreateComments inheriting batch parent.
	batchRequest := &pb.BatchCreateCommentsRequest{
		Parent: diff1.GetName(),
		Requests: []*pb.CreateCommentRequest{
			{
				Comment: &diffpb.Comment{
					Revision: rev1.GetName(),
					Path:     "a.go",
					Side:     diffpb.CommentSide_COMMENT_SIDE_ADDITIONS,
					Line:     5,
					Body:     "Draft 1",
					State:    diffpb.CommentState_COMMENT_STATE_DRAFT,
				},
			},
			{
				Comment: &diffpb.Comment{
					Revision: rev1.GetName(),
					Path:     "b.go",
					Side:     diffpb.CommentSide_COMMENT_SIDE_DELETIONS,
					Line:     12,
					Body:     "Draft 2",
					State:    diffpb.CommentState_COMMENT_STATE_DRAFT,
				},
			},
		},
	}
	batchResponse, err := service.BatchCreateComments(ctx, batchRequest)
	require.NoError(t, err)
	require.Len(t, batchResponse.GetComments(), 2)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_DRAFT, batchResponse.GetComments()[0].GetState())
	require.Equal(t, diffpb.PatchKind_PATCH_KIND_FULL, batchResponse.GetComments()[0].GetPatchKind())

	// GetComment & ListComments & DeleteComment.
	getCommentRequest := &pb.GetCommentRequest{Name: inlineComment.GetName()}
	fetchedComment, err := service.GetComment(ctx, getCommentRequest)
	require.NoError(t, err)
	require.Equal(t, inlineComment.GetName(), fetchedComment.GetName())

	listCommentsRequest := &pb.ListCommentsRequest{Parent: diff1.GetName()}
	listResponse, err := service.ListComments(ctx, listCommentsRequest)
	require.NoError(t, err)
	// inlineComment, resolvedComment, diffComment, replyComment, 2 batch drafts = 6
	require.Len(t, listResponse.GetComments(), 6)

	deleteCommentRequest := &pb.DeleteCommentRequest{Name: batchResponse.GetComments()[1].GetName()}
	_, err = service.DeleteComment(ctx, deleteCommentRequest)
	require.NoError(t, err)

	// Check Diff read-time comment counts:
	// Remaining on diff1:
	// - inlineComment (OPEN, root)
	// - diffComment (OPEN, root)
	// - resolvedComment (RESOLVED, root)
	// - replyComment (OPEN, reply)
	// - batchResponse[0] (DRAFT, root)
	// => open_comment_count = 2 (root OPEN only), draft_comment_count = 1, comment_count = 5.
	getDiffRequest := &pb.GetDiffRequest{Name: diff1.GetName()}
	fetchedDiff, err := service.GetDiff(ctx, getDiffRequest)
	require.NoError(t, err)
	require.Equal(t, int64(2), fetchedDiff.GetOpenCommentCount())
	require.Equal(t, int64(1), fetchedDiff.GetDraftCommentCount())
	require.Equal(t, int64(5), fetchedDiff.GetCommentCount())
}

func TestReview_SequentialHistoryAndDiffJoins(t *testing.T) {
	ctx := context.Background()
	service, diffStore, organization := newTestService(t)

	diff1 := createTestDiff(t, service, organization, "Reviewed diff")
	rev1 := insertTestRevision(t, diffStore, diff1.GetName())
	rev2 := insertTestRevision(t, diffStore, diff1.GetName())
	diff2 := createTestDiff(t, service, organization, "Other diff")
	otherRev := insertTestRevision(t, diffStore, diff2.GetName())

	// Fresh diff has no review join values.
	getDiffRequest := &pb.GetDiffRequest{Name: diff1.GetName()}
	freshDiff, err := service.GetDiff(ctx, getDiffRequest)
	require.NoError(t, err)
	require.Empty(t, freshDiff.GetLatestReview())
	require.Equal(t, diffpb.ReviewVerdict_REVIEW_VERDICT_UNSPECIFIED, freshDiff.GetLatestVerdict())
	require.Empty(t, freshDiff.GetLatestReviewRevision())

	// validate_only previews number 1 without incrementing sequence.
	validateOnlyRequest := &pb.CreateReviewRequest{
		Parent:       diff1.GetName(),
		ValidateOnly: true,
		Review: &diffpb.Review{
			Revision: rev1.GetName(),
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_COMMENTED,
			Body:     "Preview only",
		},
	}
	preview, err := service.CreateReview(ctx, validateOnlyRequest)
	require.NoError(t, err)
	require.Equal(t, int32(1), preview.GetNumber())
	require.Equal(t, diff1.GetName()+"/reviews/1", preview.GetName())

	// Reject revision from another diff.
	wrongDiffRequest := &pb.CreateReviewRequest{
		Parent: diff1.GetName(),
		Review: &diffpb.Review{
			Revision: otherRev.GetName(),
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED,
		},
	}
	_, err = service.CreateReview(ctx, wrongDiffRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	// Reject missing revision.
	missingRevRequest := &pb.CreateReviewRequest{
		Parent: diff1.GetName(),
		Review: &diffpb.Review{
			Revision: diff1.GetName() + "/revisions/999",
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED,
		},
	}
	_, err = service.CreateReview(ctx, missingRevRequest)
	require.True(t, status.HasCode(err, codes.NotFound), "expected NotFound, got %v", err)

	// Review 1: CHANGES_REQUESTED on rev1 with idempotency request_id.
	requestID1 := uuid.MustNewV7().String()
	createReview1Request := &pb.CreateReviewRequest{
		Parent:    diff1.GetName(),
		RequestId: requestID1,
		Review: &diffpb.Review{
			Revision: rev1.GetName(),
			Author:   "organizations/hearth/users/jackscott",
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_CHANGES_REQUESTED,
			Body:     "Please address the comments.",
		},
	}
	review1, err := service.CreateReview(ctx, createReview1Request)
	require.NoError(t, err)
	require.Equal(t, int32(1), review1.GetNumber())
	require.Equal(t, diff1.GetName()+"/reviews/1", review1.GetName())

	// Replaying same request_id returns review 1 without bumping sequence.
	review1Retry, err := service.CreateReview(ctx, createReview1Request)
	require.NoError(t, err)
	require.Equal(t, review1.GetName(), review1Retry.GetName())
	require.Equal(t, int32(1), review1Retry.GetNumber())

	// Comment linked to review 1 succeeds; comment linked to review on wrong diff fails.
	linkedCommentRequest := &pb.CreateCommentRequest{
		Parent: diff1.GetName(),
		Comment: &diffpb.Comment{
			Revision: rev1.GetName(),
			Review:   review1.GetName(),
			Body:     "Comment attached to review 1",
		},
	}
	linkedComment, err := service.CreateComment(ctx, linkedCommentRequest)
	require.NoError(t, err)
	require.Equal(t, review1.GetName(), linkedComment.GetReview())

	wrongReviewCommentRequest := &pb.CreateCommentRequest{
		Parent: diff2.GetName(),
		Comment: &diffpb.Comment{
			Revision: otherRev.GetName(),
			Review:   review1.GetName(),
			Body:     "Cross-diff review ref",
		},
	}
	_, err = service.CreateComment(ctx, wrongReviewCommentRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	// Review 2: APPROVED on rev2.
	createReview2Request := &pb.CreateReviewRequest{
		Parent: diff1.GetName(),
		Review: &diffpb.Review{
			Revision: rev2.GetName(),
			Author:   "organizations/hearth/users/jackscott",
			Verdict:  diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED,
			Body:     "LGTM!",
		},
	}
	review2, err := service.CreateReview(ctx, createReview2Request)
	require.NoError(t, err)
	require.Equal(t, int32(2), review2.GetNumber())
	require.Equal(t, diff1.GetName()+"/reviews/2", review2.GetName())

	// GetReview & ListReviews (default order: number desc).
	getReviewRequest := &pb.GetReviewRequest{Name: review2.GetName()}
	fetchedReview, err := service.GetReview(ctx, getReviewRequest)
	require.NoError(t, err)
	require.Equal(t, review2.GetName(), fetchedReview.GetName())
	require.Equal(t, diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED, fetchedReview.GetVerdict())

	listReviewsRequest := &pb.ListReviewsRequest{Parent: diff1.GetName()}
	listReviewsResponse, err := service.ListReviews(ctx, listReviewsRequest)
	require.NoError(t, err)
	require.Len(t, listReviewsResponse.GetReviews(), 2)
	require.Equal(t, int32(2), listReviewsResponse.GetReviews()[0].GetNumber())
	require.Equal(t, int32(1), listReviewsResponse.GetReviews()[1].GetNumber())

	// Diff read-time joins reflect review 2.
	reviewedDiff, err := service.GetDiff(ctx, getDiffRequest)
	require.NoError(t, err)
	require.Equal(t, review2.GetName(), reviewedDiff.GetLatestReview())
	require.Equal(t, diffpb.ReviewVerdict_REVIEW_VERDICT_APPROVED, reviewedDiff.GetLatestVerdict())
	require.Equal(t, rev2.GetName(), reviewedDiff.GetLatestReviewRevision())
}
