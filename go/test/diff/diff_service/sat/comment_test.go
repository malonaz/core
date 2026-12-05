package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestComment_ThreadsDraftsAndCounts(t *testing.T) {
	t.Parallel()
	organization := newOrganization()
	diff := createDiff(t, organization, &diffpb.Diff{Title: "Comment lifecycle"})
	rev := createRevision(t, diff.GetName(), &diffpb.Revision{}, samplePatchRev1, "")
	reviewer := userOf(t, diff.GetName(), "jack") + "/agents/reviewer"

	// Inline multi-line comment defaults to OPEN and PATCH_KIND_FULL.
	inlineComment, err := diffServiceClient.CreateComment(ctx, &diffservicepb.CreateCommentRequest{
		Parent: diff.GetName(),
		Comment: &diffpb.Comment{
			Revision:  rev.GetName(),
			Path:      "main.go",
			Side:      diffpb.CommentSide_COMMENT_SIDE_ADDITIONS,
			StartLine: 1,
			Line:      4,
			Author:    reviewer,
			Body:      "Consider adding error handling here.",
		},
	})
	require.NoError(t, err)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_OPEN, inlineComment.GetState())
	require.Equal(t, diffpb.PatchKind_PATCH_KIND_FULL, inlineComment.GetPatchKind())

	// Reply to root comment inherits location (must have empty path/side/line/patch_kind).
	reply, err := diffServiceClient.CreateComment(ctx, &diffservicepb.CreateCommentRequest{
		Parent: diff.GetName(),
		Comment: &diffpb.Comment{
			Revision:      rev.GetName(),
			ParentComment: inlineComment.GetName(),
			Author:        userOf(t, diff.GetName(), "jack"),
			Body:          "Good catch, will fix in rev 2.",
		},
	})
	require.NoError(t, err)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_OPEN, reply.GetState())
	require.Equal(t, diffpb.PatchKind_PATCH_KIND_UNSPECIFIED, reply.GetPatchKind())

	// 2-level reply is rejected.
	_, err = diffServiceClient.CreateComment(ctx, &diffservicepb.CreateCommentRequest{
		Parent: diff.GetName(),
		Comment: &diffpb.Comment{
			Revision:      rev.GetName(),
			ParentComment: reply.GetName(),
			Body:          "Nested reply not allowed",
		},
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// BatchCreateComments for agent-drafted comments (file-level + diff-level).
	batchResponse, err := diffServiceClient.BatchCreateComments(ctx, &diffservicepb.BatchCreateCommentsRequest{
		Parent: diff.GetName(),
		Requests: []*diffservicepb.CreateCommentRequest{
			{
				Comment: &diffpb.Comment{
					Revision: rev.GetName(),
					Path:     "README.md",
					Author:   reviewer,
					Body:     "Draft file-level note",
					State:    diffpb.CommentState_COMMENT_STATE_DRAFT,
				},
			},
			{
				Comment: &diffpb.Comment{
					Revision: rev.GetName(),
					Author:   reviewer,
					Body:     "Draft diff-level note",
					State:    diffpb.CommentState_COMMENT_STATE_DRAFT,
				},
			},
		},
	})
	require.NoError(t, err)
	require.Len(t, batchResponse.GetComments(), 2)
	draft1 := batchResponse.GetComments()[0]
	draft2 := batchResponse.GetComments()[1]

	// Check Diff counts: 1 open root (reply doesn't count in open_comment_count), 2 drafts, 4 total.
	gotDiff := getDiff(t, diff.GetName())
	require.EqualValues(t, 1, gotDiff.GetOpenCommentCount())
	require.EqualValues(t, 2, gotDiff.GetDraftCommentCount())
	require.EqualValues(t, 4, gotDiff.GetCommentCount())

	// Accept draft1 (DRAFT -> OPEN) and resolve inlineComment (OPEN -> RESOLVED).
	accepted, err := diffServiceClient.UpdateComment(ctx, &diffservicepb.UpdateCommentRequest{
		Comment:    &diffpb.Comment{Name: draft1.GetName(), State: diffpb.CommentState_COMMENT_STATE_OPEN, Body: "Edited and accepted"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state", "body"}},
	})
	require.NoError(t, err)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_OPEN, accepted.GetState())
	require.Equal(t, "Edited and accepted", accepted.GetBody())

	resolved, err := diffServiceClient.UpdateComment(ctx, &diffservicepb.UpdateCommentRequest{
		Comment:    &diffpb.Comment{Name: inlineComment.GetName(), State: diffpb.CommentState_COMMENT_STATE_RESOLVED},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	})
	require.NoError(t, err)
	require.Equal(t, diffpb.CommentState_COMMENT_STATE_RESOLVED, resolved.GetState())

	// Resolving a reply is rejected by CEL.
	_, err = diffServiceClient.UpdateComment(ctx, &diffservicepb.UpdateCommentRequest{
		Comment:    &diffpb.Comment{Name: reply.GetName(), State: diffpb.CommentState_COMMENT_STATE_RESOLVED},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Counts after accepting draft1 and resolving inlineComment: 1 open root (draft1), 1 draft (draft2), 4 total.
	gotDiff = getDiff(t, diff.GetName())
	require.EqualValues(t, 1, gotDiff.GetOpenCommentCount())
	require.EqualValues(t, 1, gotDiff.GetDraftCommentCount())
	require.EqualValues(t, 4, gotDiff.GetCommentCount())

	// BatchGetComments & ListComments with wildcard diffs/-.
	batchGetComments, err := diffServiceClient.BatchGetComments(ctx, &diffservicepb.BatchGetCommentsRequest{
		Parent: diff.GetName(),
		Names:  []string{inlineComment.GetName(), draft2.GetName()},
	})
	require.NoError(t, err)
	require.Len(t, batchGetComments.GetComments(), 2)

	listComments, err := diffServiceClient.ListComments(ctx, &diffservicepb.ListCommentsRequest{
		Parent: organization + "/diffs/-",
		Filter: `state = COMMENT_STATE_DRAFT`,
	})
	require.NoError(t, err)
	require.Len(t, listComments.GetComments(), 1)
	require.Equal(t, draft2.GetName(), listComments.GetComments()[0].GetName())

	// Deleting root comment with replies fails without force.
	_, err = diffServiceClient.DeleteComment(ctx, &diffservicepb.DeleteCommentRequest{
		Name: inlineComment.GetName(),
	})
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	// Forced delete with stale etag fails with Aborted and preserves replies!
	_, err = diffServiceClient.DeleteComment(ctx, &diffservicepb.DeleteCommentRequest{
		Name:  inlineComment.GetName(),
		Etag:  "\"stale-etag\"",
		Force: true,
	})
	grpcrequire.Error(t, codes.Aborted, err)
	_, err = diffServiceClient.GetComment(ctx, &diffservicepb.GetCommentRequest{Name: reply.GetName()})
	require.NoError(t, err)

	// Forced delete with current etag deletes root and cascades reply.
	_, err = diffServiceClient.DeleteComment(ctx, &diffservicepb.DeleteCommentRequest{
		Name:  inlineComment.GetName(),
		Etag:  resolved.GetEtag(),
		Force: true,
	})
	require.NoError(t, err)

	_, err = diffServiceClient.GetComment(ctx, &diffservicepb.GetCommentRequest{Name: reply.GetName()})
	grpcrequire.Error(t, codes.NotFound, err)
	require.EqualValues(t, 2, getDiff(t, diff.GetName()).GetCommentCount())
}

func TestComment_ValidationInvariants(t *testing.T) {
	t.Parallel()
	organization := newOrganization()
	diffA := createDiff(t, organization, &diffpb.Diff{Title: "Diff A"})
	diffB := createDiff(t, organization, &diffpb.Diff{Title: "Diff B"})
	revA := createRevision(t, diffA.GetName(), &diffpb.Revision{}, samplePatchRev1, "")
	revB := createRevision(t, diffB.GetName(), &diffpb.Revision{}, samplePatchRev1, "")

	for _, tc := range []struct {
		name    string
		comment *diffpb.Comment
	}{
		{
			name: "LineWithoutSide",
			comment: &diffpb.Comment{
				Revision: revA.GetName(),
				Path:     "main.go",
				Line:     2,
				Body:     "missing side",
			},
		},
		{
			name: "SideWithoutLine",
			comment: &diffpb.Comment{
				Revision: revA.GetName(),
				Path:     "main.go",
				Side:     diffpb.CommentSide_COMMENT_SIDE_ADDITIONS,
				Body:     "missing line",
			},
		},
		{
			name: "StartLineGreaterThanLine",
			comment: &diffpb.Comment{
				Revision:  revA.GetName(),
				Path:      "main.go",
				Side:      diffpb.CommentSide_COMMENT_SIDE_ADDITIONS,
				StartLine: 5,
				Line:      3,
				Body:      "inverted range",
			},
		},
		{
			name: "CrossDiffRevision",
			comment: &diffpb.Comment{
				Revision: revB.GetName(),
				Body:     "wrong diff",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := diffServiceClient.CreateComment(ctx, &diffservicepb.CreateCommentRequest{
				Parent:  diffA.GetName(),
				Comment: tc.comment,
			})
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}
}
