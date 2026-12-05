package diff_service

import (
	"context"
	"errors"
	"slices"

	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/malonaz/core/gengo/diff/model"
	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/nats"
)

// CreateComment creates a comment after validating same-diff references and applying defaults.
func (s *Service) CreateComment(ctx context.Context, request *pb.CreateCommentRequest) (*diffpb.Comment, error) {
	if err := s.prepareAndValidateComments(ctx, request.GetParent(), []*diffpb.Comment{request.GetComment()}); err != nil {
		return nil, err
	}
	return s.DiffServiceServer.CreateComment(ctx, request)
}

// BatchCreateComments validates all comments against the parent diff before creating them atomically.
func (s *Service) BatchCreateComments(ctx context.Context, request *pb.BatchCreateCommentsRequest) (*pb.BatchCreateCommentsResponse, error) {
	comments := make([]*diffpb.Comment, len(request.GetRequests()))
	for i, createRequest := range request.GetRequests() {
		if createRequest.GetParent() != "" && createRequest.GetParent() != request.GetParent() {
			return nil, status.Errorf(codes.InvalidArgument, "requests[%d].parent %q does not match parent %q", i, createRequest.GetParent(), request.GetParent()).Err()
		}
		comments[i] = createRequest.GetComment()
	}
	if err := s.prepareAndValidateComments(ctx, request.GetParent(), comments); err != nil {
		return nil, err
	}
	return s.DiffServiceServer.BatchCreateComments(ctx, request)
}

// UpdateComment updates a comment's mutable fields, refusing to unset state.
func (s *Service) UpdateComment(ctx context.Context, request *pb.UpdateCommentRequest) (*diffpb.Comment, error) {
	if slices.Contains(request.GetUpdateMask().GetPaths(), "state") && request.GetComment().GetState() == diffpb.CommentState_COMMENT_STATE_UNSPECIFIED {
		return nil, status.Errorf(codes.InvalidArgument, "state cannot be COMMENT_STATE_UNSPECIFIED").Err()
	}
	return s.DiffServiceServer.UpdateComment(ctx, request)
}

// DeleteComment deletes a comment. Root comments with replies fail with FAILED_PRECONDITION
// unless force is set, in which case replies cascade atomically.
func (s *Service) DeleteComment(ctx context.Context, request *pb.DeleteCommentRequest) (*emptypb.Empty, error) {
	if resourcename.ContainsWildcard(request.GetName()) {
		return nil, status.Errorf(codes.InvalidArgument, "cannot use wildcard").Err()
	}
	organizationID, diffID, commentID, err := model.ParseCommentName(request.GetName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing name: %v", err).Err()
	}

	if !request.GetForce() {
		replyCount, err := s.diffPostgresStore.CountCommentReplies(ctx, request.GetName())
		if err != nil {
			return nil, status.FromError(err, "counting comment replies").Err()
		}
		if replyCount > 0 {
			return nil, status.Errorf(codes.FailedPrecondition, "comment has %d replies: set force to delete them with it", replyCount).Err()
		}
		return s.DiffServiceServer.DeleteComment(ctx, request)
	}

	_, err = s.diffPostgresStore.DeleteCommentWithReplies(
		ctx,
		organizationID,
		diffID,
		commentID,
		request.GetName(),
		request.GetEtag(),
		commentDeletedJournal,
	)
	if err != nil {
		if errors.Is(err, model.ErrCommentNotExist) {
			if request.GetAllowMissing() {
				return &emptypb.Empty{}, nil
			}
			return nil, status.Errorf(codes.NotFound, "comment does not exist").Err()
		}
		if errors.Is(err, model.ErrCommentETagChanged) {
			return nil, status.Errorf(codes.Aborted, "ETag changed").Err()
		}
		return nil, status.FromError(err, "deleting comment").Err()
	}
	return &emptypb.Empty{}, nil
}

func (s *Service) prepareAndValidateComments(ctx context.Context, parent string, comments []*diffpb.Comment) error {
	if resourcename.ContainsWildcard(parent) {
		return status.Errorf(codes.InvalidArgument, "parent cannot contain wildcard").Err()
	}
	organizationID, diffID, err := model.ParseDiffName(parent)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}

	revisionIDSet := make(map[string]struct{})
	parentCommentIDSet := make(map[string]struct{})
	reviewIDSet := make(map[string]struct{})

	for _, comment := range comments {
		if comment == nil {
			continue
		}
		if comment.GetState() == diffpb.CommentState_COMMENT_STATE_UNSPECIFIED {
			comment.State = diffpb.CommentState_COMMENT_STATE_OPEN
		}
		if comment.GetParentComment() == "" && comment.GetPatchKind() == diffpb.PatchKind_PATCH_KIND_UNSPECIFIED {
			comment.PatchKind = diffpb.PatchKind_PATCH_KIND_FULL
		}

		revOrgID, revDiffID, revID, err := model.ParseRevisionName(comment.GetRevision())
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "parsing revision: %v", err).Err()
		}
		if revOrgID != organizationID || revDiffID != diffID {
			return status.Errorf(codes.InvalidArgument, "revision %q does not belong to diff %q", comment.GetRevision(), parent).Err()
		}
		revisionIDSet[revID] = struct{}{}

		if parentComment := comment.GetParentComment(); parentComment != "" {
			parentOrgID, parentDiffID, parentCommentID, err := model.ParseCommentName(parentComment)
			if err != nil {
				return status.Errorf(codes.InvalidArgument, "parsing parent_comment: %v", err).Err()
			}
			if parentOrgID != organizationID || parentDiffID != diffID {
				return status.Errorf(codes.InvalidArgument, "parent_comment %q does not belong to diff %q", parentComment, parent).Err()
			}
			parentCommentIDSet[parentCommentID] = struct{}{}
		}

		if review := comment.GetReview(); review != "" {
			reviewOrgID, reviewDiffID, reviewID, err := model.ParseReviewName(review)
			if err != nil {
				return status.Errorf(codes.InvalidArgument, "parsing review: %v", err).Err()
			}
			if reviewOrgID != organizationID || reviewDiffID != diffID {
				return status.Errorf(codes.InvalidArgument, "review %q does not belong to diff %q", review, parent).Err()
			}
			reviewIDSet[reviewID] = struct{}{}
		}
	}

	for revID := range revisionIDSet {
		if _, err := s.diffPostgresStore.GetRevision(ctx, organizationID, diffID, revID); err != nil {
			if errors.Is(err, model.ErrRevisionNotExist) {
				return status.Errorf(codes.NotFound, "revision %q does not exist under diff %q", revID, parent).Err()
			}
			return status.FromError(err, "getting revision").Err()
		}
	}

	for parentCommentID := range parentCommentIDSet {
		parentComment, err := s.diffPostgresStore.GetComment(ctx, organizationID, diffID, parentCommentID)
		if err != nil {
			if errors.Is(err, model.ErrCommentNotExist) {
				return status.Errorf(codes.NotFound, "parent_comment %q does not exist under diff %q", parentCommentID, parent).Err()
			}
			return status.FromError(err, "getting parent_comment").Err()
		}
		if parentComment.ParentComment != "" {
			return status.Errorf(codes.InvalidArgument, "parent_comment %q is itself a reply: threading is limited to one level", parentCommentID).Err()
		}
	}

	for reviewID := range reviewIDSet {
		if _, err := s.diffPostgresStore.GetReview(ctx, organizationID, diffID, reviewID); err != nil {
			if errors.Is(err, model.ErrReviewNotExist) {
				return status.Errorf(codes.NotFound, "review %q does not exist under diff %q", reviewID, parent).Err()
			}
			return status.FromError(err, "getting review").Err()
		}
	}
	return nil
}

func commentDeletedJournal(ctx context.Context, publisher nats.Publisher, rows []*model.Comment) error {
	for _, row := range rows {
		comment, err := row.ToPb()
		if err != nil {
			return status.Errorf(codes.Internal, "converting comment from model to pb: %v", err).Err()
		}
		if err := diffpb.GetCommentStream().GetDeletedSubject().Publish(ctx, publisher, comment); err != nil {
			return status.Errorf(codes.Internal, "journaling comment deleted event: %v", err).Err()
		}
	}
	return nil
}
