package diff_service

import (
	"context"
	"errors"
	"slices"

	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/gengo/diff/model"
	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// CreateComment creates a comment on a diff after applying defaults and validating
// cross-resource invariants (revision, parent_comment, review all belong to the same diff).
func (s *Service) CreateComment(ctx context.Context, request *pb.CreateCommentRequest) (*diffpb.Comment, error) {
	if request.GetParent() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "parent is required").Err()
	}
	if err := s.prepareAndValidateComment(ctx, request.GetParent(), request.GetComment()); err != nil {
		return nil, err
	}
	return s.DiffServiceServer.CreateComment(ctx, request)
}

// BatchCreateComments creates multiple comments atomically after applying defaults and
// validating cross-resource invariants on each comment.
func (s *Service) BatchCreateComments(ctx context.Context, request *pb.BatchCreateCommentsRequest) (*pb.BatchCreateCommentsResponse, error) {
	batchParent := request.GetParent()
	for index, subRequest := range request.GetRequests() {
		effectiveParent := subRequest.GetParent()
		if effectiveParent == "" {
			effectiveParent = batchParent
		}
		if effectiveParent == "" {
			return nil, status.Errorf(codes.InvalidArgument, "requests[%d].parent is required when batch parent is empty", index).Err()
		}
		if batchParent != "" && effectiveParent != batchParent {
			return nil, status.Errorf(codes.InvalidArgument, "requests[%d].parent %q does not match batch parent %q", index, effectiveParent, batchParent).Err()
		}
		if err := s.prepareAndValidateComment(ctx, effectiveParent, subRequest.GetComment()); err != nil {
			return nil, err
		}
	}
	return s.DiffServiceServer.BatchCreateComments(ctx, request)
}

// UpdateComment updates a comment's mutable fields, refusing to unset state or resolve replies.
func (s *Service) UpdateComment(ctx context.Context, request *pb.UpdateCommentRequest) (*diffpb.Comment, error) {
	if slices.Contains(request.GetUpdateMask().GetPaths(), "state") {
		state := request.GetComment().GetState()
		if state == diffpb.CommentState_COMMENT_STATE_UNSPECIFIED {
			return nil, status.Errorf(codes.InvalidArgument, "state cannot be COMMENT_STATE_UNSPECIFIED").Err()
		}
		if state == diffpb.CommentState_COMMENT_STATE_RESOLVED {
			commentName := request.GetComment().GetName()
			if resourcename.ContainsWildcard(commentName) {
				return nil, status.Errorf(codes.InvalidArgument, "comment.name cannot contain wildcard").Err()
			}
			commentRn, err := diffpb.ParseCommentRn(commentName)
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "parsing comment.name: %v", err).Err()
			}
			existing, err := s.diffPostgresStore.GetComment(ctx, commentRn.Organization, commentRn.Diff, commentRn.Comment)
			if err != nil {
				if errors.Is(err, model.ErrCommentNotExist) {
					return nil, status.Errorf(codes.NotFound, "comment %q does not exist", commentName).Err()
				}
				return nil, status.FromError(err, "getting comment").Err()
			}
			if existing.ParentComment != "" {
				return nil, status.Errorf(codes.InvalidArgument, "cannot set state to COMMENT_STATE_RESOLVED on a reply").Err()
			}
		}
	}
	return s.DiffServiceServer.UpdateComment(ctx, request)
}

func (s *Service) prepareAndValidateComment(ctx context.Context, parent string, comment *diffpb.Comment) error {
	if resourcename.ContainsWildcard(parent) {
		return status.Errorf(codes.InvalidArgument, "parent cannot contain wildcard").Err()
	}
	diffRn, err := diffpb.ParseDiffRn(parent)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	if comment == nil {
		return status.Errorf(codes.InvalidArgument, "comment is required").Err()
	}

	if comment.GetState() == diffpb.CommentState_COMMENT_STATE_UNSPECIFIED {
		comment.State = diffpb.CommentState_COMMENT_STATE_OPEN
	}
	if comment.GetParentComment() == "" && comment.GetPatchKind() == diffpb.PatchKind_PATCH_KIND_UNSPECIFIED {
		comment.PatchKind = diffpb.PatchKind_PATCH_KIND_FULL
	}

	revisionName := comment.GetRevision()
	if resourcename.ContainsWildcard(revisionName) {
		return status.Errorf(codes.InvalidArgument, "revision cannot contain wildcard").Err()
	}
	revisionRn, err := diffpb.ParseRevisionRn(revisionName)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "parsing revision: %v", err).Err()
	}
	if revisionRn.Organization != diffRn.Organization || revisionRn.Diff != diffRn.Diff {
		return status.Errorf(codes.InvalidArgument, "revision %q does not belong to diff %q", revisionName, parent).Err()
	}
	if _, err := s.diffPostgresStore.GetRevision(ctx, revisionRn.Organization, revisionRn.Diff, revisionRn.Revision); err != nil {
		if errors.Is(err, model.ErrRevisionNotExist) {
			return status.Errorf(codes.NotFound, "revision %q does not exist", revisionName).Err()
		}
		return status.FromError(err, "getting revision").Err()
	}

	if parentCommentName := comment.GetParentComment(); parentCommentName != "" {
		if resourcename.ContainsWildcard(parentCommentName) {
			return status.Errorf(codes.InvalidArgument, "parent_comment cannot contain wildcard").Err()
		}
		parentCommentRn, err := diffpb.ParseCommentRn(parentCommentName)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "parsing parent_comment: %v", err).Err()
		}
		if parentCommentRn.Organization != diffRn.Organization || parentCommentRn.Diff != diffRn.Diff {
			return status.Errorf(codes.InvalidArgument, "parent_comment %q does not belong to diff %q", parentCommentName, parent).Err()
		}
		parentRow, err := s.diffPostgresStore.GetComment(ctx, parentCommentRn.Organization, parentCommentRn.Diff, parentCommentRn.Comment)
		if err != nil {
			if errors.Is(err, model.ErrCommentNotExist) {
				return status.Errorf(codes.NotFound, "parent_comment %q does not exist", parentCommentName).Err()
			}
			return status.FromError(err, "getting parent_comment").Err()
		}
		if parentRow.ParentComment != "" {
			return status.Errorf(codes.InvalidArgument, "parent_comment %q is itself a reply; only 1-level replies are supported", parentCommentName).Err()
		}
	}

	if reviewName := comment.GetReview(); reviewName != "" {
		if resourcename.ContainsWildcard(reviewName) {
			return status.Errorf(codes.InvalidArgument, "review cannot contain wildcard").Err()
		}
		reviewRn, err := diffpb.ParseReviewRn(reviewName)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "parsing review: %v", err).Err()
		}
		if reviewRn.Organization != diffRn.Organization || reviewRn.Diff != diffRn.Diff {
			return status.Errorf(codes.InvalidArgument, "review %q does not belong to diff %q", reviewName, parent).Err()
		}
		if _, err := s.diffPostgresStore.GetReview(ctx, reviewRn.Organization, reviewRn.Diff, reviewRn.Review); err != nil {
			if errors.Is(err, model.ErrReviewNotExist) {
				return status.Errorf(codes.NotFound, "review %q does not exist", reviewName).Err()
			}
			return status.FromError(err, "getting review").Err()
		}
	}

	return nil
}
