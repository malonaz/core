package diff_service

import (
	"context"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// CreateDiff creates a diff, defaulting state to DIFF_STATE_OPEN when unspecified.
func (s *Service) CreateDiff(ctx context.Context, request *pb.CreateDiffRequest) (*diffpb.Diff, error) {
	if diff := request.GetDiff(); diff != nil && diff.GetState() == diffpb.DiffState_DIFF_STATE_UNSPECIFIED {
		diff.State = diffpb.DiffState_DIFF_STATE_OPEN
	}
	return s.DiffServiceServer.CreateDiff(ctx, request)
}

// UpdateDiff updates a diff's mutable fields, refusing to unset state.
func (s *Service) UpdateDiff(ctx context.Context, request *pb.UpdateDiffRequest) (*diffpb.Diff, error) {
	if slices.Contains(request.GetUpdateMask().GetPaths(), "state") && request.GetDiff().GetState() == diffpb.DiffState_DIFF_STATE_UNSPECIFIED {
		return nil, status.Errorf(codes.InvalidArgument, "state cannot be DIFF_STATE_UNSPECIFIED").Err()
	}
	return s.DiffServiceServer.UpdateDiff(ctx, request)
}

// DeleteDiff deletes a diff with its revisions, patches, and checks. Refuses when
// comments or reviews exist unless force is set.
func (s *Service) DeleteDiff(ctx context.Context, request *pb.DeleteDiffRequest) (*emptypb.Empty, error) {
	if !request.GetForce() {
		getDiffRequest := &pb.GetDiffRequest{Name: request.GetName()}
		diff, err := s.GetDiff(ctx, getDiffRequest)
		switch {
		case status.HasCode(err, codes.NotFound):
			// Let the generated delete handle missing diffs and allow_missing.
		case err != nil:
			return nil, err
		case diff.GetCommentCount() > 0 || diff.GetLatestReview() != "":
			return nil, status.Errorf(codes.FailedPrecondition, "diff has comments or reviews: set force to delete them with it").Err()
		}
	}
	// Revisions and checks are child resources in codegen, so always pass force after our guard.
	request.Force = true
	return s.DiffServiceServer.DeleteDiff(ctx, request)
}
