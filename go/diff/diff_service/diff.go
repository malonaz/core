package diff_service

import (
	"context"
	"slices"

	"google.golang.org/grpc/codes"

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
