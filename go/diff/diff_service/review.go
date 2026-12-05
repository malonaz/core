package diff_service

import (
	"context"
	"errors"
	"strconv"

	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/gengo/diff/model"
	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// CreateReview submits the diff's next numbered review on a revision belonging to the same diff.
func (s *Service) CreateReview(ctx context.Context, request *pb.CreateReviewRequest) (*diffpb.Review, error) {
	if resourcename.ContainsWildcard(request.GetParent()) {
		return nil, status.Errorf(codes.InvalidArgument, "parent cannot contain wildcard").Err()
	}
	organizationID, diffID, err := model.ParseDiffName(request.GetParent())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}

	revOrgID, revDiffID, revID, err := model.ParseRevisionName(request.GetReview().GetRevision())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing review.revision: %v", err).Err()
	}
	if revOrgID != organizationID || revDiffID != diffID {
		return nil, status.Errorf(codes.InvalidArgument, "review.revision %q does not belong to diff %q", request.GetReview().GetRevision(), request.GetParent()).Err()
	}
	if _, err := s.diffPostgresStore.GetRevision(ctx, revOrgID, revDiffID, revID); err != nil {
		if errors.Is(err, model.ErrRevisionNotExist) {
			return nil, status.Errorf(codes.NotFound, "review.revision %q does not exist", request.GetReview().GetRevision()).Err()
		}
		return nil, status.FromError(err, "getting review.revision").Err()
	}

	var number int64
	if request.GetValidateOnly() {
		number, err = s.diffPostgresStore.PeekReviewNumber(ctx, organizationID, diffID)
	} else {
		number, err = s.diffPostgresStore.ReserveReviewNumber(ctx, organizationID, diffID)
	}
	if err != nil {
		if errors.Is(err, model.ErrDiffNotExist) {
			return nil, status.Errorf(codes.NotFound, "diff %q does not exist", request.GetParent()).Err()
		}
		return nil, status.FromError(err, "reserving review number").Err()
	}

	request.ReviewId = strconv.FormatInt(number, 10)
	return s.DiffServiceServer.CreateReview(ctx, request)
}
