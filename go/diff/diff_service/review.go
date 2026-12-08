package diff_service

import (
	"context"
	"errors"
	"strconv"

	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/diff/model"
	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

// CreateReview records the next numbered review (1, 2, 3...) for a diff after
// validating that `review.revision` belongs to the same diff and exists.
func (s *Service) CreateReview(ctx context.Context, request *pb.CreateReviewRequest) (*diffpb.Review, error) {
	if resourcename.ContainsWildcard(request.GetParent()) {
		return nil, status.Errorf(codes.InvalidArgument, "parent cannot contain wildcard").Err()
	}
	diffRn, err := diffpb.ParseDiffRn(request.GetParent())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}

	input := request.GetReview()
	if input == nil {
		return nil, status.Errorf(codes.InvalidArgument, "review is required").Err()
	}
	if input.GetVerdict() == diffpb.ReviewVerdict_REVIEW_VERDICT_UNSPECIFIED {
		return nil, status.Errorf(codes.InvalidArgument, "review.verdict is required").Err()
	}

	revisionName := input.GetRevision()
	if resourcename.ContainsWildcard(revisionName) {
		return nil, status.Errorf(codes.InvalidArgument, "revision cannot contain wildcard").Err()
	}
	revisionRn, err := diffpb.ParseRevisionRn(revisionName)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing revision: %v", err).Err()
	}
	if revisionRn.Organization != diffRn.Organization || revisionRn.Diff != diffRn.Diff {
		return nil, status.Errorf(codes.InvalidArgument, "revision %q does not belong to diff %q", revisionName, request.GetParent()).Err()
	}
	if _, err := s.diffPostgresStore.GetRevision(ctx, revisionRn.Organization, revisionRn.Diff, revisionRn.Revision); err != nil {
		if errors.Is(err, model.ErrRevisionNotExist) {
			return nil, status.Errorf(codes.NotFound, "revision %q does not exist", revisionName).Err()
		}
		return nil, status.FromError(err, "getting revision").Err()
	}

	now := timestamppb.Now()
	buildReview := func(number int32) *diffpb.Review {
		return &diffpb.Review{
			Name:       diffRn.ReviewRn(strconv.Itoa(int(number))).String(),
			CreateTime: now,
			Number:     number,
			Revision:   revisionName,
			Author:     input.GetAuthor(),
			Verdict:    input.GetVerdict(),
			Body:       input.GetBody(),
		}
	}

	if request.GetValidateOnly() {
		nextNumber, err := s.diffPostgresStore.PeekReviewNumber(ctx, diffRn.Organization, diffRn.Diff)
		if err != nil {
			if errors.Is(err, model.ErrDiffNotExist) {
				return nil, status.Errorf(codes.NotFound, "diff %q does not exist", request.GetParent()).Err()
			}
			return nil, status.FromError(err, "peeking review number").Err()
		}
		return buildReview(nextNumber), nil
	}

	requestID := request.GetRequestId()
	if requestID == "" {
		requestID = uuid.MustNewV7().String()
	}

	prepareModel := func(number int32) (*model.Review, error) {
		reviewModel, err := model.ReviewFromPb(buildReview(number))
		if err != nil {
			return nil, status.Errorf(codes.Internal, "converting review from pb to model: %v", err).Err()
		}
		return reviewModel, nil
	}

	inserted, err := s.diffPostgresStore.InsertReview(
		ctx,
		diffRn.Organization,
		diffRn.Diff,
		requestID,
		prepareModel,
	)
	if err != nil {
		if errors.Is(err, model.ErrDiffNotExist) {
			return nil, status.Errorf(codes.NotFound, "diff %q does not exist", request.GetParent()).Err()
		}
		if errors.Is(err, model.ErrReviewAlreadyExists) {
			return nil, status.Errorf(codes.AlreadyExists, "review already exists").Err()
		}
		return nil, status.FromError(err, "inserting review").Err()
	}

	review, err := inserted.ToPb()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting review from model to pb: %v", err).Err()
	}
	return review, nil
}
