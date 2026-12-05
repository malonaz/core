package diff_service

import (
	"context"

	"buf.build/go/protovalidate"
	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const maxReportCheckAttempts = 5

var reportCheckUpdatePaths = []string{
	"display_name",
	"state",
	"summary",
	"url",
	"log_ref",
	"required",
	"external_id",
	"start_time",
	"end_time",
	"labels",
	"annotations",
}

// ReportCheck idempotently creates or updates a check by its stable check_id slug.
// When updating an existing check, update_mask limits which fields change (defaulting
// to all mutable fields when empty).
func (s *Service) ReportCheck(ctx context.Context, request *pb.ReportCheckRequest) (*diffpb.Check, error) {
	if resourcename.ContainsWildcard(request.GetParent()) {
		return nil, status.Errorf(codes.InvalidArgument, "parent cannot contain wildcard").Err()
	}
	revisionRn, err := diffpb.ParseRevisionRn(request.GetParent())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	checkName := revisionRn.CheckRn(request.GetCheckId()).String()

	updateMask := request.GetUpdateMask()
	if len(updateMask.GetPaths()) == 0 {
		updateMask = &fieldmaskpb.FieldMask{Paths: reportCheckUpdatePaths}
	}

	for attempt := 0; attempt < maxReportCheckAttempts; attempt++ {
		getCheckRequest := &pb.GetCheckRequest{Name: checkName}
		existing, err := s.GetCheck(ctx, getCheckRequest)
		if err == nil {
			updatedCheck := proto.CloneOf(request.GetCheck())
			updatedCheck.Name = checkName
			updatedCheck.Etag = existing.GetEtag()
			updateCheckRequest := &pb.UpdateCheckRequest{
				Check:      updatedCheck,
				UpdateMask: updateMask,
			}
			updated, updateErr := s.UpdateCheck(ctx, updateCheckRequest)
			if updateErr == nil {
				return updated, nil
			}
			if status.HasCode(updateErr, codes.Aborted, codes.NotFound) {
				continue
			}
			return nil, updateErr
		}
		if !status.HasCode(err, codes.NotFound) {
			return nil, err
		}

		createCheckRequest := &pb.CreateCheckRequest{
			Parent:  request.GetParent(),
			CheckId: request.GetCheckId(),
			Check:   proto.CloneOf(request.GetCheck()),
		}
		if validateErr := protovalidate.Validate(createCheckRequest); validateErr != nil {
			return nil, status.Errorf(codes.InvalidArgument, "validating check: %v", validateErr).Err()
		}
		created, createErr := s.CreateCheck(ctx, createCheckRequest)
		if createErr == nil {
			return created, nil
		}
		if status.HasCode(createErr, codes.AlreadyExists) {
			continue
		}
		return nil, createErr
	}
	return nil, status.Errorf(codes.Aborted, "concurrent updates to check %q exceeded retry limit", checkName).Err()
}
