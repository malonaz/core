package revocation_service

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/malonaz/core/genproto/authentication/revocation/revocation_service/v1"
	revocationpb "github.com/malonaz/core/genproto/authentication/revocation/v1"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/status"
)

// unlimitedSubjects is how many subjects a revocation may name whatever the others do, and whoever it leaves out: a full
// list must never keep someone's tokens, or everyone's, from being ended.
const unlimitedSubjects = 100

// CreateRevocation refuses what would end no token, or tokens not yet issued, and records who asked.
func (s *Service) CreateRevocation(ctx context.Context, request *pb.CreateRevocationRequest) (*revocationpb.Revocation, error) {
	session, err := authentication.GetSession(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting session: %v", err).Err()
	}
	revocation := request.GetRevocation()
	if _, ok := s.issuerIDSet[revocation.GetIssuer()]; !ok {
		return nil, status.Errorf(codes.InvalidArgument, "issuer %q is not configured", revocation.GetIssuer()).Err()
	}
	now := time.Now()
	if revocation.GetCutoffTime() == nil {
		revocation.CutoffTime = timestamppb.New(now)
	}
	if revocation.GetCutoffTime().AsTime().After(now) {
		return nil, status.Errorf(codes.InvalidArgument, "cutoff_time is in the future: tokens not yet issued would end too").Err()
	}
	if revocation.GetExpireTime() != nil && !revocation.GetExpireTime().AsTime().After(now) {
		return nil, status.Errorf(codes.InvalidArgument, "expire_time is past: no server would read the revocation").Err()
	}
	if err := s.checkSubjects(ctx, request, now); err != nil {
		return nil, err
	}
	revocation.Creator = session.GetPrincipal().GetSubject()
	if actor := session.GetActor().GetSubject(); actor != "" {
		revocation.Creator = actor
	}
	return s.RevocationServiceServer.CreateRevocation(ctx, request)
}

// checkSubjects bounds what every server holds in memory here, where the caller is told, never where a server reads it.
func (s *Service) checkSubjects(ctx context.Context, request *pb.CreateRevocationRequest, now time.Time) error {
	subjects := len(request.GetRevocation().GetSubjects())
	if subjects <= unlimitedSubjects {
		return nil
	}
	named := int64(subjects + len(request.GetRevocation().GetExcludedSubjects()))
	held, err := s.revocationPostgresStore.CountRevocationSubjects(ctx, now)
	if err != nil {
		return status.FromError(err, "counting the subjects named").Err()
	}
	if held+named <= s.opts.MaxSubjects {
		return nil
	}
	// A repeated request is answered with the revocation it made, which those held count already.
	if request.GetRequestId() != "" {
		repeated, err := s.revocationPostgresStore.HasRevocationRequest(ctx, request.GetRequestId())
		if err != nil {
			return status.FromError(err, "finding the request's revocation").Err()
		}
		if repeated {
			return nil
		}
	}
	return status.Errorf(codes.FailedPrecondition, "the revocations in force name %d subjects: %d more is over %d", held, named, s.opts.MaxSubjects).Err()
}
