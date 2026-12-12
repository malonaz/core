package workspace_gateway_service

import (
	"context"

	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// ReadContext implements the interface.
func (s *Service) ReadContext(ctx context.Context, request *pb.ReadContextRequest) (*pb.ReadContextResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to read in").Err()
	}
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()
	readContextRequest := &workspaceservicepb.ReadContextRequest{Queries: request.GetQueries(), MaxBytes: request.GetMaxBytes()}
	response, err := session.client.ReadContext(ctx, readContextRequest)
	if err != nil {
		return nil, err
	}
	return &pb.ReadContextResponse{Results: response.GetResults()}, nil
}
