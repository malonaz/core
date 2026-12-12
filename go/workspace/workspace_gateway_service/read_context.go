package workspace_gateway_service

import (
	"context"

	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// Read implements the interface.
func (s *Service) Read(ctx context.Context, request *pb.ReadRequest) (*pb.ReadResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to read in").Err()
	}
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()
	readRequest := &workspaceservicepb.ReadRequest{Queries: request.GetQueries(), MaxBytes: request.GetMaxBytes()}
	response, err := session.client.Read(ctx, readRequest)
	if err != nil {
		return nil, err
	}
	return &pb.ReadResponse{Results: response.GetResults()}, nil
}
