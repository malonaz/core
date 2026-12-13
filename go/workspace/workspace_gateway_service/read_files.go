package workspace_gateway_service

import (
	"context"

	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// ReadFiles implements the interface.
func (s *Service) ReadFiles(ctx context.Context, request *pb.ReadFilesRequest) (*pb.ReadFilesResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to read in").Err()
	}
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()
	readFilesRequest := &workspaceservicepb.ReadFilesRequest{
		Files:    request.GetFiles(),
		MaxBytes: request.GetMaxBytes(),
	}
	readFilesResponse, err := session.client.ReadFiles(ctx, readFilesRequest)
	if err != nil {
		return nil, err
	}
	return &pb.ReadFilesResponse{Results: readFilesResponse.GetResults()}, nil
}
