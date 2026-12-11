package workspace_gateway_service

import (
	"context"

	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// ListListeningPorts implements the interface. Never starts a stopped workspace; returns an empty
// list when the workspace is stopped.
func (s *Service) ListListeningPorts(ctx context.Context, request *workspacegatewayservicepb.ListListeningPortsRequest) (*workspacegatewayservicepb.ListListeningPortsResponse, error) {
	workspaceRn, err := pb.ParseWorkspaceRn(request.GetParent())
	if err != nil || workspaceRn.ContainsWildcard() {
		return nil, status.Errorf(codes.InvalidArgument, "invalid workspace parent %q", request.GetParent()).Err()
	}
	session, err := s.openPodSession(ctx, workspaceRn.String(), podSessionOpts{})
	if err != nil {
		return nil, err
	}
	if session == nil {
		return &workspacegatewayservicepb.ListListeningPortsResponse{}, nil
	}
	defer session.close()

	listListeningPortsRequest := &workspaceservicepb.ListListeningPortsRequest{}
	listListeningPortsResponse, err := session.client.ListListeningPorts(ctx, listListeningPortsRequest)
	if err != nil {
		return nil, err
	}
	return &workspacegatewayservicepb.ListListeningPortsResponse{
		ListeningPorts: listListeningPortsResponse.GetListeningPorts(),
	}, nil
}
