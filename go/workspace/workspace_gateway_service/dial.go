package workspace_gateway_service

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// DialPort implements the interface. Relays a bidirectional TCP stream to a loopback port inside the
// workspace's running pod while heartbeating the pod's last-active annotation.
func (s *Service) DialPort(stream workspacegatewayservicepb.WorkspaceGatewayService_DialPortServer) error {
	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Errorf(codes.InvalidArgument, "missing initial dial configuration").Err()
		}
		return status.FromError(err, "receiving dial configuration").Err()
	}
	configuration := first.GetConfiguration()
	if configuration == nil {
		return status.Errorf(codes.InvalidArgument, "first message must be configuration").Err()
	}
	workspaceRn, err := pb.ParseWorkspaceRn(configuration.GetName())
	if err != nil || workspaceRn.ContainsWildcard() {
		return status.Errorf(codes.InvalidArgument, "invalid workspace name %q", configuration.GetName()).Err()
	}
	port := configuration.GetPort()
	if port < 1 || port > 65535 {
		return status.Errorf(codes.InvalidArgument, "invalid port %d: must be between 1 and 65535", port).Err()
	}

	session, err := s.openPodSession(stream.Context(), workspaceRn.String(), podSessionOpts{
		start:      false,
		touch:      true,
		keepActive: true,
	})
	if err != nil {
		return err
	}
	if session == nil {
		return status.Errorf(codes.FailedPrecondition, "workspace %s is not running", workspaceRn.String()).Err()
	}
	defer session.close()

	podCtx, cancelPod := context.WithCancel(stream.Context())
	defer cancelPod()

	podStream, err := session.client.DialPort(podCtx)
	if err != nil {
		return status.FromError(err, "opening pod dial stream").Err()
	}
	initialPodRequest := &workspaceservicepb.DialPortRequest{
		Content: &workspaceservicepb.DialPortRequest_Configuration{
			Configuration: &workspaceservicepb.DialPortConfiguration{
				Port: port,
			},
		},
	}
	if err := podStream.Send(initialPodRequest); err != nil && !errors.Is(err, io.EOF) {
		return status.FromError(err, "sending dial configuration to pod").Err()
	}
	firstPodResponse, err := podStream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Errorf(codes.Unavailable, "pod closed dial stream before confirmation").Err()
		}
		return err
	}
	if err := stream.Send(&workspacegatewayservicepb.DialPortResponse{Data: firstPodResponse.GetData()}); err != nil {
		return status.FromError(err, "sending dial confirmation").Err()
	}

	return relayBidiStream(cancelPod, stream, podStream, toPodDialPortRequest, toGatewayDialPortResponse)
}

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

func toPodDialPortRequest(request *workspacegatewayservicepb.DialPortRequest) (*workspaceservicepb.DialPortRequest, error) {
	switch content := request.GetContent().(type) {
	case *workspacegatewayservicepb.DialPortRequest_Data:
		return &workspaceservicepb.DialPortRequest{
			Content: &workspaceservicepb.DialPortRequest_Data{Data: content.Data},
		}, nil
	case *workspacegatewayservicepb.DialPortRequest_Configuration:
		return nil, status.Errorf(codes.InvalidArgument, "unexpected configuration message after initial configuration").Err()
	default:
		return nil, status.Errorf(codes.InvalidArgument, "empty dial content").Err()
	}
}

func toGatewayDialPortResponse(response *workspaceservicepb.DialPortResponse) (*workspacegatewayservicepb.DialPortResponse, error) {
	return &workspacegatewayservicepb.DialPortResponse{
		Data: response.GetData(),
	}, nil
}
