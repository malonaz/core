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

// Dial implements the interface. Relays a bidirectional TCP stream to a loopback port inside the
// workspace's running pod while heartbeating the pod's last-active annotation.
func (s *Service) Dial(stream workspacegatewayservicepb.WorkspaceGatewayService_DialServer) error {
	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Errorf(codes.InvalidArgument, "missing initial open message").Err()
		}
		return status.FromError(err, "receiving open message").Err()
	}
	open := first.GetOpen()
	if open == nil {
		return status.Errorf(codes.InvalidArgument, "first message must be open").Err()
	}
	workspaceRn, err := pb.ParseWorkspaceRn(open.GetWorkspace())
	if err != nil || workspaceRn.ContainsWildcard() {
		return status.Errorf(codes.InvalidArgument, "invalid workspace name %q", open.GetWorkspace()).Err()
	}
	port := open.GetPort()
	if port == 0 || port > 65535 {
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

	podStream, err := session.client.Dial(podCtx)
	if err != nil {
		return status.FromError(err, "opening pod dial stream").Err()
	}
	initialPodRequest := &workspaceservicepb.DialRequest{
		Payload: &workspaceservicepb.DialRequest_Open_{
			Open: &workspaceservicepb.DialRequest_Open{
				Port: port,
			},
		},
	}
	if err := podStream.Send(initialPodRequest); err != nil && !errors.Is(err, io.EOF) {
		return status.FromError(err, "sending dial request to pod").Err()
	}
	firstPodResponse, err := podStream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Errorf(codes.Unavailable, "pod closed dial stream before confirmation").Err()
		}
		return err
	}
	if err := stream.Send(&workspacegatewayservicepb.DialResponse{Data: firstPodResponse.GetData()}); err != nil {
		return status.FromError(err, "sending dial confirmation").Err()
	}

	return relayBidiStream(cancelPod, stream, podStream, toPodDialRequest, toGatewayDialResponse)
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

func toPodDialRequest(request *workspacegatewayservicepb.DialRequest) (*workspaceservicepb.DialRequest, error) {
	switch payload := request.GetPayload().(type) {
	case *workspacegatewayservicepb.DialRequest_Data:
		return &workspaceservicepb.DialRequest{
			Payload: &workspaceservicepb.DialRequest_Data{Data: payload.Data},
		}, nil
	case *workspacegatewayservicepb.DialRequest_HalfClose_:
		return &workspaceservicepb.DialRequest{
			Payload: &workspaceservicepb.DialRequest_HalfClose_{
				HalfClose: &workspaceservicepb.DialRequest_HalfClose{},
			},
		}, nil
	case *workspacegatewayservicepb.DialRequest_Open_:
		return nil, status.Errorf(codes.InvalidArgument, "unexpected open message after initial open").Err()
	default:
		return nil, status.Errorf(codes.InvalidArgument, "empty dial payload").Err()
	}
}

func toGatewayDialResponse(response *workspaceservicepb.DialResponse) (*workspacegatewayservicepb.DialResponse, error) {
	return &workspacegatewayservicepb.DialResponse{
		Data: response.GetData(),
	}, nil
}
