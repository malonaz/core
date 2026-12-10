package workspace_gateway_service

import (
	"context"
	"errors"
	"io"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
)

const podTerminalPrefix = "terminals/"

var listTerminalsPaginationParser = aip.MustNewPaginationRequestParser[*workspacegatewayservicepb.ListTerminalsRequest]()

// CreateTerminal implements the interface. Starts a stopped workspace lazily and stamps its
// last-active annotation.
func (s *Service) CreateTerminal(ctx context.Context, request *workspacegatewayservicepb.CreateTerminalRequest) (*pb.Terminal, error) {
	workspaceRn, err := pb.ParseWorkspaceRn(request.GetParent())
	if err != nil || workspaceRn.ContainsWildcard() {
		return nil, status.Errorf(codes.InvalidArgument, "invalid workspace parent %q", request.GetParent()).Err()
	}
	session, err := s.openPodSession(ctx, workspaceRn.String(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()

	createTerminalRequest := &workspaceservicepb.CreateTerminalRequest{
		Terminal:   request.GetTerminal(),
		TerminalId: request.GetTerminalId(),
	}
	terminal, err := session.client.CreateTerminal(ctx, createTerminalRequest)
	if err != nil {
		return nil, err
	}
	return rewriteTerminalName(workspaceRn, terminal), nil
}

// GetTerminal implements the interface. Never starts a stopped workspace; returns NOT_FOUND
// when the workspace is stopped or holds no such terminal.
func (s *Service) GetTerminal(ctx context.Context, request *workspacegatewayservicepb.GetTerminalRequest) (*pb.Terminal, error) {
	terminalRn, err := pb.ParseTerminalRn(request.GetName())
	if err != nil || terminalRn.ContainsWildcard() {
		return nil, status.Errorf(codes.InvalidArgument, "invalid terminal name %q", request.GetName()).Err()
	}
	session, err := s.openPodSession(ctx, terminalRn.WorkspaceRn().String(), podSessionOpts{})
	if err != nil {
		return nil, err
	}
	if session == nil {
		return nil, status.Errorf(codes.NotFound, "terminal %s does not exist", request.GetName()).Err()
	}
	defer session.close()

	getTerminalRequest := &workspaceservicepb.GetTerminalRequest{Name: podTerminalName(terminalRn.Terminal)}
	terminal, err := session.client.GetTerminal(ctx, getTerminalRequest)
	if err != nil {
		if status.HasCode(err, codes.NotFound) {
			return nil, status.Errorf(codes.NotFound, "terminal %s does not exist", request.GetName()).Err()
		}
		return nil, err
	}
	return rewriteTerminalName(terminalRn.WorkspaceRn(), terminal), nil
}

// ListTerminals implements the interface. Never starts a stopped workspace; returns an empty
// list when the workspace is stopped.
func (s *Service) ListTerminals(ctx context.Context, request *workspacegatewayservicepb.ListTerminalsRequest) (*workspacegatewayservicepb.ListTerminalsResponse, error) {
	workspaceRn, err := pb.ParseWorkspaceRn(request.GetParent())
	if err != nil || workspaceRn.ContainsWildcard() {
		return nil, status.Errorf(codes.InvalidArgument, "invalid workspace parent %q", request.GetParent()).Err()
	}
	paginatedRequest, err := listTerminalsPaginationParser.Parse(request)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid pagination: %v", err).Err()
	}
	session, err := s.openPodSession(ctx, workspaceRn.String(), podSessionOpts{})
	if err != nil {
		return nil, err
	}
	if session == nil {
		return &workspacegatewayservicepb.ListTerminalsResponse{}, nil
	}
	defer session.close()

	listTerminalsRequest := &workspaceservicepb.ListTerminalsRequest{}
	listTerminalsResponse, err := session.client.ListTerminals(ctx, listTerminalsRequest)
	if err != nil {
		return nil, err
	}
	allTerminals := listTerminalsResponse.GetTerminals()
	offset := int(paginatedRequest.GetOffset())
	if offset >= len(allTerminals) {
		return &workspacegatewayservicepb.ListTerminalsResponse{}, nil
	}
	remaining := allTerminals[offset:]
	pageSize := int(paginatedRequest.GetPageSize())
	nextPageToken := paginatedRequest.GetNextPageToken(len(remaining))
	page := remaining[:min(len(remaining), pageSize)]
	terminals := make([]*pb.Terminal, len(page))
	for i, terminal := range page {
		terminals[i] = rewriteTerminalName(workspaceRn, terminal)
	}
	return &workspacegatewayservicepb.ListTerminalsResponse{
		Terminals:     terminals,
		NextPageToken: nextPageToken,
	}, nil
}

// DeleteTerminal implements the interface. Never starts a stopped workspace.
func (s *Service) DeleteTerminal(ctx context.Context, request *workspacegatewayservicepb.DeleteTerminalRequest) (*emptypb.Empty, error) {
	terminalRn, err := pb.ParseTerminalRn(request.GetName())
	if err != nil || terminalRn.ContainsWildcard() {
		return nil, status.Errorf(codes.InvalidArgument, "invalid terminal name %q", request.GetName()).Err()
	}
	session, err := s.openPodSession(ctx, terminalRn.WorkspaceRn().String(), podSessionOpts{})
	if err != nil {
		if request.GetAllowMissing() && status.HasCode(err, codes.NotFound) {
			return &emptypb.Empty{}, nil
		}
		return nil, err
	}
	if session == nil {
		if request.GetAllowMissing() {
			return &emptypb.Empty{}, nil
		}
		return nil, status.Errorf(codes.NotFound, "terminal %s does not exist", request.GetName()).Err()
	}
	defer session.close()

	deleteTerminalRequest := &workspaceservicepb.DeleteTerminalRequest{
		Name:         podTerminalName(terminalRn.Terminal),
		AllowMissing: request.GetAllowMissing(),
	}
	response, err := session.client.DeleteTerminal(ctx, deleteTerminalRequest)
	if err != nil {
		if status.HasCode(err, codes.NotFound) {
			return nil, status.Errorf(codes.NotFound, "terminal %s does not exist", request.GetName()).Err()
		}
		return nil, err
	}
	return response, nil
}

// AttachTerminal implements the interface. Relays bidirectional I/O between the caller and the
// pod's WorkspaceService while heartbeating the pod's last-active annotation.
func (s *Service) AttachTerminal(stream workspacegatewayservicepb.WorkspaceGatewayService_AttachTerminalServer) error {
	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Errorf(codes.InvalidArgument, "missing initial attach message").Err()
		}
		return status.FromError(err, "receiving attach message").Err()
	}
	attach := first.GetAttach()
	if attach == nil {
		return status.Errorf(codes.InvalidArgument, "first message must be attach").Err()
	}
	terminalRn, err := pb.ParseTerminalRn(attach.GetName())
	if err != nil || terminalRn.ContainsWildcard() {
		return status.Errorf(codes.InvalidArgument, "invalid terminal name %q", attach.GetName()).Err()
	}

	session, err := s.openPodSession(stream.Context(), terminalRn.WorkspaceRn().String(), podSessionOpts{
		start:      false,
		touch:      true,
		keepActive: true,
	})
	if err != nil {
		return err
	}
	if session == nil {
		return status.Errorf(codes.NotFound, "terminal %s does not exist", attach.GetName()).Err()
	}
	defer session.close()

	podCtx, cancelPod := context.WithCancel(stream.Context())
	defer cancelPod()

	podStream, err := session.client.AttachTerminal(podCtx)
	if err != nil {
		return status.FromError(err, "opening pod terminal stream").Err()
	}
	initialPodRequest := &workspaceservicepb.AttachTerminalRequest{
		Payload: &workspaceservicepb.AttachTerminalRequest_Attach_{
			Attach: &workspaceservicepb.AttachTerminalRequest_Attach{
				Name: podTerminalName(terminalRn.Terminal),
				Size: attach.GetSize(),
			},
		},
	}
	if err := podStream.Send(initialPodRequest); err != nil {
		if errors.Is(err, io.EOF) {
			if _, recvErr := podStream.Recv(); recvErr != nil {
				if status.HasCode(recvErr, codes.NotFound) {
					return status.Errorf(codes.NotFound, "terminal %s does not exist", attach.GetName()).Err()
				}
				return recvErr
			}
		}
		return status.FromError(err, "sending attach request to pod").Err()
	}

	if err := relayBidiStream(cancelPod, stream, podStream, toPodAttachRequest, toGatewayAttachResponse); err != nil {
		if status.HasCode(err, codes.NotFound) {
			return status.Errorf(codes.NotFound, "terminal %s does not exist", attach.GetName()).Err()
		}
		return err
	}
	return nil
}

func toPodAttachRequest(request *workspacegatewayservicepb.AttachTerminalRequest) (*workspaceservicepb.AttachTerminalRequest, error) {
	switch payload := request.GetPayload().(type) {
	case *workspacegatewayservicepb.AttachTerminalRequest_Stdin:
		return &workspaceservicepb.AttachTerminalRequest{
			Payload: &workspaceservicepb.AttachTerminalRequest_Stdin{Stdin: payload.Stdin},
		}, nil
	case *workspacegatewayservicepb.AttachTerminalRequest_Resize:
		return &workspaceservicepb.AttachTerminalRequest{
			Payload: &workspaceservicepb.AttachTerminalRequest_Resize{Resize: payload.Resize},
		}, nil
	case *workspacegatewayservicepb.AttachTerminalRequest_Detach_:
		return &workspaceservicepb.AttachTerminalRequest{
			Payload: &workspaceservicepb.AttachTerminalRequest_Detach_{Detach: &workspaceservicepb.AttachTerminalRequest_Detach{}},
		}, nil
	case *workspacegatewayservicepb.AttachTerminalRequest_Attach_:
		return nil, status.Errorf(codes.InvalidArgument, "unexpected attach message after initial attach").Err()
	default:
		return nil, status.Errorf(codes.InvalidArgument, "empty attach terminal payload").Err()
	}
}

func toGatewayAttachResponse(response *workspaceservicepb.AttachTerminalResponse) (*workspacegatewayservicepb.AttachTerminalResponse, error) {
	switch payload := response.GetPayload().(type) {
	case *workspaceservicepb.AttachTerminalResponse_Replay:
		return &workspacegatewayservicepb.AttachTerminalResponse{
			Payload: &workspacegatewayservicepb.AttachTerminalResponse_Replay{Replay: payload.Replay},
		}, nil
	case *workspaceservicepb.AttachTerminalResponse_Stdout:
		return &workspacegatewayservicepb.AttachTerminalResponse{
			Payload: &workspacegatewayservicepb.AttachTerminalResponse_Stdout{Stdout: payload.Stdout},
		}, nil
	case *workspaceservicepb.AttachTerminalResponse_Exit:
		return &workspacegatewayservicepb.AttachTerminalResponse{
			Payload: &workspacegatewayservicepb.AttachTerminalResponse_Exit{Exit: payload.Exit},
		}, nil
	default:
		return nil, nil
	}
}

func podTerminalName(terminalID string) string {
	return podTerminalPrefix + terminalID
}

func rewriteTerminalName(workspaceRn *pb.WorkspaceRn, terminal *pb.Terminal) *pb.Terminal {
	rewritten := proto.CloneOf(terminal)
	terminalID := strings.TrimPrefix(terminal.GetName(), podTerminalPrefix)
	rewritten.Name = workspaceRn.TerminalRn(terminalID).String()
	return rewritten
}
