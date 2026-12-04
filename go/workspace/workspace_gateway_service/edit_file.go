package workspace_gateway_service

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"

	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// EditFile implements the interface. Unlike Exec it is a plain call: an edit is quick, and a lost one is safe to
// repeat as it fails once old_str is gone.
func (s *Service) EditFile(ctx context.Context, request *workspacegatewayservicepb.EditFileRequest) (*workspacegatewayservicepb.EditFileResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to edit in").Err()
	}
	workspacePod, err := s.runningPod(ctx, request.GetName())
	if err != nil {
		return nil, err
	}
	if workspacePod, err = s.pods.Touch(ctx, workspacePod, time.Now()); err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err).Err()
	}
	client, closeClient, err := s.dialExec(ctx, workspacePod)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reaching workspace: %v", err).Err()
	}
	defer closeClient()
	editFileRequest := &workspaceservicepb.EditFileRequest{
		Path:   request.GetPath(),
		OldStr: request.GetOldStr(),
		NewStr: request.GetNewStr(),
	}
	// The pod's error passes through as is: its message tells the model how to fix the edit.
	editFileResponse, err := client.EditFile(ctx, editFileRequest)
	if err != nil {
		return nil, err
	}
	return &workspacegatewayservicepb.EditFileResponse{
		StartLine: editFileResponse.GetStartLine(),
		Snippet:   editFileResponse.GetSnippet(),
	}, nil
}
