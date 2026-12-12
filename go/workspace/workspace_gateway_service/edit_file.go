package workspace_gateway_service

import (
	"context"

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
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()
	edits := make([]*workspaceservicepb.FileEdit, 0, len(request.GetEdits()))
	for _, edit := range request.GetEdits() {
		edits = append(edits, &workspaceservicepb.FileEdit{
			OldStr: edit.GetOldStr(),
			NewStr: edit.GetNewStr(),
		})
	}
	editFileRequest := &workspaceservicepb.EditFileRequest{
		Path:   request.GetPath(),
		OldStr: request.GetOldStr(),
		NewStr: request.GetNewStr(),
		Edits:  edits,
	}
	// The pod's error passes through as is: its message tells the model how to fix the edit.
	editFileResponse, err := session.client.EditFile(ctx, editFileRequest)
	if err != nil {
		return nil, err
	}
	results := make([]*workspacegatewayservicepb.EditFileResult, 0, len(editFileResponse.GetResults()))
	for _, result := range editFileResponse.GetResults() {
		results = append(results, &workspacegatewayservicepb.EditFileResult{
			StartLine: result.GetStartLine(),
			Snippet:   result.GetSnippet(),
		})
	}
	return &workspacegatewayservicepb.EditFileResponse{
		StartLine: editFileResponse.GetStartLine(),
		Snippet:   editFileResponse.GetSnippet(),
		Results:   results,
	}, nil
}
