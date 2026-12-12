package workspace_gateway_service

import (
	"context"

	"google.golang.org/grpc/codes"

	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// Edit implements the interface. Unlike Exec it is a plain call: an edit is quick, and a lost one is safe to
// repeat as it fails once old_str is gone.
func (s *Service) Edit(ctx context.Context, request *workspacegatewayservicepb.EditRequest) (*workspacegatewayservicepb.EditResponse, error) {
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
	editRequest := &workspaceservicepb.EditRequest{
		Path:   request.GetPath(),
		OldStr: request.GetOldStr(),
		NewStr: request.GetNewStr(),
		Edits:  edits,
	}
	// The pod's error passes through as is: its message tells the model how to fix the edit.
	editResponse, err := session.client.Edit(ctx, editRequest)
	if err != nil {
		return nil, err
	}
	results := make([]*workspacegatewayservicepb.EditResult, 0, len(editResponse.GetResults()))
	for _, result := range editResponse.GetResults() {
		results = append(results, &workspacegatewayservicepb.EditResult{
			StartLine: result.GetStartLine(),
			Snippet:   result.GetSnippet(),
		})
	}
	return &workspacegatewayservicepb.EditResponse{
		StartLine: editResponse.GetStartLine(),
		Snippet:   editResponse.GetSnippet(),
		Results:   results,
	}, nil
}
