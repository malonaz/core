package workspace_gateway_service

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
)

// NavigateBrowser implements the interface.
func (s *Service) NavigateBrowser(ctx context.Context, request *workspacegatewayservicepb.NavigateBrowserRequest) (*workspacegatewayservicepb.NavigateBrowserResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to browse in").Err()
	}
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()

	navigateBrowserRequest := &workspaceservicepb.NavigateBrowserRequest{
		Uri:      request.GetUri(),
		Viewport: request.GetViewport(),
	}
	navigateBrowserResponse, err := session.client.NavigateBrowser(ctx, navigateBrowserRequest)
	if err != nil {
		return nil, err
	}
	return &workspacegatewayservicepb.NavigateBrowserResponse{
		FinalUri:           navigateBrowserResponse.GetFinalUri(),
		StatusCode:         navigateBrowserResponse.GetStatusCode(),
		Title:              navigateBrowserResponse.GetTitle(),
		ConsoleErrorCount:  navigateBrowserResponse.GetConsoleErrorCount(),
		FailedRequestCount: navigateBrowserResponse.GetFailedRequestCount(),
	}, nil
}

// SnapshotBrowser implements the interface.
func (s *Service) SnapshotBrowser(ctx context.Context, request *workspacegatewayservicepb.SnapshotBrowserRequest) (*workspacegatewayservicepb.SnapshotBrowserResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to browse in").Err()
	}
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()

	snapshotBrowserRequest := &workspaceservicepb.SnapshotBrowserRequest{
		MaxBytes: request.GetMaxBytes(),
	}
	snapshotBrowserResponse, err := session.client.SnapshotBrowser(ctx, snapshotBrowserRequest)
	if err != nil {
		return nil, err
	}
	return &workspacegatewayservicepb.SnapshotBrowserResponse{
		Uri:       snapshotBrowserResponse.GetUri(),
		Title:     snapshotBrowserResponse.GetTitle(),
		Snapshot:  snapshotBrowserResponse.GetSnapshot(),
		NodeCount: snapshotBrowserResponse.GetNodeCount(),
		Truncated: snapshotBrowserResponse.GetTruncated(),
	}, nil
}

// ExecuteBrowserAction implements the interface.
func (s *Service) ExecuteBrowserAction(ctx context.Context, request *workspacegatewayservicepb.ExecuteBrowserActionRequest) (*workspacegatewayservicepb.ExecuteBrowserActionResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to browse in").Err()
	}
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()

	executeBrowserActionRequest := &workspaceservicepb.ExecuteBrowserActionRequest{
		Action: request.GetAction(),
	}
	executeBrowserActionResponse, err := session.client.ExecuteBrowserAction(ctx, executeBrowserActionRequest)
	if err != nil {
		return nil, err
	}
	return &workspacegatewayservicepb.ExecuteBrowserActionResponse{
		Uri:                executeBrowserActionResponse.GetUri(),
		Title:              executeBrowserActionResponse.GetTitle(),
		Result:             executeBrowserActionResponse.GetResult(),
		ConsoleErrorCount:  executeBrowserActionResponse.GetConsoleErrorCount(),
		FailedRequestCount: executeBrowserActionResponse.GetFailedRequestCount(),
	}, nil
}

// CaptureBrowserScreenshot implements the interface, returning a multimodal
// ToolResult carrying both text metadata (including the saved pod path) and
// the inline screenshot image so agent_service delivers the image directly to
// the model.
func (s *Service) CaptureBrowserScreenshot(ctx context.Context, request *workspacegatewayservicepb.CaptureBrowserScreenshotRequest) (*aipb.ToolResult, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to browse in").Err()
	}
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()

	captureBrowserScreenshotRequest := &workspaceservicepb.CaptureBrowserScreenshotRequest{
		FullPage: request.GetFullPage(),
	}
	captureBrowserScreenshotResponse, err := session.client.CaptureBrowserScreenshot(ctx, captureBrowserScreenshotRequest)
	if err != nil {
		return nil, err
	}
	if len(captureBrowserScreenshotResponse.GetData()) == 0 {
		return nil, status.Errorf(codes.Internal, "workspace pod returned empty screenshot").Err()
	}

	summary := fmt.Sprintf(
		"Saved screenshot to %s (%dx%d, %s, %d bytes)",
		captureBrowserScreenshotResponse.GetPath(),
		captureBrowserScreenshotResponse.GetWidth(),
		captureBrowserScreenshotResponse.GetHeight(),
		captureBrowserScreenshotResponse.GetMimeType(),
		captureBrowserScreenshotResponse.GetSizeBytes(),
	)
	return ai.NewContentBlocksToolResult(
		"",
		"",
		ai.NewToolResultTextBlock(summary),
		ai.NewToolResultImageBlock(ai.NewImageFromData(captureBrowserScreenshotResponse.GetData(), captureBrowserScreenshotResponse.GetMimeType())),
	), nil
}

// ReadBrowserLogs implements the interface.
func (s *Service) ReadBrowserLogs(ctx context.Context, request *workspacegatewayservicepb.ReadBrowserLogsRequest) (*workspacegatewayservicepb.ReadBrowserLogsResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to browse in").Err()
	}
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()

	readBrowserLogsRequest := &workspaceservicepb.ReadBrowserLogsRequest{}
	readBrowserLogsResponse, err := session.client.ReadBrowserLogs(ctx, readBrowserLogsRequest)
	if err != nil {
		return nil, err
	}
	return &workspacegatewayservicepb.ReadBrowserLogsResponse{
		ConsoleEntries: readBrowserLogsResponse.GetConsoleEntries(),
		FailedRequests: readBrowserLogsResponse.GetFailedRequests(),
	}, nil
}
