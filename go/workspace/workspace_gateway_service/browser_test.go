package workspace_gateway_service

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/ai"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

type fakeBrowserPod struct {
	workspaceservicepb.WorkspaceServiceClient

	navigateRequest    *workspaceservicepb.NavigateBrowserRequest
	navigateResponse   *workspaceservicepb.NavigateBrowserResponse
	navigateErr        error
	snapshotRequest    *workspaceservicepb.SnapshotBrowserRequest
	snapshotResponse   *workspaceservicepb.SnapshotBrowserResponse
	snapshotErr        error
	actionRequest      *workspaceservicepb.ExecuteBrowserActionRequest
	actionResponse     *workspaceservicepb.ExecuteBrowserActionResponse
	actionErr          error
	screenshotRequest  *workspaceservicepb.CaptureBrowserScreenshotRequest
	screenshotResponse *workspaceservicepb.CaptureBrowserScreenshotResponse
	screenshotErr      error
	readLogsRequest    *workspaceservicepb.ReadBrowserLogsRequest
	readLogsResponse   *workspaceservicepb.ReadBrowserLogsResponse
	readLogsErr        error
}

func (f *fakeBrowserPod) dial(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
	return f, func() error { return nil }, nil
}

func (f *fakeBrowserPod) NavigateBrowser(ctx context.Context, request *workspaceservicepb.NavigateBrowserRequest, _ ...grpc.CallOption) (*workspaceservicepb.NavigateBrowserResponse, error) {
	f.navigateRequest = request
	if f.navigateErr != nil {
		return nil, f.navigateErr
	}
	return f.navigateResponse, nil
}

func (f *fakeBrowserPod) SnapshotBrowser(ctx context.Context, request *workspaceservicepb.SnapshotBrowserRequest, _ ...grpc.CallOption) (*workspaceservicepb.SnapshotBrowserResponse, error) {
	f.snapshotRequest = request
	if f.snapshotErr != nil {
		return nil, f.snapshotErr
	}
	return f.snapshotResponse, nil
}

func (f *fakeBrowserPod) ExecuteBrowserAction(ctx context.Context, request *workspaceservicepb.ExecuteBrowserActionRequest, _ ...grpc.CallOption) (*workspaceservicepb.ExecuteBrowserActionResponse, error) {
	f.actionRequest = request
	if f.actionErr != nil {
		return nil, f.actionErr
	}
	return f.actionResponse, nil
}

func (f *fakeBrowserPod) CaptureBrowserScreenshot(ctx context.Context, request *workspaceservicepb.CaptureBrowserScreenshotRequest, _ ...grpc.CallOption) (*workspaceservicepb.CaptureBrowserScreenshotResponse, error) {
	f.screenshotRequest = request
	if f.screenshotErr != nil {
		return nil, f.screenshotErr
	}
	return f.screenshotResponse, nil
}

func (f *fakeBrowserPod) ReadBrowserLogs(ctx context.Context, request *workspaceservicepb.ReadBrowserLogsRequest, _ ...grpc.CallOption) (*workspaceservicepb.ReadBrowserLogsResponse, error) {
	f.readLogsRequest = request
	if f.readLogsErr != nil {
		return nil, f.readLogsErr
	}
	return f.readLogsResponse, nil
}

func encodeGatewayTestPNG(t *testing.T) []byte {
	t.Helper()
	testImage := image.NewRGBA(image.Rect(0, 0, 16, 16))
	testImage.Set(0, 0, color.RGBA{R: 10, G: 20, B: 30, A: 255})
	var buffer bytes.Buffer
	require.NoError(t, png.Encode(&buffer, testImage))
	return buffer.Bytes()
}

func TestGatewayBrowserRPCs(t *testing.T) {
	ctx := context.Background()
	pngBytes := encodeGatewayTestPNG(t)
	fixedTime := timestamppb.New(time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC))

	t.Run("proxies all five RPCs and returns validated multimodal ToolResult for CaptureBrowserScreenshot", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
		_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
		require.NoError(t, err)

		fakePod := &fakeBrowserPod{
			navigateResponse: &workspaceservicepb.NavigateBrowserResponse{
				FinalUri:           "http://localhost:3000/login",
				StatusCode:         200,
				Title:              "Login",
				ConsoleErrorCount:  1,
				FailedRequestCount: 0,
			},
			snapshotResponse: &workspaceservicepb.SnapshotBrowserResponse{
				Uri:       "http://localhost:3000/login",
				Title:     "Login",
				Snapshot:  `button "Sign in" [e1]`,
				NodeCount: 1,
				Truncated: false,
			},
			actionResponse: &workspaceservicepb.ExecuteBrowserActionResponse{
				Uri:                "http://localhost:3000/home",
				Title:              "Home",
				Result:             "ok",
				ConsoleErrorCount:  0,
				FailedRequestCount: 1,
			},
			screenshotResponse: &workspaceservicepb.CaptureBrowserScreenshotResponse{
				Path:      "/tmp/screenshots/20260401-120000.000-localhost-home.png",
				Data:      pngBytes,
				MimeType:  "image/png",
				Width:     1280,
				Height:    800,
				SizeBytes: int32(len(pngBytes)),
			},
			readLogsResponse: &workspaceservicepb.ReadBrowserLogsResponse{
				ConsoleEntries: []*pb.BrowserConsoleEntry{
					{Level: "error", Text: "boom", Uri: "http://localhost:3000/app.js", LineNumber: 12, CreateTime: fixedTime},
					{Level: "exception", Text: "TypeError: x\nat f", Uri: "http://localhost:3000/app.js", LineNumber: 20, CreateTime: fixedTime},
				},
				FailedRequests: []*pb.BrowserFailedRequest{
					{Uri: "http://localhost:3000/api/rpc", Method: "POST", StatusCode: 200, GrpcStatus: "14", ErrorText: "unavailable", CreateTime: fixedTime},
				},
			},
		}
		environment.service.dialExec = fakePod.dial

		// NavigateBrowser
		navigateRequest := &workspacegatewayservicepb.NavigateBrowserRequest{
			Name:     testWorkspace,
			Uri:      "http://localhost:3000/login",
			Viewport: &pb.BrowserViewport{Width: 1280, Height: 800},
		}
		navigateResponse, err := environment.service.NavigateBrowser(ctx, navigateRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &workspaceservicepb.NavigateBrowserRequest{
			Uri:      "http://localhost:3000/login",
			Viewport: &pb.BrowserViewport{Width: 1280, Height: 800},
		}, fakePod.navigateRequest)
		grpcrequire.Equal(t, &workspacegatewayservicepb.NavigateBrowserResponse{
			FinalUri:           "http://localhost:3000/login",
			StatusCode:         200,
			Title:              "Login",
			ConsoleErrorCount:  1,
			FailedRequestCount: 0,
		}, navigateResponse)

		// SnapshotBrowser
		snapshotRequest := &workspacegatewayservicepb.SnapshotBrowserRequest{
			Name:     testWorkspace,
			MaxBytes: 8192,
		}
		snapshotResponse, err := environment.service.SnapshotBrowser(ctx, snapshotRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &workspaceservicepb.SnapshotBrowserRequest{
			MaxBytes: 8192,
		}, fakePod.snapshotRequest)
		grpcrequire.Equal(t, &workspacegatewayservicepb.SnapshotBrowserResponse{
			Uri:       "http://localhost:3000/login",
			Title:     "Login",
			Snapshot:  `button "Sign in" [e1]`,
			NodeCount: 1,
		}, snapshotResponse)

		// ExecuteBrowserAction
		action := &pb.BrowserAction{
			Action: &pb.BrowserAction_Click{Click: &pb.BrowserClickAction{ElementId: "e1"}},
		}
		actionRequest := &workspacegatewayservicepb.ExecuteBrowserActionRequest{
			Name:   testWorkspace,
			Action: action,
		}
		actionResponse, err := environment.service.ExecuteBrowserAction(ctx, actionRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &workspaceservicepb.ExecuteBrowserActionRequest{
			Action: action,
		}, fakePod.actionRequest)
		grpcrequire.Equal(t, &workspacegatewayservicepb.ExecuteBrowserActionResponse{
			Uri:                "http://localhost:3000/home",
			Title:              "Home",
			Result:             "ok",
			FailedRequestCount: 1,
		}, actionResponse)

		// CaptureBrowserScreenshot returns malonaz.ai.v1.ToolResult passing protovalidate + ai.ValidateToolResult.
		screenshotRequest := &workspacegatewayservicepb.CaptureBrowserScreenshotRequest{
			Name:     testWorkspace,
			FullPage: true,
		}
		toolResult, err := environment.service.CaptureBrowserScreenshot(ctx, screenshotRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &workspaceservicepb.CaptureBrowserScreenshotRequest{
			FullPage: true,
		}, fakePod.screenshotRequest)
		expectedSummary := fmt.Sprintf("Saved screenshot to /tmp/screenshots/20260401-120000.000-localhost-home.png (1280x800, image/png, %d bytes)", len(pngBytes))
		expectedToolResult := ai.NewContentBlocksToolResult(
			"",
			"",
			ai.NewToolResultTextBlock(expectedSummary),
			ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/png")),
		)
		grpcrequire.Equal(t, expectedToolResult, toolResult)
		require.NoError(t, protovalidate.Validate(toolResult))
		require.NoError(t, ai.ValidateToolResult(toolResult))

		// ReadBrowserLogs
		readLogsRequest := &workspacegatewayservicepb.ReadBrowserLogsRequest{Name: testWorkspace}
		readLogsResponse, err := environment.service.ReadBrowserLogs(ctx, readLogsRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &workspaceservicepb.ReadBrowserLogsRequest{}, fakePod.readLogsRequest)
		grpcrequire.Equal(t, &workspacegatewayservicepb.ReadBrowserLogsResponse{
			ConsoleEntries: fakePod.readLogsResponse.GetConsoleEntries(),
			FailedRequests: fakePod.readLogsResponse.GetFailedRequests(),
		}, readLogsResponse)
	})

	t.Run("starts stopped workspace automatically", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
		fakePod := &fakeBrowserPod{
			navigateResponse: &workspaceservicepb.NavigateBrowserResponse{FinalUri: "http://localhost:3000", StatusCode: 200},
		}
		environment.service.dialExec = fakePod.dial

		navigateRequest := &workspacegatewayservicepb.NavigateBrowserRequest{Name: testWorkspace, Uri: "http://localhost:3000"}
		_, err := environment.service.NavigateBrowser(ctx, navigateRequest)
		require.NoError(t, err)
		require.Len(t, environment.manager.starts, 1)
	})

	t.Run("missing name, missing workspace, pod errors, and empty screenshot", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
		_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
		require.NoError(t, err)

		fakePod := &fakeBrowserPod{
			navigateErr:   grpcstatus.Error(codes.Unavailable, "connection refused"),
			snapshotErr:   grpcstatus.Error(codes.FailedPrecondition, "no page loaded"),
			actionErr:     grpcstatus.Error(codes.NotFound, "unknown element_id"),
			screenshotErr: grpcstatus.Error(codes.ResourceExhausted, "too large"),
			readLogsErr:   grpcstatus.Error(codes.Internal, "log error"),
		}
		environment.service.dialExec = fakePod.dial

		// Missing workspace name on all 5 RPCs -> InvalidArgument.
		missingNameNavigateRequest := &workspacegatewayservicepb.NavigateBrowserRequest{Uri: "http://localhost:3000"}
		_, err = environment.service.NavigateBrowser(ctx, missingNameNavigateRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		missingNameSnapshotRequest := &workspacegatewayservicepb.SnapshotBrowserRequest{}
		_, err = environment.service.SnapshotBrowser(ctx, missingNameSnapshotRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		missingNameActionRequest := &workspacegatewayservicepb.ExecuteBrowserActionRequest{}
		_, err = environment.service.ExecuteBrowserAction(ctx, missingNameActionRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		missingNameScreenshotRequest := &workspacegatewayservicepb.CaptureBrowserScreenshotRequest{}
		_, err = environment.service.CaptureBrowserScreenshot(ctx, missingNameScreenshotRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		missingNameReadLogsRequest := &workspacegatewayservicepb.ReadBrowserLogsRequest{}
		_, err = environment.service.ReadBrowserLogs(ctx, missingNameReadLogsRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)

		// Unknown workspace -> NotFound.
		missingWorkspace := "organizations/o/users/u/workspaces/missing"
		missingWorkspaceNavigateRequest := &workspacegatewayservicepb.NavigateBrowserRequest{Name: missingWorkspace, Uri: "http://localhost:3000"}
		_, err = environment.service.NavigateBrowser(ctx, missingWorkspaceNavigateRequest)
		grpcrequire.Error(t, codes.NotFound, err)

		// Pod error propagation across all 5 RPCs.
		podNavigateRequest := &workspacegatewayservicepb.NavigateBrowserRequest{Name: testWorkspace, Uri: "http://localhost:3000"}
		_, err = environment.service.NavigateBrowser(ctx, podNavigateRequest)
		grpcrequire.Error(t, codes.Unavailable, err)
		podSnapshotRequest := &workspacegatewayservicepb.SnapshotBrowserRequest{Name: testWorkspace}
		_, err = environment.service.SnapshotBrowser(ctx, podSnapshotRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
		podActionRequest := &workspacegatewayservicepb.ExecuteBrowserActionRequest{Name: testWorkspace}
		_, err = environment.service.ExecuteBrowserAction(ctx, podActionRequest)
		grpcrequire.Error(t, codes.NotFound, err)
		podScreenshotRequest := &workspacegatewayservicepb.CaptureBrowserScreenshotRequest{Name: testWorkspace}
		_, err = environment.service.CaptureBrowserScreenshot(ctx, podScreenshotRequest)
		grpcrequire.Error(t, codes.ResourceExhausted, err)
		podReadLogsRequest := &workspacegatewayservicepb.ReadBrowserLogsRequest{Name: testWorkspace}
		_, err = environment.service.ReadBrowserLogs(ctx, podReadLogsRequest)
		grpcrequire.Error(t, codes.Internal, err)

		// Empty screenshot data from pod -> Internal.
		fakePod.screenshotErr = nil
		fakePod.screenshotResponse = &workspaceservicepb.CaptureBrowserScreenshotResponse{Path: "/tmp/screenshots/empty.png", MimeType: "image/png"}
		_, err = environment.service.CaptureBrowserScreenshot(ctx, podScreenshotRequest)
		grpcrequire.Error(t, codes.Internal, err)
	})
}
