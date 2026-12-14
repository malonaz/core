package workspace_gateway_service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

type fakeFetchPod struct {
	workspaceservicepb.WorkspaceServiceClient

	receivedRequest *workspaceservicepb.FetchPageRequest
	response        *workspaceservicepb.FetchPageResponse
	fetchErr        error
}

func (f *fakeFetchPod) dial(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
	return f, func() error { return nil }, nil
}

func (f *fakeFetchPod) FetchPage(ctx context.Context, request *workspaceservicepb.FetchPageRequest, _ ...grpc.CallOption) (*workspaceservicepb.FetchPageResponse, error) {
	f.receivedRequest = request
	if f.fetchErr != nil {
		return nil, f.fetchErr
	}
	return f.response, nil
}

func TestGatewayFetchPage(t *testing.T) {
	ctx := context.Background()

	t.Run("starts stopped workspace and forwards request and response", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
		fakePod := &fakeFetchPod{
			response: &workspaceservicepb.FetchPageResponse{
				Path:              "/tmp/fetched/example.com/docs-deadbeef.md",
				HtmlPath:          "/tmp/fetched/example.com/docs-deadbeef.html",
				FinalUrl:          "https://example.com/docs",
				StatusCode:        200,
				ContentType:       "text/html",
				Title:             "Example Docs",
				Bytes:             42,
				Lines:             3,
				Outline:           []string{"# Example Docs"},
				Content:           "# Example Docs\n\nHello from workspace.\n",
				Truncated:         false,
				RenderedByBrowser: true,
			},
		}
		environment.service.dialExec = fakePod.dial

		fetchPageRequest := &workspacegatewayservicepb.FetchPageRequest{
			Name:           testWorkspace,
			Url:            "https://example.com/docs",
			RenderMode:     pb.RenderMode_RENDER_MODE_BROWSER,
			TimeoutSeconds: 45,
		}
		fetchPageResponse, err := environment.service.FetchPage(ctx, fetchPageRequest)
		require.NoError(t, err)
		require.Len(t, environment.manager.starts, 1)

		grpcrequire.Equal(t, &workspaceservicepb.FetchPageRequest{
			Url:            "https://example.com/docs",
			RenderMode:     pb.RenderMode_RENDER_MODE_BROWSER,
			TimeoutSeconds: 45,
		}, fakePod.receivedRequest)

		grpcrequire.Equal(t, &workspacegatewayservicepb.FetchPageResponse{
			Path:              "/tmp/fetched/example.com/docs-deadbeef.md",
			HtmlPath:          "/tmp/fetched/example.com/docs-deadbeef.html",
			FinalUrl:          "https://example.com/docs",
			StatusCode:        200,
			ContentType:       "text/html",
			Title:             "Example Docs",
			Bytes:             42,
			Lines:             3,
			Outline:           []string{"# Example Docs"},
			Content:           "# Example Docs\n\nHello from workspace.\n",
			Truncated:         false,
			RenderedByBrowser: true,
		}, fetchPageResponse)
	})

	t.Run("missing name, unknown workspace, and pod error", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
		_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
		require.NoError(t, err)

		fakePod := &fakeFetchPod{
			fetchErr: grpcstatus.Error(codes.FailedPrecondition, "unsupported content type"),
		}
		environment.service.dialExec = fakePod.dial

		missingNameRequest := &workspacegatewayservicepb.FetchPageRequest{
			Url: "https://example.com",
		}
		_, err = environment.service.FetchPage(ctx, missingNameRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)

		unknownWorkspaceRequest := &workspacegatewayservicepb.FetchPageRequest{
			Name: "organizations/o/users/u/workspaces/missing",
			Url:  "https://example.com",
		}
		_, err = environment.service.FetchPage(ctx, unknownWorkspaceRequest)
		grpcrequire.Error(t, codes.NotFound, err)

		podErrorRequest := &workspacegatewayservicepb.FetchPageRequest{
			Name: testWorkspace,
			Url:  "https://example.com/image.png",
		}
		_, err = environment.service.FetchPage(ctx, podErrorRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
	})
}
