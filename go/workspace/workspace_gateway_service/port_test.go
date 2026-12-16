package workspace_gateway_service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
)

type fakePortPod struct {
	workspaceservicepb.WorkspaceServiceClient

	listPortsErr error
	ports        []*pb.ListeningPort
}

func (f *fakePortPod) dial(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
	return f, func() error { return nil }, nil
}

func (f *fakePortPod) ListListeningPorts(ctx context.Context, request *workspaceservicepb.ListListeningPortsRequest, _ ...grpc.CallOption) (*workspaceservicepb.ListListeningPortsResponse, error) {
	if f.listPortsErr != nil {
		return nil, f.listPortsErr
	}
	return &workspaceservicepb.ListListeningPortsResponse{
		ListeningPorts: f.ports,
	}, nil
}

func TestGatewayListListeningPorts(t *testing.T) {
	ctx := context.Background()

	t.Run("stopped workspace returns empty without starting", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
		listRequest := &workspacegatewayservicepb.ListListeningPortsRequest{Parent: testWorkspace}
		response, err := environment.service.ListListeningPorts(ctx, listRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &workspacegatewayservicepb.ListListeningPortsResponse{}, response)
		require.Empty(t, environment.manager.starts)
	})

	t.Run("running workspace proxies ports from pod", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
		_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
		require.NoError(t, err)
		fakePod := &fakePortPod{
			ports: []*pb.ListeningPort{
				{Port: 3000, Address: "::1", ProcessName: "vite"},
				{Port: 8080, Address: "127.0.0.1", ProcessName: "node"},
			},
		}
		environment.service.dialExec = fakePod.dial

		listRequest := &workspacegatewayservicepb.ListListeningPortsRequest{Parent: testWorkspace}
		response, err := environment.service.ListListeningPorts(ctx, listRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &workspacegatewayservicepb.ListListeningPortsResponse{
			ListeningPorts: []*pb.ListeningPort{
				{Port: 3000, Address: "::1", ProcessName: "vite"},
				{Port: 8080, Address: "127.0.0.1", ProcessName: "node"},
			},
		}, response)
	})

	t.Run("invalid workspace, missing workspace, and pod error", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
		_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
		require.NoError(t, err)
		fakePod := &fakePortPod{
			listPortsErr: status.Errorf(codes.Internal, "proc read failed").Err(),
		}
		environment.service.dialExec = fakePod.dial

		invalidRequest := &workspacegatewayservicepb.ListListeningPortsRequest{Parent: "invalid"}
		_, err = environment.service.ListListeningPorts(ctx, invalidRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)

		missingRequest := &workspacegatewayservicepb.ListListeningPortsRequest{
			Parent: "organizations/org/users/user/workspaces/missing",
		}
		_, err = environment.service.ListListeningPorts(ctx, missingRequest)
		grpcrequire.Error(t, codes.NotFound, err)

		podErrorRequest := &workspacegatewayservicepb.ListListeningPortsRequest{Parent: testWorkspace}
		_, err = environment.service.ListListeningPorts(ctx, podErrorRequest)
		grpcrequire.Error(t, codes.Internal, err)
	})
}
