package workspace_gateway_service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpcstatus "google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/workspace/pod"
	"github.com/malonaz/core/go/workspace/workspace_service"
)

type fakeDialPod struct {
	workspaceservicepb.WorkspaceServiceClient

	dialErr      error
	dialStream   workspaceservicepb.WorkspaceService_DialClient
	listPortsErr error
	ports        []*pb.ListeningPort
}

func (f *fakeDialPod) dial(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
	if f.dialErr != nil {
		return nil, nil, f.dialErr
	}
	return f, func() error { return nil }, nil
}

func (f *fakeDialPod) Dial(ctx context.Context, _ ...grpc.CallOption) (workspaceservicepb.WorkspaceService_DialClient, error) {
	return f.dialStream, nil
}

func (f *fakeDialPod) ListListeningPorts(ctx context.Context, request *workspaceservicepb.ListListeningPortsRequest, _ ...grpc.CallOption) (*workspaceservicepb.ListListeningPortsResponse, error) {
	if f.listPortsErr != nil {
		return nil, f.listPortsErr
	}
	return &workspaceservicepb.ListListeningPortsResponse{
		ListeningPorts: f.ports,
	}, nil
}

type fakeEOFPodDialStream struct {
	workspaceservicepb.WorkspaceService_DialClient
}

func (f *fakeEOFPodDialStream) Send(*workspaceservicepb.DialRequest) error { return nil }
func (f *fakeEOFPodDialStream) Recv() (*workspaceservicepb.DialResponse, error) {
	return nil, io.EOF
}

func startGatewayTestEchoServer(t *testing.T, network, address string) uint32 {
	t.Helper()
	listener, err := net.Listen(network, address)
	require.NoError(t, err)
	go func() {
		for {
			acceptedConnection, err := listener.Accept()
			if err != nil {
				return
			}
			go func(connection net.Conn) {
				defer connection.Close()
				_, _ = io.Copy(connection, connection)
			}(acceptedConnection)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
	})
	return uint32(listener.Addr().(*net.TCPAddr).Port)
}

func TestGatewayDialEndToEndRelayAndHeartbeat(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Start a real in-process workspace_service (pod sidecar).
	podService, err := workspace_service.New(&workspace_service.Opts{Directory: t.TempDir()})
	require.NoError(t, err)
	podService.SetSelfPID(0)
	stopPodService, err := podService.Start(ctx, nil)
	require.NoError(t, err)

	podListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	podGRPC := grpc.NewServer()
	workspaceservicepb.RegisterWorkspaceServiceServer(podGRPC, podService)
	go func() {
		_ = podGRPC.Serve(podListener)
	}()
	t.Cleanup(func() {
		stopPodService()
		podGRPC.GracefulStop()
		_ = podListener.Close()
	})

	// Wire gateway -> real pod sidecar.
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	environment.service.pods.SetActivityInterval(1100 * time.Millisecond)
	_, err = environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
	require.NoError(t, err)
	environment.service.dialExec = func(dialCtx context.Context, _ *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
		connection, err := grpc.NewClient(podListener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, nil, err
		}
		return workspaceservicepb.NewWorkspaceServiceClient(connection), connection.Close, nil
	}
	gatewayClient := serveGatewayGRPC(t, environment.service)

	echoPort := startGatewayTestEchoServer(t, "tcp4", "127.0.0.1:0")

	stream, err := gatewayClient.Dial(ctx)
	require.NoError(t, err)
	openRequest := &workspacegatewayservicepb.DialRequest{
		Payload: &workspacegatewayservicepb.DialRequest_Open_{
			Open: &workspacegatewayservicepb.DialRequest_Open{
				Workspace: testWorkspace,
				Port:      echoPort,
			},
		},
	}
	require.NoError(t, stream.Send(openRequest))
	confirm, err := stream.Recv()
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacegatewayservicepb.DialResponse{}, confirm)

	workspacePod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, pod.Name(testWorkspace), metav1.GetOptions{})
	require.NoError(t, err)
	initialActive, ok := pod.LastActiveTime(workspacePod)
	require.True(t, ok)

	// Verify bidirectional streaming while open.
	firstChunk := &workspacegatewayservicepb.DialRequest{
		Payload: &workspacegatewayservicepb.DialRequest_Data{Data: []byte("hello-gateway-dial")},
	}
	require.NoError(t, stream.Send(firstChunk))
	firstResponse, err := stream.Recv()
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacegatewayservicepb.DialResponse{Data: []byte("hello-gateway-dial")}, firstResponse)

	// Wait for KeepActive heartbeat to advance last-active while the stream stays open.
	require.Eventually(t, func() bool {
		updatedPod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, pod.Name(testWorkspace), metav1.GetOptions{})
		if err != nil {
			return false
		}
		updatedActive, ok := pod.LastActiveTime(updatedPod)
		return ok && updatedActive.After(initialActive)
	}, 4*time.Second, 100*time.Millisecond, "expected KeepActive to advance pod last-active annotation while Dial stream is open")

	// Send second chunk + HalfClose and verify clean EOF.
	secondChunk := &workspacegatewayservicepb.DialRequest{
		Payload: &workspacegatewayservicepb.DialRequest_Data{Data: []byte("-done")},
	}
	require.NoError(t, stream.Send(secondChunk))
	halfClose := &workspacegatewayservicepb.DialRequest{
		Payload: &workspacegatewayservicepb.DialRequest_HalfClose_{
			HalfClose: &workspacegatewayservicepb.DialRequest_HalfClose{},
		},
	}
	require.NoError(t, stream.Send(halfClose))

	var trailing bytes.Buffer
	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		trailing.Write(response.GetData())
	}
	require.Equal(t, "-done", trailing.String())

	// Duplicate Open message after initial Open returns InvalidArgument.
	duplicateStream, err := gatewayClient.Dial(ctx)
	require.NoError(t, err)
	require.NoError(t, duplicateStream.Send(openRequest))
	duplicateConfirm, err := duplicateStream.Recv()
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacegatewayservicepb.DialResponse{}, duplicateConfirm)
	require.NoError(t, duplicateStream.Send(openRequest))
	_, err = duplicateStream.Recv()
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Closed port on running pod propagates Unavailable immediately on initial Recv.
	closedListener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	closedPort := uint32(closedListener.Addr().(*net.TCPAddr).Port)
	require.NoError(t, closedListener.Close())

	closedStream, err := gatewayClient.Dial(ctx)
	require.NoError(t, err)
	closedOpenRequest := &workspacegatewayservicepb.DialRequest{
		Payload: &workspacegatewayservicepb.DialRequest_Open_{
			Open: &workspacegatewayservicepb.DialRequest_Open{
				Workspace: testWorkspace,
				Port:      closedPort,
			},
		},
	}
	require.NoError(t, closedStream.Send(closedOpenRequest))
	_, err = closedStream.Recv()
	grpcrequire.Error(t, codes.Unavailable, err)
}

func TestGatewayDialFailurePaths(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("stopped workspace returns FailedPrecondition without starting", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
		gatewayClient := serveGatewayGRPC(t, environment.service)

		stream, err := gatewayClient.Dial(ctx)
		require.NoError(t, err)
		openRequest := &workspacegatewayservicepb.DialRequest{
			Payload: &workspacegatewayservicepb.DialRequest_Open_{
				Open: &workspacegatewayservicepb.DialRequest_Open{
					Workspace: testWorkspace,
					Port:      5173,
				},
			},
		}
		require.NoError(t, stream.Send(openRequest))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.FailedPrecondition, err)
		require.Empty(t, environment.manager.starts)
	})

	t.Run("non-existent workspace returns NotFound", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
		gatewayClient := serveGatewayGRPC(t, environment.service)

		stream, err := gatewayClient.Dial(ctx)
		require.NoError(t, err)
		openRequest := &workspacegatewayservicepb.DialRequest{
			Payload: &workspacegatewayservicepb.DialRequest_Open_{
				Open: &workspacegatewayservicepb.DialRequest_Open{
					Workspace: "organizations/org/users/user/workspaces/missing",
					Port:      5173,
				},
			},
		}
		require.NoError(t, stream.Send(openRequest))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.NotFound, err)
	})

	t.Run("pre-confirmation EOF from pod maps to Unavailable", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
		_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
		require.NoError(t, err)
		fakePod := &fakeDialPod{dialStream: &fakeEOFPodDialStream{}}
		environment.service.dialExec = fakePod.dial
		gatewayClient := serveGatewayGRPC(t, environment.service)

		stream, err := gatewayClient.Dial(ctx)
		require.NoError(t, err)
		openRequest := &workspacegatewayservicepb.DialRequest{
			Payload: &workspacegatewayservicepb.DialRequest_Open_{
				Open: &workspacegatewayservicepb.DialRequest_Open{
					Workspace: testWorkspace,
					Port:      5173,
				},
			},
		}
		require.NoError(t, stream.Send(openRequest))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.Unavailable, err)
	})

	t.Run("validation and pod dial errors", func(t *testing.T) {
		environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
		_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
		require.NoError(t, err)
		fakePod := &fakeDialPod{dialErr: errors.New("pod unreachable")}
		environment.service.dialExec = fakePod.dial
		gatewayClient := serveGatewayGRPC(t, environment.service)

		cases := map[string]struct {
			sendFirst *workspacegatewayservicepb.DialRequest
			wantCode  codes.Code
		}{
			"empty stream": {
				sendFirst: nil,
				wantCode:  codes.InvalidArgument,
			},
			"data before open": {
				sendFirst: &workspacegatewayservicepb.DialRequest{
					Payload: &workspacegatewayservicepb.DialRequest_Data{Data: []byte("bad")},
				},
				wantCode: codes.InvalidArgument,
			},
			"invalid workspace": {
				sendFirst: &workspacegatewayservicepb.DialRequest{
					Payload: &workspacegatewayservicepb.DialRequest_Open_{
						Open: &workspacegatewayservicepb.DialRequest_Open{
							Workspace: "not-a-workspace",
							Port:      5173,
						},
					},
				},
				wantCode: codes.InvalidArgument,
			},
			"wildcard workspace": {
				sendFirst: &workspacegatewayservicepb.DialRequest{
					Payload: &workspacegatewayservicepb.DialRequest_Open_{
						Open: &workspacegatewayservicepb.DialRequest_Open{
							Workspace: "organizations/-/users/u/workspaces/w",
							Port:      5173,
						},
					},
				},
				wantCode: codes.InvalidArgument,
			},
			"port zero": {
				sendFirst: &workspacegatewayservicepb.DialRequest{
					Payload: &workspacegatewayservicepb.DialRequest_Open_{
						Open: &workspacegatewayservicepb.DialRequest_Open{
							Workspace: testWorkspace,
							Port:      0,
						},
					},
				},
				wantCode: codes.InvalidArgument,
			},
			"port out of range": {
				sendFirst: &workspacegatewayservicepb.DialRequest{
					Payload: &workspacegatewayservicepb.DialRequest_Open_{
						Open: &workspacegatewayservicepb.DialRequest_Open{
							Workspace: testWorkspace,
							Port:      70000,
						},
					},
				},
				wantCode: codes.InvalidArgument,
			},
			"pod dial error": {
				sendFirst: &workspacegatewayservicepb.DialRequest{
					Payload: &workspacegatewayservicepb.DialRequest_Open_{
						Open: &workspacegatewayservicepb.DialRequest_Open{
							Workspace: testWorkspace,
							Port:      5173,
						},
					},
				},
				wantCode: codes.Unavailable,
			},
		}

		for name, testCase := range cases {
			t.Run(name, func(t *testing.T) {
				stream, err := gatewayClient.Dial(ctx)
				require.NoError(t, err)
				if testCase.sendFirst != nil {
					require.NoError(t, stream.Send(testCase.sendFirst))
				} else {
					require.NoError(t, stream.CloseSend())
				}
				_, err = stream.Recv()
				grpcrequire.Error(t, testCase.wantCode, err)
			})
		}
	})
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
		fakePod := &fakeDialPod{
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
		fakePod := &fakeDialPod{
			listPortsErr: grpcstatus.Error(codes.Internal, "proc read failed"),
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
