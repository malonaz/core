package workspace_gateway_service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/emptypb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/workspace/pod"
	"github.com/malonaz/core/go/workspace/workspace_service"
)

const testTerminal = testWorkspace + "/terminals/t-1"

// fakeTerminalPod is a WorkspaceServiceClient with injectable errors for gateway unit tests.
type fakeTerminalPod struct {
	workspaceservicepb.WorkspaceServiceClient

	dialErr           error
	createErr         error
	getErr            error
	listErr           error
	deleteErr         error
	attachErr         error
	createdRequests   []*workspaceservicepb.CreateTerminalRequest
	gotNames          []string
	deletedRequests   []*workspaceservicepb.DeleteTerminalRequest
	terminalsToReturn []*pb.Terminal
}

func (f *fakeTerminalPod) dial(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
	if f.dialErr != nil {
		return nil, nil, f.dialErr
	}
	return f, func() error { return nil }, nil
}

func (f *fakeTerminalPod) CreateTerminal(ctx context.Context, request *workspaceservicepb.CreateTerminalRequest, _ ...grpc.CallOption) (*pb.Terminal, error) {
	f.createdRequests = append(f.createdRequests, request)
	if f.createErr != nil {
		return nil, f.createErr
	}
	id := request.GetTerminalId()
	if id == "" {
		id = "t-1"
	}
	return &pb.Terminal{
		Name:  "terminals/" + id,
		State: pb.Terminal_STATE_RUNNING,
		Term:  "xterm-ghostty",
		Size:  &pb.TerminalSize{Cols: 80, Rows: 24},
	}, nil
}

func (f *fakeTerminalPod) GetTerminal(ctx context.Context, request *workspaceservicepb.GetTerminalRequest, _ ...grpc.CallOption) (*pb.Terminal, error) {
	f.gotNames = append(f.gotNames, request.GetName())
	if f.getErr != nil {
		return nil, f.getErr
	}
	return &pb.Terminal{
		Name:          request.GetName(),
		State:         pb.Terminal_STATE_RUNNING,
		AttachedCount: 2,
	}, nil
}

func (f *fakeTerminalPod) ListTerminals(ctx context.Context, request *workspaceservicepb.ListTerminalsRequest, _ ...grpc.CallOption) (*workspaceservicepb.ListTerminalsResponse, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return &workspaceservicepb.ListTerminalsResponse{Terminals: f.terminalsToReturn}, nil
}

func (f *fakeTerminalPod) DeleteTerminal(ctx context.Context, request *workspaceservicepb.DeleteTerminalRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.deletedRequests = append(f.deletedRequests, request)
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return &emptypb.Empty{}, nil
}

func (f *fakeTerminalPod) AttachTerminal(ctx context.Context, _ ...grpc.CallOption) (workspaceservicepb.WorkspaceService_AttachTerminalClient, error) {
	if f.attachErr != nil {
		return nil, f.attachErr
	}
	return nil, status.Errorf(codes.Unimplemented, "not wired").Err()
}

func serveGatewayGRPC(t *testing.T, service *Service) workspacegatewayservicepb.WorkspaceGatewayServiceClient {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	workspacegatewayservicepb.RegisterWorkspaceGatewayServiceServer(grpcServer, service)
	go func() {
		_ = grpcServer.Serve(listener)
	}()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
		grpcServer.GracefulStop()
		_ = listener.Close()
	})
	return workspacegatewayservicepb.NewWorkspaceGatewayServiceClient(conn)
}

func TestGatewayCreateTerminalStartsStoppedWorkspace(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	fakePod := &fakeTerminalPod{}
	environment.service.dialExec = fakePod.dial

	createRequest := &workspacegatewayservicepb.CreateTerminalRequest{
		Parent:     testWorkspace,
		TerminalId: "dev",
		Terminal:   &pb.Terminal{Term: "xterm-ghostty"},
	}
	terminal, err := environment.service.CreateTerminal(ctx, createRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.Terminal{
		Name:  testWorkspace + "/terminals/dev",
		State: pb.Terminal_STATE_RUNNING,
		Term:  "xterm-ghostty",
		Size:  &pb.TerminalSize{Cols: 80, Rows: 24},
	}, terminal)
	require.Len(t, environment.manager.starts, 1)
	require.Empty(t, cmp.Diff([]*workspaceservicepb.CreateTerminalRequest{{
		TerminalId: "dev",
		Terminal:   &pb.Terminal{Term: "xterm-ghostty"},
	}}, fakePod.createdRequests, protocmp.Transform()))

	workspacePod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, pod.Name(testWorkspace), metav1.GetOptions{})
	require.NoError(t, err)
	_, ok := pod.LastActiveTime(workspacePod)
	require.True(t, ok)
}

func TestGatewayListGetDeleteOnStoppedWorkspaceDoNotStart(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	fakePod := &fakeTerminalPod{}
	environment.service.dialExec = fakePod.dial

	listTerminalsRequest := &workspacegatewayservicepb.ListTerminalsRequest{Parent: testWorkspace}
	listResponse, err := environment.service.ListTerminals(ctx, listTerminalsRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacegatewayservicepb.ListTerminalsResponse{}, listResponse)
	require.Empty(t, environment.manager.starts)

	getTerminalRequest := &workspacegatewayservicepb.GetTerminalRequest{Name: testTerminal}
	_, err = environment.service.GetTerminal(ctx, getTerminalRequest)
	grpcrequire.Error(t, codes.NotFound, err)
	require.Empty(t, environment.manager.starts)

	deleteTerminalRequest := &workspacegatewayservicepb.DeleteTerminalRequest{Name: testTerminal}
	_, err = environment.service.DeleteTerminal(ctx, deleteTerminalRequest)
	grpcrequire.Error(t, codes.NotFound, err)
	require.Empty(t, environment.manager.starts)

	deleteTerminalRequest2 := &workspacegatewayservicepb.DeleteTerminalRequest{Name: testTerminal, AllowMissing: true}
	_, err = environment.service.DeleteTerminal(ctx, deleteTerminalRequest2)
	require.NoError(t, err)
	require.Empty(t, environment.manager.starts)

	// AttachTerminal on a stopped workspace also returns NOT_FOUND without starting a pod.
	gatewayClient := serveGatewayGRPC(t, environment.service)
	stream, err := gatewayClient.AttachTerminal(ctx)
	require.NoError(t, err)
	attachTerminalRequest := &workspacegatewayservicepb.AttachTerminalRequest{
		Content: &workspacegatewayservicepb.AttachTerminalRequest_Configuration{
			Configuration: &workspacegatewayservicepb.AttachTerminalConfiguration{Name: testTerminal},
		},
	}
	require.NoError(t, stream.Send(attachTerminalRequest))
	_, err = stream.Recv()
	grpcrequire.Error(t, codes.NotFound, err)
	require.Empty(t, environment.manager.starts)
}

func TestGatewayListGetDeleteOnRunningWorkspace(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
	require.NoError(t, err)

	fakePod := &fakeTerminalPod{
		terminalsToReturn: []*pb.Terminal{
			{Name: "terminals/a", State: pb.Terminal_STATE_RUNNING, AttachedCount: 1},
			{Name: "terminals/b", State: pb.Terminal_STATE_EXITED},
		},
	}
	environment.service.dialExec = fakePod.dial

	listTerminalsRequest := &workspacegatewayservicepb.ListTerminalsRequest{Parent: testWorkspace}
	listResponse, err := environment.service.ListTerminals(ctx, listTerminalsRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacegatewayservicepb.ListTerminalsResponse{
		Terminals: []*pb.Terminal{
			{Name: testWorkspace + "/terminals/a", State: pb.Terminal_STATE_RUNNING, AttachedCount: 1},
			{Name: testWorkspace + "/terminals/b", State: pb.Terminal_STATE_EXITED},
		},
	}, listResponse)

	// Read-only ListTerminals / GetTerminal must not stamp last-active on the pod.
	workspacePod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, pod.Name(testWorkspace), metav1.GetOptions{})
	require.NoError(t, err)
	_, touched := pod.LastActiveTime(workspacePod)
	require.False(t, touched)

	getTerminalRequest := &workspacegatewayservicepb.GetTerminalRequest{Name: testWorkspace + "/terminals/a"}
	got, err := environment.service.GetTerminal(ctx, getTerminalRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.Terminal{Name: testWorkspace + "/terminals/a", State: pb.Terminal_STATE_RUNNING, AttachedCount: 2}, got)
	require.Equal(t, []string{"terminals/a"}, fakePod.gotNames)

	deleteTerminalRequest := &workspacegatewayservicepb.DeleteTerminalRequest{Name: testWorkspace + "/terminals/a", AllowMissing: true}
	_, err = environment.service.DeleteTerminal(ctx, deleteTerminalRequest)
	require.NoError(t, err)
	require.Empty(t, cmp.Diff([]*workspaceservicepb.DeleteTerminalRequest{{Name: "terminals/a", AllowMissing: true}}, fakePod.deletedRequests, protocmp.Transform()))
}

func TestGatewayTerminalFailurePaths(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
	require.NoError(t, err)

	fakePod := &fakeTerminalPod{}
	environment.service.dialExec = fakePod.dial
	gatewayClient := serveGatewayGRPC(t, environment.service)

	// Invalid resource names and wildcards.
	createTerminalRequest := &workspacegatewayservicepb.CreateTerminalRequest{Parent: "bad"}
	_, err = environment.service.CreateTerminal(ctx, createTerminalRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
	createTerminalRequest2 := &workspacegatewayservicepb.CreateTerminalRequest{Parent: "organizations/o/users/-/workspaces/w"}
	_, err = environment.service.CreateTerminal(ctx, createTerminalRequest2)
	grpcrequire.Error(t, codes.InvalidArgument, err)
	getTerminalRequest := &workspacegatewayservicepb.GetTerminalRequest{Name: "bad"}
	_, err = environment.service.GetTerminal(ctx, getTerminalRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
	listTerminalsRequest := &workspacegatewayservicepb.ListTerminalsRequest{Parent: "bad"}
	_, err = environment.service.ListTerminals(ctx, listTerminalsRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
	deleteTerminalRequest := &workspacegatewayservicepb.DeleteTerminalRequest{Name: "bad"}
	_, err = environment.service.DeleteTerminal(ctx, deleteTerminalRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Missing workspace.
	missingWorkspace := "organizations/o/users/u/workspaces/other"
	listTerminalsRequest2 := &workspacegatewayservicepb.ListTerminalsRequest{Parent: missingWorkspace}
	_, err = environment.service.ListTerminals(ctx, listTerminalsRequest2)
	grpcrequire.Error(t, codes.NotFound, err)
	getTerminalRequest2 := &workspacegatewayservicepb.GetTerminalRequest{Name: missingWorkspace + "/terminals/t-1"}
	_, err = environment.service.GetTerminal(ctx, getTerminalRequest2)
	grpcrequire.Error(t, codes.NotFound, err)
	deleteTerminalRequest2 := &workspacegatewayservicepb.DeleteTerminalRequest{Name: missingWorkspace + "/terminals/t-1"}
	_, err = environment.service.DeleteTerminal(ctx, deleteTerminalRequest2)
	grpcrequire.Error(t, codes.NotFound, err)
	deleteTerminalRequest3 := &workspacegatewayservicepb.DeleteTerminalRequest{
		Name:         missingWorkspace + "/terminals/t-1",
		AllowMissing: true,
	}
	deleteMissingWorkspaceResponse, err := environment.service.DeleteTerminal(ctx, deleteTerminalRequest3)
	require.NoError(t, err)
	grpcrequire.Equal(t, &emptypb.Empty{}, deleteMissingWorkspaceResponse)

	// Dial failure maps to Unavailable.
	fakePod.dialErr = errors.New("connection refused")
	createTerminalRequest3 := &workspacegatewayservicepb.CreateTerminalRequest{Parent: testWorkspace}
	_, err = environment.service.CreateTerminal(ctx, createTerminalRequest3)
	grpcrequire.Error(t, codes.Unavailable, err)
	listTerminalsRequest3 := &workspacegatewayservicepb.ListTerminalsRequest{Parent: testWorkspace}
	_, err = environment.service.ListTerminals(ctx, listTerminalsRequest3)
	grpcrequire.Error(t, codes.Unavailable, err)
	fakePod.dialErr = nil

	// Pod RPC errors propagate cleanly.
	fakePod.createErr = status.Errorf(codes.AlreadyExists, "duplicate").Err()
	createTerminalRequest4 := &workspacegatewayservicepb.CreateTerminalRequest{Parent: testWorkspace}
	_, err = environment.service.CreateTerminal(ctx, createTerminalRequest4)
	grpcrequire.Error(t, codes.AlreadyExists, err)
	fakePod.createErr = nil

	fakePod.getErr = status.Errorf(codes.NotFound, "missing").Err()
	getTerminalRequest3 := &workspacegatewayservicepb.GetTerminalRequest{Name: testTerminal}
	_, err = environment.service.GetTerminal(ctx, getTerminalRequest3)
	grpcrequire.Error(t, codes.NotFound, err)
	fakePod.getErr = nil

	fakePod.listErr = status.Errorf(codes.Unavailable, "pod down").Err()
	listTerminalsRequest4 := &workspacegatewayservicepb.ListTerminalsRequest{Parent: testWorkspace}
	_, err = environment.service.ListTerminals(ctx, listTerminalsRequest4)
	grpcrequire.Error(t, codes.Unavailable, err)
	fakePod.listErr = nil

	fakePod.deleteErr = status.Errorf(codes.NotFound, "missing").Err()
	deleteTerminalRequest4 := &workspacegatewayservicepb.DeleteTerminalRequest{Name: testTerminal}
	_, err = environment.service.DeleteTerminal(ctx, deleteTerminalRequest4)
	grpcrequire.Error(t, codes.NotFound, err)
	fakePod.deleteErr = nil

	fakePod.attachErr = status.Errorf(codes.Unavailable, "pod unreachable").Err()
	attachFailStream, err := gatewayClient.AttachTerminal(ctx)
	require.NoError(t, err)
	attachTerminalRequest := &workspacegatewayservicepb.AttachTerminalRequest{
		Content: &workspacegatewayservicepb.AttachTerminalRequest_Configuration{
			Configuration: &workspacegatewayservicepb.AttachTerminalConfiguration{Name: testTerminal},
		},
	}
	require.NoError(t, attachFailStream.Send(attachTerminalRequest))
	_, err = attachFailStream.Recv()
	grpcrequire.Error(t, codes.Unavailable, err)
	fakePod.attachErr = nil

	// Bad initial AttachTerminal frames.
	eofStream, err := gatewayClient.AttachTerminal(ctx)
	require.NoError(t, err)
	require.NoError(t, eofStream.CloseSend())
	_, err = eofStream.Recv()
	grpcrequire.Error(t, codes.InvalidArgument, err)

	stdinFirst, err := gatewayClient.AttachTerminal(ctx)
	require.NoError(t, err)
	attachTerminalRequest2 := &workspacegatewayservicepb.AttachTerminalRequest{
		Content: &workspacegatewayservicepb.AttachTerminalRequest_Stdin{Stdin: []byte("oops")},
	}
	require.NoError(t, stdinFirst.Send(attachTerminalRequest2))
	_, err = stdinFirst.Recv()
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// StartWorkspace failure on CreateTerminal propagates cleanly.
	stoppedEnv := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	stoppedEnv.manager.startError = status.Errorf(codes.FailedPrecondition, "workspace is stopping")
	createTerminalRequest5 := &workspacegatewayservicepb.CreateTerminalRequest{Parent: testWorkspace}
	_, err = stoppedEnv.service.CreateTerminal(ctx, createTerminalRequest5)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
}

func TestGatewayAttachTerminalEndToEndRelayAndHeartbeat(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Start a real in-process workspace_service (pod sidecar).
	podService, err := workspace_service.New(&workspace_service.Opts{Directory: t.TempDir()})
	require.NoError(t, err)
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
		conn, err := grpc.NewClient(podListener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, nil, err
		}
		return workspaceservicepb.NewWorkspaceServiceClient(conn), conn.Close, nil
	}
	gatewayClient := serveGatewayGRPC(t, environment.service)

	// Create terminal through gateway.
	createTerminalRequest := &workspacegatewayservicepb.CreateTerminalRequest{
		Parent:     testWorkspace,
		TerminalId: "e2e",
		Terminal:   &pb.Terminal{Command: []string{"sh"}, Term: "xterm-ghostty"},
	}
	created, err := gatewayClient.CreateTerminal(ctx, createTerminalRequest)
	require.NoError(t, err)
	require.Equal(t, testWorkspace+"/terminals/e2e", created.GetName())

	workspacePod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, pod.Name(testWorkspace), metav1.GetOptions{})
	require.NoError(t, err)
	initialActive, ok := pod.LastActiveTime(workspacePod)
	require.True(t, ok)

	// Attach through gateway, send stdin + resize, and verify KeepActive advances last-active.
	stream, err := gatewayClient.AttachTerminal(ctx)
	require.NoError(t, err)
	attachTerminalRequest := &workspacegatewayservicepb.AttachTerminalRequest{
		Content: &workspacegatewayservicepb.AttachTerminalRequest_Configuration{
			Configuration: &workspacegatewayservicepb.AttachTerminalConfiguration{
				Name: testWorkspace + "/terminals/e2e",
				Size: &pb.TerminalSize{Cols: 100, Rows: 30, WidthPx: 800, HeightPx: 600},
			},
		},
	}
	require.NoError(t, stream.Send(attachTerminalRequest))
	attachTerminalRequest2 := &workspacegatewayservicepb.AttachTerminalRequest{
		Content: &workspacegatewayservicepb.AttachTerminalRequest_Stdin{Stdin: []byte("echo GATEWAY_HELLO\n")},
	}
	require.NoError(t, stream.Send(attachTerminalRequest2))

	var outBuf bytes.Buffer
	for !strings.Contains(outBuf.String(), "GATEWAY_HELLO") {
		resp, err := stream.Recv()
		require.NoError(t, err)
		switch payload := resp.GetPayload().(type) {
		case *workspacegatewayservicepb.AttachTerminalResponse_Replay:
			outBuf.Write(payload.Replay)
		case *workspacegatewayservicepb.AttachTerminalResponse_Stdout:
			outBuf.Write(payload.Stdout)
		}
	}

	// Resize through gateway.
	attachTerminalRequest3 := &workspacegatewayservicepb.AttachTerminalRequest{
		Content: &workspacegatewayservicepb.AttachTerminalRequest_Size{
			Size: &pb.TerminalSize{Cols: 132, Rows: 43, WidthPx: 1056, HeightPx: 860},
		},
	}
	require.NoError(t, stream.Send(attachTerminalRequest3))
	require.Eventually(t, func() bool {
		getTerminalRequest := &workspacegatewayservicepb.GetTerminalRequest{Name: testWorkspace + "/terminals/e2e"}
		got, err := gatewayClient.GetTerminal(ctx, getTerminalRequest)
		return err == nil && cmp.Equal(&pb.TerminalSize{Cols: 132, Rows: 43, WidthPx: 1056, HeightPx: 860}, got.GetSize(), protocmp.Transform())
	}, 2*time.Second, 20*time.Millisecond)

	// Confirm KeepActive heartbeat refreshes last-active while attached.
	require.Eventually(t, func() bool {
		updatedPod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, pod.Name(testWorkspace), metav1.GetOptions{})
		if err != nil {
			return false
		}
		latestActive, ok := pod.LastActiveTime(updatedPod)
		return ok && latestActive.After(initialActive)
	}, 3*time.Second, 100*time.Millisecond)

	// Detach cleanly via CloseSend; terminal stays running and reattach replays GATEWAY_HELLO.
	require.NoError(t, stream.CloseSend())
	for {
		_, err := stream.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}

	// Reattach, then trigger pod shutdown and verify WORKSPACE_STOPPED propagates through gateway!
	stream2, err := gatewayClient.AttachTerminal(ctx)
	require.NoError(t, err)
	attachTerminalRequest4 := &workspacegatewayservicepb.AttachTerminalRequest{
		Content: &workspacegatewayservicepb.AttachTerminalRequest_Configuration{
			Configuration: &workspacegatewayservicepb.AttachTerminalConfiguration{Name: testWorkspace + "/terminals/e2e"},
		},
	}
	require.NoError(t, stream2.Send(attachTerminalRequest4))
	var replayBuf bytes.Buffer
	for !strings.Contains(replayBuf.String(), "GATEWAY_HELLO") {
		resp, err := stream2.Recv()
		require.NoError(t, err)
		replay, ok := resp.GetPayload().(*workspacegatewayservicepb.AttachTerminalResponse_Replay)
		require.True(t, ok, "expected replay frame, got %T", resp.GetPayload())
		replayBuf.Write(replay.Replay)
	}

	stopPodService()

	var exitStatus *pb.TerminalExit
	for {
		resp, err := stream2.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		if exitPayload, ok := resp.GetPayload().(*workspacegatewayservicepb.AttachTerminalResponse_Exit); ok {
			exitStatus = exitPayload.Exit
		}
	}
	require.NotNil(t, exitStatus)
	require.Equal(t, pb.TerminalExit_REASON_WORKSPACE_STOPPED, exitStatus.GetReason())

	// Attaching to a missing terminal surfaces pod's NotFound cleanly through gateway.
	missingStream, err := gatewayClient.AttachTerminal(ctx)
	require.NoError(t, err)
	attachTerminalRequest5 := &workspacegatewayservicepb.AttachTerminalRequest{
		Content: &workspacegatewayservicepb.AttachTerminalRequest_Configuration{
			Configuration: &workspacegatewayservicepb.AttachTerminalConfiguration{Name: testWorkspace + "/terminals/missing"},
		},
	}
	require.NoError(t, missingStream.Send(attachTerminalRequest5))
	_, err = missingStream.Recv()
	grpcrequire.Error(t, codes.NotFound, err)
}

type fakeClientBidiStream struct {
	grpc.ServerStream
	ctx  context.Context
	recv func() (*string, error)
	send func(*string) error
}

func (f *fakeClientBidiStream) Context() context.Context { return f.ctx }
func (f *fakeClientBidiStream) Recv() (*string, error)   { return f.recv() }
func (f *fakeClientBidiStream) Send(message *string) error {
	if f.send != nil {
		return f.send(message)
	}
	return nil
}

type fakePodBidiStream struct {
	grpc.ClientStream
	ctx       context.Context
	recv      func() (*string, error)
	send      func(*string) error
	closeSend func() error
}

func (f *fakePodBidiStream) Context() context.Context { return f.ctx }
func (f *fakePodBidiStream) Recv() (*string, error)   { return f.recv() }
func (f *fakePodBidiStream) Send(message *string) error {
	if f.send != nil {
		return f.send(message)
	}
	return nil
}
func (f *fakePodBidiStream) CloseSend() error {
	if f.closeSend != nil {
		return f.closeSend()
	}
	return nil
}

func TestRelayBidiStreamClientErrPreservedAndCleanTeardown(t *testing.T) {
	t.Run("toPod error preserved when pod Recv returns io.EOF on cancel", func(t *testing.T) {
		clientCtx := context.Background()
		podCtx, cancelPod := context.WithCancel(clientCtx)
		defer cancelPod()

		invalidErr := status.Errorf(codes.InvalidArgument, "bad client frame").Err()
		clientMsg := "invalid"
		clientStream := &fakeClientBidiStream{
			ctx:  clientCtx,
			recv: func() (*string, error) { return &clientMsg, nil },
		}
		podStream := &fakePodBidiStream{
			ctx: podCtx,
			recv: func() (*string, error) {
				<-podCtx.Done()
				return nil, io.EOF
			},
		}

		err := relayBidiStream(
			cancelPod,
			clientStream,
			podStream,
			func(*string) (*string, error) { return nil, invalidErr },
			func(message *string) (*string, error) { return message, nil },
		)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("client Recv error preserved when pod Recv returns io.EOF on cancel", func(t *testing.T) {
		clientCtx := context.Background()
		podCtx, cancelPod := context.WithCancel(clientCtx)
		defer cancelPod()

		recvErr := status.Errorf(codes.Aborted, "client stream broken").Err()
		clientStream := &fakeClientBidiStream{
			ctx:  clientCtx,
			recv: func() (*string, error) { return nil, recvErr },
		}
		podStream := &fakePodBidiStream{
			ctx: podCtx,
			recv: func() (*string, error) {
				<-podCtx.Done()
				return nil, io.EOF
			},
		}

		err := relayBidiStream(
			cancelPod,
			clientStream,
			podStream,
			func(message *string) (*string, error) { return message, nil },
			func(message *string) (*string, error) { return message, nil },
		)
		grpcrequire.Error(t, codes.Aborted, err)
	})

	t.Run("silent client returns promptly on pod EOF and never touches podStream afterward", func(t *testing.T) {
		clientCtx := context.Background()
		podCtx, cancelPod := context.WithCancel(clientCtx)
		defer cancelPod()

		releaseClientRecv := make(chan struct{})
		clientRecvExited := make(chan struct{})
		var podSendOrCloseCalled atomic.Bool

		lateMessage := "late"
		clientStream := &fakeClientBidiStream{
			ctx: clientCtx,
			recv: func() (*string, error) {
				<-releaseClientRecv
				return &lateMessage, nil
			},
		}
		podStream := &fakePodBidiStream{
			ctx:  podCtx,
			recv: func() (*string, error) { return nil, io.EOF },
			send: func(*string) error {
				podSendOrCloseCalled.Store(true)
				return nil
			},
			closeSend: func() error {
				podSendOrCloseCalled.Store(true)
				return nil
			},
		}

		done := make(chan error, 1)
		go func() {
			done <- relayBidiStream(
				cancelPod,
				clientStream,
				podStream,
				func(message *string) (*string, error) {
					close(clientRecvExited)
					return message, nil
				},
				func(message *string) (*string, error) { return message, nil },
			)
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("relayBidiStream blocked waiting for silent clientStream.Recv")
		}

		// Simulate late message arriving after relayBidiStream returned and session.close() ran.
		close(releaseClientRecv)
		time.Sleep(30 * time.Millisecond)
		require.False(t, podSendOrCloseCalled.Load(), "podStream must not be touched after relayBidiStream returns")
		select {
		case <-clientRecvExited:
			t.Fatal("toPod must not run after relayBidiStream returns")
		default:
		}
	})

	t.Run("waits for in-flight podStream.Send to finish before returning", func(t *testing.T) {
		clientCtx := context.Background()
		podCtx, cancelPod := context.WithCancel(clientCtx)
		defer cancelPod()

		sendStarted := make(chan struct{})
		var sendCompleted atomic.Bool
		clientMsg := "hello"
		var sentOnce atomic.Bool

		clientStream := &fakeClientBidiStream{
			ctx: clientCtx,
			recv: func() (*string, error) {
				if sentOnce.CompareAndSwap(false, true) {
					return &clientMsg, nil
				}
				return nil, io.EOF
			},
		}
		podStream := &fakePodBidiStream{
			ctx: podCtx,
			recv: func() (*string, error) {
				<-sendStarted
				return nil, io.EOF
			},
			send: func(*string) error {
				close(sendStarted)
				<-podCtx.Done()
				time.Sleep(25 * time.Millisecond)
				sendCompleted.Store(true)
				return podCtx.Err()
			},
		}

		err := relayBidiStream(
			cancelPod,
			clientStream,
			podStream,
			func(message *string) (*string, error) { return message, nil },
			func(message *string) (*string, error) { return message, nil },
		)
		require.NoError(t, err)
		require.True(t, sendCompleted.Load(), "relayBidiStream returned while podStream.Send was still running")
	})
}

func TestGatewayListTerminalsPaginationAndNotFoundRewriting(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
	require.NoError(t, err)

	fakePod := &fakeTerminalPod{
		terminalsToReturn: []*pb.Terminal{
			{Name: "terminals/a", State: pb.Terminal_STATE_RUNNING},
			{Name: "terminals/b", State: pb.Terminal_STATE_RUNNING},
			{Name: "terminals/c", State: pb.Terminal_STATE_EXITED},
		},
		getErr:    status.Errorf(codes.NotFound, "terminal terminals/missing does not exist").Err(),
		deleteErr: status.Errorf(codes.NotFound, "terminal terminals/missing does not exist").Err(),
	}
	environment.service.dialExec = fakePod.dial

	// Paginate 3 terminals with page_size=2, then page_size=2 for the final page.
	listTerminalsRequest := &workspacegatewayservicepb.ListTerminalsRequest{
		Parent:   testWorkspace,
		PageSize: 2,
	}
	page1, err := environment.service.ListTerminals(ctx, listTerminalsRequest)
	require.NoError(t, err)
	require.NotEmpty(t, page1.GetNextPageToken())
	grpcrequire.Equal(t, &workspacegatewayservicepb.ListTerminalsResponse{
		Terminals: []*pb.Terminal{
			{Name: testWorkspace + "/terminals/a", State: pb.Terminal_STATE_RUNNING},
			{Name: testWorkspace + "/terminals/b", State: pb.Terminal_STATE_RUNNING},
		},
		NextPageToken: page1.GetNextPageToken(),
	}, page1)

	listTerminalsRequest2 := &workspacegatewayservicepb.ListTerminalsRequest{
		Parent:    testWorkspace,
		PageSize:  2,
		PageToken: page1.GetNextPageToken(),
	}
	page2, err := environment.service.ListTerminals(ctx, listTerminalsRequest2)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacegatewayservicepb.ListTerminalsResponse{
		Terminals: []*pb.Terminal{
			{Name: testWorkspace + "/terminals/c", State: pb.Terminal_STATE_EXITED},
		},
	}, page2)

	// Invalid page_token returns InvalidArgument.
	listTerminalsRequest3 := &workspacegatewayservicepb.ListTerminalsRequest{
		Parent:    testWorkspace,
		PageToken: "not-a-valid-page-token",
	}
	_, err = environment.service.ListTerminals(ctx, listTerminalsRequest3)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Proxied NotFound errors report the full gateway terminal resource name.
	missingName := testWorkspace + "/terminals/missing"
	getTerminalRequest := &workspacegatewayservicepb.GetTerminalRequest{Name: missingName}
	_, err = environment.service.GetTerminal(ctx, getTerminalRequest)
	grpcrequire.Error(t, codes.NotFound, err)
	require.ErrorContains(t, err, missingName)

	deleteTerminalRequest := &workspacegatewayservicepb.DeleteTerminalRequest{Name: missingName}
	_, err = environment.service.DeleteTerminal(ctx, deleteTerminalRequest)
	grpcrequire.Error(t, codes.NotFound, err)
	require.ErrorContains(t, err, missingName)
}
