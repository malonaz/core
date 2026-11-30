package workspace_gateway

import (
	"context"
	"sync"
	"testing"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacemanagerservicepb "github.com/malonaz/core/genproto/workspace/workspace_manager_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
	"github.com/malonaz/core/go/workspace/pod"
)

const (
	testNamespace = "workspaces"
	testWorkspace = "organizations/o/users/u/workspaces/agent-1"
)

// fakeManager is the WorkspaceManagerService and its Operations: a start creates a ready pod, or fails
// with startError.
type fakeManager struct {
	workspacemanagerservicepb.WorkspaceManagerServiceClient
	longrunningpb.OperationsClient
	clientset  *fake.Clientset
	workspace  *pb.Workspace
	startError *grpcstatus.Status
	mutex      sync.Mutex
	starts     []*workspacemanagerservicepb.StartWorkspaceRequest
}

func (f *fakeManager) GetWorkspace(ctx context.Context, request *workspacemanagerservicepb.GetWorkspaceRequest, _ ...grpc.CallOption) (*pb.Workspace, error) {
	if request.GetName() != f.workspace.GetName() {
		return nil, grpcstatus.Error(codes.NotFound, "no workspace")
	}
	return f.workspace, nil
}

func (f *fakeManager) StartWorkspace(ctx context.Context, request *workspacemanagerservicepb.StartWorkspaceRequest, _ ...grpc.CallOption) (*longrunningpb.Operation, error) {
	f.mutex.Lock()
	f.starts = append(f.starts, request)
	f.mutex.Unlock()
	return &longrunningpb.Operation{Name: "operations/start"}, nil
}

func (f *fakeManager) WaitOperation(ctx context.Context, request *longrunningpb.WaitOperationRequest, _ ...grpc.CallOption) (*longrunningpb.Operation, error) {
	if f.startError != nil {
		return &longrunningpb.Operation{Name: request.GetName(), Done: true, Result: &longrunningpb.Operation_Error{Error: f.startError.Proto()}}, nil
	}
	if _, err := f.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(f.workspace.GetName()), metav1.CreateOptions{}); err != nil {
		return nil, err
	}
	return &longrunningpb.Operation{Name: request.GetName(), Done: true}, nil
}

// fakeWorkspaceServer is a pod's WorkspaceService: it records what it ran and where.
type fakeWorkspaceServer struct {
	workspaceservicepb.WorkspaceServiceClient
	mutex    sync.Mutex
	podIPs   []string
	commands []string
}

func (f *fakeWorkspaceServer) dial(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.podIPs = append(f.podIPs, workspacePod.Status.PodIP)
	return f, func() error { return nil }, nil
}

func (f *fakeWorkspaceServer) Exec(ctx context.Context, request *workspaceservicepb.ExecRequest, _ ...grpc.CallOption) (*workspaceservicepb.ExecResponse, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.commands = append(f.commands, request.GetCommand())
	return &workspaceservicepb.ExecResponse{Output: "ran " + request.GetCommand()}, nil
}

func readyPod(workspace string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: pod.Name(workspace), Namespace: testNamespace},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      "10.0.0.7",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

type testEnvironment struct {
	service   *Service
	manager   *fakeManager
	server    *fakeWorkspaceServer
	clientset *fake.Clientset
}

func newTestEnvironment(t *testing.T, state pb.Workspace_State) *testEnvironment {
	clientset := fake.NewClientset()
	manager := &fakeManager{
		clientset: clientset,
		workspace: &pb.Workspace{Name: testWorkspace, State: state, Etag: "etag-1"},
	}
	service, err := New(&Opts{Namespace: testNamespace}, manager, manager)
	require.NoError(t, err)
	server := &fakeWorkspaceServer{}
	service.pods = pod.NewPods(clientset, testNamespace)
	service.dialExec = server.dial
	_, err = service.Start(context.Background(), nil)
	require.NoError(t, err)
	return &testEnvironment{service: service, manager: manager, server: server, clientset: clientset}
}

func execIn(workspace string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(WorkspaceMetadataKey, workspace))
}

func TestExecRunningWorkspace(t *testing.T) {
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(context.Background(), readyPod(testWorkspace), metav1.CreateOptions{})
	require.NoError(t, err)

	response, err := environment.service.Exec(execIn(testWorkspace), &workspaceservicepb.ExecRequest{Command: "ls"})
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspaceservicepb.ExecResponse{Output: "ran ls"}, response)
	require.Empty(t, environment.manager.starts)
	require.Equal(t, &fakeWorkspaceServer{podIPs: []string{"10.0.0.7"}, commands: []string{"ls"}}, environment.server)

	// The call counts as use.
	workspacePod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(context.Background(), pod.Name(testWorkspace), metav1.GetOptions{})
	require.NoError(t, err)
	_, ok := pod.LastActiveTime(workspacePod)
	require.True(t, ok)
}

func TestExecStartsWorkspace(t *testing.T) {
	for _, state := range []pb.Workspace_State{pb.Workspace_STATE_STOPPED, pb.Workspace_STATE_RUNNING} {
		t.Run(state.String(), func(t *testing.T) {
			// Stopped, or running with its pod lost: either is started first.
			environment := newTestEnvironment(t, state)
			response, err := environment.service.Exec(execIn(testWorkspace), &workspaceservicepb.ExecRequest{Command: "pwd"})
			require.NoError(t, err)
			grpcrequire.Equal(t, &workspaceservicepb.ExecResponse{Output: "ran pwd"}, response)
			expected := &workspacemanagerservicepb.StartWorkspaceRequest{
				Name:      testWorkspace,
				RequestId: uuid.NewV5(workspaceNamespace, testWorkspace+"/etag-1").String(),
			}
			require.Len(t, environment.manager.starts, 1)
			grpcrequire.Equal(t, expected, environment.manager.starts[0])
		})
	}
}

func TestExecErrors(t *testing.T) {
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	environment.manager.startError = grpcstatus.New(codes.FailedPrecondition, "workspace is stopping")
	request := &workspaceservicepb.ExecRequest{Command: "ls"}

	_, err := environment.service.Exec(context.Background(), request)
	grpcrequire.Error(t, codes.InvalidArgument, err)
	_, err = environment.service.Exec(execIn("organizations/o/users/u/workspaces/other"), request)
	grpcrequire.Error(t, codes.NotFound, err)
	_, err = environment.service.Exec(execIn(testWorkspace), request)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	require.Empty(t, environment.server.commands)
}
