package workspace_gateway

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacemanagerservicepb "github.com/malonaz/core/genproto/workspace/workspace_manager_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
	"github.com/malonaz/core/go/workspace/pod"
)

const (
	testNamespace = "workspaces"
	testWorkspace = "organizations/o/users/u/workspaces/agent-1"
	testJob       = "organizations/o/users/u/jobs/job-1"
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

// fakeScheduler is the scheduler running the Exec: the job is at attempt, and progress fails FAILED_PRECONDITION
// once cancelled.
type fakeScheduler struct {
	schedulerservicepb.SchedulerServiceClient
	mutex     sync.Mutex
	attempt   int32
	cancelled bool
	progress  []*workspaceservicepb.ExecMetadata
}

func (f *fakeScheduler) GetJob(ctx context.Context, request *schedulerservicepb.GetJobRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	return &schedulerpb.Job{Name: request.GetName(), AttemptCount: f.attempt}, nil
}

func (f *fakeScheduler) ReportJobProgress(ctx context.Context, request *schedulerservicepb.ReportJobProgressRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.cancelled {
		return nil, grpcstatus.Error(codes.FailedPrecondition, "job is not running")
	}
	execMetadata := &workspaceservicepb.ExecMetadata{}
	if err := request.GetProgress().UnmarshalTo(execMetadata); err != nil {
		return nil, err
	}
	f.progress = append(f.progress, execMetadata)
	return &schedulerpb.Job{Name: request.GetName()}, nil
}

// fakeCommandServer is a pod's CommandService: it records what it ran and where. block holds a command until it
// is cancelled.
type fakeCommandServer struct {
	workspaceservicepb.CommandServiceClient
	mutex     sync.Mutex
	podIPs    []string
	commands  []*workspaceservicepb.RunCommandRequest
	cancelled []string
	attached  bool
	block     bool
}

func (f *fakeCommandServer) dial(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.CommandServiceClient, func() error, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.podIPs = append(f.podIPs, workspacePod.Status.PodIP)
	return f, func() error { return nil }, nil
}

func (f *fakeCommandServer) RunCommand(ctx context.Context, request *workspaceservicepb.RunCommandRequest, _ ...grpc.CallOption) (*workspaceservicepb.RunCommandResponse, error) {
	f.mutex.Lock()
	f.commands = append(f.commands, request)
	f.mutex.Unlock()
	if f.block {
		<-ctx.Done()
		return nil, grpcstatus.FromContextError(ctx.Err()).Err()
	}
	return &workspaceservicepb.RunCommandResponse{Output: "ran " + request.GetCommand(), Attached: f.attached}, nil
}

func (f *fakeCommandServer) CancelCommand(ctx context.Context, request *workspaceservicepb.CancelCommandRequest, _ ...grpc.CallOption) (*workspaceservicepb.CancelCommandResponse, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.cancelled = append(f.cancelled, request.GetId())
	return &workspaceservicepb.CancelCommandResponse{}, nil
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
	scheduler *fakeScheduler
	server    *fakeCommandServer
	clientset *fake.Clientset
}

func newTestEnvironment(t *testing.T, state pb.Workspace_State) *testEnvironment {
	clientset := fake.NewClientset()
	manager := &fakeManager{
		clientset: clientset,
		workspace: &pb.Workspace{Name: testWorkspace, State: state, Etag: "etag-1"},
	}
	scheduler := &fakeScheduler{attempt: 1}
	service, err := New(&Opts{Namespace: testNamespace}, scheduler, manager, manager)
	require.NoError(t, err)
	server := &fakeCommandServer{}
	service.pods = pod.NewPods(clientset, testNamespace)
	service.dialExec = server.dial
	_, err = service.Start(context.Background(), nil)
	require.NoError(t, err)
	return &testEnvironment{service: service, manager: manager, scheduler: scheduler, server: server, clientset: clientset}
}

// asJob is the dispatcher's call running the job.
func asJob() context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(scheduler.JobMetadataKey, testJob))
}

func TestRunExecRunningWorkspace(t *testing.T) {
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(context.Background(), readyPod(testWorkspace), metav1.CreateOptions{})
	require.NoError(t, err)

	execRequest := &workspaceservicepb.ExecRequest{Name: testWorkspace, Command: "ls", WorkingDirectory: "sub", TimeoutSeconds: 5}
	response, err := environment.service.RunExec(asJob(), execRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspaceservicepb.ExecResponse{Output: "ran ls"}, response)
	require.Empty(t, environment.manager.starts)
	expected := &fakeCommandServer{
		podIPs:   []string{"10.0.0.7"},
		commands: []*workspaceservicepb.RunCommandRequest{{Id: testJob, Command: "ls", WorkingDirectory: "sub", TimeoutSeconds: 5}},
	}
	require.Empty(t, cmp.Diff(expected.commands, environment.server.commands, protocmp.Transform()))
	require.Equal(t, expected.podIPs, environment.server.podIPs)
	require.Empty(t, cmp.Diff([]*workspaceservicepb.ExecMetadata{{Name: testWorkspace, Attempt: 1}}, environment.scheduler.progress, protocmp.Transform()))

	// The call counts as use.
	workspacePod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(context.Background(), pod.Name(testWorkspace), metav1.GetOptions{})
	require.NoError(t, err)
	_, ok := pod.LastActiveTime(workspacePod)
	require.True(t, ok)
}

func TestRunExecStartsWorkspace(t *testing.T) {
	for _, state := range []pb.Workspace_State{pb.Workspace_STATE_STOPPED, pb.Workspace_STATE_RUNNING} {
		t.Run(state.String(), func(t *testing.T) {
			// Stopped, or running with its pod lost: either is started first.
			environment := newTestEnvironment(t, state)
			response, err := environment.service.RunExec(asJob(), &workspaceservicepb.ExecRequest{Name: testWorkspace, Command: "pwd"})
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

func TestRunExecRetry(t *testing.T) {
	for _, attached := range []bool{false, true} {
		t.Run(fmt.Sprint("attached=", attached), func(t *testing.T) {
			// A retry that reattaches to the pod's command did not run it again.
			environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
			environment.scheduler.attempt = 2
			environment.server.attached = attached
			response, err := environment.service.RunExec(asJob(), &workspaceservicepb.ExecRequest{Name: testWorkspace, Command: "make"})
			require.NoError(t, err)
			grpcrequire.Equal(t, &workspaceservicepb.ExecResponse{Output: "ran make", Rerun: !attached}, response)
			require.Empty(t, cmp.Diff([]*workspaceservicepb.ExecMetadata{{Name: testWorkspace, Attempt: 2}}, environment.scheduler.progress, protocmp.Transform()))
		})
	}
}

func TestRunExecCancelled(t *testing.T) {
	progressInterval = 10 * time.Millisecond
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	environment.server.block = true
	go func() {
		time.Sleep(50 * time.Millisecond)
		environment.scheduler.mutex.Lock()
		environment.scheduler.cancelled = true
		environment.scheduler.mutex.Unlock()
	}()
	_, err := environment.service.RunExec(asJob(), &workspaceservicepb.ExecRequest{Name: testWorkspace, Command: "sleep 100"})
	grpcrequire.Error(t, codes.Canceled, err)
	environment.server.mutex.Lock()
	defer environment.server.mutex.Unlock()
	require.Equal(t, []string{testJob}, environment.server.cancelled)
}

func TestRunExecCancelledByDispatcher(t *testing.T) {
	// The dispatcher cancels the call of a job that left RUNNING before the progress report notices.
	progressInterval = time.Hour
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	environment.server.block = true
	ctx, cancel := context.WithCancel(asJob())
	go func() {
		time.Sleep(50 * time.Millisecond)
		environment.scheduler.mutex.Lock()
		environment.scheduler.cancelled = true
		environment.scheduler.mutex.Unlock()
		cancel()
	}()
	_, err := environment.service.RunExec(ctx, &workspaceservicepb.ExecRequest{Name: testWorkspace, Command: "sleep 100"})
	grpcrequire.Error(t, codes.Canceled, err)
	environment.server.mutex.Lock()
	defer environment.server.mutex.Unlock()
	require.Equal(t, []string{testJob}, environment.server.cancelled)
}

func TestRunExecLostCall(t *testing.T) {
	// A call lost while the job still runs leaves the command for the retry to reattach to.
	progressInterval = time.Hour
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	environment.server.block = true
	ctx, cancel := context.WithCancel(asJob())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	_, err := environment.service.RunExec(ctx, &workspaceservicepb.ExecRequest{Name: testWorkspace, Command: "sleep 100"})
	grpcrequire.Error(t, codes.Canceled, err)
	environment.server.mutex.Lock()
	defer environment.server.mutex.Unlock()
	require.Empty(t, environment.server.cancelled)
}

func TestRunExecErrors(t *testing.T) {
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	environment.manager.startError = grpcstatus.New(codes.FailedPrecondition, "workspace is stopping")

	_, err := environment.service.RunExec(asJob(), &workspaceservicepb.ExecRequest{Command: "ls"})
	grpcrequire.Error(t, codes.InvalidArgument, err)
	_, err = environment.service.RunExec(context.Background(), &workspaceservicepb.ExecRequest{Name: testWorkspace, Command: "ls"})
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	_, err = environment.service.RunExec(asJob(), &workspaceservicepb.ExecRequest{Name: "organizations/o/users/u/workspaces/other", Command: "ls"})
	grpcrequire.Error(t, codes.NotFound, err)
	_, err = environment.service.RunExec(asJob(), &workspaceservicepb.ExecRequest{Name: testWorkspace, Command: "ls"})
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	require.Empty(t, environment.server.commands)
}
