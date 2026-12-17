package workspace_gateway_service

import (
	"context"
	"errors"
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
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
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
	_ = f.clientset.CoreV1().Pods(testNamespace).Delete(ctx, pod.Name(f.workspace.GetName()), metav1.DeleteOptions{})
	if _, err := f.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(f.workspace.GetName()), metav1.CreateOptions{}); err != nil {
		return nil, err
	}
	return &longrunningpb.Operation{Name: request.GetName(), Done: true}, nil
}

// fakeScheduler is the scheduler running the Exec: the job is at attempt and state, and progress fails
// FAILED_PRECONDITION whenever state is not RUNNING.
type fakeScheduler struct {
	schedulerservicepb.SchedulerServiceClient
	mutex       sync.Mutex
	attempt     int32
	state       schedulerpb.JobState
	getJobError error
	progress    []*workspacegatewayservicepb.ExecMetadata
}

func (f *fakeScheduler) GetJob(ctx context.Context, request *schedulerservicepb.GetJobRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.getJobError != nil {
		return nil, f.getJobError
	}
	return &schedulerpb.Job{Name: request.GetName(), AttemptCount: f.attempt, State: f.state}, nil
}

func (f *fakeScheduler) ReportJobProgress(ctx context.Context, request *schedulerservicepb.ReportJobProgressRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.state != schedulerpb.JobState_JOB_STATE_RUNNING {
		return nil, grpcstatus.Error(codes.FailedPrecondition, "job is not running")
	}
	execMetadata := &workspacegatewayservicepb.ExecMetadata{}
	if err := request.GetProgress().UnmarshalTo(execMetadata); err != nil {
		return nil, err
	}
	f.progress = append(f.progress, execMetadata)
	return &schedulerpb.Job{Name: request.GetName()}, nil
}

// fakeCommandServer is a pod's WorkspaceService: it records what it ran and where. block holds a command until it
// is cancelled; running refuses the first create, as for an earlier attempt's command, and forgotten has that
// command exit before the wait.
type fakeCommandServer struct {
	workspaceservicepb.WorkspaceServiceClient
	mutex            sync.Mutex
	podIPs           []string
	commands         []*workspaceservicepb.CreateCommandRequest
	waited           []string
	cancelled        []string
	running          bool
	forgotten        bool
	block            bool
	createError      error
	readFilesRequest *workspaceservicepb.ReadFilesRequest
	readFilesError   error
	edits            []*workspaceservicepb.EditFileRequest
	editError        error
}

func (f *fakeCommandServer) dial(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.podIPs = append(f.podIPs, workspacePod.Status.PodIP)
	return f, func() error { return nil }, nil
}

func (f *fakeCommandServer) CreateCommand(ctx context.Context, request *workspaceservicepb.CreateCommandRequest, _ ...grpc.CallOption) (*workspaceservicepb.Command, error) {
	f.mutex.Lock()
	f.commands = append(f.commands, request)
	refused := f.running && len(f.commands) == 1
	f.mutex.Unlock()
	if refused {
		return nil, grpcstatus.Error(codes.AlreadyExists, "command already runs")
	}
	if f.createError != nil {
		return nil, f.createError
	}
	if f.block {
		<-ctx.Done()
		return nil, grpcstatus.FromContextError(ctx.Err()).Err()
	}
	return exitedCommand("commands/"+request.GetCommandId(), request.GetCommand().GetCommand()), nil
}

func (f *fakeCommandServer) WaitCommand(ctx context.Context, request *workspaceservicepb.WaitCommandRequest, _ ...grpc.CallOption) (*workspaceservicepb.Command, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.waited = append(f.waited, request.GetName())
	if f.forgotten {
		return nil, grpcstatus.Error(codes.NotFound, "command does not exist")
	}
	return exitedCommand(request.GetName(), f.commands[0].GetCommand().GetCommand()), nil
}

func (f *fakeCommandServer) GetCommand(ctx context.Context, request *workspaceservicepb.GetCommandRequest, _ ...grpc.CallOption) (*workspaceservicepb.Command, error) {
	return &workspaceservicepb.Command{Name: request.GetName(), State: workspaceservicepb.Command_STATE_RUNNING, Output: "so far"}, nil
}

func (f *fakeCommandServer) CancelCommand(ctx context.Context, request *workspaceservicepb.CancelCommandRequest, _ ...grpc.CallOption) (*workspaceservicepb.Command, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.cancelled = append(f.cancelled, request.GetName())
	return &workspaceservicepb.Command{Name: request.GetName(), State: workspaceservicepb.Command_STATE_RUNNING}, nil
}

func (f *fakeCommandServer) EditFile(ctx context.Context, request *workspaceservicepb.EditFileRequest, _ ...grpc.CallOption) (*workspaceservicepb.EditFileResponse, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.edits = append(f.edits, request)
	if f.editError != nil {
		return nil, f.editError
	}
	return &workspaceservicepb.EditFileResponse{
		Results: []*pb.FileEditResult{{StartLine: 3, Snippet: "     3→new\n"}},
	}, nil
}

// exitedCommand is a command that exited cleanly, printing what it ran.
func exitedCommand(name, command string) *workspaceservicepb.Command {
	return &workspaceservicepb.Command{Name: name, Command: command, State: workspaceservicepb.Command_STATE_EXITED, Output: "ran " + command}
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
	scheduler := &fakeScheduler{attempt: 1, state: schedulerpb.JobState_JOB_STATE_RUNNING}
	service, err := New(&Opts{Namespace: testNamespace}, scheduler, manager, manager, nil)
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

	execRequest := &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "ls", WorkingDirectory: "sub", TimeoutSeconds: 5}
	response, err := environment.service.RunExec(asJob(), execRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacegatewayservicepb.ExecResponse{Output: "ran ls"}, response)
	require.Empty(t, environment.manager.starts)
	expected := &fakeCommandServer{
		podIPs:   []string{"10.0.0.7"},
		commands: []*workspaceservicepb.CreateCommandRequest{{CommandId: "job-1", Command: &workspaceservicepb.Command{Command: "ls", WorkingDirectory: "sub", TimeoutSeconds: 5}}},
	}
	require.Empty(t, cmp.Diff(expected.commands, environment.server.commands, protocmp.Transform()))
	require.Equal(t, expected.podIPs, environment.server.podIPs)
	require.Empty(t, cmp.Diff([]*workspacegatewayservicepb.ExecMetadata{{Name: testWorkspace, Attempt: 1}}, environment.scheduler.progress, protocmp.Transform()))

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
			response, err := environment.service.RunExec(asJob(), &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "pwd"})
			require.NoError(t, err)
			grpcrequire.Equal(t, &workspacegatewayservicepb.ExecResponse{Output: "ran pwd"}, response)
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
	for _, tc := range []struct {
		name      string
		running   bool
		forgotten bool
		// The response, and the creates and waits the attempt made.
		expected *workspacegatewayservicepb.ExecResponse
		creates  int
		waited   []string
	}{
		// The earlier attempt's command is gone with its pod: it runs again.
		{name: "new pod", expected: &workspacegatewayservicepb.ExecResponse{Output: "ran make", Rerun: true}, creates: 1},
		// It still runs: the attempt reattaches and nothing runs again.
		{name: "still running", running: true, expected: &workspacegatewayservicepb.ExecResponse{Output: "ran make"}, creates: 1, waited: []string{"commands/job-1"}},
		// It exited between the create and the wait, its outcome forgotten: it runs again.
		{name: "exited before the wait", running: true, forgotten: true, expected: &workspacegatewayservicepb.ExecResponse{Output: "ran make", Rerun: true}, creates: 2, waited: []string{"commands/job-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
			environment.scheduler.attempt = 2
			environment.server.running, environment.server.forgotten = tc.running, tc.forgotten
			execRequest := &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "make"}
			response, err := environment.service.RunExec(asJob(), execRequest)
			require.NoError(t, err)
			grpcrequire.Equal(t, tc.expected, response)
			require.Len(t, environment.server.commands, tc.creates)
			require.Equal(t, tc.waited, environment.server.waited)
			require.Empty(t, cmp.Diff([]*workspacegatewayservicepb.ExecMetadata{{Name: testWorkspace, Attempt: 2}}, environment.scheduler.progress, protocmp.Transform()))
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
		environment.scheduler.state = schedulerpb.JobState_JOB_STATE_CANCELLED
		environment.scheduler.mutex.Unlock()
	}()
	_, err := environment.service.RunExec(asJob(), &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "sleep 100"})
	grpcrequire.Error(t, codes.Canceled, err)
	environment.server.mutex.Lock()
	defer environment.server.mutex.Unlock()
	require.Equal(t, []string{"commands/job-1"}, environment.server.cancelled)

	// The attempt's start reports no output; each progress report while it runs carries its output so far.
	progress := environment.scheduler.progress
	require.GreaterOrEqual(t, len(progress), 2)
	expected := []*workspacegatewayservicepb.ExecMetadata{{Name: testWorkspace, Attempt: 1}, {Name: testWorkspace, Attempt: 1, Output: "so far"}}
	require.Empty(t, cmp.Diff(expected, progress[:2], protocmp.Transform()))
}

func TestRunExecCancelledByDispatcher(t *testing.T) {
	for _, tc := range []struct {
		name            string
		state           schedulerpb.JobState
		getJobError     error
		expectCancelled []string
	}{
		// Cancelled job: the gateway kills the pod's command.
		{
			name:            "cancelled",
			state:           schedulerpb.JobState_JOB_STATE_CANCELLED,
			expectCancelled: []string{"commands/job-1"},
		},
		// Dispatcher shutdown released the job back to PENDING: leave the command running so the next attempt reattaches.
		{
			name:  "released to pending",
			state: schedulerpb.JobState_JOB_STATE_PENDING,
		},
		// Deleted/purged job: kill the orphaned command.
		{
			name:            "job not found",
			state:           schedulerpb.JobState_JOB_STATE_CANCELLED,
			getJobError:     grpcstatus.Error(codes.NotFound, "job does not exist"),
			expectCancelled: []string{"commands/job-1"},
		},
		// Transient GetJob error: do not kill the command when the job state is unknown.
		{
			name:        "get job unavailable",
			state:       schedulerpb.JobState_JOB_STATE_PENDING,
			getJobError: grpcstatus.Error(codes.Unavailable, "scheduler unavailable"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			progressInterval = time.Hour
			environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
			environment.server.block = true
			ctx, cancel := context.WithCancel(asJob())
			go func() {
				time.Sleep(50 * time.Millisecond)
				environment.scheduler.mutex.Lock()
				environment.scheduler.state = tc.state
				environment.scheduler.getJobError = tc.getJobError
				environment.scheduler.mutex.Unlock()
				cancel()
			}()
			_, err := environment.service.RunExec(ctx, &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "sleep 100"})
			grpcrequire.Error(t, codes.Canceled, err)
			environment.server.mutex.Lock()
			defer environment.server.mutex.Unlock()
			require.Equal(t, tc.expectCancelled, environment.server.cancelled)
		})
	}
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
	_, err := environment.service.RunExec(ctx, &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "sleep 100"})
	grpcrequire.Error(t, codes.Canceled, err)
	environment.server.mutex.Lock()
	defer environment.server.mutex.Unlock()
	require.Empty(t, environment.server.cancelled)
}

func TestRunExecErrors(t *testing.T) {
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	environment.manager.startError = grpcstatus.New(codes.FailedPrecondition, "workspace is stopping")

	_, err := environment.service.RunExec(asJob(), &workspacegatewayservicepb.ExecRequest{Command: "ls"})
	grpcrequire.Error(t, codes.InvalidArgument, err)
	_, err = environment.service.RunExec(context.Background(), &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "ls"})
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	_, err = environment.service.RunExec(asJob(), &workspacegatewayservicepb.ExecRequest{Name: "organizations/o/users/u/workspaces/other", Command: "ls"})
	grpcrequire.Error(t, codes.NotFound, err)
	_, err = environment.service.RunExec(asJob(), &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "ls"})
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	require.Empty(t, environment.server.commands)
}

func (f *fakeCommandServer) ReadFiles(ctx context.Context, request *workspaceservicepb.ReadFilesRequest, _ ...grpc.CallOption) (*workspaceservicepb.ReadFilesResponse, error) {
	f.readFilesRequest = request
	if f.readFilesError != nil {
		return nil, f.readFilesError
	}
	return &workspaceservicepb.ReadFilesResponse{Results: []*pb.FileReadResult{{Path: "file", Content: "     1→text\n", TotalLines: 1}}}, nil
}

func TestReadFiles(t *testing.T) {
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	ctx := context.Background()
	request := &workspacegatewayservicepb.ReadFilesRequest{Files: []*pb.FileRead{{Path: "file"}}, MaxBytes: 100}
	_, err := environment.service.ReadFiles(ctx, request)
	grpcrequire.Error(t, codes.InvalidArgument, err)
	request.Name = "organizations/o/users/u/workspaces/other"
	_, err = environment.service.ReadFiles(ctx, request)
	grpcrequire.Error(t, codes.NotFound, err)
	require.Nil(t, environment.server.readFilesRequest)
	request.Name = testWorkspace
	response, err := environment.service.ReadFiles(ctx, request)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspaceservicepb.ReadFilesRequest{Files: request.Files, MaxBytes: 100}, environment.server.readFilesRequest)
	grpcrequire.Equal(t, &workspacegatewayservicepb.ReadFilesResponse{Results: []*pb.FileReadResult{{Path: "file", Content: "     1→text\n", TotalLines: 1}}}, response)
	environment.server.readFilesError = grpcstatus.Error(codes.Unavailable, "lost pod")
	_, err = environment.service.ReadFiles(ctx, request)
	require.Equal(t, environment.server.readFilesError, err)
}

func TestEditFile(t *testing.T) {
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(context.Background(), readyPod(testWorkspace), metav1.CreateOptions{})
	require.NoError(t, err)

	editFileRequest := &workspacegatewayservicepb.EditFileRequest{
		Name:  testWorkspace,
		Path:  "main.go",
		Edits: []*pb.FileEdit{{OldString: "old", NewString: "new"}},
	}
	response, err := environment.service.EditFile(context.Background(), editFileRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacegatewayservicepb.EditFileResponse{
		Results: []*pb.FileEditResult{{StartLine: 3, Snippet: "     3→new\n"}},
	}, response)
	require.Empty(t, environment.manager.starts)
	expected := []*workspaceservicepb.EditFileRequest{{
		Path:  "main.go",
		Edits: []*pb.FileEdit{{OldString: "old", NewString: "new"}},
	}}
	require.Empty(t, cmp.Diff(expected, environment.server.edits, protocmp.Transform()))

	// The call counts as use.
	workspacePod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(context.Background(), pod.Name(testWorkspace), metav1.GetOptions{})
	require.NoError(t, err)
	_, ok := pod.LastActiveTime(workspacePod)
	require.True(t, ok)

	// Batched edits forward cleanly to the pod.
	batchRequest := &workspacegatewayservicepb.EditFileRequest{
		Name: testWorkspace,
		Path: "main.go",
		Edits: []*pb.FileEdit{
			{OldString: "a", NewString: "b"},
			{OldString: "c", NewString: "d"},
		},
	}
	_, err = environment.service.EditFile(context.Background(), batchRequest)
	require.NoError(t, err)
	expectedBatch := &workspaceservicepb.EditFileRequest{
		Path: "main.go",
		Edits: []*pb.FileEdit{
			{OldString: "a", NewString: "b"},
			{OldString: "c", NewString: "d"},
		},
	}
	require.Empty(t, cmp.Diff(expectedBatch, environment.server.edits[1], protocmp.Transform()))
}

func TestEditFileStartsWorkspace(t *testing.T) {
	environment := newTestEnvironment(t, pb.Workspace_STATE_STOPPED)
	editFileRequest := &workspacegatewayservicepb.EditFileRequest{
		Name:  testWorkspace,
		Path:  "main.go",
		Edits: []*pb.FileEdit{{OldString: "old"}},
	}
	_, err := environment.service.EditFile(context.Background(), editFileRequest)
	require.NoError(t, err)
	require.Len(t, environment.manager.starts, 1)
}

func TestEditFileErrors(t *testing.T) {
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(context.Background(), readyPod(testWorkspace), metav1.CreateOptions{})
	require.NoError(t, err)

	_, err = environment.service.EditFile(context.Background(), &workspacegatewayservicepb.EditFileRequest{Path: "main.go", Edits: []*pb.FileEdit{{OldString: "old"}}})
	grpcrequire.Error(t, codes.InvalidArgument, err)
	_, err = environment.service.EditFile(context.Background(), &workspacegatewayservicepb.EditFileRequest{Name: "organizations/o/users/u/workspaces/other", Path: "main.go", Edits: []*pb.FileEdit{{OldString: "old"}}})
	grpcrequire.Error(t, codes.NotFound, err)
	require.Empty(t, environment.server.edits)

	// The pod's error reaches the caller unwrapped.
	environment.server.editError = grpcstatus.Error(codes.FailedPrecondition, "No replacement was performed")
	_, err = environment.service.EditFile(context.Background(), &workspacegatewayservicepb.EditFileRequest{Name: testWorkspace, Path: "main.go", Edits: []*pb.FileEdit{{OldString: "old"}}})
	require.Equal(t, environment.server.editError, err)
}

func TestRunExecOOMKilled(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	workspacePod := readyPod(testWorkspace)
	workspacePod.UID = "pod-uid-1"
	_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, workspacePod, metav1.CreateOptions{})
	require.NoError(t, err)

	// Mark the pod OOMKilled as soon as the command fails Unavailable (simulating kubelet updating status).
	environment.server.createError = grpcstatus.Error(codes.Unavailable, "transport is closing")
	oomPod := workspacePod.DeepCopy()
	oomPod.Status.Phase = corev1.PodFailed
	oomPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "workspace-server",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137}},
	}}
	go func() {
		time.Sleep(50 * time.Millisecond)
		_, _ = environment.clientset.CoreV1().Pods(testNamespace).UpdateStatus(ctx, oomPod, metav1.UpdateOptions{})
	}()

	response, err := environment.service.RunExec(asJob(), &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "heavy"})
	require.NoError(t, err)
	require.Equal(t, int32(137), response.GetExitCode())
	require.Contains(t, response.GetOutput(), "OOM-killed")
	// Gateway kicked off StartWorkspace so workspace-manager records the OOM and starts a fresh pod.
	require.Len(t, environment.manager.starts, 1)
}

func TestRunExecEndedPodRestarts(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
	endedPod := readyPod(testWorkspace)
	endedPod.Status.Phase = corev1.PodFailed
	_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, endedPod, metav1.CreateOptions{})
	require.NoError(t, err)

	response, err := environment.service.RunExec(asJob(), &workspacegatewayservicepb.ExecRequest{Name: testWorkspace, Command: "echo ok"})
	require.NoError(t, err)
	require.Equal(t, int32(0), response.GetExitCode())
	require.Len(t, environment.manager.starts, 1)
}

func TestPodLookupContextErrors(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name     string
		podErr   error
		expected codes.Code
	}{
		{name: "canceled", podErr: context.Canceled, expected: codes.Canceled},
		{name: "deadline exceeded", podErr: context.DeadlineExceeded, expected: codes.DeadlineExceeded},
		{name: "non-context error", podErr: errors.New("apiserver unavailable"), expected: codes.Internal},
	}

	for _, testCase := range cases {
		t.Run("existingRunningPod/"+testCase.name, func(t *testing.T) {
			environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
			environment.clientset.PrependReactor("get", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				return true, nil, testCase.podErr
			})
			listListeningPortsRequest := &workspacegatewayservicepb.ListListeningPortsRequest{Parent: testWorkspace}
			_, err := environment.service.ListListeningPorts(ctx, listListeningPortsRequest)
			grpcrequire.Error(t, testCase.expected, err)
		})

		t.Run("runningPod/"+testCase.name, func(t *testing.T) {
			environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
			environment.clientset.PrependReactor("get", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				return true, nil, testCase.podErr
			})
			readFilesRequest := &workspacegatewayservicepb.ReadFilesRequest{
				Name:  testWorkspace,
				Files: []*pb.FileRead{{Path: "file"}},
			}
			_, err := environment.service.ReadFiles(ctx, readFilesRequest)
			grpcrequire.Error(t, testCase.expected, err)
		})

		t.Run("touch/"+testCase.name, func(t *testing.T) {
			environment := newTestEnvironment(t, pb.Workspace_STATE_RUNNING)
			_, err := environment.clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPod(testWorkspace), metav1.CreateOptions{})
			require.NoError(t, err)
			environment.clientset.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				return true, nil, testCase.podErr
			})
			editFileRequest := &workspacegatewayservicepb.EditFileRequest{
				Name:  testWorkspace,
				Path:  "main.go",
				Edits: []*pb.FileEdit{{OldString: "old", NewString: "new"}},
			}
			_, err = environment.service.EditFile(ctx, editFileRequest)
			grpcrequire.Error(t, testCase.expected, err)
		})
	}
}
