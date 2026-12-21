package workspace_manager_service

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"

	"github.com/malonaz/core/gengo/workspace/model"
	"github.com/malonaz/core/gengo/workspace/store"
	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacemanagerservicepb "github.com/malonaz/core/genproto/workspace/workspace_manager_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/postgres"
	testserver "github.com/malonaz/core/go/postgres/test_server"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
	"github.com/malonaz/core/go/workspace/pod"
)

const (
	// migrationsDirectory holds the workspace database's migrations, provided to the test as data.
	migrationsDirectory = "go/workspace/migrations"
	testNamespace       = "workspaces"
	testNode            = "node-a"
)

// testPostgresClient is shared by every test: isolate tests by user.
var testPostgresClient *postgres.Client

func TestMain(m *testing.M) {
	testserver.RunWithPostgres(context.Background(), m, slog.Default(), &testPostgresClient, nil, "", os.ReadFile, migrationsDirectory)
}

// call is a call a fake recorded.
type call struct {
	method    string
	name      string
	workspace string
	mode      pb.Mount_Mode
}

// fakeFilesystems is the FilesystemService: it records calls, attachments and snapshots, and
// refuses the filesystems in refuse.
type fakeFilesystems struct {
	filesystemservicepb.FilesystemServiceClient
	mutex       sync.Mutex
	filesystems map[string]*pb.Filesystem
	refuse      map[string]bool
	calls       []call
	snapshots   []*filesystemservicepb.CreateSnapshotRequest
	measures    []*filesystemservicepb.MeasureFilesystemRequest
	measureErr  error
	measureHook func(ctx context.Context) error
	setNodes    []*filesystemservicepb.SetFilesystemNodeRequest
	setNodeErr  error
}

func (f *fakeFilesystems) AttachFilesystem(ctx context.Context, request *filesystemservicepb.AttachFilesystemRequest, _ ...grpc.CallOption) (*pb.Filesystem, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.calls = append(f.calls, call{method: "attach", name: request.GetName(), workspace: request.GetWorkspace(), mode: request.GetMode()})
	if f.refuse[request.GetName()] {
		return nil, status.Errorf(codes.FailedPrecondition, "written by another workspace").Err()
	}
	filesystem := f.filesystems[request.GetName()]
	filesystem.Attachments = removeAttachment(filesystem.Attachments, request.GetWorkspace())
	filesystem.Attachments = append(filesystem.Attachments, &pb.Attachment{Workspace: request.GetWorkspace(), Mode: request.GetMode()})
	return filesystem, nil
}

func (f *fakeFilesystems) DetachFilesystem(ctx context.Context, request *filesystemservicepb.DetachFilesystemRequest, _ ...grpc.CallOption) (*pb.Filesystem, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.calls = append(f.calls, call{method: "detach", name: request.GetName(), workspace: request.GetWorkspace()})
	filesystem := f.filesystems[request.GetName()]
	filesystem.Attachments = removeAttachment(filesystem.Attachments, request.GetWorkspace())
	return filesystem, nil
}

// ListFilesystems serves the one filter workspace-manager sends, on a workspace's attachments.
func (f *fakeFilesystems) ListFilesystems(ctx context.Context, request *filesystemservicepb.ListFilesystemsRequest, _ ...grpc.CallOption) (*filesystemservicepb.ListFilesystemsResponse, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	workspace, err := strconv.Unquote(strings.TrimPrefix(request.GetFilter(), "attachments.workspace:"))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "unexpected filter %q", request.GetFilter()).Err()
	}
	response := &filesystemservicepb.ListFilesystemsResponse{}
	for _, filesystem := range f.filesystems {
		if len(removeAttachment(filesystem.Attachments, workspace)) != len(filesystem.Attachments) {
			response.Filesystems = append(response.Filesystems, filesystem)
		}
	}
	slices.SortFunc(response.Filesystems, compareFilesystemNames)
	return response, nil
}

// removeAttachment returns attachments without the workspace's.
func removeAttachment(attachments []*pb.Attachment, workspace string) []*pb.Attachment {
	var kept []*pb.Attachment
	for _, attachment := range attachments {
		if attachment.GetWorkspace() != workspace {
			kept = append(kept, attachment)
		}
	}
	return kept
}

func compareFilesystemNames(a, b *pb.Filesystem) int {
	return strings.Compare(a.GetName(), b.GetName())
}

func (f *fakeFilesystems) GetFilesystem(ctx context.Context, request *filesystemservicepb.GetFilesystemRequest, _ ...grpc.CallOption) (*pb.Filesystem, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	filesystem, ok := f.filesystems[request.GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "filesystem does not exist").Err()
	}
	return filesystem, nil
}

// MeasureFilesystem records the measure, and fails with measureErr.
func (f *fakeFilesystems) MeasureFilesystem(ctx context.Context, request *filesystemservicepb.MeasureFilesystemRequest, _ ...grpc.CallOption) (*pb.Filesystem, error) {
	f.mutex.Lock()
	f.measures = append(f.measures, request)
	measureHook := f.measureHook
	measureErr := f.measureErr
	filesystem := f.filesystems[request.GetName()]
	f.mutex.Unlock()
	if measureHook != nil {
		if err := measureHook(ctx); err != nil {
			return nil, err
		}
	}
	if measureErr != nil {
		return nil, measureErr
	}
	return filesystem, nil
}

// SetFilesystemNode records the call, updates the filesystem's node, and fails with setNodeErr.
func (f *fakeFilesystems) SetFilesystemNode(ctx context.Context, request *filesystemservicepb.SetFilesystemNodeRequest, _ ...grpc.CallOption) (*pb.Filesystem, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.setNodes = append(f.setNodes, request)
	if f.setNodeErr != nil {
		return nil, f.setNodeErr
	}
	filesystem, ok := f.filesystems[request.GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "filesystem does not exist").Err()
	}
	if request.GetCurrentNode() == "" || filesystem.GetNode() == request.GetCurrentNode() {
		filesystem.Node = request.GetNode()
	}
	return filesystem, nil
}

// CreateSnapshot returns a done operation.
func (f *fakeFilesystems) CreateSnapshot(ctx context.Context, request *filesystemservicepb.CreateSnapshotRequest, _ ...grpc.CallOption) (*longrunningpb.Operation, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.snapshots = append(f.snapshots, request)
	snapshot := &pb.Snapshot{Name: request.GetParent() + "/snapshots/s" + strconv.Itoa(len(f.snapshots))}
	response, err := anypb.New(snapshot)
	if err != nil {
		return nil, err
	}
	return &longrunningpb.Operation{Name: "operations/" + snapshot.GetName(), Done: true, Result: &longrunningpb.Operation_Response{Response: response}}, nil
}

// fakeScheduler records the jobs operations start, and returns the job of a request id in
// requestIDToJob as the one it already has. createErr fails every create.
type fakeScheduler struct {
	schedulerservicepb.SchedulerServiceClient
	mutex          sync.Mutex
	created        []*schedulerservicepb.CreateJobRequest
	requestIDToJob map[string]*schedulerpb.Job
	createErr      error
}

func (f *fakeScheduler) CreateJob(ctx context.Context, request *schedulerservicepb.CreateJobRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.created = append(f.created, request)
	if f.createErr != nil {
		return nil, f.createErr
	}
	if job, ok := f.requestIDToJob[request.GetRequestId()]; ok {
		return job, nil
	}
	jobRn, err := schedulerpb.NewJobRn(request.GetParent(), "j"+strconv.Itoa(len(f.created)))
	if err != nil {
		return nil, err
	}
	return &schedulerpb.Job{Name: jobRn.String()}, nil
}

// fakeSecrets is every pod's WorkspaceService.
type fakeSecrets struct {
	workspaceservicepb.WorkspaceServiceClient
	mutex sync.Mutex
	pods  []string
	sets  []*workspaceservicepb.UpdateEnvironmentRequest
}

func (f *fakeSecrets) dial(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.pods = append(f.pods, workspacePod.Name)
	return f, f.close, nil
}

func (f *fakeSecrets) close() error { return nil }

func (f *fakeSecrets) UpdateEnvironment(ctx context.Context, request *workspaceservicepb.UpdateEnvironmentRequest, _ ...grpc.CallOption) (*workspaceservicepb.Environment, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.sets = append(f.sets, request)
	return request.GetEnvironment(), nil
}

type testEnvironment struct {
	service     *Service
	clientset   *fake.Clientset
	filesystems *fakeFilesystems
	scheduler   *fakeScheduler
	secrets     *fakeSecrets
	kubeletNode *syncNode
	userRn      *pb.UserRn
	user        string
	repo        string
	shared      string
}

func (e *testEnvironment) jobName(id string) string {
	return (&schedulerpb.UserJobRn{Organization: e.userRn.Organization, User: e.userRn.User, Job: id}).String()
}

type syncNode struct {
	mutex sync.Mutex
	name  string
}

func (n *syncNode) get() string {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return n.name
}

func (n *syncNode) set(name string) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.name = name
}

// newTestEnvironment returns a service over the test database and fakes, with a LOCAL repo and a
// SHARED filesystem of a user of its own. A kubelet runs every pod created on testNode.
func newTestEnvironment(t *testing.T) *testEnvironment {
	t.Helper()
	userRn := &pb.UserRn{Organization: "o", User: uuid.MustNewV7().String()}
	user := userRn.String()
	repo, shared := userRn.FilesystemRn("repo").String(), userRn.FilesystemRn("shared").String()
	filesystems := &fakeFilesystems{
		filesystems: map[string]*pb.Filesystem{
			repo:   {Name: repo, Kind: pb.Filesystem_KIND_LOCAL},
			shared: {Name: shared, Kind: pb.Filesystem_KIND_SHARED},
		},
		refuse: map[string]bool{},
	}
	scheduler := &fakeScheduler{}
	caCertFile, caKeyFile := writeTestCA(t)
	opts := &Opts{
		Namespace:      testNamespace,
		Image:          "workspace-server:1",
		PodCACertFile:  caCertFile,
		PodCAKeyFile:   caKeyFile,
		CPURequest:     "250m",
		CPULimit:       "2",
		MemoryRequest:  "512Mi",
		MemoryLimit:    "2Gi",
		IdleTimeout:    30 * time.Minute,
		MaxRunDuration: 12 * time.Hour,
		SnapshotIdle:   2 * time.Minute,
	}
	service, err := New(opts, store.New(testPostgresClient), scheduler, filesystems, nil)
	require.NoError(t, err)
	clientset := fake.NewClientset()
	secrets := &fakeSecrets{}
	service.pods = pod.NewPods(clientset, testNamespace)
	service.certificates = pod.NewCertificates(clientset, testNamespace, caCertFile, caKeyFile)
	service.dialSecrets = secrets.dial
	kubeletNode := &syncNode{name: testNode}
	runKubelet(t, clientset, kubeletNode)
	return &testEnvironment{
		service:     service,
		clientset:   clientset,
		filesystems: filesystems,
		scheduler:   scheduler,
		secrets:     secrets,
		kubeletNode: kubeletNode,
		userRn:      userRn,
		user:        user,
		repo:        repo,
		shared:      shared,
	}
}

// writeTestCA writes a CA signing the pods' certificates.
func writeTestCA(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "workspace pods"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(1000 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	directory := t.TempDir()
	certFile, keyFile = filepath.Join(directory, "ca.crt"), filepath.Join(directory, "ca.key")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certFile, keyFile
}

// runKubelet schedules every pod created on kubeletNode and marks it ready.
func runKubelet(t *testing.T, clientset *fake.Clientset, kubeletNode *syncNode) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pods := clientset.CoreV1().Pods(testNamespace)
	watcher, err := pods.Watch(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	go scheduleAndReady(ctx, pods, watcher, kubeletNode)
}

// scheduleAndReady puts every pod the watcher sees added on kubeletNode, running and ready.
func scheduleAndReady(ctx context.Context, pods corev1client.PodInterface, watcher watch.Interface, kubeletNode *syncNode) {
	defer watcher.Stop()
	for event := range watcher.ResultChan() {
		created, ok := event.Object.(*corev1.Pod)
		if event.Type != watch.Added || !ok {
			continue
		}
		created = created.DeepCopy()
		created.Spec.NodeName = kubeletNode.get()
		scheduled, err := pods.Update(ctx, created, metav1.UpdateOptions{})
		if err != nil {
			continue
		}
		scheduled.Status = corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      "10.0.0.7",
			StartTime:  &metav1.Time{Time: time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)},
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		}
		pods.UpdateStatus(ctx, scheduled, metav1.UpdateOptions{})
	}
}

func (e *testEnvironment) createWorkspace(t *testing.T, id string) (*pb.Workspace, error) {
	t.Helper()
	createWorkspaceRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
		Parent:      e.user,
		WorkspaceId: id,
		Workspace: &pb.Workspace{Mounts: []*pb.Mount{
			{Filesystem: e.repo, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE},
			{Filesystem: e.shared, Path: "/shared", Mode: pb.Mount_MODE_READ_ONLY},
		}},
	}
	return e.service.CreateWorkspace(context.Background(), createWorkspaceRequest)
}

func (e *testEnvironment) startWorkspace(t *testing.T, name string) *pb.Workspace {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{Name: name}
	workspace, err := e.service.RunStartWorkspace(ctx, startWorkspaceRequest)
	require.NoError(t, err)
	return workspace
}

func (e *testEnvironment) getWorkspace(t *testing.T, name string) (*pb.Workspace, error) {
	t.Helper()
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: name}
	return e.service.GetWorkspace(context.Background(), getWorkspaceRequest)
}

func (e *testEnvironment) podNames(t *testing.T) []string {
	t.Helper()
	podList, err := e.clientset.CoreV1().Pods(testNamespace).List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	var names []string
	for _, listed := range podList.Items {
		names = append(names, listed.Name)
	}
	return names
}

// requireProtosEqual compares values holding protos.
func requireProtosEqual(t *testing.T, expected, actual any) {
	t.Helper()
	diff := cmp.Diff(expected, actual, protocmp.Transform(), cmp.AllowUnexported(call{}))
	require.Empty(t, diff, diff)
}

func TestCreateWorkspace(t *testing.T) {
	t.Run("attaches its mounts, STOPPED", func(t *testing.T) {
		environment := newTestEnvironment(t)
		workspace, err := environment.createWorkspace(t, "w1")
		require.NoError(t, err)
		require.Equal(t, pb.Workspace_STATE_STOPPED, workspace.GetState())
		requireProtosEqual(t, []call{
			{method: "attach", name: environment.repo, workspace: workspace.GetName(), mode: pb.Mount_MODE_READ_WRITE},
			{method: "attach", name: environment.shared, workspace: workspace.GetName(), mode: pb.Mount_MODE_READ_ONLY},
		}, environment.filesystems.calls)
		require.Empty(t, environment.podNames(t))
	})

	t.Run("a refused writer undoes the create", func(t *testing.T) {
		environment := newTestEnvironment(t)
		environment.filesystems.refuse[environment.repo] = true
		_, err := environment.createWorkspace(t, "w1")
		grpcrequire.Error(t, codes.FailedPrecondition, err)

		name := environment.userRn.WorkspaceRn("w1").String()
		_, err = environment.getWorkspace(t, name)
		grpcrequire.Error(t, codes.NotFound, err)
		requireProtosEqual(t, []call{
			{method: "attach", name: environment.repo, workspace: name, mode: pb.Mount_MODE_READ_WRITE},
		}, environment.filesystems.calls)
	})
}

func TestWorkspaceLifecycle(t *testing.T) {
	environment := newTestEnvironment(t)
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	name := created.GetName()
	podName := pod.Name(name)

	// Start: the pod runs, and the workspace records it.
	running := environment.startWorkspace(t, name)
	expected := &pb.Workspace{
		Name:           name,
		CreateTime:     running.GetCreateTime(),
		UpdateTime:     running.GetUpdateTime(),
		Etag:           running.GetEtag(),
		Mounts:         created.GetMounts(),
		State:          pb.Workspace_STATE_RUNNING,
		Node:           testNode,
		StartTime:      running.GetStartTime(),
		LastActiveTime: running.GetLastActiveTime(),
	}
	grpcrequire.Equal(t, expected, running)
	require.Equal(t, time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC), running.GetStartTime().AsTime())
	require.Equal(t, []string{podName}, environment.podNames(t))
	grpcrequire.Equal(t, running, environment.startWorkspace(t, name))

	// Secrets reach the running pod.
	secrets := []*workspaceservicepb.Secret{{EnvVar: "GH_TOKEN", Value: []byte("token")}}
	setWorkspaceSecretsRequest := &workspacemanagerservicepb.SetWorkspaceSecretsRequest{Name: name, Secrets: secrets}
	setWorkspaceSecretsResponse, err := environment.service.SetWorkspaceSecrets(context.Background(), setWorkspaceSecretsRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacemanagerservicepb.SetWorkspaceSecretsResponse{Applied: true}, setWorkspaceSecretsResponse)
	require.Equal(t, []string{podName}, environment.secrets.pods)
	updateEnvironmentRequest := &workspaceservicepb.UpdateEnvironmentRequest{
		Environment: &workspaceservicepb.Environment{Name: "environment", Secrets: secrets},
		UpdateMask:  &fieldmaskpb.FieldMask{Paths: []string{"secrets"}},
	}
	requireProtosEqual(t, []*workspaceservicepb.UpdateEnvironmentRequest{updateEnvironmentRequest}, environment.secrets.sets)

	// A turn snapshots the LOCAL read-write mount only.
	snapshotJob := (&schedulerpb.RootJobRn{Job: "snapshot"}).String()
	stopJob := (&schedulerpb.RootJobRn{Job: "stop"}).String()
	snapshotWorkspaceRequest := &workspacemanagerservicepb.SnapshotWorkspaceRequest{Name: name, Turn: "turn-1"}
	snapshotWorkspaceResponse, err := environment.service.RunSnapshotWorkspace(jobContext(snapshotJob), snapshotWorkspaceRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacemanagerservicepb.SnapshotWorkspaceResponse{Snapshots: []string{environment.repo + "/snapshots/s1"}}, snapshotWorkspaceResponse)

	// Stop: a last snapshot, then the pod goes.
	stopWorkspaceRequest := &workspacemanagerservicepb.StopWorkspaceRequest{Name: name}
	stopped, err := environment.service.RunStopWorkspace(jobContext(stopJob), stopWorkspaceRequest)
	require.NoError(t, err)
	expected = &pb.Workspace{
		Name:           name,
		CreateTime:     stopped.GetCreateTime(),
		UpdateTime:     stopped.GetUpdateTime(),
		Etag:           stopped.GetEtag(),
		Mounts:         created.GetMounts(),
		State:          pb.Workspace_STATE_STOPPED,
		LastActiveTime: running.GetLastActiveTime(),
	}
	grpcrequire.Equal(t, expected, stopped)
	require.Empty(t, environment.podNames(t))
	requireProtosEqual(t, []*filesystemservicepb.CreateSnapshotRequest{
		{
			Parent:    environment.repo,
			Snapshot:  &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_TURN, Turn: "turn-1"},
			RequestId: uuid.NewV5(snapshotNamespace, snapshotJob+"/"+environment.repo).String(),
		},
		{
			Parent:    environment.repo,
			Snapshot:  &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_STOP},
			RequestId: uuid.NewV5(snapshotNamespace, stopJob+"/"+environment.repo).String(),
		},
	}, environment.filesystems.snapshots)

	// Stopping again, or setting secrets once stopped, does nothing.
	again, err := environment.service.RunStopWorkspace(jobContext(stopJob), stopWorkspaceRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, stopped, again)
	setWorkspaceSecretsResponse, err = environment.service.SetWorkspaceSecrets(context.Background(), setWorkspaceSecretsRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacemanagerservicepb.SetWorkspaceSecretsResponse{}, setWorkspaceSecretsResponse)
}

func TestRunStartWorkspaceLostPod(t *testing.T) {
	environment := newTestEnvironment(t)
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	environment.startWorkspace(t, created.GetName())

	// Its node lost: the workspace still reads RUNNING, but its pod is gone.
	require.NoError(t, environment.service.pods.Delete(context.Background(), pod.Name(created.GetName())))
	restarted := environment.startWorkspace(t, created.GetName())
	require.Equal(t, pb.Workspace_STATE_RUNNING, restarted.GetState())
	require.Equal(t, []string{pod.Name(created.GetName())}, environment.podNames(t))
}

func TestRunStartWorkspaceRacingStart(t *testing.T) {
	environment := newTestEnvironment(t)
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	environment.startWorkspace(t, created.GetName())

	// Mid-start, a racing start records the workspace RUNNING first.
	starting := &pb.Workspace{State: pb.Workspace_STATE_STARTING}
	_, err = environment.service.updateWorkspace(context.Background(), created.GetName(), nil, starting, "state")
	require.NoError(t, err)
	var once sync.Once
	environment.clientset.PrependReactor("get", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		once.Do(func() {
			running := &pb.Workspace{State: pb.Workspace_STATE_RUNNING}
			_, err = environment.service.updateWorkspace(context.Background(), created.GetName(), nil, running, "state")
		})
		return false, nil, nil
	})
	started := environment.startWorkspace(t, created.GetName())
	require.NoError(t, err)
	require.Equal(t, pb.Workspace_STATE_RUNNING, started.GetState())
}

func TestWorkspacePodCertificate(t *testing.T) {
	environment := newTestEnvironment(t)
	var failSecretWrites atomic.Bool
	failSecretWrites.Store(true)
	for _, verb := range []string{"create", "update"} {
		environment.clientset.PrependReactor(verb, "secrets", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
			if failSecretWrites.Load() {
				return true, nil, errors.New("apiserver down")
			}
			return false, nil, nil
		})
	}
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	secrets := environment.clientset.CoreV1().Secrets(testNamespace)
	secretName := pod.TLSSecretName(pod.Name(created.GetName()))

	// A failed write does not fail the start: the pod waits on its volume, for the reconciler.
	running := environment.startWorkspace(t, created.GetName())
	require.Equal(t, pb.Workspace_STATE_RUNNING, running.GetState())
	_, err = secrets.Get(context.Background(), secretName, metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err))
	require.NoError(t, environment.service.reconcile(context.Background()))
	_, err = secrets.Get(context.Background(), secretName, metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err))

	failSecretWrites.Store(false)
	require.NoError(t, environment.service.reconcile(context.Background()))
	workspacePod, err := environment.service.pods.Get(context.Background(), pod.Name(created.GetName()))
	require.NoError(t, err)
	secret, err := secrets.Get(context.Background(), secretName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: workspacePod.Name, UID: workspacePod.UID}}, secret.OwnerReferences)

	// A fresh certificate is kept.
	require.NoError(t, environment.service.reconcile(context.Background()))
	kept, err := secrets.Get(context.Background(), secretName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, secret, kept)
}

func TestNewRuntimeRequiresPodCA(t *testing.T) {
	_, err := newRuntime(&Opts{
		Namespace:      testNamespace,
		Image:          "workspace-server:1",
		PodCACertFile:  "ca.crt",
		CPURequest:     "250m",
		CPULimit:       "2",
		MemoryRequest:  "512Mi",
		MemoryLimit:    "2Gi",
		IdleTimeout:    5 * time.Minute,
		MaxRunDuration: time.Hour,
		SnapshotIdle:   2 * time.Minute,
	})
	require.ErrorContains(t, err, "pod-ca-cert-file and pod-ca-key-file are required unless disable-tls")
}

func TestRunStartWorkspaceOverQuota(t *testing.T) {
	environment := newTestEnvironment(t)
	environment.filesystems.filesystems[environment.shared].QuotaBytes = 100
	environment.filesystems.filesystems[environment.shared].UsedBytes = 101
	mounts := []*pb.Mount{{Filesystem: environment.shared, Path: "/shared", Mode: pb.Mount_MODE_READ_WRITE}}
	createWorkspaceRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
		Parent:      environment.user,
		WorkspaceId: "w1",
		Workspace:   &pb.Workspace{Mounts: mounts},
	}
	created, err := environment.service.CreateWorkspace(context.Background(), createWorkspaceRequest)
	require.NoError(t, err)

	// The pod mounts it read-only; the workspace keeps its read-write mount.
	running := environment.startWorkspace(t, created.GetName())
	requireProtosEqual(t, mounts, running.GetMounts())
	workspacePod, err := environment.service.pods.Get(context.Background(), pod.Name(created.GetName()))
	require.NoError(t, err)
	readOnly, certsMode := true, int32(0o400)
	expected := corev1.PodSpec{
		Volumes: []corev1.Volume{
			{Name: "mount-0", VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
				Driver:           "workspaces.onikisu",
				ReadOnly:         &readOnly,
				VolumeAttributes: map[string]string{"filesystem": environment.shared, "kind": "shared", "readOnly": "true", "quotaBytes": "100"},
			}}},
			{Name: "certs", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: pod.TLSSecretName(workspacePod.Name), DefaultMode: &certsMode}}},
		},
		Containers: []corev1.Container{{VolumeMounts: []corev1.VolumeMount{
			{Name: "mount-0", MountPath: "/shared", ReadOnly: true},
			{Name: "certs", MountPath: "/etc/certs", ReadOnly: true},
		}}},
	}
	actual := corev1.PodSpec{
		Volumes:    workspacePod.Spec.Volumes[1:],
		Containers: []corev1.Container{{VolumeMounts: workspacePod.Spec.Containers[0].VolumeMounts[1:]}},
	}
	require.Equal(t, expected, actual)
	require.True(t, pod.HasMounts(workspacePod, running.GetMounts()))
}

func TestSnapshotWorkspaceMeasuresShared(t *testing.T) {
	environment := newTestEnvironment(t)
	createWorkspaceRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
		Parent:      environment.user,
		WorkspaceId: "w1",
		Workspace: &pb.Workspace{Mounts: []*pb.Mount{
			{Filesystem: environment.repo, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE},
			{Filesystem: environment.shared, Path: "/shared", Mode: pb.Mount_MODE_READ_WRITE},
		}},
	}
	created, err := environment.service.CreateWorkspace(context.Background(), createWorkspaceRequest)
	require.NoError(t, err)
	environment.startWorkspace(t, created.GetName())

	// A turn snapshots the LOCAL mount and measures the SHARED one on the workspace's node.
	snapshotJob := (&schedulerpb.RootJobRn{Job: "snapshot"}).String()
	stopJob := (&schedulerpb.RootJobRn{Job: "stop"}).String()
	snapshotWorkspaceRequest := &workspacemanagerservicepb.SnapshotWorkspaceRequest{Name: created.GetName(), Turn: "turn-1"}
	snapshotWorkspaceResponse, err := environment.service.RunSnapshotWorkspace(jobContext(snapshotJob), snapshotWorkspaceRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &workspacemanagerservicepb.SnapshotWorkspaceResponse{Snapshots: []string{environment.repo + "/snapshots/s1"}}, snapshotWorkspaceResponse)

	// A failed measure does not fail the stop.
	environment.filesystems.measureErr = status.Errorf(codes.Unavailable, "agent down").Err()
	stopWorkspaceRequest := &workspacemanagerservicepb.StopWorkspaceRequest{Name: created.GetName()}
	stopped, err := environment.service.RunStopWorkspace(jobContext(stopJob), stopWorkspaceRequest)
	require.NoError(t, err)
	require.Equal(t, pb.Workspace_STATE_STOPPED, stopped.GetState())

	measureFilesystemRequest := &filesystemservicepb.MeasureFilesystemRequest{Name: environment.shared, Node: testNode}
	requireProtosEqual(t, []*filesystemservicepb.MeasureFilesystemRequest{measureFilesystemRequest, measureFilesystemRequest}, environment.filesystems.measures)
	requireProtosEqual(t, []*filesystemservicepb.CreateSnapshotRequest{
		{
			Parent:    environment.repo,
			Snapshot:  &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_TURN, Turn: "turn-1"},
			RequestId: uuid.NewV5(snapshotNamespace, snapshotJob+"/"+environment.repo).String(),
		},
		{
			Parent:    environment.repo,
			Snapshot:  &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_STOP},
			RequestId: uuid.NewV5(snapshotNamespace, stopJob+"/"+environment.repo).String(),
		},
	}, environment.filesystems.snapshots)
}

func TestUpdateWorkspaceMounts(t *testing.T) {
	environment := newTestEnvironment(t)
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	name := created.GetName()
	environment.startWorkspace(t, name)
	environment.filesystems.calls = nil

	mounts := []*pb.Mount{{Filesystem: environment.repo, Path: "/repo", Mode: pb.Mount_MODE_READ_WRITE}}
	updateWorkspaceRequest := &workspacemanagerservicepb.UpdateWorkspaceRequest{
		Workspace:  &pb.Workspace{Name: name, Mounts: mounts},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"mounts"}},
	}
	updated, err := environment.service.UpdateWorkspace(context.Background(), updateWorkspaceRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.Workspace{Mounts: mounts, State: pb.Workspace_STATE_STARTING}, &pb.Workspace{Mounts: updated.GetMounts(), State: updated.GetState()})
	requireProtosEqual(t, []call{
		{method: "attach", name: environment.repo, workspace: name, mode: pb.Mount_MODE_READ_WRITE},
		{method: "detach", name: environment.shared, workspace: name},
	}, environment.filesystems.calls)
	// The old pod went; a StartWorkspace operation brings the new one.
	require.Empty(t, environment.podNames(t))
	require.Len(t, environment.scheduler.created, 1)
	payload, err := environment.scheduler.created[0].GetJob().GetPayload().UnmarshalNew()
	require.NoError(t, err)
	startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{Name: name, RequestId: uuid.NewV5(workspaceNamespace, name+"/"+updated.GetEtag()).String()}
	grpcrequire.Equal(t, startWorkspaceRequest, payload)

	restarted := environment.startWorkspace(t, name)
	require.Equal(t, pb.Workspace_STATE_RUNNING, restarted.GetState())

	// A labels change leaves the pod alone.
	updateWorkspaceRequest = &workspacemanagerservicepb.UpdateWorkspaceRequest{
		Workspace:  &pb.Workspace{Name: name, Labels: map[string]string{"agent": "a1"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}},
	}
	_, err = environment.service.UpdateWorkspace(context.Background(), updateWorkspaceRequest)
	require.NoError(t, err)
	require.Equal(t, []string{pod.Name(name)}, environment.podNames(t))
}

// TestUpdateWorkspaceConverges retries a mounts change whose first call stored the mounts, then failed.
func TestUpdateWorkspaceConverges(t *testing.T) {
	environment := newTestEnvironment(t)
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	name := created.GetName()
	environment.startWorkspace(t, name)
	mounts := []*pb.Mount{{Filesystem: environment.repo, Path: "/repo", Mode: pb.Mount_MODE_READ_WRITE}}
	updateWorkspaceRequest := &workspacemanagerservicepb.UpdateWorkspaceRequest{
		Workspace:  &pb.Workspace{Name: name, Mounts: mounts},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"mounts"}},
	}
	_, err = environment.service.WorkspaceManagerServiceServer.UpdateWorkspace(context.Background(), updateWorkspaceRequest)
	require.NoError(t, err)
	environment.filesystems.calls = nil

	updated, err := environment.service.UpdateWorkspace(context.Background(), updateWorkspaceRequest)
	require.NoError(t, err)
	require.Equal(t, pb.Workspace_STATE_STARTING, updated.GetState())
	// The shared filesystem stays attached until the retry detaches it.
	requireProtosEqual(t, []call{
		{method: "attach", name: environment.repo, workspace: name, mode: pb.Mount_MODE_READ_WRITE},
		{method: "detach", name: environment.shared, workspace: name},
	}, environment.filesystems.calls)
	// The pod built with the old mounts goes; a start brings one with the stored mounts.
	require.Empty(t, environment.podNames(t))
	startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{Name: name, RequestId: uuid.NewV5(workspaceNamespace, name+"/"+updated.GetEtag()).String()}
	requireProtosEqual(t, map[string][]proto.Message{name: {startWorkspaceRequest}}, environment.workspaceToJobs(t))
	restarted := environment.startWorkspace(t, name)
	require.Equal(t, pb.Workspace_STATE_RUNNING, restarted.GetState())

	// Once converged, a retry changes nothing.
	environment.filesystems.calls = nil
	again, err := environment.service.UpdateWorkspace(context.Background(), updateWorkspaceRequest)
	require.NoError(t, err)
	// The generated update rewrites the row whatever changed.
	expected := proto.CloneOf(restarted)
	expected.UpdateTime, expected.Etag = again.GetUpdateTime(), again.GetEtag()
	grpcrequire.Equal(t, expected, again)
	requireProtosEqual(t, []call{{method: "attach", name: environment.repo, workspace: name, mode: pb.Mount_MODE_READ_WRITE}}, environment.filesystems.calls)
	require.Equal(t, []string{pod.Name(name)}, environment.podNames(t))
}

func TestStopWorkspaceETag(t *testing.T) {
	environment := newTestEnvironment(t)
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	name := created.GetName()
	running := environment.startWorkspace(t, name)

	// Refused while running, before any operation starts.
	stopWorkspaceRequest := &workspacemanagerservicepb.StopWorkspaceRequest{Name: name, Etag: created.GetEtag()}
	_, err = environment.service.StopWorkspace(context.Background(), stopWorkspaceRequest)
	grpcrequire.Error(t, codes.Aborted, err)
	require.Empty(t, environment.scheduler.created)

	// The run ignores the etag: a retried job finishes the stop its first attempt began.
	stopWorkspaceRequest.Etag = running.GetEtag()
	_, err = environment.service.StopWorkspace(context.Background(), stopWorkspaceRequest)
	require.NoError(t, err)
	stopping := &pb.Workspace{State: pb.Workspace_STATE_STOPPING}
	_, err = environment.service.updateWorkspace(context.Background(), name, nil, stopping, "state")
	require.NoError(t, err)
	stopped, err := environment.service.RunStopWorkspace(jobContext(newJob()), stopWorkspaceRequest)
	require.NoError(t, err)
	require.Equal(t, pb.Workspace_STATE_STOPPED, stopped.GetState())

	// Stopped, the stale etag reaches the operation already started.
	_, err = environment.service.StopWorkspace(context.Background(), stopWorkspaceRequest)
	require.NoError(t, err)
	require.Len(t, environment.scheduler.created, 2)
}

func TestStartAfterFailedOperation(t *testing.T) {
	environment := newTestEnvironment(t)
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	name := created.GetName()
	parent := environment.user
	failedRequestID := uuid.NewV5(workspaceNamespace, name+"/"+created.GetEtag()).String()
	failed := &schedulerpb.Job{
		Name:  environment.jobName("failed"),
		State: schedulerpb.JobState_JOB_STATE_FAILED,
		Error: status.Errorf(codes.Unavailable, "waiting for pod: deadline exceeded").Proto(),
	}
	running := &schedulerpb.Job{Name: environment.jobName("running"), State: schedulerpb.JobState_JOB_STATE_RUNNING}
	retriedRequestID := uuid.NewV5(workspaceNamespace, failedRequestID+"/"+parent+"/operations/failed").String()
	environment.scheduler.requestIDToJob = map[string]*schedulerpb.Job{failedRequestID: failed, retriedRequestID: running}

	// The etag is unchanged since the failed start: a retry joins a new one, as do the next.
	startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{Name: name, RequestId: failedRequestID}
	for range 2 {
		operation, err := environment.service.StartWorkspace(context.Background(), startWorkspaceRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &longrunningpb.Operation{Name: parent + "/operations/running"}, operation)
	}
	var requestIDs []string
	for _, created := range environment.scheduler.created {
		requestIDs = append(requestIDs, created.GetRequestId())
	}
	require.Equal(t, []string{failedRequestID, retriedRequestID, failedRequestID, retriedRequestID}, requestIDs)
	grpcrequire.Equal(t, startWorkspaceRequest, &workspacemanagerservicepb.StartWorkspaceRequest{Name: name, RequestId: failedRequestID})

	t.Run("a stop too", func(t *testing.T) {
		environment.scheduler.created = nil
		stopWorkspaceRequest := &workspacemanagerservicepb.StopWorkspaceRequest{Name: name, RequestId: failedRequestID}
		operation, err := environment.service.StopWorkspace(context.Background(), stopWorkspaceRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &longrunningpb.Operation{Name: parent + "/operations/running"}, operation)
		require.Len(t, environment.scheduler.created, 2)
	})
}

func TestDeleteWorkspace(t *testing.T) {
	environment := newTestEnvironment(t)
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	name := created.GetName()
	environment.startWorkspace(t, name)
	environment.filesystems.calls = nil

	deleteWorkspaceRequest := &workspacemanagerservicepb.DeleteWorkspaceRequest{Name: name}
	_, err = environment.service.DeleteWorkspace(context.Background(), deleteWorkspaceRequest)
	require.NoError(t, err)
	require.Empty(t, environment.podNames(t))
	requireProtosEqual(t, []call{
		{method: "detach", name: environment.repo, workspace: name},
		{method: "detach", name: environment.shared, workspace: name},
	}, environment.filesystems.calls)
	_, err = environment.getWorkspace(t, name)
	grpcrequire.Error(t, codes.NotFound, err)

	deleteWorkspaceRequest.AllowMissing = true
	_, err = environment.service.DeleteWorkspace(context.Background(), deleteWorkspaceRequest)
	require.NoError(t, err)
}

func TestReconcilePods(t *testing.T) {
	environment := newTestEnvironment(t)
	now := time.Now()
	active := environment.reapablePod(t, "active", now.Add(-time.Hour), now.Add(-time.Minute))
	quiet := environment.reapablePod(t, "quiet", now.Add(-time.Hour), now.Add(-5*time.Minute))
	idle := environment.reapablePod(t, "idle", now.Add(-time.Hour), now.Add(-31*time.Minute))
	overrun := environment.reapablePod(t, "overrun", now.Add(-13*time.Hour), now.Add(-time.Minute))
	// An orphan: its workspace was deleted without it.
	orphan := environment.reapablePod(t, "orphan", now.Add(-time.Hour), now.Add(-time.Hour))
	_, err := environment.service.WorkspaceManagerServiceServer.DeleteWorkspace(context.Background(), &workspacemanagerservicepb.DeleteWorkspaceRequest{Name: orphan.Annotations[pod.AnnotationWorkspace]})
	require.NoError(t, err)

	require.NoError(t, environment.service.reconcile(context.Background()))
	require.NoError(t, environment.service.reconcile(context.Background()))

	// Each pass starts the same operation: its request id derives from the pod, and a snapshot's also from its last use.
	requireProtosEqual(t, map[string][]proto.Message{
		quiet.Annotations[pod.AnnotationWorkspace]:   {idleSnapshotRequest(quiet), idleSnapshotRequest(quiet)},
		idle.Annotations[pod.AnnotationWorkspace]:    {reapStopRequest(idle), reapStopRequest(idle)},
		overrun.Annotations[pod.AnnotationWorkspace]: {reapStopRequest(overrun), reapStopRequest(overrun)},
	}, environment.workspaceToJobs(t))
	require.ElementsMatch(t, []string{active.Name, quiet.Name, idle.Name, overrun.Name}, environment.podNames(t))

	// Used again since: a snapshot of its own.
	used := now.Add(-3 * time.Minute)
	quiet.Annotations[pod.AnnotationLastActive] = used.UTC().Format(time.RFC3339)
	quiet, err = environment.clientset.CoreV1().Pods(testNamespace).Update(context.Background(), quiet, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, environment.service.reconcile(context.Background()))
	snapshots := environment.workspaceToJobs(t)[quiet.Annotations[pod.AnnotationWorkspace]]
	require.Len(t, snapshots, 3)
	requireProtosEqual(t, idleSnapshotRequest(quiet), snapshots[2])
	require.NotEqual(t, snapshots[0].(*workspacemanagerservicepb.SnapshotWorkspaceRequest).GetRequestId(), snapshots[2].(*workspacemanagerservicepb.SnapshotWorkspaceRequest).GetRequestId())
}

func TestExpiredProxyKeepalive(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	service := &Service{
		opts: &Opts{
			IdleTimeout:    5 * time.Minute,
			ProxyMaxIdle:   30 * time.Minute,
			MaxRunDuration: 12 * time.Hour,
		},
	}

	makePod := func(createdAgo, activeAgo time.Duration, proxiedAgo *time.Duration) *corev1.Pod {
		annotations := map[string]string{
			pod.AnnotationLastActive: now.Add(-activeAgo).UTC().Format(time.RFC3339),
		}
		if proxiedAgo != nil {
			annotations[pod.AnnotationLastProxied] = now.Add(-*proxiedAgo).UTC().Format(time.RFC3339)
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				CreationTimestamp: metav1.NewTime(now.Add(-createdAgo)),
				Annotations:       annotations,
			},
		}
	}
	durationPtr := func(duration time.Duration) *time.Duration { return &duration }

	// Active proxied traffic within ProxyMaxIdle keeps an otherwise-idle pod alive.
	require.False(t, service.expired(makePod(time.Hour, 20*time.Minute, durationPtr(time.Minute)), now))
	// Stale proxied traffic past IdleTimeout reaps even within ProxyMaxIdle.
	require.True(t, service.expired(makePod(time.Hour, 20*time.Minute, durationPtr(5*time.Minute)), now))
	// Live proxied traffic past ProxyMaxIdle reaps so forgotten tabs cannot hold pods indefinitely.
	require.True(t, service.expired(makePod(time.Hour, 30*time.Minute, durationPtr(30*time.Second)), now))
	// MaxRunDuration still overrides live proxied traffic.
	require.True(t, service.expired(makePod(12*time.Hour, 10*time.Minute, durationPtr(30*time.Second)), now))
	// ProxyMaxIdle=0 disables proxy keepalive.
	service.opts.ProxyMaxIdle = 0
	require.True(t, service.expired(makePod(time.Hour, 10*time.Minute, durationPtr(30*time.Second)), now))

	// Negative ProxyMaxIdle is rejected by newRuntime.
	_, err := newRuntime(&Opts{
		Namespace:      testNamespace,
		Image:          "workspace-server:1",
		CPURequest:     "250m",
		CPULimit:       "2",
		MemoryRequest:  "512Mi",
		MemoryLimit:    "2Gi",
		DisableTLS:     true,
		IdleTimeout:    5 * time.Minute,
		ProxyMaxIdle:   -time.Minute,
		MaxRunDuration: time.Hour,
		SnapshotIdle:   2 * time.Minute,
	})
	require.Error(t, err)
}

func TestReconcileWorkspaces(t *testing.T) {
	environment := newTestEnvironment(t)
	now := time.Now()

	// RUNNING, its pod lost with its node.
	lost, err := environment.createWorkspace(t, "lost")
	require.NoError(t, err)
	lost = environment.startWorkspace(t, lost.GetName())
	err = environment.clientset.CoreV1().Pods(testNamespace).Delete(context.Background(), pod.Name(lost.GetName()), metav1.DeleteOptions{})
	require.NoError(t, err)
	// RUNNING with a pod in use: left alone.
	environment.reapablePod(t, "healthy", now, now)
	// RUNNING, its pod built with mounts a failed change replaced.
	staleMounts, err := environment.createWorkspace(t, "stale-mounts")
	require.NoError(t, err)
	environment.startWorkspace(t, staleMounts.GetName())
	updateWorkspaceRequest := &workspacemanagerservicepb.UpdateWorkspaceRequest{
		Workspace:  &pb.Workspace{Name: staleMounts.GetName()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"mounts"}},
	}
	_, err = environment.service.WorkspaceManagerServiceServer.UpdateWorkspace(context.Background(), updateWorkspaceRequest)
	require.NoError(t, err)
	refreshPodTimes(t, environment, staleMounts.GetName(), now)
	// STARTING, a start in flight: left alone.
	environment.setState(t, "starting", pb.Workspace_STATE_STARTING, now)
	stuckStarting := environment.setState(t, "stuck-starting", pb.Workspace_STATE_STARTING, now.Add(-11*time.Minute))
	stuckStopping := environment.setState(t, "stuck-stopping", pb.Workspace_STATE_STOPPING, now.Add(-25*time.Minute))

	require.NoError(t, environment.service.reconcile(context.Background()))
	require.NoError(t, environment.service.reconcile(context.Background()))

	// Each pass starts the same operation: its request id derives from the etag.
	start := &workspacemanagerservicepb.StartWorkspaceRequest{
		Name:      lost.GetName(),
		RequestId: uuid.NewV5(workspaceNamespace, lost.GetName()+"/"+lost.GetEtag()).String(),
	}
	stopStarting := &workspacemanagerservicepb.StopWorkspaceRequest{
		Name:      stuckStarting.GetName(),
		RequestId: uuid.NewV5(workspaceNamespace, stuckStarting.GetName()+"/"+stuckStarting.GetEtag()).String(),
	}
	// Stuck past two timeouts: its second retry.
	stopStopping := &workspacemanagerservicepb.StopWorkspaceRequest{
		Name:      stuckStopping.GetName(),
		RequestId: uuid.NewV5(workspaceNamespace, stuckStopping.GetName()+"/"+stuckStopping.GetEtag()+"/2").String(),
	}
	// Restarted once: going STARTING changed its etag, and a fresh start is left alone.
	restarting, err := environment.getWorkspace(t, staleMounts.GetName())
	require.NoError(t, err)
	require.Equal(t, pb.Workspace_STATE_STARTING, restarting.GetState())
	restart := &workspacemanagerservicepb.StartWorkspaceRequest{
		Name:      staleMounts.GetName(),
		RequestId: uuid.NewV5(workspaceNamespace, staleMounts.GetName()+"/"+restarting.GetEtag()).String(),
	}
	requireProtosEqual(t, map[string][]proto.Message{
		staleMounts.GetName():   {restart},
		lost.GetName():          {start, start},
		stuckStarting.GetName(): {stopStarting, stopStarting},
		stuckStopping.GetName(): {stopStopping, stopStopping},
	}, environment.workspaceToJobs(t))
}

func TestReconcileDeletedPods(t *testing.T) {
	t.Run("snapshots a RUNNING workspace before releasing its pod", func(t *testing.T) {
		environment := newTestEnvironment(t)
		now := time.Now()
		pending := environment.deletedPod(t, "pending", pb.Workspace_STATE_RUNNING, now.Add(-time.Minute))
		succeeded := environment.deletedPod(t, "succeeded", pb.Workspace_STATE_RUNNING, now.Add(-time.Minute))
		failed := environment.deletedPod(t, "failed", pb.Workspace_STATE_RUNNING, now.Add(-time.Minute))
		// Its snapshot still running past stuckTimeout: its node is likely lost.
		stuck := environment.deletedPod(t, "stuck", pb.Workspace_STATE_RUNNING, now.Add(-11*time.Minute))
		// The stop snapshots and releases it.
		stopping := environment.deletedPod(t, "stopping", pb.Workspace_STATE_STOPPING, now.Add(-time.Minute))
		stuckStopping := environment.deletedPod(t, "stuck-stopping", pb.Workspace_STATE_STOPPING, now.Add(-11*time.Minute))
		orphan := environment.deletedPod(t, "orphan", pb.Workspace_STATE_RUNNING, now.Add(-time.Minute))
		deleteWorkspaceRequest := &workspacemanagerservicepb.DeleteWorkspaceRequest{Name: orphan.Annotations[pod.AnnotationWorkspace]}
		_, err := environment.service.WorkspaceManagerServiceServer.DeleteWorkspace(context.Background(), deleteWorkspaceRequest)
		require.NoError(t, err)
		// Succeeded covers a lost node too: its snapshot is recorded empty, without the agent.
		environment.scheduler.requestIDToJob = map[string]*schedulerpb.Job{
			deletedSnapshotRequest(succeeded).GetRequestId(): {Name: environment.jobName("succeeded"), State: schedulerpb.JobState_JOB_STATE_SUCCEEDED},
			deletedSnapshotRequest(failed).GetRequestId(): {
				Name:  environment.jobName("failed"),
				State: schedulerpb.JobState_JOB_STATE_FAILED,
				Error: status.Errorf(codes.Unavailable, "no running agent").Proto(),
			},
		}

		require.NoError(t, environment.service.reconcile(context.Background()))
		require.NoError(t, environment.service.reconcile(context.Background()))

		// Each pass reads the same operation: its request id derives from the pod.
		requireProtosEqual(t, map[string][]proto.Message{
			pending.Annotations[pod.AnnotationWorkspace]:   {deletedSnapshotRequest(pending), deletedSnapshotRequest(pending)},
			succeeded.Annotations[pod.AnnotationWorkspace]: {deletedSnapshotRequest(succeeded)},
			failed.Annotations[pod.AnnotationWorkspace]:    {deletedSnapshotRequest(failed)},
			stuck.Annotations[pod.AnnotationWorkspace]:     {deletedSnapshotRequest(stuck)},
		}, environment.workspaceToJobs(t))
		require.Equal(t, map[string]bool{
			pending.Name:       true,
			succeeded.Name:     false,
			failed.Name:        false,
			stuck.Name:         false,
			stopping.Name:      true,
			stuckStopping.Name: false,
			orphan.Name:        false,
		}, environment.podNameToHeld(t))
	})

	t.Run("a snapshot failing to start holds the pod until stuck", func(t *testing.T) {
		environment := newTestEnvironment(t)
		now := time.Now()
		held := environment.deletedPod(t, "held", pb.Workspace_STATE_RUNNING, now.Add(-time.Minute))
		stuck := environment.deletedPod(t, "stuck", pb.Workspace_STATE_RUNNING, now.Add(-11*time.Minute))
		environment.scheduler.createErr = status.Errorf(codes.Unavailable, "scheduler down").Err()

		require.NoError(t, environment.service.reconcile(context.Background()))

		requireProtosEqual(t, map[string][]proto.Message{
			held.Annotations[pod.AnnotationWorkspace]:  {deletedSnapshotRequest(held)},
			stuck.Annotations[pod.AnnotationWorkspace]: {deletedSnapshotRequest(stuck)},
		}, environment.workspaceToJobs(t))
		require.Equal(t, map[string]bool{held.Name: true, stuck.Name: false}, environment.podNameToHeld(t))
	})

	t.Run("a pod already released is left alone", func(t *testing.T) {
		environment := newTestEnvironment(t)
		released := environment.deletedPod(t, "released", pb.Workspace_STATE_RUNNING, time.Now().Add(-time.Minute))
		require.NoError(t, environment.service.pods.Release(context.Background(), released.Name))

		require.NoError(t, environment.service.reconcile(context.Background()))

		require.Empty(t, environment.workspaceToJobs(t))
		require.Equal(t, map[string]bool{released.Name: false}, environment.podNameToHeld(t))
	})
}

func TestRunStartWorkspaceWaitsOutDeletedPod(t *testing.T) {
	environment := newTestEnvironment(t)
	held := environment.deletedPod(t, "w1", pb.Workspace_STATE_RUNNING, time.Now())
	name := held.Annotations[pod.AnnotationWorkspace]
	running, err := environment.getWorkspace(t, name)
	require.NoError(t, err)

	// Still RUNNING while it waits: the snapshot releasing the pod reaches its node.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{Name: name}
	_, err = environment.service.RunStartWorkspace(ctx, startWorkspaceRequest)
	grpcrequire.Error(t, codes.DeadlineExceeded, err)
	waited, err := environment.getWorkspace(t, name)
	require.NoError(t, err)
	grpcrequire.Equal(t, running, waited)

	require.NoError(t, environment.service.pods.Delete(context.Background(), held.Name))
	restarted := environment.startWorkspace(t, name)
	require.Equal(t, pb.Workspace_STATE_RUNNING, restarted.GetState())
}

func TestRunStartWorkspaceStoppingIsUnavailable(t *testing.T) {
	environment := newTestEnvironment(t)
	stopping := environment.setState(t, "w1", pb.Workspace_STATE_STOPPING, time.Now())

	_, err := environment.service.RunStartWorkspace(context.Background(), &workspacemanagerservicepb.StartWorkspaceRequest{Name: stopping.GetName()})
	grpcrequire.Error(t, codes.Unavailable, err)
}

// deletedPod creates a workspace in state whose pod someone else deleted at deleteTime.
func (e *testEnvironment) deletedPod(t *testing.T, id string, state pb.Workspace_State, deleteTime time.Time) *corev1.Pod {
	t.Helper()
	workspacePod := e.reapablePod(t, id, deleteTime, deleteTime)
	if state != pb.Workspace_STATE_RUNNING {
		_, err := e.service.updateWorkspace(context.Background(), workspacePod.Annotations[pod.AnnotationWorkspace], nil, &pb.Workspace{State: state}, "state")
		require.NoError(t, err)
	}
	require.True(t, pod.IsHeld(workspacePod))
	workspacePod.DeletionTimestamp = &metav1.Time{Time: deleteTime}
	workspacePod, err := e.clientset.CoreV1().Pods(testNamespace).Update(context.Background(), workspacePod, metav1.UpdateOptions{})
	require.NoError(t, err)
	return workspacePod
}

// podNameToHeld reports whether each pod still holds the snapshot finalizer.
func (e *testEnvironment) podNameToHeld(t *testing.T) map[string]bool {
	t.Helper()
	podList, err := e.clientset.CoreV1().Pods(testNamespace).List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	podNameToHeld := map[string]bool{}
	for _, listed := range podList.Items {
		podNameToHeld[listed.Name] = pod.IsHeld(&listed)
	}
	return podNameToHeld
}

// deletedSnapshotRequest is the snapshot the reconciler starts for a pod someone else deleted.
func deletedSnapshotRequest(workspacePod *corev1.Pod) *workspacemanagerservicepb.SnapshotWorkspaceRequest {
	name := workspacePod.Annotations[pod.AnnotationWorkspace]
	return &workspacemanagerservicepb.SnapshotWorkspaceRequest{
		Name:      name,
		RequestId: uuid.NewV5(workspaceNamespace, name+"/"+string(workspacePod.UID)+"/deleted").String(),
	}
}

// workspaceToJobs returns the operations started on the environment's workspaces, by workspace: a
// reconcile also sees the other tests' workspaces.
func (e *testEnvironment) workspaceToJobs(t *testing.T) map[string][]proto.Message {
	t.Helper()
	workspaceToJobs := map[string][]proto.Message{}
	for _, created := range e.scheduler.created {
		payload, err := created.GetJob().GetPayload().UnmarshalNew()
		require.NoError(t, err)
		name := payload.(interface{ GetName() string }).GetName()
		if strings.HasPrefix(name, e.user+"/") {
			workspaceToJobs[name] = append(workspaceToJobs[name], payload)
		}
	}
	return workspaceToJobs
}

// refreshPodTimes makes a workspace's pod created and last used at now, so it is not expired.
func refreshPodTimes(t *testing.T, environment *testEnvironment, name string, now time.Time) {
	t.Helper()
	pods := environment.clientset.CoreV1().Pods(testNamespace)
	workspacePod, err := pods.Get(context.Background(), pod.Name(name), metav1.GetOptions{})
	require.NoError(t, err)
	workspacePod.CreationTimestamp = metav1.NewTime(now)
	workspacePod.Annotations[pod.AnnotationLastActive] = now.UTC().Format(time.RFC3339)
	_, err = pods.Update(context.Background(), workspacePod, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// setState creates a workspace, then stores it in a state since updateTime.
func (e *testEnvironment) setState(t *testing.T, id string, state pb.Workspace_State, updateTime time.Time) *pb.Workspace {
	t.Helper()
	workspace, err := e.createWorkspace(t, id)
	require.NoError(t, err)
	workspace.State = state
	workspace.UpdateTime = timestamppb.New(updateTime)
	workspaceModel, err := model.WorkspaceFromPb(workspace)
	require.NoError(t, err)
	updatedWorkspaceModel, err := e.service.workspacePostgresStore.UpdateWorkspace(context.Background(), workspaceModel, "state = $1, update_time = $2", []string{"state", "update_time"}, workspace.GetEtag())
	require.NoError(t, err)
	updated, err := updatedWorkspaceModel.ToPb()
	require.NoError(t, err)
	return updated
}

// newJob names a job of its own.
func newJob() string {
	return (&schedulerpb.RootJobRn{Job: uuid.MustNewV7().String()}).String()
}

// jobContext is the context the scheduler runs a job in.
func jobContext(job string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(scheduler.JobMetadataKey, job))
}

// reapablePod creates a running workspace whose pod was created and last used at those times.
func (e *testEnvironment) reapablePod(t *testing.T, id string, createTime, lastActive time.Time) *corev1.Pod {
	t.Helper()
	created, err := e.createWorkspace(t, id)
	require.NoError(t, err)
	e.startWorkspace(t, created.GetName())
	pods := e.clientset.CoreV1().Pods(testNamespace)
	workspacePod, err := pods.Get(context.Background(), pod.Name(created.GetName()), metav1.GetOptions{})
	require.NoError(t, err)
	workspacePod.UID = types.UID(id)
	workspacePod.CreationTimestamp = metav1.NewTime(createTime)
	workspacePod.Annotations[pod.AnnotationLastActive] = lastActive.UTC().Format(time.RFC3339)
	workspacePod, err = pods.Update(context.Background(), workspacePod, metav1.UpdateOptions{})
	require.NoError(t, err)
	return workspacePod
}

// reapStopRequest is the stop the reconciler starts for an expired pod.
func reapStopRequest(workspacePod *corev1.Pod) *workspacemanagerservicepb.StopWorkspaceRequest {
	name := workspacePod.Annotations[pod.AnnotationWorkspace]
	return &workspacemanagerservicepb.StopWorkspaceRequest{
		Name:      name,
		RequestId: uuid.NewV5(workspaceNamespace, name+"/"+string(workspacePod.UID)).String(),
	}
}

// idleSnapshotRequest is the snapshot the reconciler starts for a pod unused past snapshot-idle.
func idleSnapshotRequest(workspacePod *corev1.Pod) *workspacemanagerservicepb.SnapshotWorkspaceRequest {
	name := workspacePod.Annotations[pod.AnnotationWorkspace]
	return &workspacemanagerservicepb.SnapshotWorkspaceRequest{
		Name:      name,
		RequestId: uuid.NewV5(workspaceNamespace, name+"/"+string(workspacePod.UID)+"/"+workspacePod.Annotations[pod.AnnotationLastActive]).String(),
	}
}

func TestCacheMountOpts(t *testing.T) {
	baseOpts := func() *Opts {
		return &Opts{
			Namespace:      testNamespace,
			Image:          "workspace-server:1",
			CPURequest:     "250m",
			CPULimit:       "2",
			MemoryRequest:  "512Mi",
			MemoryLimit:    "2Gi",
			DisableTLS:     true,
			IdleTimeout:    5 * time.Minute,
			MaxRunDuration: time.Hour,
			SnapshotIdle:   2 * time.Minute,
		}
	}

	t.Run("valid cache mounts", func(t *testing.T) {
		opts := baseOpts()
		opts.CacheMounts = []string{"gomodcache=/go/pkg/mod"}
		opts.CacheMountOrganizations = []string{"organizations/hearth"}
		r, err := newRuntime(opts)
		require.NoError(t, err)
		require.Equal(t, []pod.CacheMount{
			{Name: "gomodcache", Path: "/go/pkg/mod"},
		}, r.podConfig.CacheMounts)
		require.Equal(t, []string{"organizations/hearth"}, r.podConfig.CacheMountOrganizations)
	})

	t.Run("invalid cache mounts", func(t *testing.T) {
		for _, mutate := range []func(*Opts){
			func(o *Opts) { o.CacheMounts = []string{"gomodcache=/go/pkg/mod"} },
			func(o *Opts) { o.CacheMountOrganizations = []string{"hearth"} },
			func(o *Opts) { o.CacheMountOrganizations = []string{"organizations/hearth/users/u"} },
			func(o *Opts) {
				o.CacheMounts = []string{"missing-equals"}
				o.CacheMountOrganizations = []string{"organizations/hearth"}
			},
			func(o *Opts) {
				o.CacheMounts = []string{"=relative"}
				o.CacheMountOrganizations = []string{"organizations/hearth"}
			},
			func(o *Opts) {
				o.CacheMounts = []string{"gomodcache=relative/path"}
				o.CacheMountOrganizations = []string{"organizations/hearth"}
			},
			func(o *Opts) {
				o.CacheMounts = []string{"gomodcache=/go/pkg/mod/"}
				o.CacheMountOrganizations = []string{"organizations/hearth"}
			},
			func(o *Opts) {
				o.CacheMounts = []string{"a=/go/pkg/mod", "b=/go/pkg/mod"}
				o.CacheMountOrganizations = []string{"organizations/hearth"}
			},
		} {
			opts := baseOpts()
			mutate(opts)
			_, err := newRuntime(opts)
			require.Error(t, err)
		}
	})
}

func TestRunStartWorkspaceLocalNodePlacement(t *testing.T) {
	environment := newTestEnvironment(t)
	created, err := environment.createWorkspace(t, "w1")
	require.NoError(t, err)
	name := created.GetName()
	podName := pod.Name(name)

	expectedAffinity := func(node string) *corev1.Affinity {
		return &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
					Weight: 100,
					Preference: corev1.NodeSelectorTerm{
						MatchExpressions: []corev1.NodeSelectorRequirement{{
							Key:      corev1.LabelHostname,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{node},
						}},
					},
				}},
			},
		}
	}

	// First start: unplaced LOCAL mount has no affinity, then records the node it landed on.
	environment.startWorkspace(t, name)
	firstPod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(context.Background(), podName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Nil(t, firstPod.Spec.Affinity)
	requireProtosEqual(t, []*filesystemservicepb.SetFilesystemNodeRequest{
		{Name: environment.repo, Node: testNode},
	}, environment.filesystems.setNodes)

	// Stop and resume on the same node: the pod prefers node-a and skips a redundant update.
	stopWorkspaceRequest := &workspacemanagerservicepb.StopWorkspaceRequest{Name: name}
	_, err = environment.service.RunStopWorkspace(jobContext("jobs/stop-1"), stopWorkspaceRequest)
	require.NoError(t, err)
	environment.startWorkspace(t, name)
	resumedPod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(context.Background(), podName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, expectedAffinity(testNode), resumedPod.Spec.Affinity)
	require.Len(t, environment.filesystems.setNodes, 1)

	// Stop and fall through to node-b: the pod preferred node-a, landed on node-b, and records node-b.
	_, err = environment.service.RunStopWorkspace(jobContext("jobs/stop-2"), stopWorkspaceRequest)
	require.NoError(t, err)
	environment.kubeletNode.set("node-b")
	environment.startWorkspace(t, name)
	movedPod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(context.Background(), podName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, expectedAffinity(testNode), movedPod.Spec.Affinity)
	requireProtosEqual(t, []*filesystemservicepb.SetFilesystemNodeRequest{
		{Name: environment.repo, Node: testNode},
		{Name: environment.repo, Node: "node-b"},
	}, environment.filesystems.setNodes)

	// Next resume prefers node-b; a failing SetFilesystemNode is logged without failing the start.
	_, err = environment.service.RunStopWorkspace(jobContext("jobs/stop-3"), stopWorkspaceRequest)
	require.NoError(t, err)
	environment.kubeletNode.set("node-c")
	environment.filesystems.setNodeErr = status.Errorf(codes.Unavailable, "filesystem-manager down").Err()
	running := environment.startWorkspace(t, name)
	require.Equal(t, "node-c", running.GetNode())
	fallbackPod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(context.Background(), podName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, expectedAffinity("node-b"), fallbackPod.Spec.Affinity)
	require.Len(t, environment.filesystems.setNodes, 3)

	// Read-only LOCAL mounts: never overwrite an existing placement or an attached writer, but
	// record an unplaced writerless filesystem.
	environment.filesystems.setNodeErr = nil
	environment.filesystems.setNodes = nil
	placedRO := environment.userRn.FilesystemRn("placed-ro").String()
	writerRO := environment.userRn.FilesystemRn("writer-ro").String()
	unplacedRO := environment.userRn.FilesystemRn("unplaced-ro").String()
	environment.filesystems.filesystems[placedRO] = &pb.Filesystem{Name: placedRO, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-a"}
	environment.filesystems.filesystems[writerRO] = &pb.Filesystem{
		Name:        writerRO,
		Kind:        pb.Filesystem_KIND_LOCAL,
		Attachments: []*pb.Attachment{{Workspace: environment.userRn.WorkspaceRn("writer").String(), Mode: pb.Mount_MODE_READ_WRITE}},
	}
	environment.filesystems.filesystems[unplacedRO] = &pb.Filesystem{Name: unplacedRO, Kind: pb.Filesystem_KIND_LOCAL}
	createReadOnlyRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
		Parent:      environment.user,
		WorkspaceId: "ro",
		Workspace: &pb.Workspace{Mounts: []*pb.Mount{
			{Filesystem: placedRO, Path: "/placed", Mode: pb.Mount_MODE_READ_ONLY},
			{Filesystem: writerRO, Path: "/writer", Mode: pb.Mount_MODE_READ_ONLY},
			{Filesystem: unplacedRO, Path: "/unplaced", Mode: pb.Mount_MODE_READ_ONLY},
		}},
	}
	readOnlyWorkspace, err := environment.service.CreateWorkspace(context.Background(), createReadOnlyRequest)
	require.NoError(t, err)
	environment.kubeletNode.set("node-d")
	environment.startWorkspace(t, readOnlyWorkspace.GetName())
	requireProtosEqual(t, []*filesystemservicepb.SetFilesystemNodeRequest{
		{Name: unplacedRO, Node: "node-d"},
	}, environment.filesystems.setNodes)
}

func TestOOMMemoryBump(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t)
	environment.service.maxMemoryLimitBytes = 6 << 30 // 6Gi cap over 2Gi default.

	workspace, err := environment.createWorkspace(t, "oom-bump")
	require.NoError(t, err)
	name := workspace.GetName()
	environment.startWorkspace(t, name)
	podName := pod.Name(name)

	// Simulate the pod being OOM-killed under RestartPolicy: Never (Phase: PodFailed).
	markOOM := func() {
		t.Helper()
		workspacePod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{})
		require.NoError(t, err)
		workspacePod.Status.Phase = corev1.PodFailed
		workspacePod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  "workspace-server",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137}},
		}}
		_, err = environment.clientset.CoreV1().Pods(testNamespace).UpdateStatus(ctx, workspacePod, metav1.UpdateOptions{})
		require.NoError(t, err)
	}

	markOOM()

	// SetWorkspaceSecrets reports Applied: false on an ended pod instead of dialing it.
	secretsResponse, err := environment.service.SetWorkspaceSecrets(ctx, &workspacemanagerservicepb.SetWorkspaceSecretsRequest{Name: name})
	require.NoError(t, err)
	require.False(t, secretsResponse.GetApplied())

	// First restart after OOM: 2Gi -> 4Gi.
	restarted := environment.startWorkspace(t, name)
	require.Equal(t, int64(4<<30), restarted.GetMemoryLimitBytes())
	bumpedPod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "4Gi", pod.MemoryLimit(bumpedPod))

	// Second OOM: 4Gi -> 6Gi (clamped to maxMemoryLimitBytes).
	markOOM()
	restarted = environment.startWorkspace(t, name)
	require.Equal(t, int64(6<<30), restarted.GetMemoryLimitBytes())
	cappedPod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "6Gi", pod.MemoryLimit(cappedPod))

	// Third OOM at cap: stays at 6Gi; reconcile deletes the ended pod and schedules StartWorkspace.
	markOOM()
	environment.scheduler.created = nil
	require.NoError(t, environment.service.reconcile(ctx))
	_, err = environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{})
	require.Error(t, err)
	var startedForUser int
	for _, created := range environment.scheduler.created {
		if created.GetParent() == environment.user {
			startedForUser++
		}
	}
	require.Equal(t, 1, startedForUser)

	// newRuntime rejects MaxMemoryLimit < MemoryLimit.
	_, err = newRuntime(&Opts{
		Namespace:      testNamespace,
		Image:          "workspace-server:1",
		CPURequest:     "250m",
		CPULimit:       "2",
		MemoryRequest:  "512Mi",
		MemoryLimit:    "4Gi",
		MaxMemoryLimit: "2Gi",
		DisableTLS:     true,
		IdleTimeout:    5 * time.Minute,
		MaxRunDuration: time.Hour,
		SnapshotIdle:   2 * time.Minute,
	})
	require.ErrorContains(t, err, "max-memory-limit")
}

func TestCreateWorkspaceResourceRequests(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t)
	environment.service.maxMemoryLimitBytes = 4 << 30 // 4Gi cap over 2Gi default.

	// Rejects non-positive and out-of-bounds requests before creating the workspace.
	invalidCases := []struct {
		name             string
		resourceRequests *pb.ResourceRequests
	}{
		{name: "zero cpu", resourceRequests: &pb.ResourceRequests{Cpu: "0"}},
		{name: "zero memory", resourceRequests: &pb.ResourceRequests{Memory: "0"}},
		{name: "cpu above limit", resourceRequests: &pb.ResourceRequests{Cpu: "3"}},
		{name: "memory above max limit", resourceRequests: &pb.ResourceRequests{Memory: "5Gi"}},
	}
	for _, testCase := range invalidCases {
		t.Run(testCase.name, func(t *testing.T) {
			createWorkspaceRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
				Parent:      environment.user,
				WorkspaceId: "invalid",
				Workspace:   &pb.Workspace{ResourceRequests: testCase.resourceRequests},
			}
			_, err := environment.service.CreateWorkspace(ctx, createWorkspaceRequest)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}

	// Persists valid resource requests and applies them to the started pod.
	createWorkspaceRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
		Parent:      environment.user,
		WorkspaceId: "sized",
		Workspace: &pb.Workspace{
			ResourceRequests: &pb.ResourceRequests{Cpu: "1500m", Memory: "3Gi"},
		},
	}
	created, err := environment.service.CreateWorkspace(ctx, createWorkspaceRequest)
	require.NoError(t, err)
	requireProtosEqual(t, &pb.ResourceRequests{Cpu: "1500m", Memory: "3Gi"}, created.GetResourceRequests())

	environment.startWorkspace(t, created.GetName())
	workspacePod, err := environment.clientset.CoreV1().Pods(testNamespace).Get(ctx, pod.Name(created.GetName()), metav1.GetOptions{})
	require.NoError(t, err)
	expectedResources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1500m"),
			corev1.ResourceMemory: resource.MustParse("3Gi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("3Gi"),
		},
	}
	require.Equal(t, expectedResources, workspacePod.Spec.Containers[0].Resources)
}

func TestCreateWorkspaceCountLimits(t *testing.T) {
	ctx := context.Background()

	t.Run("per-user cap", func(t *testing.T) {
		environment := newTestEnvironment(t)
		environment.service.opts.MaxWorkspacesPerUser = 2

		first, err := environment.createWorkspace(t, "w1")
		require.NoError(t, err)
		createSecondRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      environment.user,
			WorkspaceId: "w2",
			Workspace:   &pb.Workspace{},
		}
		_, err = environment.service.CreateWorkspace(ctx, createSecondRequest)
		require.NoError(t, err)

		createThirdRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      environment.user,
			WorkspaceId: "w3",
			Workspace:   &pb.Workspace{},
		}
		_, err = environment.service.CreateWorkspace(ctx, createThirdRequest)
		grpcrequire.Error(t, codes.ResourceExhausted, err)

		// Retrying an existing workspace ID with a fresh request ID at the cap returns AlreadyExists.
		duplicateSecondRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      environment.user,
			WorkspaceId: "w2",
			Workspace:   &pb.Workspace{},
		}
		_, err = environment.service.CreateWorkspace(ctx, duplicateSecondRequest)
		grpcrequire.Error(t, codes.AlreadyExists, err)

		// Idempotent retry with the same RequestId at the cap succeeds.
		retried, err := environment.service.CreateWorkspace(ctx, createSecondRequest)
		require.NoError(t, err)
		require.Equal(t, environment.userRn.WorkspaceRn("w2").String(), retried.GetName())

		// Deleting one workspace frees a slot.
		deleteWorkspaceRequest := &workspacemanagerservicepb.DeleteWorkspaceRequest{Name: first.GetName()}
		_, err = environment.service.DeleteWorkspace(ctx, deleteWorkspaceRequest)
		require.NoError(t, err)

		created, err := environment.service.CreateWorkspace(ctx, createThirdRequest)
		require.NoError(t, err)
		require.Equal(t, environment.userRn.WorkspaceRn("w3").String(), created.GetName())
	})

	t.Run("per-organization cap across users", func(t *testing.T) {
		environment := newTestEnvironment(t)
		environment.service.opts.MaxWorkspacesPerOrganization = 2

		organizationRn := &pb.OrganizationRn{Organization: "org-" + uuid.MustNewV7().String()}
		userOne := organizationRn.UserRn("u1").String()
		userTwo := organizationRn.UserRn("u2").String()
		otherOrganizationUser := (&pb.UserRn{Organization: "other-" + uuid.MustNewV7().String(), User: "u1"}).String()

		createUserOneFirst := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      userOne,
			WorkspaceId: "w1",
			Workspace:   &pb.Workspace{},
		}
		_, err := environment.service.CreateWorkspace(ctx, createUserOneFirst)
		require.NoError(t, err)

		createUserTwoFirst := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      userTwo,
			WorkspaceId: "w1",
			Workspace:   &pb.Workspace{},
		}
		_, err = environment.service.CreateWorkspace(ctx, createUserTwoFirst)
		require.NoError(t, err)

		// Third workspace in the same organization is rejected regardless of user.
		createUserTwoSecond := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      userTwo,
			WorkspaceId: "w2",
			Workspace:   &pb.Workspace{},
		}
		_, err = environment.service.CreateWorkspace(ctx, createUserTwoSecond)
		grpcrequire.Error(t, codes.ResourceExhausted, err)

		// Another organization is unaffected.
		createOtherOrganization := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      otherOrganizationUser,
			WorkspaceId: "w1",
			Workspace:   &pb.Workspace{},
		}
		_, err = environment.service.CreateWorkspace(ctx, createOtherOrganization)
		require.NoError(t, err)
	})

	t.Run("wildcard parent returns InvalidArgument even when limits are enabled", func(t *testing.T) {
		environment := newTestEnvironment(t)
		environment.service.opts.MaxWorkspacesPerUser = 1
		environment.service.opts.MaxWorkspacesPerOrganization = 1

		uniqueUser := (&pb.UserRn{Organization: "wildcard-" + uuid.MustNewV7().String(), User: "u1"}).String()
		seedRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      uniqueUser,
			WorkspaceId: "w1",
			Workspace:   &pb.Workspace{},
		}
		_, err := environment.service.CreateWorkspace(ctx, seedRequest)
		require.NoError(t, err)

		wildcardRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:    "organizations/-/users/-",
			Workspace: &pb.Workspace{},
		}
		_, err = environment.service.CreateWorkspace(ctx, wildcardRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("idempotent retry without WorkspaceId succeeds at cap", func(t *testing.T) {
		environment := newTestEnvironment(t)
		environment.service.opts.MaxWorkspacesPerUser = 1

		requestID := uuid.MustNewV7().String()
		createRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:    environment.user,
			RequestId: requestID,
			Workspace: &pb.Workspace{},
		}
		created, err := environment.service.CreateWorkspace(ctx, createRequest)
		require.NoError(t, err)

		// Retrying with the same RequestId and empty WorkspaceId at the cap returns the existing workspace.
		retryRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:    environment.user,
			RequestId: requestID,
			Workspace: &pb.Workspace{},
		}
		retried, err := environment.service.CreateWorkspace(ctx, retryRequest)
		require.NoError(t, err)
		require.Equal(t, created.GetName(), retried.GetName())

		// A fresh RequestId with empty WorkspaceId is rejected with ResourceExhausted.
		freshRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:    environment.user,
			RequestId: uuid.MustNewV7().String(),
			Workspace: &pb.Workspace{},
		}
		_, err = environment.service.CreateWorkspace(ctx, freshRequest)
		grpcrequire.Error(t, codes.ResourceExhausted, err)
	})

	t.Run("concurrent CreateWorkspace burst enforces cap", func(t *testing.T) {
		environment := newTestEnvironment(t)
		environment.service.opts.MaxWorkspacesPerUser = 2

		const callers = 8
		results := make(chan error, callers)
		startGate := make(chan struct{})
		for i := range callers {
			go func(index int) {
				<-startGate
				createRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
					Parent:      environment.user,
					WorkspaceId: "burst-" + strconv.Itoa(index),
					Workspace:   &pb.Workspace{},
				}
				_, err := environment.service.CreateWorkspace(ctx, createRequest)
				results <- err
			}(i)
		}
		close(startGate)

		var succeeded, exhausted int
		for range callers {
			err := <-results
			if err == nil {
				succeeded++
			} else if status.HasCode(err, codes.ResourceExhausted) {
				exhausted++
			} else {
				require.NoError(t, err)
			}
		}
		require.Equal(t, 2, succeeded)
		require.Equal(t, callers-2, exhausted)
	})
}

func TestReconcileSharedQuotaEnforcement(t *testing.T) {
	ctx := context.Background()
	environment := newTestEnvironment(t)
	environment.service.opts.SharedQuotaCheckInterval = time.Minute
	environment.filesystems.filesystems[environment.shared] = &pb.Filesystem{
		Name:       environment.shared,
		Kind:       pb.Filesystem_KIND_SHARED,
		QuotaBytes: 1000,
		UsedBytes:  500,
	}

	createSharedWorkspace := func(id string) string {
		createWorkspaceRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      environment.user,
			WorkspaceId: id,
			Workspace: &pb.Workspace{Mounts: []*pb.Mount{
				{Filesystem: environment.shared, Path: "/shared", Mode: pb.Mount_MODE_READ_WRITE},
			}},
		}
		created, err := environment.service.CreateWorkspace(ctx, createWorkspaceRequest)
		require.NoError(t, err)
		environment.startWorkspace(t, created.GetName())
		return created.GetName()
	}

	nameOne := createSharedWorkspace("shared-rw-1")
	nameTwo := createSharedWorkspace("shared-rw-2")

	pods := environment.clientset.CoreV1().Pods(testNamespace)
	now := time.Now()
	updatePodTimes := func(workspaceName string, uid string, createdAt time.Time) *corev1.Pod {
		workspacePod, err := pods.Get(ctx, pod.Name(workspaceName), metav1.GetOptions{})
		require.NoError(t, err)
		workspacePod.UID = types.UID(uid)
		workspacePod.CreationTimestamp = metav1.NewTime(createdAt)
		workspacePod.Annotations[pod.AnnotationLastActive] = now.UTC().Format(time.RFC3339)
		workspacePod, err = pods.Update(ctx, workspacePod, metav1.UpdateOptions{})
		require.NoError(t, err)
		return workspacePod
	}

	// Brand new pods (< SharedQuotaCheckInterval old) are not measured immediately.
	updatePodTimes(nameOne, "shared-rw-uid-1", now)
	updatePodTimes(nameTwo, "shared-rw-uid-2", now)

	require.NoError(t, environment.service.reconcile(ctx))
	require.Empty(t, environment.filesystems.measures)
	require.Empty(t, environment.workspaceToJobs(t))

	// Age both pods past SharedQuotaCheckInterval: two pods sharing one SHARED filesystem trigger
	// only ONE MeasureFilesystem call (deduplicated per filesystem).
	podOne := updatePodTimes(nameOne, "shared-rw-uid-1", now.Add(-2*time.Minute))
	podTwo := updatePodTimes(nameTwo, "shared-rw-uid-2", now.Add(-2*time.Minute))

	require.NoError(t, environment.service.reconcile(ctx))
	requireProtosEqual(t, []*filesystemservicepb.MeasureFilesystemRequest{
		{Name: environment.shared, Node: testNode},
	}, environment.filesystems.measures)
	require.Empty(t, environment.workspaceToJobs(t))

	// Immediate second reconcile does not re-measure until SharedQuotaCheckInterval passes.
	require.NoError(t, environment.service.reconcile(ctx))
	require.Len(t, environment.filesystems.measures, 1)

	// MeasureFilesystem error is logged and does not stop pods.
	environment.service.filesystemNameToLastSharedQuotaCheck[environment.shared] = now.Add(-2 * time.Minute)
	environment.filesystems.measureErr = status.Errorf(codes.Unavailable, "node unreachable").Err()
	require.NoError(t, environment.service.reconcile(ctx))
	require.Len(t, environment.filesystems.measures, 2)
	require.Empty(t, environment.workspaceToJobs(t))

	// Slow MeasureFilesystem is bounded by sharedQuotaMeasureTimeout and never hangs reconcile.
	environment.filesystems.measureErr = nil
	environment.service.sharedQuotaMeasureTimeout = 50 * time.Millisecond
	environment.filesystems.measureHook = func(measureCtx context.Context) error {
		<-measureCtx.Done()
		return measureCtx.Err()
	}
	environment.service.filesystemNameToLastSharedQuotaCheck[environment.shared] = now.Add(-2 * time.Minute)
	require.NoError(t, environment.service.reconcile(ctx))
	require.Len(t, environment.filesystems.measures, 3)
	require.Empty(t, environment.workspaceToJobs(t))
	environment.filesystems.measureHook = nil
	environment.service.sharedQuotaMeasureTimeout = defaultSharedQuotaMeasureTimeout

	// Over quota with transient stopWorkspace error does NOT advance lastCheck, so the very next
	// reconcile immediately retries and stops ALL pods mounting the filesystem read-write.
	environment.filesystems.filesystems[environment.shared].UsedBytes = 1500
	environment.service.filesystemNameToLastSharedQuotaCheck[environment.shared] = now.Add(-2 * time.Minute)
	environment.scheduler.createErr = status.Errorf(codes.Unavailable, "scheduler down").Err()
	require.NoError(t, environment.service.reconcile(ctx))
	require.Len(t, environment.filesystems.measures, 4)

	// Immediate retry (without backdating lastCheck!) succeeds once scheduler recovers.
	environment.scheduler.createErr = nil
	environment.scheduler.created = nil
	require.NoError(t, environment.service.reconcile(ctx))
	require.Len(t, environment.filesystems.measures, 5)

	expectedStopOne := &workspacemanagerservicepb.StopWorkspaceRequest{
		Name:      nameOne,
		RequestId: uuid.NewV5(workspaceNamespace, nameOne+"/"+string(podOne.UID)+"/shared-quota").String(),
	}
	expectedStopTwo := &workspacemanagerservicepb.StopWorkspaceRequest{
		Name:      nameTwo,
		RequestId: uuid.NewV5(workspaceNamespace, nameTwo+"/"+string(podTwo.UID)+"/shared-quota").String(),
	}
	requireProtosEqual(t, map[string][]proto.Message{
		nameOne: {expectedStopOne},
		nameTwo: {expectedStopTwo},
	}, environment.workspaceToJobs(t))

	// Stopping both workspaces prunes the filesystem's quota check history entry and next start mounts read-only.
	for _, workspaceName := range []string{nameOne, nameTwo} {
		stopWorkspaceRequest := &workspacemanagerservicepb.StopWorkspaceRequest{Name: workspaceName}
		stopJob := (&schedulerpb.RootJobRn{Job: "stop-" + pod.Name(workspaceName)}).String()
		_, err := environment.service.RunStopWorkspace(jobContext(stopJob), stopWorkspaceRequest)
		require.NoError(t, err)
	}
	require.NoError(t, environment.service.reconcile(ctx))
	environment.service.sharedQuotaCheckMutex.Lock()
	_, stillTracked := environment.service.filesystemNameToLastSharedQuotaCheck[environment.shared]
	environment.service.sharedQuotaCheckMutex.Unlock()
	require.False(t, stillTracked)

	environment.startWorkspace(t, nameOne)
	restartedPod, err := pods.Get(ctx, pod.Name(nameOne), metav1.GetOptions{})
	require.NoError(t, err)
	require.Empty(t, pod.ReadWriteSharedFilesystems(restartedPod))
}

func TestHardeningPodOptsAndAnnotations(t *testing.T) {
	baseOpts := func() *Opts {
		return &Opts{
			Namespace:                    testNamespace,
			Image:                        "workspace-server:1",
			DisableTLS:                   true,
			CPURequest:                   "250m",
			CPULimit:                     "2",
			MemoryRequest:                "512Mi",
			MemoryLimit:                  "2Gi",
			EphemeralStorageRequest:      "256Mi",
			EphemeralStorageLimit:        "6Gi",
			PodEgressBandwidth:           "50M",
			PodIngressBandwidth:          "100M",
			MaxWorkspacesPerUser:         10,
			MaxWorkspacesPerOrganization: 50,
			SharedQuotaCheckInterval:     time.Minute,
			IdleTimeout:                  30 * time.Minute,
			MaxRunDuration:               12 * time.Hour,
			SnapshotIdle:                 2 * time.Minute,
		}
	}

	t.Run("applies ephemeral storage and bandwidth annotations to created pod", func(t *testing.T) {
		ctx := context.Background()
		opts := baseOpts()
		user := (&pb.UserRn{Organization: "o", User: uuid.MustNewV7().String()}).String()
		filesystems := &fakeFilesystems{
			filesystems: map[string]*pb.Filesystem{},
			refuse:      map[string]bool{},
		}
		service, err := New(opts, store.New(testPostgresClient), &fakeScheduler{}, filesystems, nil)
		require.NoError(t, err)
		clientset := fake.NewClientset()
		service.pods = pod.NewPods(clientset, testNamespace)
		runKubelet(t, clientset, &syncNode{name: testNode})

		createWorkspaceRequest := &workspacemanagerservicepb.CreateWorkspaceRequest{
			Parent:      user,
			WorkspaceId: "hardened",
			Workspace:   &pb.Workspace{},
		}
		created, err := service.CreateWorkspace(ctx, createWorkspaceRequest)
		require.NoError(t, err)

		startCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{Name: created.GetName()}
		_, err = service.RunStartWorkspace(startCtx, startWorkspaceRequest)
		require.NoError(t, err)

		workspacePod, err := clientset.CoreV1().Pods(testNamespace).Get(ctx, pod.Name(created.GetName()), metav1.GetOptions{})
		require.NoError(t, err)
		expectedResources := corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("250m"),
				corev1.ResourceMemory:           resource.MustParse("512Mi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("256Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("2"),
				corev1.ResourceMemory:           resource.MustParse("2Gi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("6Gi"),
			},
		}
		require.Equal(t, expectedResources, workspacePod.Spec.Containers[0].Resources)
		require.Equal(t, "50M", workspacePod.Annotations["kubernetes.io/egress-bandwidth"])
		require.Equal(t, "100M", workspacePod.Annotations["kubernetes.io/ingress-bandwidth"])
		require.Equal(t, created.GetName(), workspacePod.Annotations[pod.AnnotationWorkspace])
	})

	t.Run("rejects invalid hardening opts", func(t *testing.T) {
		for _, mutate := range []func(*Opts){
			func(opts *Opts) { opts.EphemeralStorageRequest = "not-a-qty" },
			func(opts *Opts) { opts.EphemeralStorageRequest = "0" },
			func(opts *Opts) { opts.EphemeralStorageLimit = "not-a-qty" },
			func(opts *Opts) { opts.EphemeralStorageLimit = "0" },
			func(opts *Opts) { opts.EphemeralStorageRequest = "8Gi"; opts.EphemeralStorageLimit = "4Gi" },
			func(opts *Opts) { opts.PodEgressBandwidth = "not-a-qty" },
			func(opts *Opts) { opts.PodEgressBandwidth = "0" },
			func(opts *Opts) { opts.PodIngressBandwidth = "not-a-qty" },
			func(opts *Opts) { opts.PodIngressBandwidth = "-10M" },
			func(opts *Opts) { opts.MaxWorkspacesPerUser = -1 },
			func(opts *Opts) { opts.MaxWorkspacesPerOrganization = -1 },
			func(opts *Opts) { opts.SharedQuotaCheckInterval = -time.Second },
		} {
			opts := baseOpts()
			mutate(opts)
			_, err := newRuntime(opts)
			require.Error(t, err)
		}
	})
}

func TestPodOperationContextErrors(t *testing.T) {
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
		t.Run("SetWorkspaceSecrets/"+testCase.name, func(t *testing.T) {
			environment := newTestEnvironment(t)
			created, err := environment.createWorkspace(t, "w1")
			require.NoError(t, err)
			environment.startWorkspace(t, created.GetName())
			environment.clientset.PrependReactor("get", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				return true, nil, testCase.podErr
			})
			setWorkspaceSecretsRequest := &workspacemanagerservicepb.SetWorkspaceSecretsRequest{
				Name:    created.GetName(),
				Secrets: []*workspaceservicepb.Secret{{EnvVar: "KEY", Value: []byte("val")}},
			}
			_, err = environment.service.SetWorkspaceSecrets(ctx, setWorkspaceSecretsRequest)
			grpcrequire.Error(t, testCase.expected, err)
		})

		t.Run("UpdateWorkspace/"+testCase.name, func(t *testing.T) {
			environment := newTestEnvironment(t)
			created, err := environment.createWorkspace(t, "w1")
			require.NoError(t, err)
			environment.startWorkspace(t, created.GetName())
			environment.clientset.PrependReactor("get", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				return true, nil, testCase.podErr
			})
			updateWorkspaceRequest := &workspacemanagerservicepb.UpdateWorkspaceRequest{
				Workspace: &pb.Workspace{
					Name:   created.GetName(),
					Mounts: []*pb.Mount{{Filesystem: environment.repo, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE}},
				},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"mounts"}},
			}
			_, err = environment.service.UpdateWorkspace(ctx, updateWorkspaceRequest)
			grpcrequire.Error(t, testCase.expected, err)
		})

		t.Run("DeleteWorkspace/"+testCase.name, func(t *testing.T) {
			environment := newTestEnvironment(t)
			created, err := environment.createWorkspace(t, "w1")
			require.NoError(t, err)
			environment.startWorkspace(t, created.GetName())
			environment.clientset.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				return true, nil, testCase.podErr
			})
			deleteWorkspaceRequest := &workspacemanagerservicepb.DeleteWorkspaceRequest{Name: created.GetName()}
			_, err = environment.service.DeleteWorkspace(ctx, deleteWorkspaceRequest)
			grpcrequire.Error(t, testCase.expected, err)
		})

		t.Run("RunStartWorkspace/running/"+testCase.name, func(t *testing.T) {
			environment := newTestEnvironment(t)
			created, err := environment.createWorkspace(t, "w1")
			require.NoError(t, err)
			environment.startWorkspace(t, created.GetName())
			environment.clientset.PrependReactor("get", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				return true, nil, testCase.podErr
			})
			startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{Name: created.GetName()}
			_, err = environment.service.RunStartWorkspace(ctx, startWorkspaceRequest)
			grpcrequire.Error(t, testCase.expected, err)
		})

		t.Run("RunStartWorkspace/stopped/"+testCase.name, func(t *testing.T) {
			environment := newTestEnvironment(t)
			created, err := environment.createWorkspace(t, "w1")
			require.NoError(t, err)
			environment.clientset.PrependReactor("get", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				return true, nil, testCase.podErr
			})
			startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{Name: created.GetName()}
			_, err = environment.service.RunStartWorkspace(ctx, startWorkspaceRequest)
			grpcrequire.Error(t, testCase.expected, err)
		})

		t.Run("RunStopWorkspace/"+testCase.name, func(t *testing.T) {
			environment := newTestEnvironment(t)
			created, err := environment.createWorkspace(t, "w1")
			require.NoError(t, err)
			environment.startWorkspace(t, created.GetName())
			environment.clientset.PrependReactor("get", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				return true, nil, testCase.podErr
			})
			stopWorkspaceRequest := &workspacemanagerservicepb.StopWorkspaceRequest{Name: created.GetName()}
			_, err = environment.service.RunStopWorkspace(jobContext("jobs/stop"), stopWorkspaceRequest)
			grpcrequire.Error(t, testCase.expected, err)
		})
	}
}
