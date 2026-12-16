package filesystem_service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/malonaz/core/gengo/workspace/model"
	"github.com/malonaz/core/gengo/workspace/store"
	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/postgres"
	testserver "github.com/malonaz/core/go/postgres/test_server"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
)

// migrationsDirectory holds the workspace database's migrations, provided to the test as data.
const migrationsDirectory = "go/workspace/migrations"

// testPostgresClient is shared by every test: isolate tests by user.
var testPostgresClient *postgres.Client

func TestMain(m *testing.M) {
	testserver.RunWithPostgres(context.Background(), m, slog.Default(), &testPostgresClient, nil, "", os.ReadFile, migrationsDirectory)
}

// fakeNodes is every node's agent: it records the calls, and returns its snapshot's paths. Reaching
// a node in nodeToErr fails with its error.
type fakeNodes struct {
	nodeservicepb.NodeServiceClient
	mutex     sync.Mutex
	nodes     []string
	nodeToErr map[string]error
	snapshots []*nodeservicepb.SnapshotFilesystemRequest
	purges    []*nodeservicepb.PurgeFilesystemRequest
	// filesystemToUsedBytes is what each SHARED filesystem's directory measures.
	filesystemToUsedBytes map[string]int64
}

func (f *fakeNodes) Client(ctx context.Context, node string) (nodeservicepb.NodeServiceClient, func(), error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.nodes = append(f.nodes, node)
	if err := f.nodeToErr[node]; err != nil {
		return nil, nil, err
	}
	return f, func() {}, nil
}

func (f *fakeNodes) SnapshotFilesystem(ctx context.Context, request *nodeservicepb.SnapshotFilesystemRequest, _ ...grpc.CallOption) (*pb.Snapshot, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.snapshots = append(f.snapshots, request)
	snapshot := proto.CloneOf(request.GetSnapshot())
	snapshot.SizeBytes = 42
	snapshot.UsedBytes = 4096
	snapshot.Added = []string{"main.go"}
	return snapshot, nil
}

func (f *fakeNodes) PurgeFilesystem(ctx context.Context, request *nodeservicepb.PurgeFilesystemRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.purges = append(f.purges, request)
	return &emptypb.Empty{}, nil
}

func (f *fakeNodes) MeasureSharedFilesystem(ctx context.Context, request *nodeservicepb.MeasureSharedFilesystemRequest, _ ...grpc.CallOption) (*nodeservicepb.MeasureSharedFilesystemResponse, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return &nodeservicepb.MeasureSharedFilesystemResponse{UsedBytes: f.filesystemToUsedBytes[request.GetFilesystem()]}, nil
}

// newTestService returns a service over the test database, with fake agents, and a user of its own.
// fakeScheduler records the jobs operations start.
type fakeScheduler struct {
	schedulerservicepb.SchedulerServiceClient
	mutex   sync.Mutex
	created []*schedulerservicepb.CreateJobRequest
}

func (f *fakeScheduler) CreateJob(ctx context.Context, request *schedulerservicepb.CreateJobRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.created = append(f.created, request)
	jobRn, err := schedulerpb.NewJobRn(request.GetParent(), "j"+strconv.Itoa(len(f.created)))
	if err != nil {
		return nil, err
	}
	return &schedulerpb.Job{Name: jobRn.String()}, nil
}

func newTestService(t *testing.T) (*Service, *fakeNodes, *pb.UserRn) {
	t.Helper()
	service, err := New(&Opts{}, store.New(testPostgresClient), &fakeScheduler{}, nil)
	require.NoError(t, err)
	nodes := &fakeNodes{}
	service.nodes = nodes
	userRn := &pb.UserRn{Organization: "o", User: uuid.MustNewV7().String()}
	return service, nodes, userRn
}

func createFilesystem(t *testing.T, service *Service, userRn *pb.UserRn, id string, kind pb.Filesystem_Kind) *pb.Filesystem {
	t.Helper()
	createFilesystemRequest := &filesystemservicepb.CreateFilesystemRequest{
		Parent:       userRn.String(),
		FilesystemId: id,
		Filesystem:   &pb.Filesystem{Kind: kind},
	}
	filesystem, err := service.CreateFilesystem(context.Background(), createFilesystemRequest)
	require.NoError(t, err)
	return filesystem
}

// createWorkspace inserts a workspace in a state, on a node.
func createWorkspace(t *testing.T, service *Service, userRn *pb.UserRn, id string, state pb.Workspace_State, node string) string {
	t.Helper()
	workspace := &pb.Workspace{
		Name:       userRn.WorkspaceRn(id).String(),
		CreateTime: timestamppb.Now(),
		UpdateTime: timestamppb.Now(),
		Etag:       "etag",
		State:      state,
		Node:       node,
	}
	workspaceModel, err := model.WorkspaceFromPb(workspace)
	require.NoError(t, err)
	_, err = service.workspacePostgresStore.BatchInsertWorkspaces(context.Background(), []string{uuid.MustNewV7().String()}, []*model.Workspace{workspaceModel})
	require.NoError(t, err)
	return workspace.GetName()
}

func attach(t *testing.T, service *Service, filesystem, workspace string, mode pb.Mount_Mode) (*pb.Filesystem, error) {
	t.Helper()
	attachFilesystemRequest := &filesystemservicepb.AttachFilesystemRequest{Name: filesystem, Workspace: workspace, Mode: mode}
	return service.AttachFilesystem(context.Background(), attachFilesystemRequest)
}

func detach(t *testing.T, service *Service, filesystem, workspace string) *pb.Filesystem {
	t.Helper()
	detachFilesystemRequest := &filesystemservicepb.DetachFilesystemRequest{Name: filesystem, Workspace: workspace}
	detached, err := service.DetachFilesystem(context.Background(), detachFilesystemRequest)
	require.NoError(t, err)
	return detached
}

// requireProtosEqual compares slices of protos.
func requireProtosEqual(t *testing.T, expected, actual any) {
	t.Helper()
	diff := cmp.Diff(expected, actual, protocmp.Transform())
	require.Empty(t, diff, diff)
}

// requireAttachments checks a filesystem's attachments, and that it is stored with them.
func requireAttachments(t *testing.T, service *Service, filesystem *pb.Filesystem, expected ...*pb.Attachment) {
	t.Helper()
	getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: filesystem.GetName()}
	stored, err := service.GetFilesystem(context.Background(), getFilesystemRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, stored, filesystem)
	grpcrequire.Equal(t, &pb.Filesystem{Attachments: expected}, &pb.Filesystem{Attachments: filesystem.GetAttachments()})
}

func TestAttachFilesystem(t *testing.T) {
	t.Run("LOCAL takes one writer", func(t *testing.T) {
		service, _, userRn := newTestService(t)
		filesystem := createFilesystem(t, service, userRn, "repo", pb.Filesystem_KIND_LOCAL).GetName()
		workspace1, workspace2 := userRn.WorkspaceRn("w1").String(), userRn.WorkspaceRn("w2").String()

		attached, err := attach(t, service, filesystem, workspace1, pb.Mount_MODE_READ_WRITE)
		require.NoError(t, err)
		requireAttachments(t, service, attached, &pb.Attachment{Workspace: workspace1, Mode: pb.Mount_MODE_READ_WRITE})

		// Attaching again as is changes nothing.
		again, err := attach(t, service, filesystem, workspace1, pb.Mount_MODE_READ_WRITE)
		require.NoError(t, err)
		grpcrequire.Equal(t, attached, again)

		_, err = attach(t, service, filesystem, workspace2, pb.Mount_MODE_READ_ONLY)
		require.NoError(t, err)
		_, err = attach(t, service, filesystem, workspace2, pb.Mount_MODE_READ_WRITE)
		grpcrequire.Error(t, codes.FailedPrecondition, err)

		// The writer turning reader frees the filesystem for another.
		_, err = attach(t, service, filesystem, workspace1, pb.Mount_MODE_READ_ONLY)
		require.NoError(t, err)
		attached, err = attach(t, service, filesystem, workspace2, pb.Mount_MODE_READ_WRITE)
		require.NoError(t, err)
		requireAttachments(t, service, attached,
			&pb.Attachment{Workspace: workspace1, Mode: pb.Mount_MODE_READ_ONLY},
			&pb.Attachment{Workspace: workspace2, Mode: pb.Mount_MODE_READ_WRITE},
		)
	})

	t.Run("SHARED takes many writers", func(t *testing.T) {
		service, _, userRn := newTestService(t)
		filesystem := createFilesystem(t, service, userRn, "shared", pb.Filesystem_KIND_SHARED).GetName()
		workspace1, workspace2 := userRn.WorkspaceRn("w1").String(), userRn.WorkspaceRn("w2").String()
		_, err := attach(t, service, filesystem, workspace1, pb.Mount_MODE_READ_WRITE)
		require.NoError(t, err)
		attached, err := attach(t, service, filesystem, workspace2, pb.Mount_MODE_READ_WRITE)
		require.NoError(t, err)
		requireAttachments(t, service, attached,
			&pb.Attachment{Workspace: workspace1, Mode: pb.Mount_MODE_READ_WRITE},
			&pb.Attachment{Workspace: workspace2, Mode: pb.Mount_MODE_READ_WRITE},
		)
	})

	t.Run("concurrent writers: one wins", func(t *testing.T) {
		service, _, userRn := newTestService(t)
		filesystem := createFilesystem(t, service, userRn, "repo", pb.Filesystem_KIND_LOCAL).GetName()
		const workspaces = 8
		errs := make([]error, workspaces)
		var waitGroup sync.WaitGroup
		for i := range workspaces {
			waitGroup.Go(func() {
				_, errs[i] = attach(t, service, filesystem, userRn.WorkspaceRn("w"+string(rune('a'+i))).String(), pb.Mount_MODE_READ_WRITE)
			})
		}
		waitGroup.Wait()
		succeeded := 0
		for _, err := range errs {
			if err == nil {
				succeeded++
				continue
			}
			grpcrequire.Error(t, codes.FailedPrecondition, err)
		}
		require.Equal(t, 1, succeeded)
	})

	t.Run("missing filesystem", func(t *testing.T) {
		service, _, userRn := newTestService(t)
		_, err := attach(t, service, userRn.FilesystemRn("missing").String(), userRn.WorkspaceRn("w1").String(), pb.Mount_MODE_READ_ONLY)
		grpcrequire.Error(t, codes.NotFound, err)
	})
}

func TestDetachFilesystem(t *testing.T) {
	service, _, userRn := newTestService(t)
	filesystem := createFilesystem(t, service, userRn, "repo", pb.Filesystem_KIND_LOCAL).GetName()
	workspace1, workspace2 := userRn.WorkspaceRn("w1").String(), userRn.WorkspaceRn("w2").String()
	_, err := attach(t, service, filesystem, workspace1, pb.Mount_MODE_READ_WRITE)
	require.NoError(t, err)
	_, err = attach(t, service, filesystem, workspace2, pb.Mount_MODE_READ_ONLY)
	require.NoError(t, err)

	detached := detach(t, service, filesystem, workspace1)
	requireAttachments(t, service, detached, &pb.Attachment{Workspace: workspace2, Mode: pb.Mount_MODE_READ_ONLY})
	// Idempotent.
	grpcrequire.Equal(t, detached, detach(t, service, filesystem, workspace1))
}

func TestRunDeleteFilesystem(t *testing.T) {
	service, nodes, userRn := newTestService(t)
	filesystem := createFilesystem(t, service, userRn, "repo", pb.Filesystem_KIND_LOCAL).GetName()
	workspace := userRn.WorkspaceRn("w1").String()
	_, err := attach(t, service, filesystem, workspace, pb.Mount_MODE_READ_WRITE)
	require.NoError(t, err)

	deleteFilesystemRequest := &filesystemservicepb.DeleteFilesystemRequest{Name: filesystem}
	_, err = service.RunDeleteFilesystem(context.Background(), deleteFilesystemRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	require.Empty(t, nodes.purges)

	detach(t, service, filesystem, workspace)
	createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{Parent: filesystem, Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_IDLE}}
	_, err = service.RunCreateSnapshot(jobContext(newJob()), createSnapshotRequest)
	require.NoError(t, err)

	_, err = service.RunDeleteFilesystem(context.Background(), deleteFilesystemRequest)
	require.NoError(t, err)
	requireProtosEqual(t, []*nodeservicepb.PurgeFilesystemRequest{{Filesystem: filesystem}}, nodes.purges)
	require.Equal(t, []string{""}, nodes.nodes)
	getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: filesystem}
	_, err = service.GetFilesystem(context.Background(), getFilesystemRequest)
	grpcrequire.Error(t, codes.NotFound, err)

	// A retried job whose first attempt deleted the rows is done.
	_, err = service.RunDeleteFilesystem(context.Background(), deleteFilesystemRequest)
	require.NoError(t, err)
	require.Len(t, nodes.purges, 1)
}

func TestDeleteFilesystem(t *testing.T) {
	service, _, userRn := newTestService(t)
	filesystem := createFilesystem(t, service, userRn, "repo", pb.Filesystem_KIND_LOCAL)
	workspace := userRn.WorkspaceRn("w1").String()
	_, err := attach(t, service, filesystem.GetName(), workspace, pb.Mount_MODE_READ_WRITE)
	require.NoError(t, err)

	// Refused before the operation starts.
	for name, request := range map[string]*filesystemservicepb.DeleteFilesystemRequest{
		"missing":  {Name: userRn.FilesystemRn("missing").String()},
		"attached": {Name: filesystem.GetName()},
		"stale":    {Name: filesystem.GetName(), Etag: "stale"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := service.DeleteFilesystem(context.Background(), request)
			grpcrequire.Error(t, map[string]codes.Code{"missing": codes.NotFound, "attached": codes.FailedPrecondition, "stale": codes.Aborted}[name], err)
		})
	}
	scheduler := service.schedulerServiceClient.(*fakeScheduler)
	require.Empty(t, scheduler.created)

	detach(t, service, filesystem.GetName(), workspace)
	deleteFilesystemRequest := &filesystemservicepb.DeleteFilesystemRequest{Name: filesystem.GetName()}
	_, err = service.DeleteFilesystem(context.Background(), deleteFilesystemRequest)
	require.NoError(t, err)
	missingRequest := &filesystemservicepb.DeleteFilesystemRequest{Name: userRn.FilesystemRn("missing").String(), AllowMissing: true}
	_, err = service.DeleteFilesystem(context.Background(), missingRequest)
	require.NoError(t, err)
	require.Len(t, scheduler.created, 2)
}

func TestRunCreateSnapshot(t *testing.T) {
	t.Run("running writer: the agent on its node snapshots", func(t *testing.T) {
		service, nodes, user := newTestService(t)
		filesystem := createFilesystem(t, service, user, "repo", pb.Filesystem_KIND_LOCAL).GetName()
		workspace := createWorkspace(t, service, user, "w1", pb.Workspace_STATE_RUNNING, "node-a")
		_, err := attach(t, service, filesystem, workspace, pb.Mount_MODE_READ_WRITE)
		require.NoError(t, err)

		createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{
			Parent:   filesystem,
			Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_TURN, Turn: "turn-1"},
		}
		job := newJob()
		snapshot, err := service.RunCreateSnapshot(jobContext(job), createSnapshotRequest)
		require.NoError(t, err)
		expected := &pb.Snapshot{
			Name:       snapshot.GetName(),
			CreateTime: snapshot.GetCreateTime(),
			Trigger:    pb.Snapshot_TRIGGER_TURN,
			Turn:       "turn-1",
			SizeBytes:  42,
			Added:      []string{"main.go"},
			UsedBytes:  4096,
		}
		grpcrequire.Equal(t, expected, snapshot)
		require.Equal(t, []string{"node-a"}, nodes.nodes)
		requireProtosEqual(t, []*nodeservicepb.SnapshotFilesystemRequest{{
			Snapshot:  &pb.Snapshot{Name: snapshot.GetName(), Trigger: pb.Snapshot_TRIGGER_TURN, Turn: "turn-1"},
			RequestId: uuid.NewV5(snapshotNamespace, job).String(),
		}}, nodes.snapshots)

		getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: filesystem}
		stored, err := service.GetFilesystem(context.Background(), getFilesystemRequest)
		require.NoError(t, err)
		require.Equal(t, snapshot.GetName(), stored.GetLatestSnapshot())
		require.Equal(t, int64(4096), stored.GetUsedBytes())
		require.Equal(t, "node-a", stored.GetNode())

		// A retry of the job returns its first attempt's snapshot.
		retried, err := service.RunCreateSnapshot(jobContext(job), createSnapshotRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, snapshot, retried)
	})

	t.Run("no running writer: empty, without the agent, keeps last node", func(t *testing.T) {
		service, nodes, user := newTestService(t)
		filesystem := createFilesystem(t, service, user, "repo", pb.Filesystem_KIND_LOCAL).GetName()
		setFilesystemNodeRequest := &filesystemservicepb.SetFilesystemNodeRequest{Name: filesystem, Node: "node-a"}
		_, err := service.SetFilesystemNode(context.Background(), setFilesystemNodeRequest)
		require.NoError(t, err)
		workspace := createWorkspace(t, service, user, "w1", pb.Workspace_STATE_STOPPED, "")
		_, err = attach(t, service, filesystem, workspace, pb.Mount_MODE_READ_WRITE)
		require.NoError(t, err)

		createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{Parent: filesystem, Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_IDLE}}
		snapshot, err := service.RunCreateSnapshot(jobContext(newJob()), createSnapshotRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &pb.Snapshot{Name: snapshot.GetName(), CreateTime: snapshot.GetCreateTime(), Trigger: pb.Snapshot_TRIGGER_IDLE}, snapshot)
		require.Empty(t, nodes.nodes)
		getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: filesystem}
		stored, err := service.GetFilesystem(context.Background(), getFilesystemRequest)
		require.NoError(t, err)
		require.Equal(t, "node-a", stored.GetNode())
	})

	t.Run("writer's node gone: empty, without the agent, clears the node", func(t *testing.T) {
		service, nodes, user := newTestService(t)
		filesystem := createFilesystem(t, service, user, "repo", pb.Filesystem_KIND_LOCAL).GetName()
		workspace := createWorkspace(t, service, user, "w1", pb.Workspace_STATE_STOPPING, "node-a")
		_, err := attach(t, service, filesystem, workspace, pb.Mount_MODE_READ_WRITE)
		require.NoError(t, err)
		setFilesystemNodeRequest := &filesystemservicepb.SetFilesystemNodeRequest{Name: filesystem, Node: "node-a"}
		before, err := service.SetFilesystemNode(context.Background(), setFilesystemNodeRequest)
		require.NoError(t, err)
		nodes.nodeToErr = map[string]error{"node-a": fmt.Errorf("%w: node-a", errNodeGone)}

		createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{Parent: filesystem, Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_STOP}}
		snapshot, err := service.RunCreateSnapshot(jobContext(newJob()), createSnapshotRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &pb.Snapshot{Name: snapshot.GetName(), CreateTime: snapshot.GetCreateTime(), Trigger: pb.Snapshot_TRIGGER_STOP}, snapshot)
		require.Equal(t, []string{"node-a"}, nodes.nodes)
		require.Empty(t, nodes.snapshots)

		getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: filesystem}
		stored, err := service.GetFilesystem(context.Background(), getFilesystemRequest)
		require.NoError(t, err)
		expected := proto.CloneOf(before)
		expected.UpdateTime, expected.Etag = stored.GetUpdateTime(), stored.GetEtag()
		expected.LatestSnapshot = snapshot.GetName()
		expected.Node = ""
		grpcrequire.Equal(t, expected, stored)
	})

	t.Run("writer's agent unreachable: unavailable, keeps the node", func(t *testing.T) {
		service, nodes, user := newTestService(t)
		filesystem := createFilesystem(t, service, user, "repo", pb.Filesystem_KIND_LOCAL).GetName()
		workspace := createWorkspace(t, service, user, "w1", pb.Workspace_STATE_STOPPING, "node-a")
		_, err := attach(t, service, filesystem, workspace, pb.Mount_MODE_READ_WRITE)
		require.NoError(t, err)
		setFilesystemNodeRequest := &filesystemservicepb.SetFilesystemNodeRequest{Name: filesystem, Node: "node-a"}
		before, err := service.SetFilesystemNode(context.Background(), setFilesystemNodeRequest)
		require.NoError(t, err)
		nodes.nodeToErr = map[string]error{"node-a": errors.New(`no running agent on node "node-a"`)}

		createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{Parent: filesystem, Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_STOP}}
		_, err = service.RunCreateSnapshot(jobContext(newJob()), createSnapshotRequest)
		grpcrequire.Error(t, codes.Unavailable, err)

		getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: filesystem}
		stored, err := service.GetFilesystem(context.Background(), getFilesystemRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, before, stored)
	})

	t.Run("SHARED has no snapshots", func(t *testing.T) {
		service, _, user := newTestService(t)
		filesystem := createFilesystem(t, service, user, "shared", pb.Filesystem_KIND_SHARED).GetName()
		createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{Parent: filesystem, Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_IDLE}}
		_, err := service.RunCreateSnapshot(jobContext(newJob()), createSnapshotRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
	})
}

func TestListSnapshots(t *testing.T) {
	service, _, user := newTestService(t)
	filesystem := createFilesystem(t, service, user, "repo", pb.Filesystem_KIND_LOCAL).GetName()
	workspace := createWorkspace(t, service, user, "w1", pb.Workspace_STATE_RUNNING, "node-a")
	_, err := attach(t, service, filesystem, workspace, pb.Mount_MODE_READ_WRITE)
	require.NoError(t, err)
	createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{Parent: filesystem, Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_IDLE}}
	snapshot, err := service.RunCreateSnapshot(jobContext(newJob()), createSnapshotRequest)
	require.NoError(t, err)

	// Listed without its paths.
	listSnapshotsRequest := &filesystemservicepb.ListSnapshotsRequest{Parent: filesystem}
	listSnapshotsResponse, err := service.ListSnapshots(context.Background(), listSnapshotsRequest)
	require.NoError(t, err)
	expected := &pb.Snapshot{Name: snapshot.GetName(), CreateTime: snapshot.GetCreateTime(), Trigger: pb.Snapshot_TRIGGER_IDLE, SizeBytes: 42, UsedBytes: 4096}
	grpcrequire.Equal(t, &filesystemservicepb.ListSnapshotsResponse{Snapshots: []*pb.Snapshot{expected}}, listSnapshotsResponse)

	// Got with them.
	getSnapshotRequest := &filesystemservicepb.GetSnapshotRequest{Name: snapshot.GetName()}
	got, err := service.GetSnapshot(context.Background(), getSnapshotRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, snapshot, got)
}

func TestRunCreateSnapshotOutsideJob(t *testing.T) {
	service, _, user := newTestService(t)
	filesystem := createFilesystem(t, service, user, "repo", pb.Filesystem_KIND_LOCAL).GetName()
	createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{Parent: filesystem, Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_IDLE}}
	_, err := service.RunCreateSnapshot(context.Background(), createSnapshotRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
}

// newJob names a job of its own.
func newJob() string {
	return (&schedulerpb.RootJobRn{Job: uuid.MustNewV7().String()}).String()
}

// jobContext is the context the scheduler runs a job in.
func jobContext(job string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(scheduler.JobMetadataKey, job))
}

// usage returns the measured fields of filesystems.
func usage(filesystems ...*pb.Filesystem) []*pb.Filesystem {
	var usages []*pb.Filesystem
	for _, filesystem := range filesystems {
		usages = append(usages, &pb.Filesystem{Name: filesystem.GetName(), Kind: filesystem.GetKind(), QuotaBytes: filesystem.GetQuotaBytes(), UsedBytes: filesystem.GetUsedBytes()})
	}
	return usages
}

func TestCreateFilesystemQuota(t *testing.T) {
	_, err := New(&Opts{LocalQuotaBytes: -1}, store.New(testPostgresClient), &fakeScheduler{}, nil)
	require.Error(t, err)
	_, err = New(&Opts{SharedQuotaBytes: -1}, store.New(testPostgresClient), &fakeScheduler{}, nil)
	require.Error(t, err)

	service, _, userRn := newTestService(t)
	service.opts.LocalQuotaBytes = 2000
	service.opts.SharedQuotaBytes = 1000

	createFilesystemRequest := &filesystemservicepb.CreateFilesystemRequest{
		Parent:       userRn.String(),
		FilesystemId: "sized-shared",
		Filesystem:   &pb.Filesystem{Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 5},
	}
	sizedShared, err := service.CreateFilesystem(context.Background(), createFilesystemRequest)
	require.NoError(t, err)
	createFilesystemRequest = &filesystemservicepb.CreateFilesystemRequest{
		Parent:       userRn.String(),
		FilesystemId: "huge-shared",
		Filesystem:   &pb.Filesystem{Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 1001},
	}
	_, err = service.CreateFilesystem(context.Background(), createFilesystemRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	createFilesystemRequest = &filesystemservicepb.CreateFilesystemRequest{
		Parent:       userRn.String(),
		FilesystemId: "sized-local",
		Filesystem:   &pb.Filesystem{Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 500},
	}
	sizedLocal, err := service.CreateFilesystem(context.Background(), createFilesystemRequest)
	require.NoError(t, err)
	createFilesystemRequest = &filesystemservicepb.CreateFilesystemRequest{
		Parent:       userRn.String(),
		FilesystemId: "huge-local",
		Filesystem:   &pb.Filesystem{Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 2001},
	}
	_, err = service.CreateFilesystem(context.Background(), createFilesystemRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	shared := createFilesystem(t, service, userRn, "shared", pb.Filesystem_KIND_SHARED)
	local := createFilesystem(t, service, userRn, "repo", pb.Filesystem_KIND_LOCAL)

	// A 0 server quota leaves that kind unlimited.
	service.opts.LocalQuotaBytes = 0
	unlimitedLocal := createFilesystem(t, service, userRn, "unlimited", pb.Filesystem_KIND_LOCAL)

	expected := []*pb.Filesystem{
		{Name: userRn.FilesystemRn("sized-shared").String(), Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 5},
		{Name: userRn.FilesystemRn("sized-local").String(), Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 500},
		{Name: userRn.FilesystemRn("shared").String(), Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 1000},
		{Name: userRn.FilesystemRn("repo").String(), Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 2000},
		{Name: userRn.FilesystemRn("unlimited").String(), Kind: pb.Filesystem_KIND_LOCAL},
	}
	requireProtosEqual(t, expected, usage(sizedShared, sizedLocal, shared, local, unlimitedLocal))
}

func TestRunCreateSnapshotQuotaBackfill(t *testing.T) {
	service, _, userRn := newTestService(t)
	// Created before the server's ceiling.
	unset := createFilesystem(t, service, userRn, "unset", pb.Filesystem_KIND_LOCAL)
	createFilesystemRequest := &filesystemservicepb.CreateFilesystemRequest{
		Parent:       userRn.String(),
		FilesystemId: "roomy",
		Filesystem:   &pb.Filesystem{Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 5000},
	}
	roomy, err := service.CreateFilesystem(context.Background(), createFilesystemRequest)
	require.NoError(t, err)
	createFilesystemRequest = &filesystemservicepb.CreateFilesystemRequest{
		Parent:       userRn.String(),
		FilesystemId: "small",
		Filesystem:   &pb.Filesystem{Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 500},
	}
	small, err := service.CreateFilesystem(context.Background(), createFilesystemRequest)
	require.NoError(t, err)

	service.opts.LocalQuotaBytes = 2000
	var updated []*pb.Filesystem
	for _, filesystem := range []*pb.Filesystem{unset, roomy, small} {
		createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{
			Parent:   filesystem.GetName(),
			Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_IDLE},
		}
		_, err := service.RunCreateSnapshot(jobContext(newJob()), createSnapshotRequest)
		require.NoError(t, err)
		getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: filesystem.GetName()}
		stored, err := service.GetFilesystem(context.Background(), getFilesystemRequest)
		require.NoError(t, err)
		updated = append(updated, stored)
	}
	expected := []*pb.Filesystem{
		{Name: unset.GetName(), Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 2000},
		{Name: roomy.GetName(), Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 2000},
		{Name: small.GetName(), Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 500},
	}
	requireProtosEqual(t, expected, usage(updated...))
}

func TestMeasureFilesystem(t *testing.T) {
	service, nodes, userRn := newTestService(t)
	// Created before the server's quota.
	notes := createFilesystem(t, service, userRn, "notes", pb.Filesystem_KIND_SHARED)
	createFilesystemRequest := &filesystemservicepb.CreateFilesystemRequest{
		Parent:       userRn.String(),
		FilesystemId: "roomy",
		Filesystem:   &pb.Filesystem{Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 5000},
	}
	roomy, err := service.CreateFilesystem(context.Background(), createFilesystemRequest)
	require.NoError(t, err)
	repo := createFilesystem(t, service, userRn, "repo", pb.Filesystem_KIND_LOCAL)
	service.opts.SharedQuotaBytes = 1000
	nodes.filesystemToUsedBytes = map[string]int64{notes.GetName(): 500, roomy.GetName(): 1500}

	// The quota is filled, or lowered to the server's.
	var measured []*pb.Filesystem
	for _, filesystem := range []*pb.Filesystem{notes, roomy} {
		measureFilesystemRequest := &filesystemservicepb.MeasureFilesystemRequest{Name: filesystem.GetName(), Node: "node-a"}
		measuredFilesystem, err := service.MeasureFilesystem(context.Background(), measureFilesystemRequest)
		require.NoError(t, err)
		measured = append(measured, measuredFilesystem)
	}
	expected := []*pb.Filesystem{
		{Name: notes.GetName(), Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 1000, UsedBytes: 500},
		{Name: roomy.GetName(), Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 1000, UsedBytes: 1500},
	}
	requireProtosEqual(t, expected, usage(measured...))
	require.Equal(t, []string{"node-a", "node-a"}, nodes.nodes)
	getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: notes.GetName()}
	stored, err := service.GetFilesystem(context.Background(), getFilesystemRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, measured[0], stored)

	// Measured again unchanged, nothing is written.
	measureFilesystemRequest := &filesystemservicepb.MeasureFilesystemRequest{Name: notes.GetName(), Node: "node-b"}
	unchanged, err := service.MeasureFilesystem(context.Background(), measureFilesystemRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, measured[0], unchanged)

	measureFilesystemRequest = &filesystemservicepb.MeasureFilesystemRequest{Name: repo.GetName(), Node: "node-a"}
	_, err = service.MeasureFilesystem(context.Background(), measureFilesystemRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	measureFilesystemRequest = &filesystemservicepb.MeasureFilesystemRequest{Name: userRn.FilesystemRn("missing").String(), Node: "node-a"}
	_, err = service.MeasureFilesystem(context.Background(), measureFilesystemRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

func TestSetFilesystemNode(t *testing.T) {
	service, _, userRn := newTestService(t)
	repo := createFilesystem(t, service, userRn, "repo", pb.Filesystem_KIND_LOCAL)
	shared := createFilesystem(t, service, userRn, "shared", pb.Filesystem_KIND_SHARED)
	expectedFilesystem := func(actual *pb.Filesystem, node string) *pb.Filesystem {
		return &pb.Filesystem{
			Name:       repo.GetName(),
			CreateTime: repo.GetCreateTime(),
			UpdateTime: actual.GetUpdateTime(),
			Etag:       actual.GetEtag(),
			Kind:       pb.Filesystem_KIND_LOCAL,
			Node:       node,
		}
	}

	// Record initial placement.
	setNodeRequest := &filesystemservicepb.SetFilesystemNodeRequest{Name: repo.GetName(), Node: "node-a"}
	placed, err := service.SetFilesystemNode(context.Background(), setNodeRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, expectedFilesystem(placed, "node-a"), placed)
	getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: repo.GetName()}
	stored, err := service.GetFilesystem(context.Background(), getFilesystemRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, placed, stored)

	// Setting the same node again writes nothing.
	unchanged, err := service.SetFilesystemNode(context.Background(), setNodeRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, placed, unchanged)

	// Move to another node.
	moveRequest := &filesystemservicepb.SetFilesystemNodeRequest{Name: repo.GetName(), Node: "node-b"}
	moved, err := service.SetFilesystemNode(context.Background(), moveRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, expectedFilesystem(moved, "node-b"), moved)

	// Evicting a stale copy on node-a does not clear node-b.
	staleEvictRequest := &filesystemservicepb.SetFilesystemNodeRequest{Name: repo.GetName(), Node: "", CurrentNode: "node-a"}
	kept, err := service.SetFilesystemNode(context.Background(), staleEvictRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, moved, kept)

	// Evicting the copy on node-b clears the node.
	evictRequest := &filesystemservicepb.SetFilesystemNodeRequest{Name: repo.GetName(), Node: "", CurrentNode: "node-b"}
	evicted, err := service.SetFilesystemNode(context.Background(), evictRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, expectedFilesystem(evicted, ""), evicted)
	stored, err = service.GetFilesystem(context.Background(), getFilesystemRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, evicted, stored)

	// SHARED and missing filesystems are refused.
	sharedRequest := &filesystemservicepb.SetFilesystemNodeRequest{Name: shared.GetName(), Node: "node-a"}
	_, err = service.SetFilesystemNode(context.Background(), sharedRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	missingRequest := &filesystemservicepb.SetFilesystemNodeRequest{Name: userRn.FilesystemRn("missing").String(), Node: "node-a"}
	_, err = service.SetFilesystemNode(context.Background(), missingRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

func TestAgentNodesClient(t *testing.T) {
	opts := &Opts{AgentNamespace: "workspace-system"}
	for name, test := range map[string]struct {
		objects []k8sruntime.Object
		getErr  error
		gone    bool
	}{
		"deleted node: gone":                  {gone: true},
		"node without a running agent":        {objects: []k8sruntime.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}}},
		"node lookup failing: not taken gone": {getErr: apierrors.NewForbidden(corev1.Resource("nodes"), "node-a", errors.New("forbidden"))},
	} {
		t.Run(name, func(t *testing.T) {
			clientset := fake.NewClientset(test.objects...)
			if test.getErr != nil {
				clientset.PrependReactor("get", "nodes", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
					return true, nil, test.getErr
				})
			}
			_, _, err := newAgentNodes(clientset, opts, nil).Client(context.Background(), "node-a")
			require.Error(t, err)
			require.Equal(t, test.gone, errors.Is(err, errNodeGone))
		})
	}
}
