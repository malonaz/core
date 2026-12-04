package filesystem_service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/gengo/workspace/store"
	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/uuid"
)

func newPruneTestService(t *testing.T, opts *Opts) (*Service, *fakeNodes, *fakeScheduler, string) {
	t.Helper()
	schedulerClient := &fakeScheduler{}
	service, err := New(opts, store.New(testPostgresClient), schedulerClient)
	require.NoError(t, err)
	nodes := &fakeNodes{
		filesystemToPruneResponse: map[string]*nodeservicepb.PruneSnapshotsResponse{},
		filesystemToPruneError:    map[string]error{},
	}
	service.nodes = nodes
	user := "organizations/o/users/" + uuid.MustNewV7().String()
	return service, nodes, schedulerClient, user
}

func takeSnapshot(t *testing.T, service *Service, filesystemName string) *pb.Snapshot {
	t.Helper()
	createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{
		Parent:   filesystemName,
		Snapshot: &pb.Snapshot{Trigger: pb.Snapshot_TRIGGER_IDLE},
	}
	snapshot, err := service.RunCreateSnapshot(jobContext(newJob()), createSnapshotRequest)
	require.NoError(t, err)
	return snapshot
}

func setSnapshotCreateTime(t *testing.T, snapshotName string, createTime time.Time) {
	t.Helper()
	snapshotRn, err := pb.ParseSnapshotRn(snapshotName)
	require.NoError(t, err)
	_, err = testPostgresClient.Exec(
		context.Background(),
		`UPDATE workspace.snapshot SET create_time = $1 WHERE organization_id = $2 AND user_id = $3 AND filesystem_id = $4 AND snapshot_id = $5`,
		createTime.UTC(), snapshotRn.Organization, snapshotRn.User, snapshotRn.Filesystem, snapshotRn.Snapshot,
	)
	require.NoError(t, err)
}

func setFilesystemUpdateTime(t *testing.T, filesystemName string, updateTime time.Time) {
	t.Helper()
	filesystemRn, err := pb.ParseFilesystemRn(filesystemName)
	require.NoError(t, err)
	_, err = testPostgresClient.Exec(
		context.Background(),
		`UPDATE workspace.filesystem SET update_time = $1 WHERE organization_id = $2 AND user_id = $3 AND filesystem_id = $4`,
		updateTime.UTC(), filesystemRn.Organization, filesystemRn.User, filesystemRn.Filesystem,
	)
	require.NoError(t, err)
}

func TestPruneOptsValidation(t *testing.T) {
	tests := []struct {
		name string
		opts *Opts
	}{
		{name: "negative prune interval", opts: &Opts{PruneInterval: -time.Minute}},
		{name: "negative snapshot history window", opts: &Opts{SnapshotHistoryWindow: -time.Hour}},
		{name: "negative unused filesystem ttl", opts: &Opts{UnusedFilesystemTTL: -time.Hour}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := New(test.opts, store.New(testPostgresClient), &fakeScheduler{})
			require.Error(t, err)
		})
	}
}

func TestPruneSnapshotsDeletesSupersededRows(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	service, nodes, _, user := newPruneTestService(t, &Opts{
		SnapshotHistoryWindow: 30 * 24 * time.Hour,
	})
	service.now = func() time.Time { return now }

	filesystem := createFilesystem(t, service, user, "repo", pb.Filesystem_KIND_LOCAL)
	// Attach so it is never eligible for unused deletion.
	workspace := createWorkspace(t, service, user, "ws", pb.Workspace_STATE_STOPPED, "")
	_, err := attach(t, service, filesystem.GetName(), workspace, pb.Mount_MODE_READ_WRITE)
	require.NoError(t, err)

	snap1 := takeSnapshot(t, service, filesystem.GetName())
	snap2 := takeSnapshot(t, service, filesystem.GetName())
	snap3 := takeSnapshot(t, service, filesystem.GetName())
	snap4 := takeSnapshot(t, service, filesystem.GetName())

	setSnapshotCreateTime(t, snap1.GetName(), now.Add(-50*24*time.Hour))
	setSnapshotCreateTime(t, snap2.GetName(), now.Add(-45*24*time.Hour))
	setSnapshotCreateTime(t, snap3.GetName(), now.Add(-10*24*time.Hour))
	setSnapshotCreateTime(t, snap4.GetName(), now.Add(-5*24*time.Hour))

	// Young filesystem: all snapshots within the 30-day window, so PruneSnapshots must not be called.
	youngFilesystem := createFilesystem(t, service, user, "young", pb.Filesystem_KIND_LOCAL)
	youngSnap := takeSnapshot(t, service, youngFilesystem.GetName())
	setSnapshotCreateTime(t, youngSnap.GetName(), now.Add(-5*24*time.Hour))

	nodes.filesystemToPruneResponse[filesystem.GetName()] = &nodeservicepb.PruneSnapshotsResponse{
		DeletedObjects: 2,
		DeletedBytes:   2048,
		KeptSnapshot:   snap3.GetName(),
	}

	require.NoError(t, service.prune(ctx))

	// Only the old filesystem triggered a NodeService.PruneSnapshots call.
	var prunedFilesystems []string
	for _, pruneRequest := range nodes.prunes {
		if pruneRequest.GetFilesystem() == filesystem.GetName() || pruneRequest.GetFilesystem() == youngFilesystem.GetName() {
			prunedFilesystems = append(prunedFilesystems, pruneRequest.GetFilesystem())
			require.Equal(t, now.Add(-30*24*time.Hour), pruneRequest.GetPruneBefore().AsTime())
		}
	}
	require.Equal(t, []string{filesystem.GetName()}, prunedFilesystems)

	// snap1 and snap2 are deleted; snap3 (kept full) and snap4 (latest) remain.
	listSnapshotsResponse, err := service.ListSnapshots(ctx, &filesystemservicepb.ListSnapshotsRequest{
		Parent: filesystem.GetName(),
	})
	require.NoError(t, err)
	var remainingNames []string
	for _, snapshot := range listSnapshotsResponse.GetSnapshots() {
		remainingNames = append(remainingNames, snapshot.GetName())
	}
	require.ElementsMatch(t, []string{snap3.GetName(), snap4.GetName()}, remainingNames)
}

func TestPruneDeletesUnusedLocalFilesystems(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	service, _, schedulerClient, user := newPruneTestService(t, &Opts{
		UnusedFilesystemTTL: 90 * 24 * time.Hour,
	})
	service.now = func() time.Time { return now }

	// 1. Old unattached LOCAL filesystem -> must be scheduled for deletion.
	oldUnattached := createFilesystem(t, service, user, "old-unattached", pb.Filesystem_KIND_LOCAL)
	setFilesystemUpdateTime(t, oldUnattached.GetName(), now.Add(-100*24*time.Hour))

	// 2. Old attached LOCAL filesystem -> must NOT be deleted.
	oldAttached := createFilesystem(t, service, user, "old-attached", pb.Filesystem_KIND_LOCAL)
	workspace := createWorkspace(t, service, user, "ws", pb.Workspace_STATE_STOPPED, "")
	_, err := attach(t, service, oldAttached.GetName(), workspace, pb.Mount_MODE_READ_WRITE)
	require.NoError(t, err)
	setFilesystemUpdateTime(t, oldAttached.GetName(), now.Add(-100*24*time.Hour))

	// 3. Recent unattached LOCAL filesystem -> must NOT be deleted.
	recentUnattached := createFilesystem(t, service, user, "recent-unattached", pb.Filesystem_KIND_LOCAL)
	setFilesystemUpdateTime(t, recentUnattached.GetName(), now.Add(-10*24*time.Hour))

	// 4. Old unattached SHARED filesystem -> must NEVER be deleted.
	oldShared := createFilesystem(t, service, user, "shared", pb.Filesystem_KIND_SHARED)
	setFilesystemUpdateTime(t, oldShared.GetName(), now.Add(-100*24*time.Hour))

	require.NoError(t, service.prune(ctx))

	userJobRequestIDs := func() []string {
		var ids []string
		for _, created := range schedulerClient.created {
			if created.GetParent() == user {
				ids = append(ids, created.GetRequestId())
			}
		}
		return ids
	}
	wantRequestID := uuid.NewV5(filesystemNamespace, "prune-delete/"+oldUnattached.GetName()+"/"+oldUnattached.GetEtag()).String()
	require.Equal(t, []string{wantRequestID}, userJobRequestIDs())

	// Second pass before deletion finishes uses the same deterministic request_id.
	require.NoError(t, service.prune(ctx))
	require.Equal(t, []string{wantRequestID, wantRequestID}, userJobRequestIDs())
}

func TestPruneContinuesAfterAgentErrors(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	service, nodes, schedulerClient, user := newPruneTestService(t, &Opts{
		SnapshotHistoryWindow: 30 * 24 * time.Hour,
		UnusedFilesystemTTL:   90 * 24 * time.Hour,
	})
	service.now = func() time.Time { return now }

	// Filesystem A fails PruneSnapshots; Filesystem B succeeds.
	fsA := createFilesystem(t, service, user, "fs-a", pb.Filesystem_KIND_LOCAL)
	snapA1 := takeSnapshot(t, service, fsA.GetName())
	snapA2 := takeSnapshot(t, service, fsA.GetName())
	setSnapshotCreateTime(t, snapA1.GetName(), now.Add(-50*24*time.Hour))
	setSnapshotCreateTime(t, snapA2.GetName(), now.Add(-5*24*time.Hour))
	nodes.filesystemToPruneError[fsA.GetName()] = errors.New("node boom")

	fsB := createFilesystem(t, service, user, "fs-b", pb.Filesystem_KIND_LOCAL)
	snapB1 := takeSnapshot(t, service, fsB.GetName())
	snapB2 := takeSnapshot(t, service, fsB.GetName())
	setSnapshotCreateTime(t, snapB1.GetName(), now.Add(-50*24*time.Hour))
	setSnapshotCreateTime(t, snapB2.GetName(), now.Add(-5*24*time.Hour))
	nodes.filesystemToPruneResponse[fsB.GetName()] = &nodeservicepb.PruneSnapshotsResponse{
		DeletedObjects: 1,
		DeletedBytes:   512,
		KeptSnapshot:   snapB2.GetName(),
	}

	// Also test unused deletion still runs even when agent dialing fails.
	oldUnused := createFilesystem(t, service, user, "old-unused", pb.Filesystem_KIND_LOCAL)
	setFilesystemUpdateTime(t, oldUnused.GetName(), now.Add(-100*24*time.Hour))

	require.NoError(t, service.prune(ctx))

	// fsB's old snapshot was deleted despite fsA's error.
	listB, err := service.ListSnapshots(ctx, &filesystemservicepb.ListSnapshotsRequest{Parent: fsB.GetName()})
	require.NoError(t, err)
	require.Len(t, listB.GetSnapshots(), 1)
	require.Equal(t, snapB2.GetName(), listB.GetSnapshots()[0].GetName())

	// fsA's snapshots remain untouched.
	listA, err := service.ListSnapshots(ctx, &filesystemservicepb.ListSnapshotsRequest{Parent: fsA.GetName()})
	require.NoError(t, err)
	require.Len(t, listA.GetSnapshots(), 2)

	// oldUnused was scheduled for deletion (ignore other tests' filesystems in shared Postgres).
	var userJobs []string
	for _, created := range schedulerClient.created {
		if created.GetParent() == user {
			userJobs = append(userJobs, created.GetRequestId())
		}
	}
	wantRequestID := uuid.NewV5(filesystemNamespace, "prune-delete/"+oldUnused.GetName()+"/"+oldUnused.GetEtag()).String()
	require.Equal(t, []string{wantRequestID}, userJobs)

	// When dialing any agent fails, prune returns nil without panicking or failing unused deletion.
	nodes.clientError = errors.New("no running agents")
	require.NoError(t, service.prune(ctx))
}
