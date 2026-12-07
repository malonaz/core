package filesystem_service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/gengo/workspace/store"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/uuid"
)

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

func TestUnusedFilesystemOptsValidation(t *testing.T) {
	tests := []struct {
		name string
		opts *Opts
	}{
		{name: "negative ttl", opts: &Opts{UnusedFilesystemInterval: time.Hour, UnusedFilesystemTTL: -time.Hour}},
		{name: "ttl without interval", opts: &Opts{UnusedFilesystemTTL: time.Hour}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := New(test.opts, store.New(testPostgresClient), &fakeScheduler{})
			require.Error(t, err)
		})
	}
}

func TestDeleteUnusedFilesystems(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	schedulerClient := &fakeScheduler{}
	opts := &Opts{UnusedFilesystemInterval: time.Hour, UnusedFilesystemTTL: 90 * 24 * time.Hour}
	service, err := New(opts, store.New(testPostgresClient), schedulerClient)
	require.NoError(t, err)
	service.nodes = &fakeNodes{}
	service.now = func() time.Time { return now }
	user := "organizations/o/users/" + uuid.MustNewV7().String()

	// Only the old unattached LOCAL filesystem is deleted.
	oldUnattached := createFilesystem(t, service, user, "old-unattached", pb.Filesystem_KIND_LOCAL)
	setFilesystemUpdateTime(t, oldUnattached.GetName(), now.Add(-100*24*time.Hour))
	oldAttached := createFilesystem(t, service, user, "old-attached", pb.Filesystem_KIND_LOCAL)
	workspace := createWorkspace(t, service, user, "ws", pb.Workspace_STATE_STOPPED, "")
	_, err = attach(t, service, oldAttached.GetName(), workspace, pb.Mount_MODE_READ_WRITE)
	require.NoError(t, err)
	setFilesystemUpdateTime(t, oldAttached.GetName(), now.Add(-100*24*time.Hour))
	recentUnattached := createFilesystem(t, service, user, "recent-unattached", pb.Filesystem_KIND_LOCAL)
	setFilesystemUpdateTime(t, recentUnattached.GetName(), now.Add(-10*24*time.Hour))
	oldShared := createFilesystem(t, service, user, "shared", pb.Filesystem_KIND_SHARED)
	setFilesystemUpdateTime(t, oldShared.GetName(), now.Add(-100*24*time.Hour))

	userJobRequestIDs := func() []string {
		var requestIDs []string
		for _, created := range schedulerClient.created {
			if created.GetParent() == user {
				requestIDs = append(requestIDs, created.GetRequestId())
			}
		}
		return requestIDs
	}
	require.NoError(t, service.deleteUnusedFilesystems(ctx))
	wantRequestID := uuid.NewV5(filesystemNamespace, "prune-delete/"+oldUnattached.GetName()+"/"+oldUnattached.GetEtag()).String()
	require.Equal(t, []string{wantRequestID}, userJobRequestIDs())

	// A second pass before the deletion finishes joins the same operation.
	require.NoError(t, service.deleteUnusedFilesystems(ctx))
	require.Equal(t, []string{wantRequestID, wantRequestID}, userJobRequestIDs())
}
