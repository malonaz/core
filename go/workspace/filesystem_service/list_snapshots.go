package filesystem_service

import (
	"context"

	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
)

// ListSnapshots leaves out each snapshot's paths: one snapshot can list tens of thousands. GetSnapshot returns them.
func (s *Service) ListSnapshots(ctx context.Context, request *filesystemservicepb.ListSnapshotsRequest) (*filesystemservicepb.ListSnapshotsResponse, error) {
	listSnapshotsResponse, err := s.FilesystemServiceServer.ListSnapshots(ctx, request)
	if err != nil {
		return nil, err
	}
	for _, snapshot := range listSnapshotsResponse.GetSnapshots() {
		snapshot.Added, snapshot.Changed, snapshot.Deleted = nil, nil, nil
	}
	return listSnapshotsResponse, nil
}
