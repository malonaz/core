package filesystem_service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/workspace/model"
	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

var filesystemNamespace = aip.MustGetUUIDNamespace(&pb.Filesystem{})

// prune deletes unattached LOCAL filesystems unused past UnusedFilesystemTTL through
// DeleteFilesystem, and prunes superseded LOCAL snapshot chains older than SnapshotHistoryWindow
// from object storage and Postgres.
func (s *Service) prune(ctx context.Context) error {
	now := s.now()
	filesystemModels, err := s.workspacePostgresStore.ListFilesystems(
		ctx, "-", "-", "WHERE filesystem.kind = $1", "", "", nil, int16(pb.Filesystem_KIND_LOCAL),
	)
	if err != nil {
		return fmt.Errorf("listing local filesystems: %w", err)
	}

	var nodeClient nodeservicepb.NodeServiceClient
	var closeNodeClient func()
	var nodeClientErr error
	defer func() {
		if closeNodeClient != nil {
			closeNodeClient()
		}
	}()
	getNodeClient := func() (nodeservicepb.NodeServiceClient, error) {
		if nodeClient != nil || nodeClientErr != nil {
			return nodeClient, nodeClientErr
		}
		nodeClient, closeNodeClient, nodeClientErr = s.nodes.Client(ctx, "")
		return nodeClient, nodeClientErr
	}

	for _, filesystemModel := range filesystemModels {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		filesystem, err := filesystemModel.ToPb()
		if err != nil {
			s.log.WarnContext(ctx, "converting filesystem from model to pb", "error", err)
			continue
		}
		if s.opts.UnusedFilesystemTTL > 0 && len(filesystem.GetAttachments()) == 0 &&
			now.Sub(filesystem.GetUpdateTime().AsTime()) >= s.opts.UnusedFilesystemTTL {
			if err := s.deleteUnusedFilesystem(ctx, filesystem); err != nil {
				s.log.WarnContext(ctx, "deleting unused filesystem", "filesystem", filesystem.GetName(), "error", err)
			}
			continue
		}
		if s.opts.SnapshotHistoryWindow > 0 && filesystem.GetLatestSnapshot() != "" {
			pruneBefore := now.Add(-s.opts.SnapshotHistoryWindow)
			if err := s.pruneFilesystemSnapshots(ctx, filesystem, pruneBefore, getNodeClient); err != nil {
				s.log.WarnContext(ctx, "pruning filesystem snapshots", "filesystem", filesystem.GetName(), "error", err)
			}
		}
	}
	return nil
}

// deleteUnusedFilesystem starts a DeleteFilesystem operation for an unattached LOCAL filesystem.
// The etag keeps a filesystem attached concurrently; the request id derived from the etag keeps
// concurrent replicas and retries on one operation.
func (s *Service) deleteUnusedFilesystem(ctx context.Context, filesystem *pb.Filesystem) error {
	deleteFilesystemRequest := &filesystemservicepb.DeleteFilesystemRequest{
		Name:         filesystem.GetName(),
		Etag:         filesystem.GetEtag(),
		AllowMissing: true,
		RequestId:    uuid.NewV5(filesystemNamespace, "prune-delete/"+filesystem.GetName()+"/"+filesystem.GetEtag()).String(),
	}
	if _, err := s.DeleteFilesystem(ctx, deleteFilesystemRequest); err != nil {
		if status.HasCode(err, codes.Aborted, codes.FailedPrecondition, codes.NotFound) {
			return nil
		}
		return err
	}
	s.log.InfoContext(ctx, "scheduled deletion of unused filesystem", "filesystem", filesystem.GetName(), "update_time", filesystem.GetUpdateTime().AsTime())
	return nil
}

// pruneFilesystemSnapshots skips filesystems with no snapshots older than pruneBefore in Postgres,
// then has a workspace agent prune superseded chains in object storage and deletes the superseded
// Snapshot rows.
func (s *Service) pruneFilesystemSnapshots(
	ctx context.Context,
	filesystem *pb.Filesystem,
	pruneBefore time.Time,
	getNodeClient func() (nodeservicepb.NodeServiceClient, error),
) error {
	filesystemRn, err := pb.ParseFilesystemRn(filesystem.GetName())
	if err != nil {
		return fmt.Errorf("parsing filesystem name: %w", err)
	}
	oldSnapshots, err := s.workspacePostgresStore.ListSnapshots(
		ctx, filesystemRn.Organization, filesystemRn.User, filesystemRn.Filesystem,
		"WHERE snapshot.create_time < $1", "", "LIMIT 1", []string{"snapshot_id"}, pruneBefore,
	)
	if err != nil {
		return fmt.Errorf("checking old snapshots: %w", err)
	}
	if len(oldSnapshots) == 0 {
		return nil
	}

	client, err := getNodeClient()
	if err != nil {
		return fmt.Errorf("reaching an agent: %w", err)
	}
	pruneSnapshotsRequest := &nodeservicepb.PruneSnapshotsRequest{
		Filesystem:  filesystem.GetName(),
		PruneBefore: timestamppb.New(pruneBefore),
	}
	pruneSnapshotsResponse, err := client.PruneSnapshots(ctx, pruneSnapshotsRequest)
	if err != nil {
		return fmt.Errorf("pruning snapshot objects: %w", err)
	}
	if pruneSnapshotsResponse.GetKeptSnapshot() == "" {
		return nil
	}
	deletedRows, err := s.deleteSnapshotsBefore(ctx, filesystem, pruneSnapshotsResponse.GetKeptSnapshot())
	if err != nil {
		return err
	}
	s.log.InfoContext(ctx, "pruned filesystem snapshots",
		"filesystem", filesystem.GetName(),
		"deleted_objects", pruneSnapshotsResponse.GetDeletedObjects(),
		"deleted_bytes", pruneSnapshotsResponse.GetDeletedBytes(),
		"deleted_rows", deletedRows,
		"kept_snapshot", pruneSnapshotsResponse.GetKeptSnapshot(),
	)
	return nil
}

// deleteSnapshotsBefore deletes every Snapshot row of filesystem older than keptSnapshot,
// never deleting keptSnapshot itself or the filesystem's latest_snapshot.
func (s *Service) deleteSnapshotsBefore(ctx context.Context, filesystem *pb.Filesystem, keptSnapshot string) (int, error) {
	keptSnapshotRn, err := pb.ParseSnapshotRn(keptSnapshot)
	if err != nil {
		return 0, fmt.Errorf("parsing kept snapshot %q: %w", keptSnapshot, err)
	}
	if keptSnapshotRn.FilesystemRn().String() != filesystem.GetName() {
		return 0, fmt.Errorf("kept snapshot %q does not belong to %s", keptSnapshot, filesystem.GetName())
	}
	keptSnapshotModel, err := s.workspacePostgresStore.GetSnapshot(
		ctx, keptSnapshotRn.Organization, keptSnapshotRn.User, keptSnapshotRn.Filesystem, keptSnapshotRn.Snapshot,
	)
	if err != nil {
		if errors.Is(err, model.ErrSnapshotNotExist) {
			s.log.WarnContext(ctx, "kept snapshot not found in store", "filesystem", filesystem.GetName(), "kept_snapshot", keptSnapshot)
			return 0, nil
		}
		return 0, fmt.Errorf("getting kept snapshot: %w", err)
	}

	var latestSnapshotID string
	if latestRn, err := pb.ParseSnapshotRn(filesystem.GetLatestSnapshot()); err == nil {
		latestSnapshotID = latestRn.Snapshot
	}

	oldSnapshotModels, err := s.workspacePostgresStore.ListSnapshots(
		ctx, keptSnapshotRn.Organization, keptSnapshotRn.User, keptSnapshotRn.Filesystem,
		"WHERE snapshot.create_time < $1", "", "",
		[]string{"organization_id", "user_id", "filesystem_id", "snapshot_id"},
		keptSnapshotModel.CreateTime,
	)
	if err != nil {
		return 0, fmt.Errorf("listing snapshots before %s: %w", keptSnapshot, err)
	}
	deletedRows := 0
	for _, snapshotModel := range oldSnapshotModels {
		if snapshotModel.SnapshotID == keptSnapshotRn.Snapshot || snapshotModel.SnapshotID == latestSnapshotID {
			continue
		}
		if _, err := s.workspacePostgresStore.DeleteSnapshot(
			ctx, snapshotModel.OrganizationID, snapshotModel.UserID, snapshotModel.FilesystemID, snapshotModel.SnapshotID,
		); err != nil {
			if errors.Is(err, model.ErrSnapshotNotExist) {
				continue
			}
			return deletedRows, fmt.Errorf("deleting snapshot %s: %w", snapshotModel.SnapshotID, err)
		}
		deletedRows++
	}
	return deletedRows, nil
}
