package filesystem_service

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"

	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

var filesystemNamespace = aip.MustGetUUIDNamespace(&pb.Filesystem{})

// deleteUnusedFilesystems deletes the unattached LOCAL filesystems unchanged for UnusedFilesystemTTL
// through DeleteFilesystem.
func (s *Service) deleteUnusedFilesystems(ctx context.Context) error {
	filesystemModels, err := s.workspacePostgresStore.ListFilesystems(
		ctx, "-", "-", "WHERE filesystem.kind = $1 AND filesystem.update_time < $2", "", "", nil,
		int16(pb.Filesystem_KIND_LOCAL), s.now().Add(-s.opts.UnusedFilesystemTTL),
	)
	if err != nil {
		return fmt.Errorf("listing local filesystems: %w", err)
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
		if len(filesystem.GetAttachments()) > 0 {
			continue
		}
		if err := s.deleteUnusedFilesystem(ctx, filesystem); err != nil {
			s.log.WarnContext(ctx, "deleting unused filesystem", "filesystem", filesystem.GetName(), "error", err)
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
