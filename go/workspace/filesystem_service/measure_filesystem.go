package filesystem_service

import (
	"context"

	"google.golang.org/grpc/codes"

	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// MeasureFilesystem implements the interface: the agent on the node of the workspace mounting the
// filesystem measures its directory, and the filesystem records its used bytes, with the server's
// quota while it has none or a higher one.
func (s *Service) MeasureFilesystem(ctx context.Context, request *filesystemservicepb.MeasureFilesystemRequest) (*pb.Filesystem, error) {
	getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: request.GetName()}
	filesystem, err := s.GetFilesystem(ctx, getFilesystemRequest)
	if err != nil {
		return nil, err
	}
	if filesystem.GetKind() != pb.Filesystem_KIND_SHARED {
		return nil, status.Errorf(codes.FailedPrecondition, "only a SHARED filesystem is measured").Err()
	}

	client, closeClient, err := s.nodes.Client(ctx, request.GetNode())
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reaching the agent on node %s: %v", request.GetNode(), err).Err()
	}
	defer closeClient()
	measureSharedFilesystemRequest := &nodeservicepb.MeasureSharedFilesystemRequest{Filesystem: filesystem.GetName()}
	measureSharedFilesystemResponse, err := client.MeasureSharedFilesystem(ctx, measureSharedFilesystemRequest)
	if err != nil {
		return nil, status.FromError(err, "measuring filesystem").Err()
	}

	measure := func(filesystem *pb.Filesystem) (bool, error) {
		changed := filesystem.GetUsedBytes() != measureSharedFilesystemResponse.GetUsedBytes()
		filesystem.UsedBytes = measureSharedFilesystemResponse.GetUsedBytes()
		// Rows from before the ceiling get it.
		if s.opts.SharedQuotaBytes > 0 && (filesystem.GetQuotaBytes() == 0 || filesystem.GetQuotaBytes() > s.opts.SharedQuotaBytes) {
			filesystem.QuotaBytes = s.opts.SharedQuotaBytes
			changed = true
		}
		return changed, nil
	}
	return s.updateFilesystem(ctx, filesystem.GetName(), measure, "used_bytes", "quota_bytes")
}
