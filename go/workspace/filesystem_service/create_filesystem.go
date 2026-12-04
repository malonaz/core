package filesystem_service

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// CreateFilesystem implements the interface: --local-quota-bytes and --shared-quota-bytes are each
// kind's default quota and ceiling, so a caller may only lower it.
func (s *Service) CreateFilesystem(ctx context.Context, request *filesystemservicepb.CreateFilesystemRequest) (*pb.Filesystem, error) {
	if limit, label := s.quotaLimit(request.GetFilesystem().GetKind()); limit > 0 {
		switch quotaBytes := request.GetFilesystem().GetQuotaBytes(); {
		case quotaBytes > limit:
			return nil, status.Errorf(codes.InvalidArgument, "quota_bytes %d exceeds the server's %d for a %s filesystem", quotaBytes, limit, label).Err()
		case quotaBytes == 0:
			request = proto.CloneOf(request)
			request.Filesystem.QuotaBytes = limit
		}
	}
	return s.FilesystemServiceServer.CreateFilesystem(ctx, request)
}

func (s *Service) quotaLimit(kind pb.Filesystem_Kind) (int64, string) {
	switch kind {
	case pb.Filesystem_KIND_LOCAL:
		return s.opts.LocalQuotaBytes, "LOCAL"
	case pb.Filesystem_KIND_SHARED:
		return s.opts.SharedQuotaBytes, "SHARED"
	default:
		return 0, ""
	}
}
