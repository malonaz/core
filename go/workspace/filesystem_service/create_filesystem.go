package filesystem_service

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// CreateFilesystem implements the interface: --shared-quota-bytes is a SHARED filesystem's default
// quota and its ceiling, so a caller may only lower it.
func (s *Service) CreateFilesystem(ctx context.Context, request *filesystemservicepb.CreateFilesystemRequest) (*pb.Filesystem, error) {
	if request.GetFilesystem().GetKind() == pb.Filesystem_KIND_SHARED && s.opts.SharedQuotaBytes > 0 {
		switch quotaBytes := request.GetFilesystem().GetQuotaBytes(); {
		case quotaBytes > s.opts.SharedQuotaBytes:
			return nil, status.Errorf(codes.InvalidArgument, "quota_bytes %d exceeds the server's %d for a SHARED filesystem", quotaBytes, s.opts.SharedQuotaBytes).Err()
		case quotaBytes == 0:
			request = proto.CloneOf(request)
			request.Filesystem.QuotaBytes = s.opts.SharedQuotaBytes
		}
	}
	return s.FilesystemServiceServer.CreateFilesystem(ctx, request)
}
