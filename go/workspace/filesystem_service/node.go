package filesystem_service

import (
	"context"

	"google.golang.org/grpc/codes"

	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// SetFilesystemNode implements the interface: it records or clears the node holding a LOCAL
// filesystem's latest copy. When current_node is set, the change applies only while the
// filesystem is still recorded on that node.
func (s *Service) SetFilesystemNode(ctx context.Context, request *filesystemservicepb.SetFilesystemNodeRequest) (*pb.Filesystem, error) {
	setNode := func(filesystem *pb.Filesystem) (bool, error) {
		if filesystem.GetKind() != pb.Filesystem_KIND_LOCAL {
			return false, status.Errorf(codes.FailedPrecondition, "only a LOCAL filesystem has a node").Err()
		}
		if request.GetCurrentNode() != "" && filesystem.GetNode() != request.GetCurrentNode() {
			return false, nil
		}
		if filesystem.GetNode() == request.GetNode() {
			return false, nil
		}
		filesystem.Node = request.GetNode()
		return true, nil
	}
	return s.updateFilesystem(ctx, request.GetName(), setNode, "node")
}
