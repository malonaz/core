package filesystem_service

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/workspace/model"
	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
)

var snapshotNamespace = aip.MustGetUUIDNamespace(&pb.Snapshot{})

// RunCreateSnapshot implements the interface. The agent on the node of the workspace writing the
// filesystem uploads what changed; with no running writer nothing can have changed since the
// last snapshot, so an empty one is recorded without the agent. So is one when the writer's node
// is gone: its copy went with it, and the filesystem no longer names that node.
func (s *Service) RunCreateSnapshot(ctx context.Context, request *filesystemservicepb.CreateSnapshotRequest) (*pb.Snapshot, error) {
	job, ok := scheduler.JobFromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "CreateSnapshot runs only as a scheduler job").Err()
	}
	filesystemRn, err := pb.ParseFilesystemRn(request.GetParent())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: request.GetParent()}
	filesystem, err := s.GetFilesystem(ctx, getFilesystemRequest)
	if err != nil {
		return nil, err
	}
	if filesystem.GetKind() != pb.Filesystem_KIND_LOCAL {
		return nil, status.Errorf(codes.FailedPrecondition, "only a LOCAL filesystem has snapshots").Err()
	}

	// Derived from the job: a retried job reaches the agent and the store with the same one.
	requestID := uuid.NewV5(snapshotNamespace, job).String()
	snapshot := proto.CloneOf(request.GetSnapshot())
	snapshot.Name = filesystemRn.SnapshotRn(aip.NewSystemGeneratedBase32ResourceID()).String()
	node, err := s.writerNode(ctx, filesystem)
	if err != nil {
		return nil, err
	}
	var goneNode string
	if node != "" {
		taken, err := s.snapshotOnNode(ctx, node, snapshot, requestID)
		switch {
		case errors.Is(err, errNodeGone):
			s.log.WarnContext(ctx, "filesystem's node is gone: snapshotting it as of its latest snapshot", "filesystem", filesystem.GetName(), "node", node, "latest_snapshot", filesystem.GetLatestSnapshot())
			goneNode, node = node, ""
		case err != nil:
			return nil, err
		default:
			snapshot = taken
		}
	}
	if node == "" {
		// Nothing wrote it since, or what did went with its node: it holds what it last did.
		snapshot.UsedBytes = filesystem.GetUsedBytes()
	}
	snapshot.CreateTime = timestamppb.Now()

	snapshotModel, err := model.SnapshotFromPb(snapshot)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting snapshot from pb to model: %v", err).Err()
	}
	// A retry finds the snapshot its first attempt inserted.
	snapshotModels, err := s.workspacePostgresStore.BatchInsertSnapshots(ctx, []string{requestID}, []*model.Snapshot{snapshotModel})
	if err != nil {
		return nil, status.FromError(err, "inserting snapshot").Err()
	}
	if len(snapshotModels) != 1 {
		return nil, status.Errorf(codes.Internal, "expected 1 inserted snapshot, got %d", len(snapshotModels)).Err()
	}
	if snapshot, err = snapshotModels[0].ToPb(); err != nil {
		return nil, status.Errorf(codes.Internal, "converting snapshot from model to pb: %v", err).Err()
	}

	setLatestSnapshot := func(filesystem *pb.Filesystem) (bool, error) {
		changed := filesystem.GetLatestSnapshot() != snapshot.GetName() || filesystem.GetUsedBytes() != snapshot.GetUsedBytes()
		filesystem.LatestSnapshot = snapshot.GetName()
		filesystem.UsedBytes = snapshot.GetUsedBytes()
		if node != "" && filesystem.GetNode() != node {
			filesystem.Node = node
			changed = true
		}
		if goneNode != "" && filesystem.GetNode() == goneNode {
			filesystem.Node = ""
			changed = true
		}
		// Rows from before the ceiling get it.
		if s.opts.LocalQuotaBytes > 0 && (filesystem.GetQuotaBytes() == 0 || filesystem.GetQuotaBytes() > s.opts.LocalQuotaBytes) {
			filesystem.QuotaBytes = s.opts.LocalQuotaBytes
			changed = true
		}
		return changed, nil
	}
	if _, err := s.updateFilesystem(ctx, request.GetParent(), setLatestSnapshot, "latest_snapshot", "used_bytes", "quota_bytes", "node"); err != nil {
		return nil, err
	}
	return snapshot, nil
}

// snapshotOnNode has the agent on a node snapshot a filesystem. It fails with errNodeGone when the
// node is gone.
func (s *Service) snapshotOnNode(ctx context.Context, node string, snapshot *pb.Snapshot, requestID string) (*pb.Snapshot, error) {
	client, closeClient, err := s.nodes.Client(ctx, node)
	if errors.Is(err, errNodeGone) {
		return nil, err
	}
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reaching the agent on node %s: %v", node, err).Err()
	}
	defer closeClient()
	snapshotFilesystemRequest := &nodeservicepb.SnapshotFilesystemRequest{Snapshot: snapshot, RequestId: requestID}
	snapshot, err = client.SnapshotFilesystem(ctx, snapshotFilesystemRequest)
	if err != nil {
		return nil, status.FromError(err, "snapshotting filesystem").Err()
	}
	return snapshot, nil
}

// writerNode returns the node of the running workspace writing a filesystem, or empty if none is.
func (s *Service) writerNode(ctx context.Context, filesystem *pb.Filesystem) (string, error) {
	for _, attachment := range filesystem.GetAttachments() {
		if attachment.GetMode() != pb.Mount_MODE_READ_WRITE {
			continue
		}
		workspaceRn, err := pb.ParseWorkspaceRn(attachment.GetWorkspace())
		if err != nil {
			return "", status.Errorf(codes.Internal, "parsing attachment workspace: %v", err).Err()
		}
		workspaceModel, err := s.workspacePostgresStore.GetWorkspace(ctx, workspaceRn.Organization, workspaceRn.User, workspaceRn.Workspace)
		if err != nil {
			if errors.Is(err, model.ErrWorkspaceNotExist) {
				return "", nil
			}
			return "", status.FromError(err, "getting writing workspace").Err()
		}
		workspace, err := workspaceModel.ToPb()
		if err != nil {
			return "", status.Errorf(codes.Internal, "converting workspace from model to pb: %v", err).Err()
		}
		switch workspace.GetState() {
		case pb.Workspace_STATE_RUNNING, pb.Workspace_STATE_STOPPING:
			return workspace.GetNode(), nil
		}
		return "", nil
	}
	return "", nil
}
