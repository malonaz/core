package workspace_manager_service

import (
	"context"
	"slices"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacemanagerservicepb "github.com/malonaz/core/genproto/workspace/workspace_manager_service/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/scheduler/longrunning"
	"github.com/malonaz/core/go/uuid"
	"github.com/malonaz/core/go/workspace/pod"
)

var snapshotNamespace = aip.MustGetUUIDNamespace(&pb.Snapshot{})

// RunStartWorkspace implements the interface: it creates the pod, waits for it to serve and
// records it. A RUNNING workspace whose pod is gone, its node lost, is started again. A racing
// start (another request id) may record the same pod RUNNING first: this one then succeeds too.
func (s *Service) RunStartWorkspace(ctx context.Context, request *workspacemanagerservicepb.StartWorkspaceRequest) (*pb.Workspace, error) {
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: request.GetName()}
	workspace, err := s.GetWorkspace(ctx, getWorkspaceRequest)
	if err != nil {
		return nil, err
	}
	podName := pod.Name(workspace.GetName())
	switch workspace.GetState() {
	case pb.Workspace_STATE_STOPPING:
		return nil, status.Errorf(codes.FailedPrecondition, "workspace is stopping").Err()
	case pb.Workspace_STATE_RUNNING:
		existing, err := s.pods.Get(ctx, podName)
		if err == nil && !isTerminating(existing) && !pod.IsEnded(existing) {
			return workspace, nil
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "getting pod: %v", err).Err()
		}
		// Waited out RUNNING: a drained pod's snapshot reaches its node only while the workspace is.
		if err == nil && isTerminating(existing) {
			if err := s.pods.WaitDeleted(ctx, podName); err != nil {
				return nil, status.Errorf(pod.StatusCode(ctx, err, codes.DeadlineExceeded), "%v", err).Err()
			}
		}
	}
	startable := []pb.Workspace_State{pb.Workspace_STATE_STOPPED, pb.Workspace_STATE_STARTING, pb.Workspace_STATE_RUNNING}
	starting := &pb.Workspace{State: pb.Workspace_STATE_STARTING}
	if workspace, err = s.updateWorkspace(ctx, workspace.GetName(), startable, starting, "state"); err != nil {
		return nil, err
	}

	filesystemNameToFilesystem := map[string]*pb.Filesystem{}
	for _, mount := range workspace.GetMounts() {
		filesystem, err := s.getFilesystem(ctx, mount.GetFilesystem())
		if err != nil {
			return nil, err
		}
		filesystemNameToFilesystem[filesystem.GetName()] = filesystem
		if pod.OverQuota(filesystem) {
			s.log.InfoContext(ctx, "mounting over-quota filesystem read-only", "workspace", workspace.GetName(), "filesystem", filesystem.GetName(), "used_bytes", filesystem.GetUsedBytes(), "quota_bytes", filesystem.GetQuotaBytes())
		}
	}
	// An ended pod (e.g. OOM-killed) is inspected and deleted before creating its replacement so the new pod gets the
	// raised memory limit. A terminating pod from a recreate or lost node is waited out under the same name.
	if existing, err := s.pods.Get(ctx, podName); err == nil {
		if pod.IsEnded(existing) {
			workspace = s.recordOOM(ctx, workspace, existing)
			if err := s.pods.Delete(ctx, podName); err != nil {
				return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "%v", err).Err()
			}
			if err := s.pods.WaitDeleted(ctx, podName); err != nil {
				return nil, status.Errorf(pod.StatusCode(ctx, err, codes.DeadlineExceeded), "%v", err).Err()
			}
		} else if isTerminating(existing) {
			if err := s.pods.WaitDeleted(ctx, podName); err != nil {
				return nil, status.Errorf(pod.StatusCode(ctx, err, codes.DeadlineExceeded), "%v", err).Err()
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "getting pod: %v", err).Err()
	}
	spec, err := pod.Spec(s.podConfig, workspace, filesystemNameToFilesystem)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "building pod: %v", err).Err()
	}
	created, err := s.pods.GetOrCreate(ctx, spec)
	if err != nil {
		return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "%v", err).Err()
	}
	// After the pod: its Secret is owned by it, so goes with it.
	s.ensureCertificate(ctx, created)
	ready, err := s.pods.WaitRunning(ctx, podName)
	if err != nil {
		return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Unavailable), "%v", err).Err()
	}
	// A start counts as use: the reconciler gives the workspace its idle timeout from now.
	now := time.Now()
	if ready, err = s.pods.Touch(ctx, ready, now); err != nil {
		return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "%v", err).Err()
	}

	s.recordFilesystemNodes(ctx, workspace, ready.Spec.NodeName, filesystemNameToFilesystem)

	running := &pb.Workspace{LastActiveTime: timestamppb.New(now)}
	pod.RecordStart(running, ready)
	return s.updateWorkspace(ctx, workspace.GetName(), []pb.Workspace_State{pb.Workspace_STATE_STARTING, pb.Workspace_STATE_RUNNING}, running, "state", "node", "start_time", "last_active_time")
}

// recordOOM raises a workspace's memory limit when its ended pod was OOM-killed, up to maxMemoryLimitBytes.
// Best-effort: a failed update is logged and never blocks starting or cleaning up the pod.
func (s *Service) recordOOM(ctx context.Context, workspace *pb.Workspace, workspacePod *corev1.Pod) *pb.Workspace {
	if !pod.IsOOMKilled(workspacePod) {
		return workspace
	}
	bumped := s.nextMemoryLimitBytes(pod.MemoryLimitBytes(workspacePod), workspace.GetMemoryLimitBytes())
	if bumped <= workspace.GetMemoryLimitBytes() {
		return workspace
	}
	updated, err := s.updateWorkspace(ctx, workspace.GetName(), nil, &pb.Workspace{MemoryLimitBytes: bumped}, "memory_limit_bytes")
	if err != nil {
		s.log.WarnContext(ctx, "recording workspace OOM memory bump", "workspace", workspace.GetName(), "memory_limit_bytes", bumped, "error", err)
		return workspace
	}
	s.log.InfoContext(ctx, "workspace pod OOM-killed; raised memory limit for next start", "workspace", workspace.GetName(), "previous_bytes", pod.MemoryLimitBytes(workspacePod), "memory_limit_bytes", bumped)
	return updated
}

// nextMemoryLimitBytes doubles the pod's effective memory limit up to maxMemoryLimitBytes.
func (s *Service) nextMemoryLimitBytes(podLimitBytes, workspaceLimitBytes int64) int64 {
	defaultBytes := s.podConfig.Resources.Limits.Memory().Value()
	base := max(podLimitBytes, workspaceLimitBytes, defaultBytes)
	if base <= 0 || s.maxMemoryLimitBytes <= base {
		return base
	}
	bumped := base * 2
	if bumped > s.maxMemoryLimitBytes || bumped < base {
		return s.maxMemoryLimitBytes
	}
	return bumped
}

// StartWorkspace implements the interface: see startOperation.
func (s *Service) StartWorkspace(ctx context.Context, request *workspacemanagerservicepb.StartWorkspaceRequest) (*longrunningpb.Operation, error) {
	if longrunning.IsRun(ctx) {
		return s.WorkspaceManagerServiceServer.StartWorkspace(ctx, request)
	}
	return startOperation(request.GetRequestId(), func(requestID string) (*longrunningpb.Operation, error) {
		startWorkspaceRequest := proto.CloneOf(request)
		startWorkspaceRequest.RequestId = requestID
		return s.WorkspaceManagerServiceServer.StartWorkspace(ctx, startWorkspaceRequest)
	})
}

// startOperation starts an operation whose request id joins the one in flight, but never replays
// one that failed: callers derive it from the etag, which a failed start or stop can leave
// unchanged. A failed operation is started again under a request id derived from it, so callers
// retrying together join the same new one.
func startOperation(requestID string, start func(requestID string) (*longrunningpb.Operation, error)) (*longrunningpb.Operation, error) {
	for {
		operation, err := start(requestID)
		if err != nil || operation.GetError() == nil {
			return operation, err
		}
		requestID = uuid.NewV5(workspaceNamespace, requestID+"/"+operation.GetName()).String()
	}
}

// StopWorkspace implements the interface: a stale etag is refused before the operation starts,
// while the workspace still runs. Once STOPPING or STOPPED the stop is under way or done, so a
// retried call reaches the same operation, or a new one if it failed: see startOperation.
func (s *Service) StopWorkspace(ctx context.Context, request *workspacemanagerservicepb.StopWorkspaceRequest) (*longrunningpb.Operation, error) {
	if longrunning.IsRun(ctx) {
		return s.WorkspaceManagerServiceServer.StopWorkspace(ctx, request)
	}
	if request.GetEtag() != "" {
		getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: request.GetName()}
		workspace, err := s.GetWorkspace(ctx, getWorkspaceRequest)
		if err != nil {
			return nil, err
		}
		switch workspace.GetState() {
		case pb.Workspace_STATE_STOPPING, pb.Workspace_STATE_STOPPED:
		default:
			if request.GetEtag() != workspace.GetEtag() {
				return nil, status.Errorf(codes.Aborted, "ETag changed").Err()
			}
		}
	}
	return startOperation(request.GetRequestId(), func(requestID string) (*longrunningpb.Operation, error) {
		stopWorkspaceRequest := proto.CloneOf(request)
		stopWorkspaceRequest.RequestId = requestID
		return s.WorkspaceManagerServiceServer.StopWorkspace(ctx, stopWorkspaceRequest)
	})
}

// RunStopWorkspace implements the interface: it snapshots the LOCAL read-write mounts, then
// deletes the pod, keeping when the pod was last used.
func (s *Service) RunStopWorkspace(ctx context.Context, request *workspacemanagerservicepb.StopWorkspaceRequest) (*pb.Workspace, error) {
	job, ok := scheduler.JobFromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "StopWorkspace runs only as a scheduler job").Err()
	}
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: request.GetName()}
	workspace, err := s.GetWorkspace(ctx, getWorkspaceRequest)
	if err != nil {
		return nil, err
	}
	// The etag was checked when the operation started: a retried job finishes the stop.
	if workspace.GetState() == pb.Workspace_STATE_STOPPED {
		return workspace, nil
	}
	stopping := &pb.Workspace{State: pb.Workspace_STATE_STOPPING}
	if workspace, err = s.updateWorkspace(ctx, workspace.GetName(), nil, stopping, "state"); err != nil {
		return nil, err
	}

	podName := pod.Name(workspace.GetName())
	// The annotation keeps seconds: it only moves the time forward.
	stopped := &pb.Workspace{State: pb.Workspace_STATE_STOPPED, LastActiveTime: workspace.GetLastActiveTime()}
	if existing, err := s.pods.Get(ctx, podName); err == nil {
		if lastActive, ok := pod.LastActiveTime(existing); ok && lastActive.After(workspace.GetLastActiveTime().AsTime()) {
			stopped.LastActiveTime = timestamppb.New(lastActive)
		}
	} else if !apierrors.IsNotFound(err) {
		return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "getting pod: %v", err).Err()
	}
	if _, err := s.snapshotMounts(ctx, workspace, pb.Snapshot_TRIGGER_STOP, "", job); err != nil {
		return nil, err
	}
	if err := s.pods.Delete(ctx, podName); err != nil {
		return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "%v", err).Err()
	}

	return s.updateWorkspace(ctx, workspace.GetName(), nil, stopped, "state", "node", "start_time", "last_active_time")
}

// RunSnapshotWorkspace implements the interface.
func (s *Service) RunSnapshotWorkspace(ctx context.Context, request *workspacemanagerservicepb.SnapshotWorkspaceRequest) (*workspacemanagerservicepb.SnapshotWorkspaceResponse, error) {
	job, ok := scheduler.JobFromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "SnapshotWorkspace runs only as a scheduler job").Err()
	}
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: request.GetName()}
	workspace, err := s.GetWorkspace(ctx, getWorkspaceRequest)
	if err != nil {
		return nil, err
	}
	trigger := pb.Snapshot_TRIGGER_IDLE
	if request.GetTurn() != "" {
		trigger = pb.Snapshot_TRIGGER_TURN
	}
	snapshots, err := s.snapshotMounts(ctx, workspace, trigger, request.GetTurn(), job)
	if err != nil {
		return nil, err
	}
	return &workspacemanagerservicepb.SnapshotWorkspaceResponse{Snapshots: snapshots}, nil
}

// snapshotMounts snapshots each LOCAL read-write mount of a workspace, in mount order, and waits
// for every snapshot. Each SHARED read-write mount is measured instead.
func (s *Service) snapshotMounts(ctx context.Context, workspace *pb.Workspace, trigger pb.Snapshot_Trigger, turn, job string) ([]string, error) {
	var snapshots []string
	for _, mount := range workspace.GetMounts() {
		if mount.GetMode() != pb.Mount_MODE_READ_WRITE {
			continue
		}
		filesystem, err := s.getFilesystem(ctx, mount.GetFilesystem())
		if err != nil {
			return nil, err
		}
		if filesystem.GetKind() == pb.Filesystem_KIND_SHARED {
			s.measureFilesystem(ctx, workspace, filesystem.GetName())
			continue
		}
		createSnapshotRequest := &filesystemservicepb.CreateSnapshotRequest{
			Parent:    filesystem.GetName(),
			Snapshot:  &pb.Snapshot{Trigger: trigger, Turn: turn},
			RequestId: uuid.NewV5(snapshotNamespace, job+"/"+filesystem.GetName()).String(),
		}
		operation, err := s.filesystemServiceClient.CreateSnapshot(ctx, createSnapshotRequest)
		if err != nil {
			return nil, status.FromError(err, "snapshotting filesystem %s", filesystem.GetName()).Err()
		}
		snapshot := &pb.Snapshot{}
		if err := s.waitOperation(ctx, operation, snapshot); err != nil {
			return nil, status.FromError(err, "snapshotting filesystem %s", filesystem.GetName()).Err()
		}
		snapshots = append(snapshots, snapshot.GetName())
	}
	return snapshots, nil
}

// measureFilesystem has a SHARED filesystem's used bytes measured on the workspace's node. Best
// effort: it is only written while mounted, so the next snapshot or stop measures it again.
func (s *Service) measureFilesystem(ctx context.Context, workspace *pb.Workspace, filesystem string) {
	if workspace.GetNode() == "" {
		return
	}
	measureFilesystemRequest := &filesystemservicepb.MeasureFilesystemRequest{Name: filesystem, Node: workspace.GetNode()}
	if _, err := s.filesystemServiceClient.MeasureFilesystem(ctx, measureFilesystemRequest); err != nil {
		s.log.WarnContext(ctx, "measuring filesystem", "workspace", workspace.GetName(), "filesystem", filesystem, "node", workspace.GetNode(), "error", err)
	}
}

// waitOperation waits for an operation to be done, and unpacks its response.
func (s *Service) waitOperation(ctx context.Context, operation *longrunningpb.Operation, response *pb.Snapshot) error {
	for !operation.GetDone() {
		waitOperationRequest := &longrunningpb.WaitOperationRequest{Name: operation.GetName(), Timeout: durationpb.New(time.Minute)}
		var err error
		if operation, err = s.operations.WaitOperation(ctx, waitOperationRequest); err != nil {
			return err
		}
	}
	if operation.GetError() != nil {
		return grpcstatus.FromProto(operation.GetError()).Err()
	}
	if err := operation.GetResponse().UnmarshalTo(response); err != nil {
		return status.Errorf(codes.Internal, "unpacking operation response: %v", err).Err()
	}
	return nil
}

// getFilesystem gets a mounted filesystem.
func (s *Service) getFilesystem(ctx context.Context, name string) (*pb.Filesystem, error) {
	getFilesystemRequest := &filesystemservicepb.GetFilesystemRequest{Name: name}
	filesystem, err := s.filesystemServiceClient.GetFilesystem(ctx, getFilesystemRequest)
	if err != nil {
		return nil, status.FromError(err, "getting filesystem %s", name).Err()
	}
	return filesystem, nil
}

// isTerminating reports whether a pod is being deleted.
func isTerminating(workspacePod *corev1.Pod) bool {
	return workspacePod.DeletionTimestamp != nil
}

// recordFilesystemNodes records the node holding each LOCAL mount's copy so later starts prefer
// it. Best effort: placement is a preference, and the next snapshot records the writer's node too.
func (s *Service) recordFilesystemNodes(ctx context.Context, workspace *pb.Workspace, node string, filesystemNameToFilesystem map[string]*pb.Filesystem) {
	if node == "" {
		return
	}
	for _, mount := range workspace.GetMounts() {
		filesystem := filesystemNameToFilesystem[mount.GetFilesystem()]
		if filesystem.GetKind() != pb.Filesystem_KIND_LOCAL || filesystem.GetNode() == node {
			continue
		}
		hasWriter := slices.ContainsFunc(filesystem.GetAttachments(), func(attachment *pb.Attachment) bool {
			return attachment.GetMode() == pb.Mount_MODE_READ_WRITE
		})
		// A read-only mount never moves a filesystem away from a node that already holds it or a writer.
		if mount.GetMode() != pb.Mount_MODE_READ_WRITE && (filesystem.GetNode() != "" || hasWriter) {
			continue
		}
		setFilesystemNodeRequest := &filesystemservicepb.SetFilesystemNodeRequest{
			Name: filesystem.GetName(),
			Node: node,
		}
		if _, err := s.filesystemServiceClient.SetFilesystemNode(ctx, setFilesystemNodeRequest); err != nil {
			s.log.WarnContext(ctx, "recording filesystem node", "workspace", workspace.GetName(), "filesystem", filesystem.GetName(), "node", node, "error", err)
		}
	}
}
