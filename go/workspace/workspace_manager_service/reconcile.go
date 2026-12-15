package workspace_manager_service

import (
	"context"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"

	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacemanagerservicepb "github.com/malonaz/core/genproto/workspace/workspace_manager_service/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
	"github.com/malonaz/core/go/workspace/pod"
)

// stuckTimeout is how long a workspace may stay STARTING or STOPPING before the reconciler acts:
// longer than a start or stop takes, so it never races one in flight.
const stuckTimeout = 10 * time.Minute

var workspaceNamespace = aip.MustGetUUIDNamespace(&pb.Workspace{})

// reconcile brings pods in line with their workspaces, and renews their certificates. Pods are
// listed before workspaces: a workspace read RUNNING after its pod was found missing lost the pod,
// or started one since.
func (s *Service) reconcile(ctx context.Context) error {
	workspacePods, err := s.pods.List(ctx)
	if err != nil {
		return err
	}
	now := time.Now()
	podNameToPod := make(map[string]*corev1.Pod, len(workspacePods))
	livePodKeySet := make(map[string]struct{}, len(workspacePods))
	for i := range workspacePods {
		workspacePod := &workspacePods[i]
		podNameToPod[workspacePod.Name] = workspacePod
		livePodKeySet[podQuotaCheckKey(workspacePod)] = struct{}{}
		if isTerminating(workspacePod) {
			if err := s.reconcileDeletedPod(ctx, workspacePod, now); err != nil {
				s.log.WarnContext(ctx, "reconciling deleted workspace pod", "pod", workspacePod.Name, "error", err)
			}
			continue
		}
		if !pod.IsEnded(workspacePod) {
			s.ensureCertificate(ctx, workspacePod)
		}
		if err := s.reconcilePod(ctx, workspacePod, now); err != nil {
			s.log.WarnContext(ctx, "reconciling workspace pod", "pod", workspacePod.Name, "error", err)
		}
	}
	s.pruneSharedQuotaCheckHistory(livePodKeySet)
	workspaces, err := s.listActiveWorkspaces(ctx)
	if err != nil {
		return err
	}
	for _, workspace := range workspaces {
		workspacePod := podNameToPod[pod.Name(workspace.GetName())]
		if err := s.reconcileWorkspace(ctx, workspace, workspacePod, now); err != nil {
			s.log.WarnContext(ctx, "reconciling workspace", "workspace", workspace.GetName(), "error", err)
		}
	}
	return nil
}

// reconcilePod deletes a pod no running workspace owns, stops the workspace of one unused past the
// idle timeout or alive past the most a pod may (an agent looping on commands never goes idle), and
// snapshots one unused past snapshot-idle: the backstop for turn ends nobody signals.
func (s *Service) reconcilePod(ctx context.Context, workspacePod *corev1.Pod, now time.Time) error {
	name := workspacePod.Annotations[pod.AnnotationWorkspace]
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: name}
	workspace, err := s.GetWorkspace(ctx, getWorkspaceRequest)
	if err != nil {
		if status.HasCode(err, codes.NotFound, codes.InvalidArgument) {
			return s.pods.Delete(ctx, workspacePod.Name)
		}
		return err
	}
	switch workspace.GetState() {
	case pb.Workspace_STATE_STOPPED:
		// Left over from a stop that failed after its snapshots.
		return s.pods.Delete(ctx, workspacePod.Name)
	case pb.Workspace_STATE_RUNNING:
		if pod.IsEnded(workspacePod) {
			s.recordOOM(ctx, workspace, workspacePod)
			return s.pods.Delete(ctx, workspacePod.Name)
		}
		if s.expired(workspacePod, now) {
			// Derived from the pod: the passes until it stops start one operation.
			return s.stopWorkspace(ctx, name, string(workspacePod.UID))
		}
		if stopped, err := s.enforceSharedQuota(ctx, workspace, workspacePod, now); stopped || err != nil {
			return err
		}
		lastActive, ok := pod.LastActiveTime(workspacePod)
		if !ok || now.Sub(lastActive) < s.opts.SnapshotIdle {
			return nil
		}
		// Derived from the pod's last use: one snapshot per stretch of use, whatever the passes.
		snapshotWorkspaceRequest := &workspacemanagerservicepb.SnapshotWorkspaceRequest{
			Name:      name,
			RequestId: uuid.NewV5(workspaceNamespace, name+"/"+string(workspacePod.UID)+"/"+workspacePod.Annotations[pod.AnnotationLastActive]).String(),
		}
		_, err := s.SnapshotWorkspace(ctx, snapshotWorkspaceRequest)
		return err
	}
	return nil
}

// reconcileDeletedPod releases a pod deleted by anyone but this manager, a node drain mostly, once
// its RUNNING workspace is snapshotted on the node still holding its copies; a STOPPING one's stop
// snapshots and releases it. A snapshot that failed, or a pod held past stuckTimeout (its node
// lost), is released unsnapshotted rather than held forever.
func (s *Service) reconcileDeletedPod(ctx context.Context, workspacePod *corev1.Pod, now time.Time) error {
	if !pod.IsHeld(workspacePod) {
		return nil
	}
	name := workspacePod.Annotations[pod.AnnotationWorkspace]
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: name}
	workspace, err := s.GetWorkspace(ctx, getWorkspaceRequest)
	if err != nil {
		if status.HasCode(err, codes.NotFound, codes.InvalidArgument) {
			return s.pods.Release(ctx, workspacePod.Name)
		}
		return err
	}
	stuck := now.Sub(workspacePod.DeletionTimestamp.Time) >= stuckTimeout
	switch workspace.GetState() {
	case pb.Workspace_STATE_RUNNING:
		done, err := s.snapshotDeletedPod(ctx, name, workspacePod)
		if !done && !stuck {
			return err
		}
		if !done || err != nil {
			s.log.WarnContext(ctx, "releasing deleted workspace pod unsnapshotted", "pod", workspacePod.Name, "error", err)
		}
	case pb.Workspace_STATE_STOPPING:
		if !stuck {
			return nil
		}
	}
	return s.pods.Release(ctx, workspacePod.Name)
}

// snapshotDeletedPod starts one snapshot per deleted pod, and reports whether it is done and how
// it failed: its request id derives from the pod, so each pass reads the same operation.
func (s *Service) snapshotDeletedPod(ctx context.Context, name string, workspacePod *corev1.Pod) (bool, error) {
	snapshotWorkspaceRequest := &workspacemanagerservicepb.SnapshotWorkspaceRequest{
		Name:      name,
		RequestId: uuid.NewV5(workspaceNamespace, name+"/"+string(workspacePod.UID)+"/deleted").String(),
	}
	operation, err := s.SnapshotWorkspace(ctx, snapshotWorkspaceRequest)
	if err != nil {
		return false, err
	}
	if operation.GetError() != nil {
		return true, grpcstatus.FromProto(operation.GetError()).Err()
	}
	return operation.GetDone(), nil
}

// reconcileWorkspace starts a RUNNING workspace whose pod is gone, restarts one whose pod has other
// mounts, stops one stuck STARTING, and
// retries the stop of one stuck STOPPING. Request ids derive from the etag, which a start or stop
// changes: the passes until then join one operation, or start another once it failed.
func (s *Service) reconcileWorkspace(ctx context.Context, workspace *pb.Workspace, workspacePod *corev1.Pod, now time.Time) error {
	stuckFor := now.Sub(workspace.GetUpdateTime().AsTime())
	switch workspace.GetState() {
	case pb.Workspace_STATE_RUNNING:
		// A terminating pod is waited out: a mounts change or a stop is replacing it.
		if workspacePod != nil && !pod.IsEnded(workspacePod) {
			if isTerminating(workspacePod) || pod.HasMounts(workspacePod, workspace.GetMounts()) {
				return nil
			}
			// Built with other mounts: a mounts change failed before it restarted the pod.
			_, err := s.restartWorkspace(ctx, workspace.GetName())
			return err
		}
		startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{
			Name:      workspace.GetName(),
			RequestId: uuid.NewV5(workspaceNamespace, workspace.GetName()+"/"+workspace.GetEtag()).String(),
		}
		_, err := s.StartWorkspace(ctx, startWorkspaceRequest)
		return err
	case pb.Workspace_STATE_STARTING:
		// A start this late failed: it stops, rather than retrying forever.
		if stuckFor < stuckTimeout {
			return nil
		}
		return s.stopWorkspace(ctx, workspace.GetName(), workspace.GetEtag())
	case pb.Workspace_STATE_STOPPING:
		// A stop must finish, so it is retried once per stuckTimeout.
		if stuckFor < stuckTimeout {
			return nil
		}
		attempt := strconv.Itoa(int(stuckFor / stuckTimeout))
		return s.stopWorkspace(ctx, workspace.GetName(), workspace.GetEtag()+"/"+attempt)
	}
	return nil
}

// stopWorkspace starts a workspace's stop, with a request id derived from key.
func (s *Service) stopWorkspace(ctx context.Context, name, key string) error {
	stopWorkspaceRequest := &workspacemanagerservicepb.StopWorkspaceRequest{
		Name:      name,
		RequestId: uuid.NewV5(workspaceNamespace, name+"/"+key).String(),
	}
	_, err := s.StopWorkspace(ctx, stopWorkspaceRequest)
	return err
}

// listActiveWorkspaces lists every workspace STARTING, RUNNING or STOPPING, across owners.
func (s *Service) listActiveWorkspaces(ctx context.Context) ([]*pb.Workspace, error) {
	states := []int16{int16(pb.Workspace_STATE_STARTING), int16(pb.Workspace_STATE_RUNNING), int16(pb.Workspace_STATE_STOPPING)}
	workspaceModels, err := s.workspacePostgresStore.ListWorkspaces(ctx, "-", "-", "WHERE workspace.state = ANY($1)", "", "", nil, states)
	if err != nil {
		return nil, status.FromError(err, "listing workspaces").Err()
	}
	workspaces := make([]*pb.Workspace, len(workspaceModels))
	for i, workspaceModel := range workspaceModels {
		if workspaces[i], err = workspaceModel.ToPb(); err != nil {
			return nil, status.Errorf(codes.Internal, "converting workspace from model to pb: %v", err).Err()
		}
	}
	return workspaces, nil
}

// expired reports whether a pod sat unused past the idle timeout, or ran past the most it may.
func (s *Service) expired(workspacePod *corev1.Pod, now time.Time) bool {
	createTime := workspacePod.CreationTimestamp.Time
	lastActive, ok := pod.LastActiveTime(workspacePod)
	if !ok {
		lastActive = createTime
	}
	return now.Sub(lastActive) >= s.opts.IdleTimeout || now.Sub(createTime) >= s.opts.MaxRunDuration
}

// enforceSharedQuota periodically measures each read-write SHARED filesystem mounted by a running
// pod and stops the workspace if any exceeds its quota so the next start mounts it read-only.
func (s *Service) enforceSharedQuota(ctx context.Context, workspace *pb.Workspace, workspacePod *corev1.Pod, now time.Time) (bool, error) {
	if s.opts.SharedQuotaCheckInterval <= 0 || workspace.GetNode() == "" {
		return false, nil
	}
	sharedFilesystems := pod.ReadWriteSharedFilesystems(workspacePod)
	if len(sharedFilesystems) == 0 {
		return false, nil
	}
	podKey := podQuotaCheckKey(workspacePod)
	s.sharedQuotaCheckMutex.Lock()
	lastCheck, ok := s.podUIDToLastSharedQuotaCheck[podKey]
	if !ok {
		lastCheck = workspacePod.CreationTimestamp.Time
	}
	if now.Sub(lastCheck) < s.opts.SharedQuotaCheckInterval {
		s.sharedQuotaCheckMutex.Unlock()
		return false, nil
	}
	s.podUIDToLastSharedQuotaCheck[podKey] = now
	s.sharedQuotaCheckMutex.Unlock()

	for _, filesystemName := range sharedFilesystems {
		measureFilesystemRequest := &filesystemservicepb.MeasureFilesystemRequest{
			Name: filesystemName,
			Node: workspace.GetNode(),
		}
		measured, err := s.filesystemServiceClient.MeasureFilesystem(ctx, measureFilesystemRequest)
		if err != nil {
			s.log.WarnContext(ctx, "measuring shared filesystem for quota enforcement",
				"workspace", workspace.GetName(),
				"filesystem", filesystemName,
				"node", workspace.GetNode(),
				"error", err,
			)
			continue
		}
		if pod.OverQuota(measured) {
			s.log.WarnContext(ctx, "stopping workspace with over-quota shared filesystem",
				"workspace", workspace.GetName(),
				"filesystem", filesystemName,
				"used_bytes", measured.GetUsedBytes(),
				"quota_bytes", measured.GetQuotaBytes(),
			)
			return true, s.stopWorkspace(ctx, workspace.GetName(), string(workspacePod.UID)+"/shared-quota")
		}
	}
	return false, nil
}

func (s *Service) pruneSharedQuotaCheckHistory(livePodKeySet map[string]struct{}) {
	s.sharedQuotaCheckMutex.Lock()
	defer s.sharedQuotaCheckMutex.Unlock()
	for podKey := range s.podUIDToLastSharedQuotaCheck {
		if _, alive := livePodKeySet[podKey]; !alive {
			delete(s.podUIDToLastSharedQuotaCheck, podKey)
		}
	}
}

func podQuotaCheckKey(workspacePod *corev1.Pod) string {
	if workspacePod.UID != "" {
		return string(workspacePod.UID)
	}
	return workspacePod.Name
}
