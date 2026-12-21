package workspace_manager_service

import (
	"context"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"

	filesystemservicepb "github.com/malonaz/core/genproto/workspace/filesystem_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacemanagerservicepb "github.com/malonaz/core/genproto/workspace/workspace_manager_service/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
	"github.com/malonaz/core/go/workspace/pod"
)

const (
	// stuckTimeout is how long a workspace may stay STARTING or STOPPING before the reconciler acts:
	// longer than a start or stop takes, so it never races one in flight.
	stuckTimeout = 10 * time.Minute
	// defaultSharedQuotaMeasureTimeout bounds each EFS MeasureFilesystem RPC so a slow directory or
	// hung node never stalls the reconciler loop.
	defaultSharedQuotaMeasureTimeout = 15 * time.Second
	// sharedQuotaMeasureConcurrency bounds parallel MeasureFilesystem RPCs per reconcile pass.
	sharedQuotaMeasureConcurrency = 8
	// maxSharedQuotaJitterTolerance prevents sub-second ticker jitter from skipping every other pass
	// when SharedQuotaCheckInterval equals reconcileInterval.
	maxSharedQuotaJitterTolerance = 5 * time.Second
)

type runningSharedPod struct {
	workspace *pb.Workspace
	pod       *corev1.Pod
}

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
	sharedFilesystemToPods := map[string][]runningSharedPod{}
	for i := range workspacePods {
		workspacePod := &workspacePods[i]
		podNameToPod[workspacePod.Name] = workspacePod
		if isTerminating(workspacePod) {
			if err := s.reconcileDeletedPod(ctx, workspacePod, now); err != nil {
				s.log.WarnContext(ctx, "reconciling deleted workspace pod", "pod", workspacePod.Name, "error", err)
			}
			continue
		}
		if !pod.IsEnded(workspacePod) {
			s.ensureCertificate(ctx, workspacePod)
		}
		runningWorkspace, err := s.reconcilePod(ctx, workspacePod, now)
		if err != nil {
			s.log.WarnContext(ctx, "reconciling workspace pod", "pod", workspacePod.Name, "error", err)
		}
		if runningWorkspace != nil && runningWorkspace.GetNode() != "" {
			for _, filesystemName := range pod.ReadWriteSharedFilesystems(workspacePod) {
				sharedFilesystemToPods[filesystemName] = append(sharedFilesystemToPods[filesystemName], runningSharedPod{
					workspace: runningWorkspace,
					pod:       workspacePod,
				})
			}
		}
	}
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
	// Run EFS quota walks in a bounded phase after pod/workspace reconciliation so slow walks never
	// stall certificate renewals, idle stops, OOM cleanup, or drained-pod finalizer releases.
	s.enforceSharedQuotas(ctx, sharedFilesystemToPods, now)
	return nil
}

// reconcilePod deletes a pod no running workspace owns, stops the workspace of one unused past the
// idle timeout or alive past the most a pod may (an agent looping on commands never goes idle), and
// snapshots one unused past snapshot-idle: the backstop for turn ends nobody signals.
// It returns the RUNNING workspace when the pod stays active and eligible for shared-quota checks.
func (s *Service) reconcilePod(ctx context.Context, workspacePod *corev1.Pod, now time.Time) (*pb.Workspace, error) {
	name := workspacePod.Annotations[pod.AnnotationWorkspace]
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: name}
	workspace, err := s.GetWorkspace(ctx, getWorkspaceRequest)
	if err != nil {
		if status.HasCode(err, codes.NotFound, codes.InvalidArgument) {
			return nil, s.pods.Delete(ctx, workspacePod.Name)
		}
		return nil, err
	}
	switch workspace.GetState() {
	case pb.Workspace_STATE_STOPPED:
		// Left over from a stop that failed after its snapshots.
		return nil, s.pods.Delete(ctx, workspacePod.Name)
	case pb.Workspace_STATE_RUNNING:
		if pod.IsEnded(workspacePod) {
			s.recordOOM(ctx, workspace, workspacePod)
			return nil, s.pods.Delete(ctx, workspacePod.Name)
		}
		if s.expired(workspacePod, now) {
			// Derived from the pod: the passes until it stops start one operation.
			return nil, s.stopWorkspace(ctx, name, string(workspacePod.UID))
		}
		lastActive, ok := pod.LastActiveTime(workspacePod)
		if !ok || now.Sub(lastActive) < s.opts.SnapshotIdle {
			return workspace, nil
		}
		// Derived from the pod's last use: one snapshot per stretch of use, whatever the passes.
		snapshotWorkspaceRequest := &workspacemanagerservicepb.SnapshotWorkspaceRequest{
			Name:      name,
			RequestId: uuid.NewV5(workspaceNamespace, name+"/"+string(workspacePod.UID)+"/"+workspacePod.Annotations[pod.AnnotationLastActive]).String(),
		}
		_, err := s.SnapshotWorkspace(ctx, snapshotWorkspaceRequest)
		return workspace, err
	}
	return nil, nil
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
	if operationError := operation.GetError(); operationError != nil {
		return true, status.ErrorProto(operationError)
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
// Live proxied HTTP/WebSocket traffic extends an otherwise-idle pod up to ProxyMaxIdle past its
// last non-proxy use while a proxied session was active within IdleTimeout.
func (s *Service) expired(workspacePod *corev1.Pod, now time.Time) bool {
	createTime := workspacePod.CreationTimestamp.Time
	if now.Sub(createTime) >= s.opts.MaxRunDuration {
		return true
	}
	lastActive, ok := pod.LastActiveTime(workspacePod)
	if !ok {
		lastActive = createTime
	}
	if now.Sub(lastActive) < s.opts.IdleTimeout {
		return false
	}
	if s.opts.ProxyMaxIdle > 0 && now.Sub(lastActive) < s.opts.ProxyMaxIdle {
		if lastProxied, ok := pod.LastProxiedTime(workspacePod); ok && now.Sub(lastProxied) < s.opts.IdleTimeout {
			return false
		}
	}
	return true
}

// enforceSharedQuotas measures each distinct read-write SHARED filesystem at most once per
// SharedQuotaCheckInterval (bounded concurrency and per-call timeout) and stops every running
// workspace mounting an over-quota filesystem read-write so its next start mounts it read-only.
func (s *Service) enforceSharedQuotas(ctx context.Context, sharedFilesystemToPods map[string][]runningSharedPod, now time.Time) {
	s.pruneSharedQuotaCheckHistory(sharedFilesystemToPods)
	if s.opts.SharedQuotaCheckInterval <= 0 || len(sharedFilesystemToPods) == 0 {
		return
	}
	effectiveInterval := s.opts.SharedQuotaCheckInterval - min(s.opts.SharedQuotaCheckInterval/10, maxSharedQuotaJitterTolerance)
	eg, ctxEg := errgroup.WithContext(ctx)
	eg.SetLimit(sharedQuotaMeasureConcurrency)
	for filesystemName, mountedPods := range sharedFilesystemToPods {
		if !s.sharedQuotaCheckDue(filesystemName, mountedPods, now, effectiveInterval) {
			continue
		}
		filesystemName := filesystemName
		mountedPods := mountedPods
		eg.Go(func() error {
			s.enforceSharedFilesystemQuota(ctxEg, filesystemName, mountedPods, now)
			return nil
		})
	}
	_ = eg.Wait()
}

func (s *Service) sharedQuotaCheckDue(filesystemName string, mountedPods []runningSharedPod, now time.Time, effectiveInterval time.Duration) bool {
	s.sharedQuotaCheckMutex.Lock()
	defer s.sharedQuotaCheckMutex.Unlock()
	lastCheck, ok := s.filesystemNameToLastSharedQuotaCheck[filesystemName]
	if !ok {
		lastCheck = mountedPods[0].pod.CreationTimestamp.Time
		for _, mounted := range mountedPods[1:] {
			if mounted.pod.CreationTimestamp.Time.Before(lastCheck) {
				lastCheck = mounted.pod.CreationTimestamp.Time
			}
		}
	}
	return now.Sub(lastCheck) >= effectiveInterval
}

func (s *Service) enforceSharedFilesystemQuota(ctx context.Context, filesystemName string, mountedPods []runningSharedPod, now time.Time) {
	measureTimeout := s.sharedQuotaMeasureTimeout
	if measureTimeout <= 0 {
		measureTimeout = defaultSharedQuotaMeasureTimeout
	}
	measureCtx, cancel := context.WithTimeout(ctx, measureTimeout)
	defer cancel()

	node := mountedPods[0].workspace.GetNode()
	measureFilesystemRequest := &filesystemservicepb.MeasureFilesystemRequest{
		Name: filesystemName,
		Node: node,
	}
	measured, err := s.filesystemServiceClient.MeasureFilesystem(measureCtx, measureFilesystemRequest)
	if err != nil {
		s.log.WarnContext(ctx, "measuring shared filesystem for quota enforcement",
			"filesystem", filesystemName,
			"node", node,
			"error", err,
		)
		s.recordSharedQuotaCheck(filesystemName, now)
		return
	}
	if !pod.OverQuota(measured) {
		s.recordSharedQuotaCheck(filesystemName, now)
		return
	}

	allStopped := true
	for _, mounted := range mountedPods {
		s.log.WarnContext(ctx, "stopping workspace with over-quota shared filesystem",
			"workspace", mounted.workspace.GetName(),
			"filesystem", filesystemName,
			"used_bytes", measured.GetUsedBytes(),
			"quota_bytes", measured.GetQuotaBytes(),
		)
		if err := s.stopWorkspace(ctx, mounted.workspace.GetName(), string(mounted.pod.UID)+"/shared-quota"); err != nil {
			allStopped = false
			s.log.WarnContext(ctx, "stopping over-quota workspace failed; will retry on next reconcile",
				"workspace", mounted.workspace.GetName(),
				"filesystem", filesystemName,
				"error", err,
			)
		}
	}
	if allStopped {
		s.recordSharedQuotaCheck(filesystemName, now)
	}
}

func (s *Service) recordSharedQuotaCheck(filesystemName string, now time.Time) {
	s.sharedQuotaCheckMutex.Lock()
	defer s.sharedQuotaCheckMutex.Unlock()
	s.filesystemNameToLastSharedQuotaCheck[filesystemName] = now
}

func (s *Service) pruneSharedQuotaCheckHistory(sharedFilesystemToPods map[string][]runningSharedPod) {
	s.sharedQuotaCheckMutex.Lock()
	defer s.sharedQuotaCheckMutex.Unlock()
	for filesystemName := range s.filesystemNameToLastSharedQuotaCheck {
		if _, alive := sharedFilesystemToPods[filesystemName]; !alive {
			delete(s.filesystemNameToLastSharedQuotaCheck, filesystemName)
		}
	}
}
