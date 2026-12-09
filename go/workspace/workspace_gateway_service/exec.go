package workspace_gateway_service

import (
	"context"
	"fmt"
	"path"
	"time"

	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspacemanagerservicepb "github.com/malonaz/core/genproto/workspace/workspace_manager_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/scheduler/longrunning"
	"github.com/malonaz/core/go/uuid"
	"github.com/malonaz/core/go/workspace/pod"
)

// workspaceNamespace derives start request ids as workspace-manager's reconciler does, so both land
// on one operation per workspace version.
var workspaceNamespace = aip.MustGetUUIDNamespace(&pb.Workspace{})

// progressInterval is how often a running Exec reports its progress, which is how it notices its
// operation was cancelled.
var progressInterval = 5 * time.Second

// waitRunningTimeout bounds waiting for a pod to become ready so a stuck pod fails fast instead of
// hanging for Exec's full 65m attempt timeout.
var waitRunningTimeout = 2 * time.Minute

// oomCheckTimeout and oomCheckInterval bound polling the pod status after an Unavailable error,
// giving kubelet a moment to record OOMKilled after the container's TCP connection drops.
var (
	oomCheckTimeout  = 3 * time.Second
	oomCheckInterval = 250 * time.Millisecond
)

// cancelCommandTimeout bounds killing the command of a job cancelled under a call that already ended.
const cancelCommandTimeout = 10 * time.Second

// RunExec implements the interface: it runs an attempt of an Exec operation on the pod of the request's
// workspace. The command runs on the pod under the operation's name, so an attempt retried after this
// gateway or the scheduler lost the call waits for the same command, and only a lost pod runs it again.
func (s *Service) RunExec(ctx context.Context, request *workspacegatewayservicepb.ExecRequest) (*workspacegatewayservicepb.ExecResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to run in").Err()
	}
	jobName, ok := scheduler.JobFromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "not running a job").Err()
	}
	attempt, err := s.reportExecProgress(ctx, jobName, request.GetName(), 0, "")
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// While the command runs, the reconciler must not take its pod as idle.
	session, err := s.openPodSession(runCtx, request.GetName(), podSessionOpts{start: true, touch: true, keepActive: true})
	if err != nil {
		return nil, err
	}
	defer session.close()
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		s.watchCancellation(runCtx, cancel, session.client, jobName, request.GetName(), attempt)
	}()
	defer func() {
		cancel()
		<-watchDone
	}()

	command, attached, err := runCommand(runCtx, session.client, jobName, request)
	if err != nil {
		// The dispatcher cancels the call once the job left RUNNING, which can beat watchCancellation to it.
		if ctx.Err() != nil {
			cancelCtx, cancelTimeout := context.WithTimeout(context.WithoutCancel(ctx), cancelCommandTimeout)
			defer cancelTimeout()
			s.cancelStoppedCommand(cancelCtx, session.client, jobName, request.GetName(), attempt)
			return nil, status.FromError(err, "running command").Err()
		}
		if status.HasCode(err, codes.Unavailable) {
			if oomPod := s.checkOOMKilled(ctx, session.pod); oomPod != nil {
				s.triggerRestartAfterOOM(ctx, request.GetName())
				return &workspacegatewayservicepb.ExecResponse{
					ExitCode: 137,
					Output:   formatOOMMessage(oomPod),
					Rerun:    attempt > 1 && !attached,
				}, nil
			}
		}
		return nil, status.FromError(err, "running command").Err()
	}
	return &workspacegatewayservicepb.ExecResponse{
		ExitCode: command.GetExitCode(),
		Output:   command.GetOutput(),
		TimedOut: command.GetTimedOut(),
		// A later attempt that did not reattach started the command anew.
		Rerun: attempt > 1 && !attached,
	}, nil
}

// runCommand runs an attempt's command on the pod under its job's id, reattaching to the command an earlier attempt
// started while the pod keeps it. It reports whether it reattached.
func runCommand(ctx context.Context, client workspaceservicepb.WorkspaceServiceClient, jobName string, request *workspacegatewayservicepb.ExecRequest) (*workspaceservicepb.Command, bool, error) {
	createCommandRequest := &workspaceservicepb.CreateCommandRequest{
		CommandId: path.Base(jobName),
		Command: &workspaceservicepb.Command{
			Command:          request.GetCommand(),
			WorkingDirectory: request.GetWorkingDirectory(),
			TimeoutSeconds:   request.GetTimeoutSeconds(),
		},
	}
	command, err := client.CreateCommand(ctx, createCommandRequest)
	if !status.HasCode(err, codes.AlreadyExists) {
		return command, false, err
	}
	waitCommandRequest := &workspaceservicepb.WaitCommandRequest{Name: commandName(jobName)}
	command, err = client.WaitCommand(ctx, waitCommandRequest)
	if !status.HasCode(err, codes.NotFound) {
		return command, true, err
	}
	// It exited longer than the pod's retention ago, so the pod dropped it: run it again.
	command, err = client.CreateCommand(ctx, createCommandRequest)
	return command, false, err
}

// commandName is the name of the pod's command running a job's attempts.
func commandName(jobName string) string {
	return "commands/" + path.Base(jobName)
}

// reportExecProgress records the attempt's metadata and the command's output so far on its job, and returns the
// attempt. It fails FAILED_PRECONDITION once the job left RUNNING.
func (s *Service) reportExecProgress(ctx context.Context, jobName, workspace string, attempt int32, output string) (int32, error) {
	execMetadata := &workspacegatewayservicepb.ExecMetadata{Name: workspace, Attempt: attempt, Output: output}
	if attempt == 0 {
		getJobRequest := &schedulerservicepb.GetJobRequest{Name: jobName}
		job, err := s.schedulerServiceClient.GetJob(ctx, getJobRequest)
		if err != nil {
			return 0, status.FromError(err, "getting job").Err()
		}
		execMetadata.Attempt = job.GetAttemptCount()
	}
	if err := longrunning.ReportProgress(ctx, s.schedulerServiceClient, execMetadata); err != nil {
		return 0, err
	}
	return execMetadata.GetAttempt(), nil
}

// watchCancellation reports progress until ctx ends, and kills the command once the operation was
// cancelled: the job left RUNNING.
func (s *Service) watchCancellation(ctx context.Context, cancel context.CancelFunc, client workspaceservicepb.WorkspaceServiceClient, jobName, workspace string, attempt int32) {
	ticker := time.NewTicker(progressInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if s.cancelStoppedCommand(ctx, client, jobName, workspace, attempt) {
			cancel()
			return
		}
	}
}

// cancelStoppedCommand reports progress with the command's output so far and, once the job reached a terminal
// state, kills the pod's command. A job returned to PENDING (e.g. a dispatcher shutting down or a lapsed lease)
// keeps its command running so the next attempt can reattach. It reports whether the command was cancelled.
func (s *Service) cancelStoppedCommand(ctx context.Context, client workspaceservicepb.WorkspaceServiceClient, jobName, workspace string, attempt int32) bool {
	getCommandRequest := &workspaceservicepb.GetCommandRequest{Name: commandName(jobName)}
	command, err := client.GetCommand(ctx, getCommandRequest)
	if err != nil && !status.HasCode(err, codes.NotFound) {
		s.log.WarnContext(ctx, "getting exec command", "job", jobName, "error", err)
	}
	_, err = s.reportExecProgress(ctx, jobName, workspace, attempt, command.GetOutput())
	if err == nil {
		return false
	}
	if !status.HasCode(err, codes.FailedPrecondition) {
		s.log.WarnContext(ctx, "reporting exec progress", "job", jobName, "error", err)
		return false
	}
	getJobRequest := &schedulerservicepb.GetJobRequest{Name: jobName}
	job, err := s.schedulerServiceClient.GetJob(ctx, getJobRequest)
	if err != nil {
		if !status.HasCode(err, codes.NotFound) {
			s.log.WarnContext(ctx, "getting job to check cancellation", "job", jobName, "error", err)
			return false
		}
	} else {
		switch job.GetState() {
		case schedulerpb.JobState_JOB_STATE_SUCCEEDED, schedulerpb.JobState_JOB_STATE_FAILED, schedulerpb.JobState_JOB_STATE_CANCELLED:
		default:
			return false
		}
	}
	cancelCommandRequest := &workspaceservicepb.CancelCommandRequest{Name: commandName(jobName)}
	if _, err := client.CancelCommand(ctx, cancelCommandRequest); err != nil && !status.HasCode(err, codes.NotFound) {
		s.log.WarnContext(ctx, "cancelling command", "job", jobName, "error", err)
	}
	return true
}

// checkOOMKilled polls the pod briefly after an Unavailable command error so kubelet has time to
// surface OOMKilled on the container status. Returns the OOM-killed pod, or nil otherwise.
func (s *Service) checkOOMKilled(ctx context.Context, workspacePod *corev1.Pod) *corev1.Pod {
	checkCtx, cancel := context.WithTimeout(ctx, oomCheckTimeout)
	defer cancel()
	for {
		current, err := s.pods.Get(checkCtx, workspacePod.Name)
		if err != nil {
			return nil
		}
		// Another pod was already recreated under the same name.
		if workspacePod.UID != "" && current.UID != workspacePod.UID {
			return nil
		}
		if pod.IsOOMKilled(current) {
			return current
		}
		// Terminal for another reason: no need to keep polling.
		if pod.IsEnded(current) {
			return nil
		}
		select {
		case <-checkCtx.Done():
			return nil
		case <-time.After(oomCheckInterval):
		}
	}
}

// triggerRestartAfterOOM kicks off StartWorkspace (best-effort, non-blocking) so workspace-manager
// records the OOM memory bump, deletes the failed pod, and starts a fresh one with a new start_time.
func (s *Service) triggerRestartAfterOOM(ctx context.Context, name string) {
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: name}
	workspace, err := s.workspaceManagerServiceClient.GetWorkspace(ctx, getWorkspaceRequest)
	if err != nil {
		s.log.WarnContext(ctx, "getting workspace after OOM", "workspace", name, "error", err)
		return
	}
	startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{
		Name:      workspace.GetName(),
		RequestId: uuid.NewV5(workspaceNamespace, workspace.GetName()+"/"+workspace.GetEtag()).String(),
	}
	if _, err := s.workspaceManagerServiceClient.StartWorkspace(ctx, startWorkspaceRequest); err != nil {
		s.log.WarnContext(ctx, "restarting workspace after OOM", "workspace", name, "error", err)
	}
}

func formatOOMMessage(oomPod *corev1.Pod) string {
	if limit := pod.MemoryLimit(oomPod); limit != "" {
		return fmt.Sprintf("workspace pod was OOM-killed (memory limit %s); the next command will run on a fresh pod with higher memory if below the cluster cap. Reduce concurrency or memory usage if this recurs.", limit)
	}
	return "workspace pod was OOM-killed; the next command will run on a fresh pod with higher memory if below the cluster cap. Reduce concurrency or memory usage if this recurs."
}
