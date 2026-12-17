package workspace_gateway_service

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacemanagerservicepb "github.com/malonaz/core/genproto/workspace/workspace_manager_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
	"github.com/malonaz/core/go/workspace/pod"
)

// podSessionOpts configures how openPodSession resolves a workspace pod and tracks activity.
type podSessionOpts struct {
	// start starts a stopped workspace (or restarts a missing/ended pod) when true.
	// When false, a stopped or unready workspace yields (nil, nil).
	start bool
	// touch stamps the pod's last-active annotation once on open.
	touch bool
	// keepActive stamps the pod's last-active annotation every pod.ActivityInterval
	// until the session is closed. Implies touch.
	keepActive bool
}

// podSession holds a dialed WorkspaceServiceClient to a running workspace pod along with an
// optional background activity heartbeat. Callers must invoke close when done.
type podSession struct {
	pod    *corev1.Pod
	client workspaceservicepb.WorkspaceServiceClient
	close  func()
}

// openPodSession resolves the workspace's pod, optionally touches and heartbeats its
// last-active annotation, and dials its WorkspaceService. Shared across Exec, ReadFiles,
// EditFile, Terminals, and future data-plane relays (e.g. Dial).
func (s *Service) openPodSession(ctx context.Context, workspaceName string, opts podSessionOpts) (*podSession, error) {
	var (
		workspacePod *corev1.Pod
		err          error
	)
	if opts.start {
		workspacePod, err = s.runningPod(ctx, workspaceName)
	} else {
		workspacePod, err = s.existingRunningPod(ctx, workspaceName)
	}
	if err != nil || workspacePod == nil {
		return nil, err
	}
	if opts.touch || opts.keepActive {
		if workspacePod, err = s.pods.Touch(ctx, workspacePod, time.Now()); err != nil {
			return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "%v", err).Err()
		}
	}
	client, closeClient, err := s.dialExec(ctx, workspacePod)
	if err != nil {
		return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Unavailable), "reaching workspace: %v", err).Err()
	}

	var (
		cancelKeepActive context.CancelFunc
		keepActiveDone   chan struct{}
	)
	if opts.keepActive {
		var keepActiveCtx context.Context
		keepActiveCtx, cancelKeepActive = context.WithCancel(ctx)
		keepActiveDone = make(chan struct{})
		go func() {
			defer close(keepActiveDone)
			if err := s.pods.KeepActive(keepActiveCtx, workspacePod); err != nil && !errors.Is(err, context.Canceled) {
				s.log.WarnContext(ctx, "keeping workspace active", "workspace", workspaceName, "error", err)
			}
		}()
	}

	return &podSession{
		pod:    workspacePod,
		client: client,
		close: func() {
			if cancelKeepActive != nil {
				cancelKeepActive()
				<-keepActiveDone
			}
			_ = closeClient()
		},
	}, nil
}

// runningPod returns the workspace's ready pod, starting the workspace first when it is not running or
// its pod is gone, within the call's deadline.
func (s *Service) runningPod(ctx context.Context, name string) (*corev1.Pod, error) {
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: name}
	workspace, err := s.workspaceManagerServiceClient.GetWorkspace(ctx, getWorkspaceRequest)
	if err != nil {
		return nil, status.FromError(err, "getting workspace %s", name).Err()
	}
	podName := pod.Name(workspace.GetName())
	if workspace.GetState() == pb.Workspace_STATE_RUNNING {
		existing, err := s.pods.Get(ctx, podName)
		switch {
		case err == nil && existing.DeletionTimestamp == nil && !pod.IsEnded(existing):
			return s.waitRunning(ctx, podName)
		case err != nil && !apierrors.IsNotFound(err):
			return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "getting pod: %v", err).Err()
		}
	}
	if err := s.startWorkspace(ctx, workspace); err != nil {
		return nil, err
	}
	return s.waitRunning(ctx, podName)
}

// existingRunningPod returns the workspace's ready pod without starting a stopped workspace.
// Returns (nil, nil) when the workspace exists but is not running or has no ready pod.
func (s *Service) existingRunningPod(ctx context.Context, name string) (*corev1.Pod, error) {
	getWorkspaceRequest := &workspacemanagerservicepb.GetWorkspaceRequest{Name: name}
	workspace, err := s.workspaceManagerServiceClient.GetWorkspace(ctx, getWorkspaceRequest)
	if err != nil {
		return nil, status.FromError(err, "getting workspace %s", name).Err()
	}
	if workspace.GetState() != pb.Workspace_STATE_RUNNING {
		return nil, nil
	}
	existing, err := s.pods.Get(ctx, pod.Name(workspace.GetName()))
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, status.Errorf(pod.StatusCode(ctx, err, codes.Internal), "getting pod: %v", err).Err()
	}
	if existing.DeletionTimestamp != nil || !pod.IsReady(existing) {
		return nil, nil
	}
	return existing, nil
}

// startWorkspace starts a workspace and waits for the operation, with no secrets: the proxy sets them.
func (s *Service) startWorkspace(ctx context.Context, workspace *pb.Workspace) error {
	startWorkspaceRequest := &workspacemanagerservicepb.StartWorkspaceRequest{
		Name:      workspace.GetName(),
		RequestId: uuid.NewV5(workspaceNamespace, workspace.GetName()+"/"+workspace.GetEtag()).String(),
	}
	operation, err := s.workspaceManagerServiceClient.StartWorkspace(ctx, startWorkspaceRequest)
	if err != nil {
		return status.FromError(err, "starting workspace %s", workspace.GetName()).Err()
	}
	for !operation.GetDone() {
		waitOperationRequest := &longrunningpb.WaitOperationRequest{Name: operation.GetName(), Timeout: durationpb.New(time.Minute)}
		if operation, err = s.workspaceManagerServiceOperationsClient.WaitOperation(ctx, waitOperationRequest); err != nil {
			return status.FromError(err, "waiting for workspace %s to start", workspace.GetName()).Err()
		}
	}
	if operation.GetError() != nil {
		return status.FromError(grpcstatus.FromProto(operation.GetError()).Err(), "starting workspace %s", workspace.GetName()).Err()
	}
	return nil
}

// waitRunning waits for a pod to serve within waitRunningTimeout (bounded by the call's deadline).
func (s *Service) waitRunning(ctx context.Context, podName string) (*corev1.Pod, error) {
	waitCtx, cancel := context.WithTimeout(ctx, waitRunningTimeout)
	defer cancel()
	workspacePod, err := s.pods.WaitRunning(waitCtx, podName)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromError(ctx.Err(), "waiting for workspace pod").Err()
		}
		return nil, status.Errorf(codes.Unavailable, "%v", err).Err()
	}
	return workspacePod, nil
}

// relayBidiStream proxies bidirectional gRPC streams between a gateway caller and a pod's
// WorkspaceService. Reusable by AttachTerminal and future pod-streaming RPCs (e.g. Dial).
func relayBidiStream[ClientReq, ClientResp, PodReq, PodResp any](
	cancelPod context.CancelFunc,
	clientStream grpc.BidiStreamingServer[ClientReq, ClientResp],
	podStream grpc.BidiStreamingClient[PodReq, PodResp],
	toPod func(*ClientReq) (*PodReq, error),
	toClient func(*PodResp) (*ClientResp, error),
) error {
	var (
		podSendMu sync.Mutex
		podClosed bool
		clientErr error
	)
	go func() {
		for {
			clientMessage, err := clientStream.Recv()
			podSendMu.Lock()
			if err != nil {
				if errors.Is(err, io.EOF) {
					if !podClosed {
						_ = podStream.CloseSend()
					}
					podSendMu.Unlock()
					return
				}
				if !podClosed {
					clientErr = err
				}
				podSendMu.Unlock()
				cancelPod()
				return
			}
			if podClosed {
				podSendMu.Unlock()
				return
			}
			podMessage, err := toPod(clientMessage)
			if err != nil {
				clientErr = err
				podSendMu.Unlock()
				cancelPod()
				return
			}
			if podMessage == nil {
				podSendMu.Unlock()
				continue
			}
			sendErr := podStream.Send(podMessage)
			podSendMu.Unlock()
			if sendErr != nil {
				return
			}
		}
	}()

	var podErr error
	for {
		podMessage, err := podStream.Recv()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				podErr = err
			}
			break
		}
		clientMessage, err := toClient(podMessage)
		if err != nil {
			podErr = err
			break
		}
		if clientMessage == nil {
			continue
		}
		if err := clientStream.Send(clientMessage); err != nil {
			podErr = err
			break
		}
	}

	cancelPod()
	podSendMu.Lock()
	podClosed = true
	recordedClientErr := clientErr
	podSendMu.Unlock()

	if recordedClientErr != nil {
		return recordedClientErr
	}
	if podErr != nil {
		return podErr
	}
	if ctxErr := clientStream.Context().Err(); ctxErr != nil {
		return ctxErr
	}
	return nil
}
