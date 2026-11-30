package workspace_gateway

import (
	"context"
	"errors"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	workspacemanagerservicepb "github.com/malonaz/core/genproto/workspace/workspace_manager_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
	"github.com/malonaz/core/go/workspace/pod"
)

// WorkspaceMetadataKey names the workspace an Exec runs in: only the proxy sets it, never the model.
const WorkspaceMetadataKey = "x-workspace"

// workspaceNamespace derives start request ids as workspace-manager's reconciler does, so both land
// on one operation per workspace version.
var workspaceNamespace = aip.MustGetUUIDNamespace(&pb.Workspace{})

// Exec implements the interface: it runs the command in the pod of the workspace in the call's metadata.
func (s *Service) Exec(ctx context.Context, request *workspaceservicepb.ExecRequest) (*workspaceservicepb.ExecResponse, error) {
	name, err := workspaceFromMetadata(ctx)
	if err != nil {
		return nil, err
	}
	workspacePod, err := s.runningPod(ctx, name)
	if err != nil {
		return nil, err
	}
	if workspacePod, err = s.pods.Touch(ctx, workspacePod, time.Now()); err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err).Err()
	}
	// While the command runs, the reconciler must not take its pod as idle.
	keepActiveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		if err := s.pods.KeepActive(keepActiveCtx, workspacePod); err != nil && !errors.Is(err, context.Canceled) {
			s.log.WarnContext(ctx, "keeping workspace active", "workspace", name, "error", err)
		}
	}()

	client, closeClient, err := s.dialExec(ctx, workspacePod)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reaching workspace: %v", err).Err()
	}
	defer closeClient()
	response, err := client.Exec(ctx, request)
	if err != nil {
		return nil, status.FromError(err, "running command").Err()
	}
	return response, nil
}

// workspaceFromMetadata reads the one workspace the call's metadata names.
func workspaceFromMetadata(ctx context.Context) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get(WorkspaceMetadataKey)
	if len(values) != 1 || values[0] == "" {
		return "", status.Errorf(codes.InvalidArgument, "%s metadata must name one workspace", WorkspaceMetadataKey).Err()
	}
	return values[0], nil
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
		case err == nil && existing.DeletionTimestamp == nil:
			return s.waitRunning(ctx, podName)
		case err != nil && !apierrors.IsNotFound(err):
			return nil, status.Errorf(codes.Internal, "getting pod: %v", err).Err()
		}
	}
	if err := s.startWorkspace(ctx, workspace); err != nil {
		return nil, err
	}
	return s.waitRunning(ctx, podName)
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

// waitRunning waits for a pod to serve within the call's deadline.
func (s *Service) waitRunning(ctx context.Context, podName string) (*corev1.Pod, error) {
	workspacePod, err := s.pods.WaitRunning(ctx, podName)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromError(ctx.Err(), "waiting for workspace pod").Err()
		}
		return nil, status.Errorf(codes.Unavailable, "%v", err).Err()
	}
	return workspacePod, nil
}
