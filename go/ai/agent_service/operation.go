package agent_service

import (
	"context"
	"errors"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
)

const (
	// operationFullName is the response type of a long-running method (AIP-151).
	operationFullName = protoreflect.FullName("google.longrunning.Operation")
	// operationWaitTimeout is how long one WaitOperation waits: the scheduler caps it there anyway.
	operationWaitTimeout = 5 * time.Minute
	// operationWaitGrace lets a wait's deadline outlast its timeout, so the target answers first.
	operationWaitGrace = 30 * time.Second
	// operationCancelTimeout bounds the cancellation of a cancelled turn's operation.
	operationCancelTimeout = 10 * time.Second
)

// longRunning reports whether a method is long-running: it returns an operation.
func longRunning(method protoreflect.MethodDescriptor) bool {
	return method.Output().FullName() == operationFullName
}

// awaitOperation waits on the operation a long-running tool returned until it is done, on the Operations of the
// method's target, and returns its response, or its error as the call's. A cancelled turn cancels the operation; a
// stopped one (lease lost, replica shutting down) leaves it to the replica taking the turn over, which gets it back
// by the call's request id.
func (b *toolbox) awaitOperation(ctx context.Context, methodTool *methodTool, response proto.Message) (proto.Message, error) {
	operation := &longrunningpb.Operation{}
	responseBytes, err := pbutil.Marshal(response)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshaling operation: %v", err).Err()
	}
	if err := pbutil.Unmarshal(responseBytes, operation); err != nil {
		return nil, status.Errorf(codes.Internal, "unmarshaling operation: %v", err).Err()
	}
	if !operation.GetDone() {
		operationsClient, err := b.service.toolRouter.operationsClient(ctx, methodTool.method)
		if err != nil {
			return nil, err
		}
		name := operation.GetName()
		for !operation.GetDone() {
			if operation, err = waitOperation(ctx, operationsClient, name); err != nil {
				if errors.Is(context.Cause(ctx), errTurnCancelled) {
					b.cancelOperation(ctx, operationsClient, name)
				}
				return nil, status.FromError(err, "waiting on operation %s", name).Err()
			}
		}
	}
	switch result := operation.GetResult().(type) {
	case *longrunningpb.Operation_Error:
		if err := grpcstatus.FromProto(result.Error).Err(); err != nil {
			return nil, err
		}
		return nil, status.Errorf(codes.Internal, "operation %s failed with an OK status", operation.GetName()).Err()
	case *longrunningpb.Operation_Response:
		operationResponse, err := anypb.UnmarshalNew(result.Response, proto.UnmarshalOptions{Resolver: methodTool.schema.Types()})
		if err != nil {
			return nil, status.Errorf(codes.Internal, "unpacking the response of operation %s: %v", operation.GetName(), err).Err()
		}
		return operationResponse, nil
	default:
		return nil, status.Errorf(codes.Internal, "operation %s is done without a result", operation.GetName()).Err()
	}
}

// reattachable reports whether a call a replica taking the turn over finds unanswered may run again: a long-running
// method whose request id, derived from the call, returns the operation the call started.
func (b *toolbox) reattachable(toolCall *aipb.ToolCall) bool {
	methodTool, ok := b.toolNameToMethodTool[toolCall.GetName()]
	return ok && longRunning(methodTool.method) && requestIDField(methodTool.method) != nil
}

// waitOperation waits once on an operation, within a deadline of its own: no longer than the wait's timeout.
func waitOperation(ctx context.Context, operationsClient longrunningpb.OperationsClient, name string) (*longrunningpb.Operation, error) {
	ctx, cancel := context.WithTimeout(ctx, operationWaitTimeout+operationWaitGrace)
	defer cancel()
	waitOperationRequest := &longrunningpb.WaitOperationRequest{Name: name, Timeout: durationpb.New(operationWaitTimeout)}
	return operationsClient.WaitOperation(ctx, waitOperationRequest)
}

// cancelOperation cancels a cancelled turn's operation, best effort.
func (b *toolbox) cancelOperation(ctx context.Context, operationsClient longrunningpb.OperationsClient, name string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), operationCancelTimeout)
	defer cancel()
	cancelOperationRequest := &longrunningpb.CancelOperationRequest{Name: name}
	if _, err := operationsClient.CancelOperation(ctx, cancelOperationRequest); err != nil {
		b.service.log.WarnContext(ctx, "cancelling the operation of a cancelled turn", "agent", b.agent.GetName(), "operation", name, "error", err)
	}
}
