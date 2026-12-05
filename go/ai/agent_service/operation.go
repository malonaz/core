package agent_service

import (
	"context"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	jsonpb "github.com/malonaz/core/genproto/json/v1"
	"github.com/malonaz/core/go/grpc/middleware"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
	"github.com/malonaz/core/go/pbutil/pbjson"
)

const (
	// operationFullName is the response type of a long-running method (AIP-151).
	operationFullName = protoreflect.FullName("google.longrunning.Operation")
	// operationWaitTimeout is how long one WaitOperation waits: the scheduler caps it there anyway.
	operationWaitTimeout = 5 * time.Minute
	// operationWaitGrace lets a wait's deadline outlast its timeout, so the target answers first.
	operationWaitGrace = 30 * time.Second
	// asyncArgument is the argument a long-running tool takes beside its request: true returns the operation as soon
	// as it starts, instead of its outcome.
	asyncArgument    = "async"
	asyncDescription = "If true, return the operation as soon as it starts instead of waiting until it is done, and " +
		"follow it with the Operations tools (GetOperation, WaitOperation, CancelOperation). Defaults to false: the " +
		"call returns the operation's outcome."
)

// longRunning reports whether a method is long-running: it returns an operation.
func longRunning(method protoreflect.MethodDescriptor) bool {
	return method.Output().FullName() == operationFullName
}

// operationReadMask returns the read mask of a long-running call, checked before the call runs, or nil when the
// method is not long-running or the mask masks nothing. The target never sees it: it would prune the operation, its
// name included, so the operation's response is pruned once done instead.
func (b *toolbox) operationReadMask(methodTool *methodTool, toolCall *aipb.ToolCall) (*pbfieldmask.FieldMask, error) {
	if !longRunning(methodTool.method) {
		return nil, nil
	}
	readMaskProto, ok := pbjson.GetResponseReadMask(toolCall.GetArguments().AsMap())
	if !ok {
		return nil, nil
	}
	readMask := pbfieldmask.New(readMaskProto)
	if readMask.IsWildcardPath() {
		return nil, nil
	}
	operationResponse, ok := methodTool.schema.OperationResponse(methodTool.method)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "%s names no operation response to mask: drop response_read_mask", methodTool.method.FullName()).Err()
	}
	if err := middleware.ValidateReadMask(operationResponse, readMask); err != nil {
		return nil, err
	}
	return readMask, nil
}

// addAsyncArgument lets the model ask a long-running tool for its operation instead of its outcome: unless the
// method's request has a field of that name.
func addAsyncArgument(tool *aipb.Tool, method protoreflect.MethodDescriptor) {
	if !longRunning(method) || method.Input().Fields().ByName(asyncArgument) != nil {
		return
	}
	// A clone: the schema builder may share it.
	jsonSchema := proto.CloneOf(tool.GetJsonSchema())
	if jsonSchema.Properties == nil {
		jsonSchema.Properties = map[string]*jsonpb.Schema{}
	}
	jsonSchema.Properties[asyncArgument] = &jsonpb.Schema{Type: "boolean", Description: asyncDescription}
	tool.JsonSchema = jsonSchema
}

// async reports whether a call asks for its operation instead of its outcome.
func async(toolCall *aipb.ToolCall) bool {
	value, _ := toolCall.GetArguments().AsMap()[asyncArgument].(bool)
	return value
}

// operationOf reads the operation a long-running method returned.
func operationOf(response proto.Message) (*longrunningpb.Operation, error) {
	operation := &longrunningpb.Operation{}
	responseBytes, err := pbutil.Marshal(response)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshaling operation: %v", err).Err()
	}
	if err := pbutil.Unmarshal(responseBytes, operation); err != nil {
		return nil, status.Errorf(codes.Internal, "unmarshaling operation: %v", err).Err()
	}
	return operation, nil
}

// awaitOperation waits on the operation a long-running tool returned until it is done, on the Operations of the
// method's target, and returns its response, or its error as the call's. Nothing cancels it: a cancelled turn stops
// waiting and leaves it running, and a stopped one (lease lost, replica shutting down) leaves it to the replica taking
// the turn over, which gets it back by the call's request id.
func (b *toolbox) awaitOperation(ctx context.Context, methodTool *methodTool, operation *longrunningpb.Operation) (proto.Message, error) {
	if !operation.GetDone() {
		operationsClient, err := b.service.toolRouter.operationsClient(ctx, methodTool.method)
		if err != nil {
			return nil, err
		}
		name := operation.GetName()
		for !operation.GetDone() {
			if operation, err = waitOperation(ctx, operationsClient, name); err != nil {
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
