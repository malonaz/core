package agent_service

import (
	"context"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/middleware"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
	"github.com/malonaz/core/go/pbutil/pbjson"
	"github.com/malonaz/core/go/pbutil/pbreflection"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/scheduler/longrunning"
	"github.com/malonaz/core/go/uuid"
)

// operationWatchNamespace derives the request id of a background-operation wake job from its agent and operation.
var operationWatchNamespace = uuid.MustParse("c9a4e132-8b7d-4f63-91a0-5d2e7f48b3c1")

const (
	// operationWaitTimeout is how long one WaitOperation waits: the scheduler caps it there anyway.
	operationWaitTimeout = 5 * time.Minute
	// operationWaitGrace lets a wait's deadline outlast its timeout, so the target answers first.
	operationWaitGrace = 30 * time.Second
	// operationCancelTimeout bounds the cancellation of a cancelled turn's operation.
	operationCancelTimeout = 10 * time.Second
)

// operationReadMask returns the read mask of a long-running call, checked before the call runs, or nil when the
// method is not long-running or the mask masks nothing. The target never sees it: it would prune the operation, its
// name included, so the operation's response is pruned once done instead.
func (b *toolbox) operationReadMask(methodTool *methodTool, toolCall *aipb.ToolCall) (*pbfieldmask.FieldMask, error) {
	if !pbreflection.LongRunning(methodTool.method) {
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

// operationOutcome is a long-running call's result: its operation for a backgrounded call (whose completion wakes the
// agent when still pending), or its response once done for any other.
func (b *toolbox) operationOutcome(ctx context.Context, methodTool *methodTool, toolCall *aipb.ToolCall, operation *longrunningpb.Operation, readMask *pbfieldmask.FieldMask) (proto.Message, error) {
	if pbjson.GetRunInBackground(toolCall.GetArguments().AsMap()) {
		if !operation.GetDone() {
			if err := b.watchBackgroundOperation(ctx, methodTool, toolCall, operation, readMask); err != nil {
				return nil, err
			}
		}
		if readMask == nil {
			return operation, nil
		}
		return maskOperationResponse(methodTool, operation, readMask)
	}
	response, err := b.awaitOperation(ctx, methodTool, operation)
	if err != nil {
		return nil, err
	}
	if readMask != nil {
		middleware.ApplyReadMask(response, readMask)
	}
	return response, nil
}

// watchBackgroundOperation enqueues a WakeAgent job depending on the backgrounded operation's scheduler job so the
// agent is woken with the outcome as soon as it reaches a terminal state.
func (b *toolbox) watchBackgroundOperation(ctx context.Context, methodTool *methodTool, toolCall *aipb.ToolCall, operation *longrunningpb.Operation, readMask *pbfieldmask.FieldMask) error {
	if b.service.schedulerServiceClient == nil {
		return status.Errorf(codes.FailedPrecondition, "operation %s started, but scheduler is not configured to watch it for completion", operation.GetName()).Err()
	}
	jobName, ok := longrunning.JobName(operation.GetName())
	if !ok {
		return status.Errorf(codes.InvalidArgument, "operation %s started, but its name is not backed by a scheduler job and cannot be watched", operation.GetName()).Err()
	}
	title := toolCall.GetArguments().GetFields()["tool_call_title"].GetStringValue()
	if title == "" {
		title = toolCall.GetName()
	}
	watch := &agentservicepb.WakeAgentRequest_OperationWake{
		Operation: operation.GetName(),
		Service:   string(methodTool.method.Parent().FullName()),
		Method:    string(methodTool.method.Name()),
		Title:     title,
	}
	if readMask != nil {
		watch.ResponseReadMask = &fieldmaskpb.FieldMask{Paths: readMask.GetPaths()}
	}
	if err := b.service.scheduleOperationWake(b.service.asService(ctx), b.agent.GetName(), jobName, watch); err != nil {
		return status.FromError(err, "operation %s started, but scheduling its completion wake failed", operation.GetName()).Err()
	}
	return nil
}

// scheduleOperationWake enqueues a WakeAgent job depending on jobName under agentName's user, idempotent per agent and operation.
func (s *Service) scheduleOperationWake(ctx context.Context, agentName, jobName string, watch *agentservicepb.WakeAgentRequest_OperationWake) error {
	agentRn, err := agentpb.ParseAgentRn(agentName)
	if err != nil {
		return status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	wakeAgentRequest := &agentservicepb.WakeAgentRequest{
		Name: agentName,
		Wake: &agentservicepb.WakeAgentRequest_Operation{Operation: watch},
	}
	labels := map[string]string{
		agentpb.Labels.Agent.GetKey(): agentRn.Agent,
		agentpb.Labels.Wake.GetKey():  agentpb.Labels.Wake.Operation,
	}
	requestID := uuid.NewV5(operationWatchNamespace, agentName+"/"+watch.GetOperation()).String()
	_, err = scheduler.CreateJob(ctx, s.schedulerServiceClient, agentRn.UserRn().String(), wakeAgentRequest,
		scheduler.WithDependsOn(jobName), scheduler.WithLabels(labels), scheduler.WithRequestID(requestID))
	return err
}

// wakeOperation fetches the completed backgrounded operation as the agent's owner and queues its outcome on the agent.
func (s *Service) wakeOperation(ctx context.Context, request *agentservicepb.WakeAgentRequest, watch *agentservicepb.WakeAgentRequest_OperationWake, requestID func(string) string) (*agentpb.Agent, error) {
	getAgentRequest := &agentservicepb.GetAgentRequest{Name: request.GetName()}
	agent, err := s.GetAgent(ctx, getAgentRequest)
	if err != nil {
		if status.HasCode(err, codes.NotFound) {
			return &agentpb.Agent{Name: request.GetName()}, nil
		}
		return nil, err
	}
	if agent.GetDeleteTime() != nil {
		return agent, nil
	}

	label := watch.GetOperation()
	if watch.GetTitle() != "" {
		label = fmt.Sprintf("%s (%s)", watch.GetOperation(), watch.GetTitle())
	}
	wakeWithText := func(text string) (*agentpb.Agent, error) {
		agentRn, err := agentpb.ParseAgentRn(request.GetName())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing agent name: %v", err).Err()
		}
		if err := s.checkSpendLimit(ctx, agentRn.UserRn()); err != nil {
			return nil, err
		}
		message := ai.NewUserMessage(ai.NewTextBlock(text))
		return s.messageAgent(ctx, request.GetName(), message, requester{principal: request.GetName()}, requestID("operation"))
	}

	serviceDescriptor, schema, err := s.toolRouter.service(ctx, watch.GetService())
	if err != nil {
		if status.HasCode(err, codes.InvalidArgument) {
			return wakeWithText(fmt.Sprintf("Background operation %s could not be read: %s", label, grpcstatus.Convert(err).Message()))
		}
		return nil, err
	}
	method := serviceDescriptor.Methods().ByName(protoreflect.Name(watch.GetMethod()))
	if method == nil {
		return wakeWithText(fmt.Sprintf("Background operation %s could not be read: method %s.%s not found.", label, watch.GetService(), watch.GetMethod()))
	}
	operationsClient, err := s.toolRouter.operationsClient(ctx, method)
	if err != nil {
		return nil, err
	}
	ownerCtx, err := (&ownerToken{}).asOwner(ctx, s, request.GetName())
	if err != nil {
		return nil, err
	}

	getOperationRequest := &longrunningpb.GetOperationRequest{Name: watch.GetOperation()}
	operation, err := operationsClient.GetOperation(ownerCtx, getOperationRequest)
	if err != nil {
		if status.HasCode(err, codes.NotFound, codes.PermissionDenied, codes.InvalidArgument, codes.Unimplemented, codes.FailedPrecondition) {
			return wakeWithText(fmt.Sprintf("Background operation %s failed to read (%s): %s", label, grpcstatus.Code(err), grpcstatus.Convert(err).Message()))
		}
		return nil, status.FromError(err, "getting operation %s", watch.GetOperation()).Err()
	}
	if !operation.GetDone() {
		return nil, status.Errorf(codes.Unavailable, "operation %s is not done yet", watch.GetOperation()).Err()
	}

	return wakeWithText(formatOperationOutcome(label, operation, schema, watch.GetResponseReadMask()))
}

// formatOperationOutcome formats a completed background operation's error or (optionally masked) response for the agent.
func formatOperationOutcome(label string, operation *longrunningpb.Operation, schema *pbreflection.Schema, readMask *fieldmaskpb.FieldMask) string {
	switch result := operation.GetResult().(type) {
	case *longrunningpb.Operation_Error:
		code := codes.Code(result.Error.GetCode())
		if code == codes.Canceled {
			return fmt.Sprintf("Background operation %s was cancelled.", label)
		}
		return fmt.Sprintf("Background operation %s failed (%s): %s", label, code, result.Error.GetMessage())
	case *longrunningpb.Operation_Response:
		response, err := anypb.UnmarshalNew(result.Response, proto.UnmarshalOptions{Resolver: schema.Types()})
		if err != nil {
			return fmt.Sprintf("Background operation %s completed, but unpacking its response failed: %v", label, err)
		}
		if len(readMask.GetPaths()) > 0 {
			middleware.ApplyReadMask(response, pbfieldmask.New(readMask))
		}
		responseBytes, err := pbutil.JSONMarshal(response, pbutil.WithResolver(schema.Types()))
		if err != nil {
			return fmt.Sprintf("Background operation %s completed, but marshaling its response failed: %v", label, err)
		}
		if len(responseBytes) > maxToolResponseBytes {
			cut := maxToolResponseBytes
			for cut > 0 && !utf8.RuneStart(responseBytes[cut]) {
				cut--
			}
			responseBytes = append(responseBytes[:cut], []byte("\n...(truncated)")...)
		}
		return fmt.Sprintf("Background operation %s completed:\n%s", label, string(responseBytes))
	default:
		return fmt.Sprintf("Background operation %s completed.", label)
	}
}

// awaitOperation waits on the operation a long-running tool returned until it is done, on the Operations of the
// method's target, and returns its response, or its error as the call's. A cancelled turn cancels the operation; a
// stopped one (lease lost, replica shutting down) leaves it to the replica taking the turn over, which gets it back
// by the call's request id.
func (b *toolbox) awaitOperation(ctx context.Context, methodTool *methodTool, operation *longrunningpb.Operation) (proto.Message, error) {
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
	return ok && pbreflection.LongRunning(methodTool.method) && requestIDField(methodTool.method) != nil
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

// maskOperationResponse prunes the response of a backgrounded operation done on return to the call's read mask, whose
// paths name the response's fields, leaving the operation's own name, done and metadata.
func maskOperationResponse(methodTool *methodTool, operation *longrunningpb.Operation, readMask *pbfieldmask.FieldMask) (proto.Message, error) {
	if operation.GetResponse() == nil {
		return operation, nil
	}
	operationResponse, err := anypb.UnmarshalNew(operation.GetResponse(), proto.UnmarshalOptions{Resolver: methodTool.schema.Types()})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "unpacking the response of operation %s: %v", operation.GetName(), err).Err()
	}
	middleware.ApplyReadMask(operationResponse, readMask)
	packed, err := anypb.New(operationResponse)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "packing the response of operation %s: %v", operation.GetName(), err).Err()
	}
	operation.Result = &longrunningpb.Operation_Response{Response: packed}
	return operation, nil
}

// toOperation reads a long-running method's response, a dynamic message, as an operation.
func toOperation(response proto.Message) (*longrunningpb.Operation, error) {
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
