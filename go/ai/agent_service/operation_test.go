package agent_service

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	librarypb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	libraryv1pb "github.com/malonaz/core/genproto/test/library/v1"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/middleware"
	"github.com/malonaz/core/go/grpc/status"
)

// importBooksGrant is LibraryService.ImportBooks, a long-running method, as specs grant it.
var importBooksGrant = "toolSets/" + libraryService + "/tools/ImportBooks"

const (
	// importBooksTool is LibraryService.ImportBooks as a tool.
	importBooksTool = "LibraryService_ImportBooks"
	// operationsService is the Operations of the fake long-running target, and waitOperationTool its WaitOperation as
	// a tool.
	operationsService = "google.longrunning.Operations"
	waitOperationTool = "Operations_WaitOperation"
	// The methods the fake long-running target records.
	importBooksMethod     = "ImportBooks"
	waitOperationMethod   = "WaitOperation"
	cancelOperationMethod = "CancelOperation"
)

// operationCall is a call the fake long-running target received: the operation it named and who called.
type operationCall struct {
	method    string
	operation string
	subject   string
	// The timeout of a WaitOperation.
	timeout time.Duration
}

// fakeImport is an import the fake long-running target started.
type fakeImport struct {
	titles []string
	waits  int
	// blocked is set once a wait on a "block" import blocked.
	blocked bool
}

// fakeLongRunningTarget serves LibraryService.ImportBooks and the Operations of its imports, one operation per request
// id. An import is done after as many waits as it has titles, its first title making it done on return ("now"), done
// with an error ("fail"), or its first wait block until cancelled ("block").
type fakeLongRunningTarget struct {
	librarypb.UnimplementedLibraryServiceServer
	longrunningpb.UnimplementedOperationsServer
	mutex             sync.Mutex
	operationToImport map[string]*fakeImport
	calls             []operationCall
	// blocked is closed once a wait blocks.
	blocked chan struct{}
}

// newTestLongRunningTarget serves a fake long-running target with reflection, behind the field mask middleware, on its
// own unix socket and returns its endpoint.
func newTestLongRunningTarget(t *testing.T) (*fakeLongRunningTarget, string) {
	t.Helper()
	socketDirectory, err := os.MkdirTemp("", "operation")
	require.NoError(t, err)
	socketPath := filepath.Join(socketDirectory, "grpc.sock")
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	target := &fakeLongRunningTarget{operationToImport: map[string]*fakeImport{}, blocked: make(chan struct{})}
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(testInterceptor.Unary(), middleware.UnaryServerFieldMask()), grpc.ChainStreamInterceptor(testInterceptor.Stream()))
	librarypb.RegisterLibraryServiceServer(server, target)
	longrunningpb.RegisterOperationsServer(server, target)
	reflection.Register(server)
	go server.Serve(listener)
	t.Cleanup(func() {
		server.Stop()
		os.RemoveAll(socketDirectory)
	})
	return target, "unix:" + socketPath
}

// record records a call. Callers hold the mutex.
func (f *fakeLongRunningTarget) record(ctx context.Context, call operationCall) {
	session, _ := authentication.GetSession(ctx)
	call.subject = session.GetPrincipal().GetSubject()
	f.calls = append(f.calls, call)
}

func (f *fakeLongRunningTarget) recordedCalls() []operationCall {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return slices.Clone(f.calls)
}

// operation returns an import's operation as it stands. Callers hold the mutex.
func (f *fakeLongRunningTarget) operation(name string) (*longrunningpb.Operation, error) {
	fakeImport := f.operationToImport[name]
	operation := &longrunningpb.Operation{Name: name}
	if fakeImport.titles[0] != "now" && fakeImport.waits < len(fakeImport.titles) {
		return operation, nil
	}
	operation.Done = true
	if fakeImport.titles[0] == "fail" {
		operation.Result = &longrunningpb.Operation_Error{Error: status.Errorf(codes.FailedPrecondition, "the shelf is full").Proto()}
		return operation, nil
	}
	importBooksResponse := &librarypb.ImportBooksResponse{}
	shelfRn := &libraryv1pb.ShelfRn{Organization: "o", Shelf: "s"}
	for _, title := range fakeImport.titles {
		importBooksResponse.Names = append(importBooksResponse.Names, shelfRn.BookRn(title).String())
	}
	response, err := anypb.New(importBooksResponse)
	if err != nil {
		return nil, err
	}
	operation.Result = &longrunningpb.Operation_Response{Response: response}
	return operation, nil
}

func (f *fakeLongRunningTarget) ImportBooks(ctx context.Context, request *librarypb.ImportBooksRequest) (*longrunningpb.Operation, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	name := fakeOperationName(request.GetRequestId())
	f.record(ctx, operationCall{method: importBooksMethod, operation: name})
	if _, ok := f.operationToImport[name]; !ok {
		f.operationToImport[name] = &fakeImport{titles: request.GetTitlesSource().GetTitles()}
	}
	return f.operation(name)
}

func (f *fakeLongRunningTarget) WaitOperation(ctx context.Context, request *longrunningpb.WaitOperationRequest) (*longrunningpb.Operation, error) {
	f.mutex.Lock()
	f.record(ctx, operationCall{method: waitOperationMethod, operation: request.GetName(), timeout: request.GetTimeout().AsDuration()})
	fakeImport, ok := f.operationToImport[request.GetName()]
	if !ok {
		f.mutex.Unlock()
		return nil, status.Errorf(codes.NotFound, "operation %s does not exist", request.GetName()).Err()
	}
	if fakeImport.titles[0] == "block" && !fakeImport.blocked {
		fakeImport.blocked = true
		close(f.blocked)
		f.mutex.Unlock()
		<-ctx.Done()
		return nil, status.FromError(ctx.Err(), "waiting").Err()
	}
	defer f.mutex.Unlock()
	fakeImport.waits++
	return f.operation(request.GetName())
}

func (f *fakeLongRunningTarget) CancelOperation(ctx context.Context, request *longrunningpb.CancelOperationRequest) (*emptypb.Empty, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.record(ctx, operationCall{method: cancelOperationMethod, operation: request.GetName()})
	return &emptypb.Empty{}, nil
}

// newLongRunningTestReplica returns a replica routing the library service and its operations to a fake long-running
// target, and an agent granted ImportBooks.
func newLongRunningTestReplica(t *testing.T) (*testReplica, *fakeLongRunningTarget, *agentpb.Agent) {
	t.Helper()
	target, endpoint := newTestLongRunningTarget(t)
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.ToolTargets = map[string]string{libraryService: endpoint, operationsService: endpoint}
	})
	return service, target, createTestAgent(t, service, importBooksGrant)
}

// importCall is a call of ImportBooks importing books of titles.
func importCall(id string, titles ...string) *aipb.ToolCall {
	titleValues := make([]any, 0, len(titles))
	for _, title := range titles {
		titleValues = append(titleValues, title)
	}
	return newToolCall(id, importBooksTool, map[string]any{
		"tool_call_title": "Import books",
		"parent":          "organizations/o/shelves/s",
		"titles_source":   map[string]any{"author": "organizations/o/authors/a", "titles": titleValues},
	})
}

// fakeOperationName returns the operation resource name the fake target assigns to a request id.
func fakeOperationName(requestID string) string {
	return strings.Join([]string{(&libraryv1pb.OrganizationRn{Organization: "o"}).String(), "operations", requestID}, "/")
}

// importOperation returns the name of the operation a call of ImportBooks starts: its request id derives from the call.
func importOperation(agent *agentpb.Agent, toolCallID string) string {
	return fakeOperationName(toolCallRequestID(agent.Name, toolCallID))
}

func TestOperation_TheResponseOfADoneOperationIsTheResult(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	service.aiService.script(agent.Chat, toolCallGeneration(importCall("call-1", "dune", "emma")), textGeneration("imported"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	toolResult := toolResults(service.aiService.messages(agent.Chat))["call-1"]
	require.Nil(t, toolResult.GetError())
	require.Equal(t, map[string]any{"names": []any{"organizations/o/shelves/s/books/dune", "organizations/o/shelves/s/books/emma"}}, toolResult.GetStructuredContent().GetStructValue().AsMap())
	operation, owner := importOperation(agent, "call-1"), userOf(t, agent)
	// Waited on as the owner, on the target's Operations, until done.
	expectedCalls := []operationCall{
		{method: importBooksMethod, operation: operation, subject: owner},
		{method: waitOperationMethod, operation: operation, subject: owner, timeout: operationWaitTimeout},
		{method: waitOperationMethod, operation: operation, subject: owner, timeout: operationWaitTimeout},
	}
	require.Equal(t, expectedCalls, target.recordedCalls())
}

func TestOperation_AnOperationDoneWithAnErrorFailsTheCall(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	service.aiService.script(agent.Chat, toolCallGeneration(importCall("call-1", "fail")), textGeneration("failed"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	toolResult := toolResults(service.aiService.messages(agent.Chat))["call-1"]
	require.Equal(t, int32(codes.FailedPrecondition), toolResult.GetError().GetCode())
	require.Equal(t, "the shelf is full", toolResult.GetError().GetMessage())
	require.Len(t, target.recordedCalls(), 2)
}

func TestOperation_AnOperationDoneOnReturnIsNotWaitedOn(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	service.aiService.script(agent.Chat, toolCallGeneration(importCall("call-1", "now")), textGeneration("imported"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	toolResult := toolResults(service.aiService.messages(agent.Chat))["call-1"]
	require.Equal(t, map[string]any{"names": []any{"organizations/o/shelves/s/books/now"}}, toolResult.GetStructuredContent().GetStructValue().AsMap())
	expectedCalls := []operationCall{{method: importBooksMethod, operation: importOperation(agent, "call-1"), subject: userOf(t, agent)}}
	require.Equal(t, expectedCalls, target.recordedCalls())
}

func TestOperation_ACancelledTurnCancelsTheOperation(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	service.aiService.script(agent.Chat, toolCallGeneration(importCall("call-1", "block")))
	sendText(t, service, agent.Name, "import")
	<-target.blocked

	cancelAgentRequest := &agentservicepb.CancelAgentRequest{Name: agent.Name}
	cancelledAgent, err := service.CancelAgent(ownerContext(t, cancelAgentRequest.Name), cancelAgentRequest)

	require.NoError(t, err)
	require.Equal(t, agentpb.Turn_OUTCOME_CANCELLED, cancelledAgent.GetLatestTurn().GetOutcome())
	require.Contains(t, toolResults(service.aiService.messages(agent.Chat))["call-1"].GetError().GetMessage(), "cancelled")
	// The cancellation follows the turn's end, best effort.
	require.Eventually(t, func() bool { return len(target.recordedCalls()) == 3 }, waitTimeout, waitTick)
	operation, owner := importOperation(agent, "call-1"), userOf(t, agent)
	expectedCalls := []operationCall{
		{method: importBooksMethod, operation: operation, subject: owner},
		{method: waitOperationMethod, operation: operation, subject: owner, timeout: operationWaitTimeout},
		{method: cancelOperationMethod, operation: operation, subject: owner},
	}
	require.Equal(t, expectedCalls, target.recordedCalls())
}

func TestOperation_ALostLeaseLeavesTheOperationToTheTakeover(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	service.aiService.script(agent.Chat, toolCallGeneration(importCall("call-1", "block")), textGeneration("imported"))
	sendText(t, service, agent.Name, "import")
	<-target.blocked

	// The heartbeat finds the lease lost: the turn stops, and once the lease expires the claim loop takes it over.
	service.turns.cancel(agent.Name, errLeaseLost)

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	toolResult := toolResults(service.aiService.messages(agent.Chat))["call-1"]
	require.Equal(t, map[string]any{"names": []any{"organizations/o/shelves/s/books/block"}}, toolResult.GetStructuredContent().GetStructValue().AsMap())
	// The takeover calls again with the same request id, gets the same operation back and waits on it: nothing cancels it.
	operation, owner := importOperation(agent, "call-1"), userOf(t, agent)
	expectedCalls := []operationCall{
		{method: importBooksMethod, operation: operation, subject: owner},
		{method: waitOperationMethod, operation: operation, subject: owner, timeout: operationWaitTimeout},
		{method: importBooksMethod, operation: operation, subject: owner},
		{method: waitOperationMethod, operation: operation, subject: owner, timeout: operationWaitTimeout},
	}
	require.Equal(t, expectedCalls, target.recordedCalls())
}

func TestOperation_TheReadMaskPrunesTheOperationsResponse(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	toolbox, err := service.newToolbox(context.Background(), agent)
	require.NoError(t, err)
	tool := findTool(toolbox.tools, importBooksTool)
	require.NotNil(t, tool)
	require.Contains(t, tool.GetJsonSchema().GetProperties()["response_read_mask"].GetDescription(), "Paths are relative to the ImportBooksResponse message. Fields: names.")
	toolCall := importCall("call-1", "dune")
	toolCall.GetArguments().GetFields()["response_read_mask"] = structpb.NewStringValue("names")
	service.aiService.script(agent.Chat, toolCallGeneration(toolCall), textGeneration("imported"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	toolResult := toolResults(service.aiService.messages(agent.Chat))["call-1"]
	require.Nil(t, toolResult.GetError())
	require.Equal(t, map[string]any{"names": []any{"organizations/o/shelves/s/books/dune"}}, toolResult.GetStructuredContent().GetStructValue().AsMap())
	// The operation keeps its name: it is waited on by it.
	operation, owner := importOperation(agent, "call-1"), userOf(t, agent)
	expectedCalls := []operationCall{
		{method: importBooksMethod, operation: operation, subject: owner},
		{method: waitOperationMethod, operation: operation, subject: owner, timeout: operationWaitTimeout},
	}
	require.Equal(t, expectedCalls, target.recordedCalls())
}

func TestOperation_AReadMaskTheResponseDoesNotHaveIsRefusedBeforeTheCall(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	toolCall := importCall("call-1", "dune")
	// A path of the operation, not of its response.
	toolCall.GetArguments().GetFields()["response_read_mask"] = structpb.NewStringValue("done")
	service.aiService.script(agent.Chat, toolCallGeneration(toolCall), textGeneration("fixed"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, int32(codes.InvalidArgument), toolResults(service.aiService.messages(agent.Chat))["call-1"].GetError().GetCode())
	require.Empty(t, target.recordedCalls())
}

// backgroundImportCall is a call of ImportBooks importing books of titles in the background.
func backgroundImportCall(id string, titles ...string) *aipb.ToolCall {
	toolCall := importCall(id, titles...)
	toolCall.GetArguments().GetFields()["run_in_background"] = structpb.NewBoolValue(true)
	return toolCall
}

func TestOperation_OnlyLongRunningMethodsRunInBackground(t *testing.T) {
	service, _, agent := newLongRunningTestReplica(t)
	setAgent := createTestAgent(t, service, "toolSets/"+libraryService, "toolSets/"+operationsService)
	toolbox, err := service.newToolbox(context.Background(), agent)
	require.NoError(t, err)
	setToolbox, err := service.newToolbox(context.Background(), setAgent)
	require.NoError(t, err)

	// A lone tool's schema, and a set's: whether a method's own configuration or the set's built it. The Operations'
	// methods return an operation but are not long-running.
	tools := slices.Clone(toolbox.tools)
	for _, toolSet := range setToolbox.toolSets {
		tools = append(tools, toolSet.GetTools()...)
	}
	var backgroundable []string
	for _, tool := range tools {
		if runInBackground, ok := tool.GetJsonSchema().GetProperties()["run_in_background"]; ok {
			require.Equal(t, "boolean", runInBackground.GetType())
			require.Equal(t, runInBackgroundDescription, runInBackground.GetDescription())
			require.NotContains(t, tool.GetJsonSchema().GetRequired(), "run_in_background")
			backgroundable = append(backgroundable, tool.GetName())
		}
	}
	expectedBackgroundable := []string{importBooksTool, "LibraryService_ExportShelves", importBooksTool, "LibraryService_ExportBooks"}
	require.ElementsMatch(t, expectedBackgroundable, backgroundable)
}

func TestOperation_AnOperationsMethodReturnsTheOperationUnawaited(t *testing.T) {
	service, target, _ := newLongRunningTestReplica(t)
	agent := createTestAgent(t, service, importBooksGrant, "toolSets/"+operationsService+"/tools/WaitOperation")
	operation := importOperation(agent, "call-1")
	waitCall := newToolCall("call-2", waitOperationTool, map[string]any{
		"tool_call_title":    "Wait on the import",
		"name":               operation,
		"timeout":            "60s",
		"response_read_mask": "name,done",
	})
	service.aiService.script(agent.Chat, toolCallGeneration(backgroundImportCall("call-1", "dune")), toolCallGeneration(waitCall), textGeneration("imported"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	owner := userOf(t, agent)
	toolResult := toolResults(service.aiService.messages(agent.Chat))["call-2"]
	require.Nil(t, toolResult.GetError())
	// The read mask prunes the operation itself, its response included.
	require.Equal(t, map[string]any{"name": operation, "done": true}, toolResult.GetStructuredContent().GetStructValue().AsMap())
	// One wait, with the call's timeout: never awaited until done.
	expectedCalls := []operationCall{
		{method: importBooksMethod, operation: operation, subject: owner},
		{method: waitOperationMethod, operation: operation, subject: owner, timeout: time.Minute},
	}
	require.Equal(t, expectedCalls, target.recordedCalls())
}

func TestOperation_RunInBackgroundIsStrippedFromTheRequest(t *testing.T) {
	service, _, agent := newLongRunningTestReplica(t)
	toolbox, err := service.newToolbox(context.Background(), agent)
	require.NoError(t, err)
	methodTool := toolbox.toolNameToMethodTool[importBooksTool]
	require.NotNil(t, methodTool)

	request, err := buildToolCallMessage(methodTool.schemaBuilder, methodTool.method.Input(), backgroundImportCall("call-1", "dune"))
	require.NoError(t, err)
	expectedRequest, err := buildToolCallMessage(methodTool.schemaBuilder, methodTool.method.Input(), importCall("call-1", "dune"))
	require.NoError(t, err)
	require.True(t, proto.Equal(expectedRequest, request), "expected %v, got %v", expectedRequest, request)
	require.Empty(t, request.ProtoReflect().GetUnknown())
}

func TestOperation_ABackgroundedCallReturnsThePendingOperation(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	service.aiService.script(agent.Chat, toolCallGeneration(backgroundImportCall("call-1", "dune", "emma")), textGeneration("started"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	operation, owner := importOperation(agent, "call-1"), userOf(t, agent)
	toolResult := toolResults(service.aiService.messages(agent.Chat))["call-1"]
	require.Nil(t, toolResult.GetError())
	require.Equal(t, map[string]any{"name": operation}, toolResult.GetStructuredContent().GetStructValue().AsMap())
	// Never waited on.
	expectedCalls := []operationCall{{method: importBooksMethod, operation: operation, subject: owner}}
	require.Equal(t, expectedCalls, target.recordedCalls())
}

func TestOperation_ABackgroundedOperationDoneOnReturnHasItsResponseMasked(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	toolCall := backgroundImportCall("call-1", "now")
	// It prunes the response, never the operation's own fields.
	toolCall.GetArguments().GetFields()["response_read_mask"] = structpb.NewStringValue("names")
	service.aiService.script(agent.Chat, toolCallGeneration(toolCall), textGeneration("imported"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	operation, owner := importOperation(agent, "call-1"), userOf(t, agent)
	toolResult := toolResults(service.aiService.messages(agent.Chat))["call-1"]
	require.Nil(t, toolResult.GetError())
	expectedOperation := map[string]any{
		"name": operation,
		"done": true,
		"response": map[string]any{
			"@type": "type.googleapis.com/" + string((&librarypb.ImportBooksResponse{}).ProtoReflect().Descriptor().FullName()),
			"names": []any{"organizations/o/shelves/s/books/now"},
		},
	}
	require.Equal(t, expectedOperation, toolResult.GetStructuredContent().GetStructValue().AsMap())
	expectedCalls := []operationCall{{method: importBooksMethod, operation: operation, subject: owner}}
	require.Equal(t, expectedCalls, target.recordedCalls())
}

func TestOperation_ACancelledTurnLeavesABackgroundedOperation(t *testing.T) {
	service, target, agent := newLongRunningTestReplica(t)
	service.aiService.script(agent.Chat, toolCallGeneration(backgroundImportCall("call-1", "dune")), toolCallGeneration(importCall("call-2", "block")))
	sendText(t, service, agent.Name, "import")
	<-target.blocked

	cancelAgentRequest := &agentservicepb.CancelAgentRequest{Name: agent.Name}
	cancelledAgent, err := service.CancelAgent(ownerContext(t, cancelAgentRequest.Name), cancelAgentRequest)

	require.NoError(t, err)
	require.Equal(t, agentpb.Turn_OUTCOME_CANCELLED, cancelledAgent.GetLatestTurn().GetOutcome())
	require.Eventually(t, func() bool { return len(target.recordedCalls()) == 4 }, waitTimeout, waitTick)
	// Only the awaited operation is cancelled: the backgrounded one outlives the turn.
	backgroundOperation, awaitedOperation, owner := importOperation(agent, "call-1"), importOperation(agent, "call-2"), userOf(t, agent)
	expectedCalls := []operationCall{
		{method: importBooksMethod, operation: backgroundOperation, subject: owner},
		{method: importBooksMethod, operation: awaitedOperation, subject: owner},
		{method: waitOperationMethod, operation: awaitedOperation, subject: owner, timeout: operationWaitTimeout},
		{method: cancelOperationMethod, operation: awaitedOperation, subject: owner},
	}
	require.Equal(t, expectedCalls, target.recordedCalls())
}

// stampedOperation returns the operation stamped on a call in the agent's chat, if any.
func stampedOperation(service *testReplica, agent *agentpb.Agent, toolCallID string) string {
	for _, message := range service.aiService.messages(agent.Chat) {
		for _, toolCall := range toolCalls(message) {
			if toolCall.GetId() == toolCallID {
				operation, _ := agentpb.Annotations.Operation.Get(toolCall)
				return operation
			}
		}
	}
	return ""
}

func TestOperation_APendingOperationIsStampedOnItsCall(t *testing.T) {
	for name, toolCall := range map[string]*aipb.ToolCall{
		"awaited":    importCall("call-1", "dune"),
		"background": backgroundImportCall("call-1", "dune"),
	} {
		t.Run(name, func(t *testing.T) {
			service, _, agent := newLongRunningTestReplica(t)
			service.aiService.script(agent.Chat, toolCallGeneration(toolCall), textGeneration("done"))

			sendText(t, service, agent.Name, "import")

			waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
			require.Equal(t, importOperation(agent, "call-1"), stampedOperation(service, agent, "call-1"))
		})
	}
}

func TestOperation_AnOperationDoneOnReturnIsNotStamped(t *testing.T) {
	service, _, agent := newLongRunningTestReplica(t)
	service.aiService.script(agent.Chat, toolCallGeneration(importCall("call-1", "now")), textGeneration("imported"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Empty(t, stampedOperation(service, agent, "call-1"))
}

func TestOperation_AFailedStampLeavesTheCallRunning(t *testing.T) {
	service, _, agent := newLongRunningTestReplica(t)
	service.aiService.setUpdateMessageError(status.Errorf(codes.Unavailable, "the store is down").Err())
	service.aiService.script(agent.Chat, toolCallGeneration(importCall("call-1", "dune")), textGeneration("imported"))

	sendText(t, service, agent.Name, "import")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	toolResult := toolResults(service.aiService.messages(agent.Chat))["call-1"]
	require.Nil(t, toolResult.GetError())
	require.Equal(t, map[string]any{"names": []any{"organizations/o/shelves/s/books/dune"}}, toolResult.GetStructuredContent().GetStructValue().AsMap())
	require.Empty(t, stampedOperation(service, agent, "call-1"))
}
