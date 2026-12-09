package agent_service

import (
	"bytes"
	"context"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	"github.com/malonaz/core/go/ai"
	authentication "github.com/malonaz/core/go/authentication/v2"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	healthService = "grpc.health.v1.Health"
	// healthToolSet and healthCheckGrant are the Health service's tool set and its Check tool, as specs grant them.
	healthToolSet    = "toolSets/" + healthService
	healthCheckGrant = healthToolSet + "/tools/Check"
	healthCheckTool  = "Health_Check"
)

// fakeHealthServer is a tool target behind the test interceptor: it records its Check requests and answers SERVING,
// NOT_FOUND for the service "missing", after a while for "slow", and never for "block".
type fakeHealthServer struct {
	grpc_health_v1.UnimplementedHealthServer
	mutex    sync.Mutex
	services []string
	// The session of the last call of each method, reflection included.
	methodToSession map[string]*authenticationpb.Session
}

// recordSession records the session of a call to a method.
func (s *fakeHealthServer) recordSession(ctx context.Context, method string) {
	session, _ := authentication.GetSession(ctx)
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.methodToSession == nil {
		s.methodToSession = map[string]*authenticationpb.Session{}
	}
	s.methodToSession[method] = session
}

// session returns the session of the last call to a method.
func (s *fakeHealthServer) session(method string) *authenticationpb.Session {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.methodToSession[method]
}

// serverOptions authenticate every call as the replicas' servers do, and record its session.
func (s *fakeHealthServer) serverOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(testInterceptor.Unary(), func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			s.recordSession(ctx, info.FullMethod)
			return handler(ctx, request)
		}),
		grpc.ChainStreamInterceptor(testInterceptor.Stream(), func(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			s.recordSession(stream.Context(), info.FullMethod)
			return handler(server, stream)
		}),
	}
}

func (s *fakeHealthServer) Check(ctx context.Context, request *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	s.mutex.Lock()
	s.services = append(s.services, request.Service)
	s.mutex.Unlock()
	switch request.Service {
	case "missing":
		return nil, status.Errorf(codes.NotFound, "service missing is unknown").Err()
	case "slow":
		time.Sleep(300 * time.Millisecond)
	case "block":
		<-ctx.Done()
		return nil, status.FromError(ctx.Err(), "checking").Err()
	}
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
}

func (s *fakeHealthServer) checkedServices() []string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Clone(s.services)
}

func (s *fakeHealthServer) register(server *grpc.Server) {
	grpc_health_v1.RegisterHealthServer(server, s)
}

// targetSelf points the health tool service at the replica's own server, where the test co-hosts it.
func targetSelf(opts *Opts) {
	opts.ToolTargets = map[string]string{healthService: opts.AdvertisedAddress}
}

// newTestToolTarget serves a fake health service with reflection on its own unix socket and returns its endpoint.
func newTestToolTarget(t *testing.T) (*fakeHealthServer, string) {
	t.Helper()
	socketDirectory, err := os.MkdirTemp("", "tool")
	require.NoError(t, err)
	socketPath := filepath.Join(socketDirectory, "grpc.sock")
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	healthServer := &fakeHealthServer{}
	server := grpc.NewServer(healthServer.serverOptions()...)
	healthServer.register(server)
	reflection.Register(server)
	go server.Serve(listener)
	t.Cleanup(func() {
		server.Stop()
		os.RemoveAll(socketDirectory)
	})
	return healthServer, "unix:" + socketPath
}

// lastToolResults returns the tool results of a chat, by tool call id.
func toolResults(messages []*aipb.Message) map[string]*aipb.ToolResult {
	toolCallIDToToolResult := map[string]*aipb.ToolResult{}
	for _, message := range messages {
		for _, block := range ai.FilterBlocks(message.GetBlocks(), ai.BlockTypeToolResult) {
			toolCallIDToToolResult[block.GetToolResult().GetToolCallId()] = block.GetToolResult()
		}
	}
	return toolCallIDToToolResult
}

func findTool(tools []*aipb.Tool, name string) *aipb.Tool {
	for _, tool := range tools {
		if tool.GetName() == name {
			return tool
		}
	}
	return nil
}

func TestTools_MethodOnMappedTarget(t *testing.T) {
	healthServer, endpoint := newTestToolTarget(t)
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.ToolTargets = map[string]string{healthService: endpoint}
	})
	agent := createTestAgent(t, service, healthCheckGrant)
	service.aiService.script(agent.Chat,
		toolCallGeneration(
			newToolCall("call-1", healthCheckTool, map[string]any{"tool_call_title": "Check the health", "service": "library"}),
			newToolCall("call-2", healthCheckTool, map[string]any{"tool_call_title": "Check a missing service", "service": "missing"}),
		),
		textGeneration("all checked"),
	)

	sendText(t, service, agent.Name, "check")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.ElementsMatch(t, []string{"library", "missing"}, healthServer.checkedServices())
	toolCallIDToToolResult := toolResults(service.aiService.messages(agent.Chat))
	require.Equal(t, "SERVING", toolCallIDToToolResult["call-1"].GetStructuredContent().GetStructValue().GetFields()["status"].GetStringValue())
	require.Equal(t, healthCheckTool, toolCallIDToToolResult["call-1"].GetToolName())
	require.Equal(t, int32(codes.NotFound), toolCallIDToToolResult["call-2"].GetError().GetCode())

	// Every tool, built-ins included, requires a title.
	generateMessageRequest := service.aiService.generateMessageRequests(agent.Chat)[0]
	for _, name := range []string{healthCheckTool, createAgentsToolName, messageAgentToolName, listAgentsToolName, updateLabelsToolName} {
		tool := findTool(generateMessageRequest.GetTools(), name)
		require.NotNil(t, tool, name)
		require.Contains(t, tool.GetJsonSchema().GetRequired(), "tool_call_title", name)
	}
}

func TestTools_ServiceCoHostedOnTheReplica(t *testing.T) {
	healthServer := &fakeHealthServer{}
	service := newTestReplica(t, newFakeAiService(), targetSelf, healthServer.register)
	agent := createTestAgent(t, service, healthToolSet)
	service.aiService.script(agent.Chat,
		toolCallGeneration(newToolCall("call-1", healthCheckTool, map[string]any{"tool_call_title": "Check the health", "service": "co-hosted"})),
		textGeneration("checked"),
	)

	sendText(t, service, agent.Name, "check")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, []string{"co-hosted"}, healthServer.checkedServices())
	toolSets := service.aiService.generateMessageRequests(agent.Chat)[0].GetToolSets()
	require.Len(t, toolSets, 1)
	require.Equal(t, healthService, toolSets[0].GetName())
	require.Equal(t, "Health_Discover", toolSets[0].GetDiscoveryTool().GetName())
	// Watch streams: only unary methods are tools.
	var toolNames []string
	for _, tool := range toolSets[0].GetTools() {
		toolNames = append(toolNames, tool.GetName())
	}
	require.ElementsMatch(t, []string{healthCheckTool, "Health_List"}, toolNames)
}

func TestTools_AnsweredCallsAreFedBackVerbatim(t *testing.T) {
	healthServer, endpoint := newTestToolTarget(t)
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.ToolTargets = map[string]string{healthService: endpoint}
	})
	agent := createTestAgent(t, service, healthToolSet)
	toolCall := newToolCall("call-1", "Health_Discover", map[string]any{"tools": []any{healthCheckTool}})
	toolCall.Result = ai.NewToolResult("Health_Discover", "call-1", "discovered")
	service.aiService.script(agent.Chat, toolCallGeneration(toolCall), textGeneration("done"))

	sendText(t, service, agent.Name, "discover")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Empty(t, healthServer.checkedServices())
	require.Equal(t, "discovered", toolResults(service.aiService.messages(agent.Chat))["call-1"].GetContent())
}

func TestTools_UntargetedServicesAreRefused(t *testing.T) {
	service := newTestService(t)
	const refusal = "no tool target configured for tool set no.such.Service: add --tool-target for it"
	user := newTestUser(t)
	userRn, err := agentpb.ParseUserRn(user)
	require.NoError(t, err)
	spec := &agentpb.AgentSpec{Model: testModel, Tools: []*agentpb.AgentSpec_ToolGrant{toolGrant("toolSets/no.such.Service/tools/Method")}}

	createAgentRequest := &agentservicepb.CreateAgentRequest{Parent: user, Agent: &agentpb.Agent{Spec: spec}}
	_, err = service.CreateAgent(context.Background(), createAgentRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument))
	require.ErrorContains(t, err, refusal)

	createDefinitionRequest := &agentservicepb.CreateDefinitionRequest{
		Parent:     userRn.OrganizationRn().String(),
		Definition: &agentpb.Definition{Title: "untargeted", Spec: spec},
	}
	_, err = service.CreateDefinition(context.Background(), createDefinitionRequest)
	require.ErrorContains(t, err, refusal)

	createDefinitionRequest.Definition.Spec = &agentpb.AgentSpec{Model: testModel}
	definition, err := service.CreateDefinition(context.Background(), createDefinitionRequest)
	require.NoError(t, err)
	updateDefinitionRequest := &agentservicepb.UpdateDefinitionRequest{
		Definition: &agentpb.Definition{Name: definition.Name, Spec: spec},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec"}},
	}
	_, err = service.UpdateDefinition(context.Background(), updateDefinitionRequest)
	require.ErrorContains(t, err, refusal)
}

func TestTools_TurnFailsOnceATargetIsGone(t *testing.T) {
	aiService := newFakeAiService()
	_, endpoint := newTestToolTarget(t)
	targetedReplica := newTestReplica(t, aiService, func(opts *Opts) {
		opts.MaxConcurrentTurns = 0
		opts.ToolTargets = map[string]string{healthService: endpoint}
	})
	agent := createTestAgent(t, targetedReplica, healthCheckGrant)
	sendText(t, targetedReplica, agent.Name, "check")

	// A replica configured without the target takes the turn.
	service := newTestReplica(t, aiService, nil)

	agent = waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_FAILED)
	require.Equal(t, int32(codes.InvalidArgument), agent.GetLatestTurn().GetError().GetCode())
	// Failed before delivering, the turn stays idle with its message queued: only a new message wakes it.
	time.Sleep(3 * service.opts.ClaimInterval)
	agent = getAgent(t, service, agent.Name)
	require.Equal(t, agentpb.Agent_STATE_IDLE, agent.State)
	require.Len(t, agent.QueuedMessages, 1)
	require.Contains(t, agent.GetLatestTurn().GetError().GetMessage(), "no tool target configured for tool set "+healthService)
}

func TestTools_CallsRunWithinTheToolCallTimeout(t *testing.T) {
	_, endpoint := newTestToolTarget(t)
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.ToolTargets = map[string]string{healthService: endpoint}
		opts.ToolCallTimeout = 200 * time.Millisecond
	})
	agent := createTestAgent(t, service, healthCheckGrant)
	service.aiService.script(agent.Chat,
		toolCallGeneration(newToolCall("call-1", healthCheckTool, map[string]any{"tool_call_title": "Check", "service": "block"})),
		textGeneration("checked"),
	)

	sendText(t, service, agent.Name, "check")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	toolCallIDToToolResult := toolResults(service.aiService.messages(agent.Chat))
	require.Equal(t, int32(codes.DeadlineExceeded), toolCallIDToToolResult["call-1"].GetError().GetCode())
}

func TestTools_TitleIsStrippedFromTheRequest(t *testing.T) {
	_, endpoint := newTestToolTarget(t)
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.ToolTargets = map[string]string{healthService: endpoint}
	})
	agent := createTestAgent(t, service, healthCheckGrant)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	toolbox, err := service.newToolbox(ctx, agent)
	require.NoError(t, err)
	methodTool := toolbox.toolNameToMethodTool[healthCheckTool]
	require.NotNil(t, methodTool)

	toolCall := newToolCall("call-1", healthCheckTool, map[string]any{"tool_call_title": "Check", "service": "library"})
	request, err := buildToolCallMessage(methodTool.schemaBuilder, methodTool.method.Input(), toolCall)
	require.NoError(t, err)
	require.Equal(t, "library", request.ProtoReflect().Get(request.ProtoReflect().Descriptor().Fields().ByName("service")).String())
	require.Empty(t, request.ProtoReflect().GetUnknown())
}

func TestTools_RequestIDsDeriveFromTheCall(t *testing.T) {
	// The replica's own AgentService serves as the tool target: CreateDefinition carries a request id.
	const createDefinitionMethod = "toolSets/malonaz.ai.agent.agent_service.v1.AgentService/tools/CreateDefinition"
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.MaxConcurrentTurns = 0
		opts.ToolTargets = map[string]string{"malonaz.ai.agent.agent_service.v1.AgentService": opts.AdvertisedAddress}
	})
	agent := createTestAgent(t, service, createDefinitionMethod)
	userRn, err := agentpb.ParseUserRn(userOf(t, agent))
	require.NoError(t, err)
	organization := userRn.OrganizationRn().String()
	toolbox, err := service.newToolbox(context.Background(), agent)
	require.NoError(t, err)
	tool := findTool(toolbox.tools, "AgentService_CreateDefinition")
	require.NotNil(t, tool)
	require.NotContains(t, tool.GetJsonSchema().GetProperties(), "request_id")

	toolCall := newToolCall("call-1", "AgentService_CreateDefinition", map[string]any{
		"tool_call_title": "Define",
		"parent":          organization,
		"definition":      map[string]any{"title": "defined", "spec": map[string]any{"model": testModel}},
		"request_id":      "made-up",
	})
	// Run again, as after a crash: the same request id creates the definition once.
	for range 2 {
		require.Nil(t, toolbox.call(context.Background(), toolCall).GetError())
	}
	listDefinitionsRequest := &agentservicepb.ListDefinitionsRequest{Parent: organization}
	listDefinitionsResponse, err := service.ListDefinitions(context.Background(), listDefinitionsRequest)
	require.NoError(t, err)
	require.Len(t, listDefinitionsResponse.Definitions, 1)
}

func TestTools_ExcludedFieldsAreNoToolFields(t *testing.T) {
	// Exec's request id derives from the call and its workspace is set by the tool's target: the model generates neither.
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.MaxConcurrentTurns = 0
		opts.ToolTargets = map[string]string{workspaceService: newTestWorkspaceTarget(t)}
	})
	agent := createTestAgent(t, service, "toolSets/"+workspaceService+"/tools/Exec")
	toolbox, err := service.newToolbox(context.Background(), agent)
	require.NoError(t, err)
	tool := findTool(toolbox.tools, "WorkspaceGatewayService_Exec")
	require.NotNil(t, tool)
	properties := slices.Sorted(maps.Keys(tool.GetJsonSchema().GetProperties()))
	require.Equal(t, []string{"command", "response_read_mask", "run_in_background", "timeout_seconds", "tool_call_title", "working_directory"}, properties)

	// A workspace the model makes up anyway is dropped.
	methodTool := toolbox.toolNameToMethodTool["WorkspaceGatewayService_Exec"]
	require.NotNil(t, methodTool)
	toolCall := newToolCall("call-1", "WorkspaceGatewayService_Exec", map[string]any{
		"tool_call_title": "List",
		"command":         "ls",
		"name":            "organizations/other/users/other/workspaces/other",
	})
	request, err := buildToolCallMessage(methodTool.schemaBuilder, methodTool.method.Input(), toolCall)
	require.NoError(t, err)
	requestBytes, err := proto.Marshal(request)
	require.NoError(t, err)
	execRequest := &workspacegatewayservicepb.ExecRequest{}
	require.NoError(t, proto.Unmarshal(requestBytes, execRequest))
	grpcrequire.Equal(t, &workspacegatewayservicepb.ExecRequest{Command: "ls"}, execRequest)
}

func TestTools_ResponsesArePrunedToTheReadMask(t *testing.T) {
	// The replica's own AgentService serves as the tool target, behind the field mask middleware.
	const listDefinitionsMethod = "toolSets/malonaz.ai.agent.agent_service.v1.AgentService/tools/ListDefinitions"
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.MaxConcurrentTurns = 0
		opts.ToolTargets = map[string]string{"malonaz.ai.agent.agent_service.v1.AgentService": opts.AdvertisedAddress}
	})
	agent := createTestAgent(t, service, listDefinitionsMethod)
	userRn, err := agentpb.ParseUserRn(userOf(t, agent))
	require.NoError(t, err)
	organization := userRn.OrganizationRn().String()
	createDefinitionRequest := &agentservicepb.CreateDefinitionRequest{
		Parent:     organization,
		Definition: &agentpb.Definition{Title: "masked", Spec: &agentpb.AgentSpec{Instructions: "You list.", Model: testModel}},
	}
	definition, err := service.CreateDefinition(context.Background(), createDefinitionRequest)
	require.NoError(t, err)
	toolbox, err := service.newToolbox(context.Background(), agent)
	require.NoError(t, err)
	tool := findTool(toolbox.tools, "AgentService_ListDefinitions")
	require.NotNil(t, tool)
	require.Contains(t, tool.GetJsonSchema().GetRequired(), "response_read_mask")

	toolCall := newToolCall("call-1", "AgentService_ListDefinitions", map[string]any{
		"tool_call_title":    "List definitions",
		"parent":             organization,
		"response_read_mask": "name",
	})
	toolResult := toolbox.call(context.Background(), toolCall)
	require.Nil(t, toolResult.GetError())
	expected := map[string]any{"definitions": []any{map[string]any{"name": definition.Name}}}
	require.Equal(t, expected, toolResult.GetStructuredContent().AsInterface())

	// A path the response does not have is refused, for the model to fix.
	toolCall = newToolCall("call-2", "AgentService_ListDefinitions", map[string]any{
		"tool_call_title":    "List definitions",
		"parent":             organization,
		"response_read_mask": "missing",
	})
	require.Equal(t, int32(codes.InvalidArgument), toolbox.call(context.Background(), toolCall).GetError().GetCode())
}

func TestTools_OversizedResponsesAreRefused(t *testing.T) {
	_, err := responseContent(wrapperspb.String(strings.Repeat("a", maxToolResponseBytes)))
	require.True(t, status.HasCode(err, codes.ResourceExhausted), err)

	content, err := responseContent(wrapperspb.String("small"))
	require.NoError(t, err)
	require.Equal(t, "small", content.GetStringValue())
}

func TestResponseToolResult_Multimodal(t *testing.T) {
	// Build a dynamic response descriptor mimicking a screenshot RPC:
	//   message ScreenshotResponse {
	//     string url = 1;
	//     int32 width = 2;
	//     malonaz.ai.v1.Image screenshot = 3;
	//     repeated malonaz.ai.v1.Image thumbnails = 4;
	//     malonaz.ai.v1.ToolResultContent extra = 5;
	//   }
	imageFile := (&aipb.Image{}).ProtoReflect().Descriptor().ParentFile()
	toolFile := (&aipb.ToolResultContent{}).ProtoReflect().Descriptor().ParentFile()
	fileProto := &descriptorpb.FileDescriptorProto{
		Syntax:     proto.String("proto3"),
		Name:       proto.String("test/screenshot.proto"),
		Package:    proto.String("test"),
		Dependency: []string{imageFile.Path(), toolFile.Path()},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("ScreenshotResponse"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("url"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
				{Name: proto.String("width"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()},
				{Name: proto.String("screenshot"), Number: proto.Int32(3), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".malonaz.ai.v1.Image")},
				{Name: proto.String("thumbnails"), Number: proto.Int32(4), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".malonaz.ai.v1.Image")},
				{Name: proto.String("extra"), Number: proto.Int32(5), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".malonaz.ai.v1.ToolResultContent")},
			},
		}},
	}
	files := &protoregistry.Files{}
	require.NoError(t, files.RegisterFile(imageFile))
	require.NoError(t, files.RegisterFile(toolFile))
	fileDescriptor, err := protodesc.NewFile(fileProto, files)
	require.NoError(t, err)
	responseDescriptor := fileDescriptor.Messages().ByName("ScreenshotResponse")
	toolCall := &aipb.ToolCall{Id: "call-shot", Name: "Browser_Screenshot"}

	toDynamicMessage := func(message proto.Message) *dynamicpb.Message {
		raw, err := proto.Marshal(message)
		require.NoError(t, err)
		dynamicMessage := dynamicpb.NewMessage(message.ProtoReflect().Descriptor())
		require.NoError(t, proto.Unmarshal(raw, dynamicMessage))
		return dynamicMessage
	}

	t.Run("extracts metadata text and large PNG bypassing 128 KiB JSON cap", func(t *testing.T) {
		largePNG := bytes.Repeat([]byte{0x89, 'P', 'N', 'G'}, 64<<10) // 256 KiB > maxToolResponseBytes
		thumbnail := []byte("thumb-webp")

		response := dynamicpb.NewMessage(responseDescriptor)
		response.Set(responseDescriptor.Fields().ByName("url"), protoreflect.ValueOfString("https://app.local/home"))
		response.Set(responseDescriptor.Fields().ByName("width"), protoreflect.ValueOfInt32(1280))
		response.Set(responseDescriptor.Fields().ByName("screenshot"), protoreflect.ValueOfMessage(toDynamicMessage(ai.NewImageFromData(largePNG, "image/png"))))
		thumbnails := response.Mutable(responseDescriptor.Fields().ByName("thumbnails")).List()
		thumbnails.Append(protoreflect.ValueOfMessage(toDynamicMessage(ai.NewImageFromData(thumbnail, "image/webp"))))

		toolResult, err := responseToolResult(toolCall, response)
		require.NoError(t, err)
		expected := ai.NewContentBlocksToolResult(
			"Browser_Screenshot", "call-shot",
			ai.NewToolResultTextBlock(`{"url":"https://app.local/home","width":1280}`),
			ai.NewToolResultImageBlock(ai.NewImageFromData(largePNG, "image/png")),
			ai.NewToolResultImageBlock(ai.NewImageFromData(thumbnail, "image/webp")),
		)
		grpcrequire.Equal(t, expected, toolResult)
	})

	t.Run("image-only response emits no empty metadata text block", func(t *testing.T) {
		pngBytes := []byte("\x89PNG\r\n\x1a\nonly")
		response := dynamicpb.NewMessage(responseDescriptor)
		response.Set(responseDescriptor.Fields().ByName("screenshot"), protoreflect.ValueOfMessage(toDynamicMessage(ai.NewImageFromData(pngBytes, "image/png"))))

		toolResult, err := responseToolResult(toolCall, response)
		require.NoError(t, err)
		expected := ai.NewContentBlocksToolResult(
			"Browser_Screenshot", "call-shot",
			ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/png")),
		)
		grpcrequire.Equal(t, expected, toolResult)
	})

	t.Run("populated-but-empty ToolResultContent falls back to structured content", func(t *testing.T) {
		responseWithMetadata := dynamicpb.NewMessage(responseDescriptor)
		responseWithMetadata.Set(responseDescriptor.Fields().ByName("url"), protoreflect.ValueOfString("https://app.local/home"))
		responseWithMetadata.Set(responseDescriptor.Fields().ByName("extra"), protoreflect.ValueOfMessage(toDynamicMessage(&aipb.ToolResultContent{})))

		toolResult, err := responseToolResult(toolCall, responseWithMetadata)
		require.NoError(t, err)
		expectedValue, err := structpb.NewValue(map[string]any{
			"url":   "https://app.local/home",
			"extra": map[string]any{},
		})
		require.NoError(t, err)
		grpcrequire.Equal(t, ai.NewStructuredToolResult("Browser_Screenshot", "call-shot", expectedValue), toolResult)

		// Even when empty ToolResultContent is the only populated field, it does not fail with "at least 1 block".
		responseOnlyEmpty := dynamicpb.NewMessage(responseDescriptor)
		responseOnlyEmpty.Set(responseDescriptor.Fields().ByName("extra"), protoreflect.ValueOfMessage(toDynamicMessage(&aipb.ToolResultContent{})))

		toolResult, err = responseToolResult(toolCall, responseOnlyEmpty)
		require.NoError(t, err)
		expectedOnlyEmpty, err := structpb.NewValue(map[string]any{"extra": map[string]any{}})
		require.NoError(t, err)
		grpcrequire.Equal(t, ai.NewStructuredToolResult("Browser_Screenshot", "call-shot", expectedOnlyEmpty), toolResult)
	})

	t.Run("direct malonaz.ai.v1.ToolResult response passes through validated and enforces response byte cap", func(t *testing.T) {
		pngBytes := []byte("\x89PNG\r\n\x1a\ndirect")
		direct := ai.NewContentBlocksToolResult(
			"", "",
			ai.NewToolResultTextBlock("rendered"),
			ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/png")),
		)
		toolResult, err := responseToolResult(toolCall, direct)
		require.NoError(t, err)
		expected := ai.NewContentBlocksToolResult(
			"Browser_Screenshot", "call-shot",
			ai.NewToolResultTextBlock("rendered"),
			ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/png")),
		)
		grpcrequire.Equal(t, expected, toolResult)

		// Direct ToolResult_Content within cap succeeds, over cap fails with ResourceExhausted.
		validContent := ai.NewToolResult("", "", strings.Repeat("a", maxToolResponseBytes))
		toolResult, err = responseToolResult(toolCall, validContent)
		require.NoError(t, err)
		grpcrequire.Equal(t, ai.NewToolResult("Browser_Screenshot", "call-shot", strings.Repeat("a", maxToolResponseBytes)), toolResult)

		oversizedContent := ai.NewToolResult("", "", strings.Repeat("a", maxToolResponseBytes+1))
		_, err = responseToolResult(toolCall, oversizedContent)
		require.True(t, status.HasCode(err, codes.ResourceExhausted), "error: %v", err)

		// Direct ToolResult_StructuredContent over cap fails with ResourceExhausted.
		oversizedStructuredValue, err := structpb.NewValue(map[string]any{"data": strings.Repeat("b", maxToolResponseBytes)})
		require.NoError(t, err)
		_, err = responseToolResult(toolCall, ai.NewStructuredToolResult("", "", oversizedStructuredValue))
		require.True(t, status.HasCode(err, codes.ResourceExhausted), "error: %v", err)

		// Direct ToolResult_Error over cap fails with ResourceExhausted.
		oversizedError := ai.NewErrorToolResult("", "", status.Errorf(codes.Internal, "%s", strings.Repeat("e", maxToolResponseBytes)).Err())
		_, err = responseToolResult(toolCall, oversizedError)
		require.True(t, status.HasCode(err, codes.ResourceExhausted), "error: %v", err)
	})

	t.Run("enforces image byte, count, metadata, URL, and MIME caps", func(t *testing.T) {
		// Single image over 5 MiB.
		oversizedSingle := dynamicpb.NewMessage(responseDescriptor)
		oversizedSingle.Set(responseDescriptor.Fields().ByName("screenshot"), protoreflect.ValueOfMessage(toDynamicMessage(
			ai.NewImageFromData(bytes.Repeat([]byte{1}, ai.MaxToolResultImageBytes+1), "image/png"),
		)))
		_, err := responseToolResult(toolCall, oversizedSingle)
		require.True(t, status.HasCode(err, codes.ResourceExhausted), "error: %v", err)

		// Three 4 MiB images totaling 12 MiB > 10 MiB aggregate cap.
		oversizedTotal := dynamicpb.NewMessage(responseDescriptor)
		thumbs := oversizedTotal.Mutable(responseDescriptor.Fields().ByName("thumbnails")).List()
		for i := range 3 {
			thumbs.Append(protoreflect.ValueOfMessage(toDynamicMessage(
				ai.NewImageFromData(bytes.Repeat([]byte{byte(i + 1)}, 4<<20), "image/png"),
			)))
		}
		_, err = responseToolResult(toolCall, oversizedTotal)
		require.True(t, status.HasCode(err, codes.ResourceExhausted), "error: %v", err)

		// Unsupported MIME type.
		badMIME := dynamicpb.NewMessage(responseDescriptor)
		badMIME.Set(responseDescriptor.Fields().ByName("screenshot"), protoreflect.ValueOfMessage(toDynamicMessage(
			ai.NewImageFromData([]byte("bmp"), "image/bmp"),
		)))
		_, err = responseToolResult(toolCall, badMIME)
		require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)

		// Disallowed data: URL.
		dataURL := dynamicpb.NewMessage(responseDescriptor)
		dataURL.Set(responseDescriptor.Fields().ByName("screenshot"), protoreflect.ValueOfMessage(toDynamicMessage(
			ai.NewImageFromURL("data:image/png;base64,iVBORw0KGgo="),
		)))
		_, err = responseToolResult(toolCall, dataURL)
		require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)

		// Oversized https:// URL.
		oversizedURL := dynamicpb.NewMessage(responseDescriptor)
		oversizedURL.Set(responseDescriptor.Fields().ByName("screenshot"), protoreflect.ValueOfMessage(toDynamicMessage(
			ai.NewImageFromURL("https://example.com/"+strings.Repeat("a", ai.MaxToolResultImageURLBytes)),
		)))
		_, err = responseToolResult(toolCall, oversizedURL)
		require.True(t, status.HasCode(err, codes.ResourceExhausted), "error: %v", err)

		// Remaining metadata over 128 KiB cap.
		oversizedMeta := dynamicpb.NewMessage(responseDescriptor)
		oversizedMeta.Set(responseDescriptor.Fields().ByName("url"), protoreflect.ValueOfString(strings.Repeat("x", maxToolResponseBytes)))
		oversizedMeta.Set(responseDescriptor.Fields().ByName("screenshot"), protoreflect.ValueOfMessage(toDynamicMessage(
			ai.NewImageFromData([]byte("png"), "image/png"),
		)))
		_, err = responseToolResult(toolCall, oversizedMeta)
		require.True(t, status.HasCode(err, codes.ResourceExhausted), "error: %v", err)
	})
}
