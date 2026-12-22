package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/structpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	jsonpb "github.com/malonaz/core/genproto/json/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/ai/ai_service/provider/mock"
	aitool "github.com/malonaz/core/go/ai/tool"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
)

const (
	toolSetName       = "TestSet"
	discoveryToolName = "TestSet_Discover"

	// The provider-visible tool list: the discovery tool and the
	// pre-discovered tool. It must remain identical across every generation
	// turn to preserve the provider prompt cache.
	expectedProviderTools = discoveryToolName + ",ToolA"
)

// newTool returns a message-generation tool belonging to the test tool set.
func newTool(name string, preDiscovered bool) *aipb.Tool {
	annotations := map[string]string{
		aipb.Annotations.ToolType.Key:         aitool.ToolTypeGenerateMessage,
		aipb.Annotations.ProtoMessage.Key:     "malonaz.ai.v1.Tool",
		aipb.Annotations.ToolSetName.Key:      toolSetName,
		aipb.Annotations.DiscoverableTool.Key: aip.LabelValueTrue,
	}
	if preDiscovered {
		annotations[aipb.Annotations.DiscoverableTool.Key] = aip.LabelValueFalse
		annotations[aipb.Annotations.PreDiscoveredTool.Key] = aip.LabelValueTrue
	}
	return &aipb.Tool{
		Name:        name,
		Description: "Test tool " + name,
		JsonSchema:  &jsonpb.Schema{Type: "object"},
		Annotations: annotations,
	}
}

// newToolSet returns a tool set with ToolA pre-discovered and ToolB & ToolC
// discoverable.
func newToolSet() *aipb.ToolSet {
	toolA := newTool("ToolA", true)
	toolB := newTool("ToolB", false)
	toolC := newTool("ToolC", false)
	createDiscoveryToolRequest := &aitool.CreateDiscoveryToolRequest{
		Name:        discoveryToolName,
		Description: "Discover test tools",
		Tools:       []*aipb.Tool{toolB, toolC},
	}
	discoveryTool := aitool.CreateDiscoveryTool(createDiscoveryToolRequest)
	aip.SetAnnotation(discoveryTool, aipb.Annotations.ToolSetName.Key, toolSetName)
	return &aipb.ToolSet{
		Name:          toolSetName,
		DiscoveryTool: discoveryTool,
		Tools:         []*aipb.Tool{toolA, toolB, toolC},
	}
}

// newScriptedUserMessage returns a user message carrying the mock provider
// script: one assistant message replayed per generation turn.
func newScriptedUserMessage(t *testing.T, scriptedMessages ...*aipb.Message) *aipb.Message {
	t.Helper()
	script, err := mock.Script(scriptedMessages...)
	require.NoError(t, err)
	return &aipb.Message{
		Role:        aipb.Role_ROLE_USER,
		Blocks:      []*aipb.Block{{Content: &aipb.Block_Text{Text: "scripted turn"}}},
		Annotations: map[string]string{aipb.Annotations.Script.Key: script},
	}
}

func newAssistantText(text string) *aipb.Message {
	return &aipb.Message{
		Role:   aipb.Role_ROLE_ASSISTANT,
		Blocks: []*aipb.Block{{Content: &aipb.Block_Text{Text: text}}},
	}
}

func newAssistantToolCall(t *testing.T, id, name string, arguments map[string]any) *aipb.Message {
	t.Helper()
	argumentsStruct, err := structpb.NewStruct(arguments)
	require.NoError(t, err)
	return &aipb.Message{
		Role: aipb.Role_ROLE_ASSISTANT,
		Blocks: []*aipb.Block{{
			Content: &aipb.Block_ToolCall{ToolCall: &aipb.ToolCall{Id: id, Name: name, Arguments: argumentsStruct}},
		}},
	}
}

func newToolResultMessage(toolResult *aipb.ToolResult) *aipb.Message {
	return &aipb.Message{
		Role:   aipb.Role_ROLE_TOOL,
		Blocks: []*aipb.Block{{Content: &aipb.Block_ToolResult{ToolResult: toolResult}}},
	}
}

func generate(t *testing.T, parent string, toolSet *aipb.ToolSet, messages ...*aipb.Message) (*aiservicepb.GenerateMessageResponse, error) {
	t.Helper()
	generateMessageRequest := &aiservicepb.GenerateMessageRequest{
		Parent:   parent,
		Model:    mockModel,
		Messages: messages,
		ToolSets: []*aipb.ToolSet{toolSet},
	}
	return aiServiceClient.GenerateMessage(ctx, generateMessageRequest)
}

func TestGenerateMessageProviderToolListIsStatic(t *testing.T) {
	t.Parallel()
	parent := newChatParent()
	userMessage := newScriptedUserMessage(t, newAssistantText(mock.ToolsPlaceholder))

	generateMessageResponse, err := generate(t, parent, newToolSet(), userMessage)
	require.NoError(t, err)
	require.Equal(t, expectedProviderTools, generateMessageResponse.GetGeneratedMessage().GetBlocks()[0].GetText())
	require.Equal(t, aiservicepb.StopReason_STOP_REASON_END_TURN, generateMessageResponse.GetStopReason())
	require.InDelta(t, 0.00012, generateMessageResponse.GetGeneratedMessage().GetPrice(), 1e-9)
}

func TestGenerateMessageDiscoveryReturnsToolSchemas(t *testing.T) {
	t.Parallel()
	parent := newChatParent()
	userMessage := newScriptedUserMessage(t,
		newAssistantToolCall(t, "call-1", discoveryToolName, map[string]any{"tools": []any{"ToolB"}}),
		newAssistantText(mock.ToolsPlaceholder),
	)

	// Turn 1: the model discovers ToolB; the server resolves the discovery and
	// returns the tool's schema as the tool call result.
	generateMessageResponse, err := generate(t, parent, newToolSet(), userMessage)
	require.NoError(t, err)
	require.Equal(t, aiservicepb.StopReason_STOP_REASON_TOOL_CALL, generateMessageResponse.GetStopReason())
	toolCall := generateMessageResponse.GetGeneratedMessage().GetBlocks()[0].GetToolCall()
	require.NotNil(t, toolCall)
	toolResult := toolCall.GetResult()
	require.NotNil(t, toolResult)

	discovery := &aipb.ToolCallDiscovery{}
	require.NoError(t, pbutil.UnmarshalFromStruct(discovery, toolResult.GetStructuredContent().GetStructValue()))
	require.Equal(t, toolSetName, discovery.GetToolSetName())
	require.Equal(t, []string{"ToolB"}, discovery.GetToolNames())
	require.Len(t, discovery.GetTools(), 1)
	require.Equal(t, "ToolB", discovery.GetTools()[0].GetName())
	require.NotNil(t, discovery.GetTools()[0].GetJsonSchema())

	// Turn 2: the provider-visible tool list is unchanged by the discovery,
	// preserving the prompt cache.
	generateMessageResponse, err = generate(t, parent, newToolSet(), newToolResultMessage(toolResult))
	require.NoError(t, err)
	require.Equal(t, expectedProviderTools, generateMessageResponse.GetGeneratedMessage().GetBlocks()[0].GetText())
}

func TestGenerateMessageDirectCallToDiscoveredTool(t *testing.T) {
	t.Parallel()
	parent := newChatParent()
	userMessage := newScriptedUserMessage(t,
		newAssistantToolCall(t, "call-1", discoveryToolName, map[string]any{"tools": []any{"ToolB"}}),
		newAssistantToolCall(t, "call-2", "ToolB", map[string]any{"foo": "bar"}),
	)

	// Turn 1: discover ToolB.
	generateMessageResponse, err := generate(t, parent, newToolSet(), userMessage)
	require.NoError(t, err)
	toolResult := generateMessageResponse.GetGeneratedMessage().GetBlocks()[0].GetToolCall().GetResult()
	require.NotNil(t, toolResult)

	// Turn 2: the discovered tool is called directly by name; the call
	// inherits the tool's annotations and is not rejected.
	generateMessageResponse, err = generate(t, parent, newToolSet(), newToolResultMessage(toolResult))
	require.NoError(t, err)
	toolCall := generateMessageResponse.GetGeneratedMessage().GetBlocks()[0].GetToolCall()
	require.NotNil(t, toolCall)
	require.Equal(t, "call-2", toolCall.GetId())
	require.Equal(t, "ToolB", toolCall.GetName())
	require.Equal(t, "bar", toolCall.GetArguments().AsMap()["foo"])
	require.Equal(t, aitool.ToolTypeGenerateMessage, toolCall.GetAnnotations()[aipb.Annotations.ToolType.Key])
	require.Equal(t, toolSetName, toolCall.GetAnnotations()[aipb.Annotations.ToolSetName.Key])
}

func TestGenerateMessageMultimodalToolResultRoundTrip(t *testing.T) {
	t.Parallel()
	parent := newChatParent()
	userMessage := newScriptedUserMessage(t,
		newAssistantToolCall(t, "call-shot", "ToolA", map[string]any{}),
		newAssistantText("screenshot inspected"),
	)

	// Turn 1: model calls ToolA.
	generateMessageResponse, err := generate(t, parent, newToolSet(), userMessage)
	require.NoError(t, err)
	require.Equal(t, aiservicepb.StopReason_STOP_REASON_TOOL_CALL, generateMessageResponse.GetStopReason())

	// Turn 2: multimodal PNG tool result persists through Postgres and resumes generation.
	pngBytes := []byte("\x89PNG\r\n\x1a\nsat-screenshot")
	toolResult := ai.NewContentBlocksToolResult(
		"ToolA", "call-shot",
		ai.NewToolResultTextBlock("viewport 1280x720"),
		ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/png")),
	)
	generateMessageResponse, err = generate(t, parent, newToolSet(), newToolResultMessage(toolResult))
	require.NoError(t, err)
	require.Equal(t, "screenshot inspected", generateMessageResponse.GetGeneratedMessage().GetBlocks()[0].GetText())

	listMessagesRequest := &aiservicepb.ListMessagesRequest{
		Parent:  parent,
		OrderBy: "create_time asc",
	}
	listMessagesResponse, err := aiServiceClient.ListMessages(t.Context(), listMessagesRequest)
	require.NoError(t, err)
	var persistedToolResult *aipb.ToolResult
	for _, message := range listMessagesResponse.GetMessages() {
		if message.GetRole() == aipb.Role_ROLE_TOOL {
			persistedToolResult = message.GetBlocks()[0].GetToolResult()
		}
	}
	grpcrequire.Equal(t, toolResult, persistedToolResult)
}

// A tool result arriving after its call was answered leaves nothing to
// generate: the turn ends empty rather than fail, and the chat goes on.
func TestGenerateMessageLateToolResult(t *testing.T) {
	t.Parallel()
	parent := newChatParent()
	userMessage := newScriptedUserMessage(t,
		newAssistantToolCall(t, "call-late", "ToolA", map[string]any{}),
		newAssistantText("answered"),
		newAssistantText("without input"),
		newAssistantText("next answer"),
	)
	toolResultMessage := newToolResultMessage(ai.NewToolResult("ToolA", "call-late", "ok"))

	_, err := generate(t, parent, newToolSet(), userMessage)
	require.NoError(t, err)
	_, err = generate(t, parent, newToolSet(), toolResultMessage)
	require.NoError(t, err)

	// The same tool message again, as a stale tab sends it.
	generateMessageResponse, err := generate(t, parent, newToolSet(), toolResultMessage)
	require.NoError(t, err)
	generatedMessage := generateMessageResponse.GetGeneratedMessage()
	expectedGenerateMessageResponse := &aiservicepb.GenerateMessageResponse{
		GeneratedMessage: &aipb.Message{
			Name:       generatedMessage.GetName(),
			CreateTime: generatedMessage.GetCreateTime(),
			UpdateTime: generatedMessage.GetUpdateTime(),
			Etag:       generatedMessage.GetEtag(),
			Role:       aipb.Role_ROLE_ASSISTANT,
			Model:      mockModel,
			ModelUsage: &aipb.ModelUsage{Model: mockModel},
		},
		StopReason: aiservicepb.StopReason_STOP_REASON_END_TURN,
	}
	grpcrequire.Equal(t, expectedGenerateMessageResponse, generateMessageResponse)

	// A request with no input still generates from a history ending on an assistant message.
	generateMessageResponse, err = generate(t, parent, newToolSet())
	require.NoError(t, err)
	require.Equal(t, "without input", generateMessageResponse.GetGeneratedMessage().GetBlocks()[0].GetText())

	generateMessageResponse, err = generate(t, parent, newToolSet(), ai.NewUserMessage(ai.NewTextBlock("next")))
	require.NoError(t, err)
	require.Equal(t, "next answer", generateMessageResponse.GetGeneratedMessage().GetBlocks()[0].GetText())
}

func TestGenerateMessageStripsNulBytes(t *testing.T) {
	t.Parallel()
	parent := newChatParent()

	userMessage := newScriptedUserMessage(t, newAssistantText("reply\x00here"))
	userMessage.Blocks = []*aipb.Block{{Content: &aipb.Block_Text{Text: "hello\x00world"}}}
	userMessage.Annotations["note"] = "with\x00nul"

	generateMessageResponse, err := generate(t, parent, newToolSet(), userMessage)
	require.NoError(t, err)
	generatedMessage := generateMessageResponse.GetGeneratedMessage()
	expectedGeneratedMessage := &aipb.Message{
		Name:       generatedMessage.GetName(),
		CreateTime: generatedMessage.GetCreateTime(),
		UpdateTime: generatedMessage.GetUpdateTime(),
		Etag:       generatedMessage.GetEtag(),
		Role:       aipb.Role_ROLE_ASSISTANT,
		Blocks:     []*aipb.Block{{Content: &aipb.Block_Text{Text: "replyhere"}}},
		Model:      mockModel,
		ModelUsage: generatedMessage.GetModelUsage(),
		Price:      generatedMessage.GetPrice(),
	}
	grpcrequire.Equal(t, expectedGeneratedMessage, generatedMessage)

	listMessagesRequest := &aiservicepb.ListMessagesRequest{
		Parent:  parent,
		OrderBy: "create_time asc",
	}
	listMessagesResponse, err := aiServiceClient.ListMessages(t.Context(), listMessagesRequest)
	require.NoError(t, err)
	require.Len(t, listMessagesResponse.GetMessages(), 2)
	persistedUserMessage := listMessagesResponse.GetMessages()[0]
	expectedUserMessage := &aipb.Message{
		Name:       persistedUserMessage.GetName(),
		CreateTime: persistedUserMessage.GetCreateTime(),
		UpdateTime: persistedUserMessage.GetUpdateTime(),
		Etag:       persistedUserMessage.GetEtag(),
		Role:       aipb.Role_ROLE_USER,
		Blocks:     []*aipb.Block{{Content: &aipb.Block_Text{Text: "helloworld"}}},
		Annotations: map[string]string{
			aipb.Annotations.Script.Key: userMessage.GetAnnotations()[aipb.Annotations.Script.Key],
			"note":                      "withnul",
		},
	}
	grpcrequire.Equal(t, expectedUserMessage, persistedUserMessage)

	// Direct UpdateMessage and CreateMessage reject NUL bytes with InvalidArgument.
	persistedUserMessage.Blocks = []*aipb.Block{{Content: &aipb.Block_Text{Text: "updated\x00text"}}}
	updateMessageRequest := &aiservicepb.UpdateMessageRequest{
		Message:    persistedUserMessage,
		UpdateMask: pbfieldmask.FromPaths("blocks").Proto(),
	}
	_, err = aiServiceClient.UpdateMessage(t.Context(), updateMessageRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	createWithNulRequest := &aiservicepb.CreateMessageRequest{
		Parent: parent,
		Message: &aipb.Message{
			Role:   aipb.Role_ROLE_USER,
			Blocks: []*aipb.Block{{Content: &aipb.Block_Text{Text: "direct\x00nul"}}},
		},
	}
	_, err = aiServiceClient.CreateMessage(t.Context(), createWithNulRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	// StreamGenerateMessage re-validates after stripping so a NUL-only required field is rejected.
	_, err = generate(t, parent, newToolSet(), &aipb.Message{
		Role: aipb.Role_ROLE_USER,
		Blocks: []*aipb.Block{{
			Content: &aipb.Block_Document{
				Document: &aipb.Document{
					Source:    &aipb.Document_Data{Data: []byte("pdf")},
					MediaType: "\x00",
				},
			},
		}},
	})
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)
}
