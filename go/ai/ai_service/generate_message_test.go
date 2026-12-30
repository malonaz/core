package ai_service

import (
	"strings"
	"testing"
	"unicode/utf8"

	"buf.build/go/protovalidate"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/structpb"

	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	aitool "github.com/malonaz/core/go/ai/tool"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/pbutil"
)

const testToolSetName = "gateway.project.v1.ProjectGateway"

func newDiscoveryToolCall(t *testing.T, toolNames ...string) *aipb.ToolCall {
	t.Helper()
	names := make([]any, 0, len(toolNames))
	for _, toolName := range toolNames {
		names = append(names, toolName)
	}
	arguments, err := structpb.NewStruct(map[string]any{"tools": names})
	require.NoError(t, err)
	return &aipb.ToolCall{
		Id:        "call-1",
		Name:      "ProjectGateway_Discover",
		Arguments: arguments,
		Annotations: map[string]string{
			aipb.Annotations.ToolType.Key:    aitool.ToolTypeDiscovery,
			aipb.Annotations.ToolSetName.Key: testToolSetName,
		},
	}
}

func newTestToolSetIndex(toolNames ...string) map[string]map[string]*aipb.Tool {
	toolNameToTool := map[string]*aipb.Tool{}
	for _, toolName := range toolNames {
		toolNameToTool[toolName] = &aipb.Tool{Name: toolName, Description: toolName + " description"}
	}
	return map[string]map[string]*aipb.Tool{testToolSetName: toolNameToTool}
}

func discoveredToolsAnnotation(t *testing.T, toolResult *aipb.ToolResult) string {
	t.Helper()
	return toolResult.GetAnnotations()[aipb.Annotations.DiscoveredTools.Key]
}

func unmarshalDiscoveryResult(t *testing.T, toolResult *aipb.ToolResult) *aipb.ToolCallDiscovery {
	t.Helper()
	discovery := &aipb.ToolCallDiscovery{}
	require.NoError(t, pbutil.UnmarshalFromStruct(discovery, toolResult.GetStructuredContent().GetStructValue()))
	return discovery
}

func TestProcessDiscoveryToolCall(t *testing.T) {
	t.Run("discovers all requested tools", func(t *testing.T) {
		toolSetIndex := newTestToolSetIndex("A", "B", "C")
		toolNameToTool := map[string]*aipb.Tool{}
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A", "B"), toolSetIndex, toolNameToTool)
		require.Nil(t, toolResult.GetError())
		require.Equal(t, "A,B", discoveredToolsAnnotation(t, toolResult))
		require.Contains(t, toolNameToTool, "A")
		require.Contains(t, toolNameToTool, "B")
		expected := &aipb.ToolCallDiscovery{
			ToolSetName: testToolSetName,
			ToolNames:   []string{"A", "B"},
			Tools: []*aipb.Tool{
				{Name: "A", Description: "A description"},
				{Name: "B", Description: "B description"},
			},
		}
		require.Empty(t, cmp.Diff(expected, unmarshalDiscoveryResult(t, toolResult), protocmp.Transform()))
	})

	t.Run("already discovered tools return schemas without restamping annotation", func(t *testing.T) {
		// Regression: a call naming a mix of new and already-discovered tools
		// returned an error result while still registering the new tools, so the
		// model was told the call failed for tools that were in fact available.
		toolSetIndex := newTestToolSetIndex("A", "B", "C")
		toolNameToTool := map[string]*aipb.Tool{"C": toolSetIndex[testToolSetName]["C"]}
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A", "B", "C"), toolSetIndex, toolNameToTool)
		require.Nil(t, toolResult.GetError())
		require.Equal(t, "A,B", discoveredToolsAnnotation(t, toolResult))
		expected := &aipb.ToolCallDiscovery{
			ToolSetName: testToolSetName,
			ToolNames:   []string{"A", "B", "C"},
			Tools: []*aipb.Tool{
				{Name: "A", Description: "A description"},
				{Name: "B", Description: "B description"},
				{Name: "C", Description: "C description"},
			},
		}
		require.Empty(t, cmp.Diff(expected, unmarshalDiscoveryResult(t, toolResult), protocmp.Transform()))
	})

	t.Run("unknown tools are reported alongside the valid ones", func(t *testing.T) {
		toolSetIndex := newTestToolSetIndex("A", "B")
		toolNameToTool := map[string]*aipb.Tool{}
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A", "Nope"), toolSetIndex, toolNameToTool)
		require.Nil(t, toolResult.GetError())
		require.Equal(t, "A", discoveredToolsAnnotation(t, toolResult))
		expected := &aipb.ToolCallDiscovery{
			ToolSetName:      testToolSetName,
			ToolNames:        []string{"A"},
			Tools:            []*aipb.Tool{{Name: "A", Description: "A description"}},
			UnknownToolNames: []string{"Nope"},
		}
		require.Empty(t, cmp.Diff(expected, unmarshalDiscoveryResult(t, toolResult), protocmp.Transform()))
	})

	t.Run("duplicate names within one call are collapsed", func(t *testing.T) {
		toolSetIndex := newTestToolSetIndex("A")
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A", "A"), toolSetIndex, map[string]*aipb.Tool{})
		require.Nil(t, toolResult.GetError())
		require.Equal(t, "A", discoveredToolsAnnotation(t, toolResult))
		expected := &aipb.ToolCallDiscovery{
			ToolSetName: testToolSetName,
			ToolNames:   []string{"A"},
			Tools:       []*aipb.Tool{{Name: "A", Description: "A description"}},
		}
		require.Empty(t, cmp.Diff(expected, unmarshalDiscoveryResult(t, toolResult), protocmp.Transform()))
	})

	t.Run("errors only when nothing resolves", func(t *testing.T) {
		toolSetIndex := newTestToolSetIndex("A")
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "Nope"), toolSetIndex, map[string]*aipb.Tool{})
		require.NotNil(t, toolResult.GetError())
	})

	t.Run("errors on unknown tool set", func(t *testing.T) {
		toolCall := newDiscoveryToolCall(t, "A")
		toolCall.Annotations[aipb.Annotations.ToolSetName.Key] = "other.ToolSet"
		toolResult := processDiscoveryToolCall(toolCall, newTestToolSetIndex("A"), map[string]*aipb.Tool{})
		require.NotNil(t, toolResult.GetError())
	})

	t.Run("rediscovering already known tools returns schemas without stamping annotation", func(t *testing.T) {
		// Regression: re-discovering only already-known tools stamped an
		// empty discovered-tools annotation, whose replay ("" is not a tool)
		// poisoned the chat for the rest of its life, and omitting schemas left
		// the model looping on empty results.
		toolSetIndex := newTestToolSetIndex("A")
		toolNameToTool := map[string]*aipb.Tool{"A": toolSetIndex[testToolSetName]["A"]}
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A"), toolSetIndex, toolNameToTool)
		require.Nil(t, toolResult.GetError())
		_, ok := toolResult.GetAnnotations()[aipb.Annotations.DiscoveredTools.Key]
		require.False(t, ok)
		expected := &aipb.ToolCallDiscovery{
			ToolSetName: testToolSetName,
			ToolNames:   []string{"A"},
			Tools:       []*aipb.Tool{{Name: "A", Description: "A description"}},
		}
		require.Empty(t, cmp.Diff(expected, unmarshalDiscoveryResult(t, toolResult), protocmp.Transform()))
	})
}

// fakeStream captures responses forwarded by generateMessageWrapper.Send.
type fakeStream struct {
	pb.AiService_StreamGenerateMessageServer
	responses []*pb.StreamGenerateMessageResponse
}

func (f *fakeStream) Send(response *pb.StreamGenerateMessageResponse) error {
	f.responses = append(f.responses, response)
	return nil
}

func TestGenerateMessageWrapperSend(t *testing.T) {
	t.Run("direct call to a discovered tool succeeds", func(t *testing.T) {
		// Discovered tools are called directly by name: the wrapper copies the
		// tool's annotations onto the call and must not reject it.
		discoveredTool := &aipb.Tool{
			Name: "A",
			Annotations: map[string]string{
				aipb.Annotations.DiscoverableTool.Key: "true",
				aipb.Annotations.ToolSetName.Key:      testToolSetName,
			},
		}
		stream := &fakeStream{}
		wrapper := &generateMessageWrapper{
			AiService_StreamGenerateMessageServer: stream,
			messageAccumulator:                    ai.NewMessageAccumulator(),
			toolNameToTool:                        map[string]*aipb.Tool{"A": discoveredTool},
			toolCallIDToToolCall:                  map[string]*aipb.ToolCall{},
		}
		toolCall := &aipb.ToolCall{Id: "call-1", Name: "A"}
		response := &pb.StreamGenerateMessageResponse{
			Content: &pb.StreamGenerateMessageResponse_Block{Block: ai.NewToolCallBlock(toolCall)},
		}
		require.NoError(t, wrapper.Send(response))
		require.Len(t, stream.responses, 1)
		sentToolCall := stream.responses[0].GetBlock().GetToolCall()
		require.Equal(t, "A", sentToolCall.GetName())
		require.Equal(t, "true", sentToolCall.GetAnnotations()[aipb.Annotations.DiscoverableTool.Key])
	})

	t.Run("execute_tool call to a discovered tool is unwrapped", func(t *testing.T) {
		discoveredTool := &aipb.Tool{
			Name: "A",
			Annotations: map[string]string{
				aipb.Annotations.DiscoverableTool.Key: "true",
				aipb.Annotations.ToolSetName.Key:      testToolSetName,
			},
		}
		stream := &fakeStream{}
		wrapper := &generateMessageWrapper{
			AiService_StreamGenerateMessageServer: stream,
			messageAccumulator:                    ai.NewMessageAccumulator(),
			toolNameToTool:                        map[string]*aipb.Tool{"A": discoveredTool},
			toolCallIDToToolCall:                  map[string]*aipb.ToolCall{},
			useExecuteTool:                        true,
		}
		wrappedArguments, err := structpb.NewStruct(map[string]any{
			"name":      "A",
			"arguments": map[string]any{"x": 1},
		})
		require.NoError(t, err)
		toolCall := &aipb.ToolCall{Id: "call-1", Name: aitool.ExecuteToolName, Arguments: wrappedArguments}
		response := &pb.StreamGenerateMessageResponse{
			Content: &pb.StreamGenerateMessageResponse_Block{Block: ai.NewToolCallBlock(toolCall)},
		}
		require.NoError(t, wrapper.Send(response))
		require.Len(t, stream.responses, 1)
		expectedArguments, err := structpb.NewStruct(map[string]any{"x": 1})
		require.NoError(t, err)
		expected := &aipb.ToolCall{
			Id:        "call-1",
			Name:      "A",
			Arguments: expectedArguments,
			Annotations: map[string]string{
				aipb.Annotations.DiscoverableTool.Key: "true",
				aipb.Annotations.ToolSetName.Key:      testToolSetName,
			},
		}
		require.Empty(t, cmp.Diff(expected, stream.responses[0].GetBlock().GetToolCall(), protocmp.Transform()))
	})

	t.Run("unknown tool is answered in-stream with an error result", func(t *testing.T) {
		stream := &fakeStream{}
		wrapper := &generateMessageWrapper{
			AiService_StreamGenerateMessageServer: stream,
			messageAccumulator:                    ai.NewMessageAccumulator(),
			toolNameToTool:                        map[string]*aipb.Tool{},
			toolCallIDToToolCall:                  map[string]*aipb.ToolCall{},
		}
		partialToolCall := &aipb.ToolCall{Id: "call-1", Name: "Nope", Partial: true}
		require.NoError(t, wrapper.Send(&pb.StreamGenerateMessageResponse{
			Content: &pb.StreamGenerateMessageResponse_Block{Block: &aipb.Block{Content: &aipb.Block_PartialToolCall{PartialToolCall: partialToolCall}}},
		}))
		toolCall := &aipb.ToolCall{Id: "call-1", Name: "Nope"}
		require.NoError(t, wrapper.Send(&pb.StreamGenerateMessageResponse{
			Content: &pb.StreamGenerateMessageResponse_Block{Block: ai.NewToolCallBlock(toolCall)},
		}))
		require.Len(t, stream.responses, 2)
		require.Nil(t, stream.responses[0].GetBlock().GetPartialToolCall().GetResult())
		result := stream.responses[1].GetBlock().GetToolCall().GetResult()
		require.Equal(t, "call-1", result.GetToolCallId())
		require.Contains(t, result.GetError().GetMessage(), `unknown tool "Nope"`)
	})
}

func newTestToolCall(toolCallID string) *aipb.ToolCall {
	return &aipb.ToolCall{Id: toolCallID, Name: "tool_" + toolCallID}
}

func newTestToolResult(toolCallID, content string) *aipb.ToolResult {
	return ai.NewToolResult("tool_"+toolCallID, toolCallID, content)
}

func newTestMissingToolResult(toolCallID string) *aipb.ToolResult {
	return ai.NewErrorToolResult("tool_"+toolCallID, toolCallID, errToolResultMissing)
}

func newTestToolCallMessage(toolCalls ...*aipb.ToolCall) *aipb.Message {
	blocks := []*aipb.Block{ai.NewThoughtBlock("thinking")}
	for _, toolCall := range toolCalls {
		blocks = append(blocks, ai.NewToolCallBlock(toolCall))
	}
	return ai.NewAssistantMessage(blocks...)
}

func newTestToolResultMessage(toolResults ...*aipb.ToolResult) *aipb.Message {
	blocks := make([]*aipb.Block, 0, len(toolResults))
	for _, toolResult := range toolResults {
		blocks = append(blocks, ai.NewToolResultBlock(toolResult))
	}
	return ai.NewToolMessage(blocks...)
}

func TestPrepareTools(t *testing.T) {
	newTestToolSet := func(allPreDiscovered bool) *aipb.ToolSet {
		preDiscoveredTool := &aipb.Tool{
			Name:        "PreTool",
			Description: "Pre-discovered tool.",
			Annotations: map[string]string{
				aipb.Annotations.PreDiscoveredTool.Key: aip.LabelValueTrue,
			},
		}
		discoverableTool := &aipb.Tool{
			Name:        "HiddenTool",
			Description: "Discoverable tool.",
		}
		if allPreDiscovered {
			discoverableTool.Annotations = map[string]string{
				aipb.Annotations.PreDiscoveredTool.Key: aip.LabelValueTrue,
			}
		}
		discoveryTool := aitool.CreateDiscoveryTool(&aitool.CreateDiscoveryToolRequest{
			Name:        "Test_Discover",
			Description: "Test service.",
			Tools:       []*aipb.Tool{discoverableTool},
		})
		return &aipb.ToolSet{
			Name:          testToolSetName,
			DiscoveryTool: discoveryTool,
			Tools:         []*aipb.Tool{preDiscoveredTool, discoverableTool},
		}
	}

	t.Run("strict_tool_names rewrites discovery tool and appends execute_tool without mutating toolSet", func(t *testing.T) {
		toolSet := newTestToolSet(false)
		originalDiscoveryTool := proto.CloneOf(toolSet.DiscoveryTool)
		request := &pb.GenerateMessageRequest{
			Tools:    []*aipb.Tool{{Name: "DirectTool"}},
			ToolSets: []*aipb.ToolSet{toolSet},
		}

		toolNameToTool, _, useExecuteTool := prepareTools(request, true)
		require.True(t, useExecuteTool)
		expectedTools := []*aipb.Tool{
			{Name: "DirectTool"},
			aitool.RewriteDiscoveryToolForExecuteTool(originalDiscoveryTool),
			toolSet.Tools[0],
			aitool.CreateExecuteTool(),
		}
		require.Empty(t, cmp.Diff(expectedTools, request.Tools, protocmp.Transform()))
		require.Empty(t, cmp.Diff(originalDiscoveryTool, toolSet.DiscoveryTool, protocmp.Transform()))
		require.Contains(t, toolNameToTool, "DirectTool")
		require.Contains(t, toolNameToTool, "Test_Discover")
		require.Contains(t, toolNameToTool, "PreTool")
		require.Contains(t, toolNameToTool, aitool.ExecuteToolName)
		require.NotContains(t, toolNameToTool, "HiddenTool")
	})

	t.Run("non-strict model keeps discovery tool unchanged and omits execute_tool", func(t *testing.T) {
		toolSet := newTestToolSet(false)
		originalDiscoveryTool := proto.CloneOf(toolSet.DiscoveryTool)
		request := &pb.GenerateMessageRequest{
			ToolSets: []*aipb.ToolSet{toolSet},
		}

		_, _, useExecuteTool := prepareTools(request, false)
		require.False(t, useExecuteTool)
		expectedTools := []*aipb.Tool{
			originalDiscoveryTool,
			toolSet.Tools[0],
		}
		require.Empty(t, cmp.Diff(expectedTools, request.Tools, protocmp.Transform()))
	})

	t.Run("strict model skips discovery tool and execute_tool when every tool is pre-discovered", func(t *testing.T) {
		toolSet := newTestToolSet(true)
		request := &pb.GenerateMessageRequest{
			ToolSets: []*aipb.ToolSet{toolSet},
		}

		_, _, useExecuteTool := prepareTools(request, true)
		require.False(t, useExecuteTool)
		require.Empty(t, cmp.Diff(toolSet.Tools, request.Tools, protocmp.Transform()))
	})
}

func TestWrapUndeclaredToolCalls(t *testing.T) {
	declaredToolNameToTool := map[string]*aipb.Tool{
		"Exec":                 {Name: "Exec"},
		"Operations_Discover":  {Name: "Operations_Discover"},
		aitool.ExecuteToolName: {Name: aitool.ExecuteToolName},
	}

	discoveredArguments, err := structpb.NewStruct(map[string]any{"name": "op-1"})
	require.NoError(t, err)
	discoveredCall := &aipb.ToolCall{
		Id:        "call-2",
		Name:      "Operations_WaitOperation",
		Arguments: discoveredArguments,
	}
	declaredCall := &aipb.ToolCall{Id: "call-1", Name: "Exec"}
	emptyNameCall := &aipb.ToolCall{Id: "call-3", Name: ""}
	alreadyWrappedCall := aitool.WrapExecuteToolCall(&aipb.ToolCall{Id: "call-4", Name: "Operations_GetOperation"})

	userMessage := ai.NewUserMessage(ai.NewTextBlock("wait for it"))
	declaredOnlyAssistant := newTestToolCallMessage(declaredCall)
	mixedAssistant := ai.NewAssistantMessage(
		&aipb.Block{Signature: "sig-1", Content: &aipb.Block_ToolCall{ToolCall: declaredCall}},
		&aipb.Block{Signature: "sig-2", Content: &aipb.Block_ToolCall{ToolCall: discoveredCall}},
		&aipb.Block{Content: &aipb.Block_ToolCall{ToolCall: emptyNameCall}},
		&aipb.Block{Content: &aipb.Block_ToolCall{ToolCall: alreadyWrappedCall}},
	)
	toolMessage := newTestToolResultMessage(ai.NewToolResult("Operations_WaitOperation", "call-2", "done"))
	history := []*aipb.Message{userMessage, declaredOnlyAssistant, mixedAssistant, toolMessage}

	historyBefore := make([]*aipb.Message, 0, len(history))
	for _, message := range history {
		historyBefore = append(historyBefore, proto.CloneOf(message))
	}

	actual := wrapUndeclaredToolCalls(history, declaredToolNameToTool)
	expectedMixedAssistant := ai.NewAssistantMessage(
		&aipb.Block{Signature: "sig-1", Content: &aipb.Block_ToolCall{ToolCall: declaredCall}},
		&aipb.Block{Signature: "sig-2", Content: &aipb.Block_ToolCall{ToolCall: aitool.WrapExecuteToolCall(discoveredCall)}},
		&aipb.Block{Content: &aipb.Block_ToolCall{ToolCall: emptyNameCall}},
		&aipb.Block{Content: &aipb.Block_ToolCall{ToolCall: alreadyWrappedCall}},
	)
	expected := []*aipb.Message{userMessage, declaredOnlyAssistant, expectedMixedAssistant, toolMessage}
	require.Empty(t, cmp.Diff(expected, actual, protocmp.Transform()))
	// Stored history is never mutated.
	require.Empty(t, cmp.Diff(historyBefore, history, protocmp.Transform()))
}

func TestWithoutPartialToolCalls(t *testing.T) {
	thoughtBlock := &aipb.Block{Signature: "signature", Content: &aipb.Block_Thought{Thought: "thinking"}}
	partialBlock := &aipb.Block{Content: &aipb.Block_PartialToolCall{PartialToolCall: &aipb.ToolCall{Id: "a", Name: "tool", Partial: true}}}
	userMessage := ai.NewUserMessage(ai.NewTextBlock("question"))
	thoughtMessage := ai.NewAssistantMessage(thoughtBlock)
	history := []*aipb.Message{
		userMessage,
		thoughtMessage,
		ai.NewAssistantMessage(thoughtBlock, ai.NewTextBlock("answer"), partialBlock),
		ai.NewAssistantMessage(thoughtBlock, partialBlock),
		userMessage,
	}

	expected := []*aipb.Message{
		userMessage,
		thoughtMessage,
		ai.NewAssistantMessage(thoughtBlock, ai.NewTextBlock("answer")),
		userMessage,
	}
	require.Empty(t, cmp.Diff(expected, withoutPartialToolCalls(history), protocmp.Transform()))
	// The stored message is left as it was.
	require.Len(t, history[2].Blocks, 3)
}

func TestWithoutForeignThoughts(t *testing.T) {
	newGeneratedMessage := func(model string) *aipb.Message {
		message := ai.NewAssistantMessage(
			&aipb.Block{Signature: "thought-signature", Content: &aipb.Block_Thought{Thought: "thinking"}},
			&aipb.Block{Signature: "text-signature", Content: &aipb.Block_Text{Text: "answer"}},
		)
		message.Model = model
		return message
	}
	userMessage := ai.NewUserMessage(ai.NewTextBlock("question"))
	ownMessage := newGeneratedMessage("providers/openai/models/gpt-6-sol")
	foreignMessage := newGeneratedMessage("providers/anthropic/models/claude-sonnet-5")
	history := []*aipb.Message{userMessage, ownMessage, foreignMessage}

	// The other provider's message loses its thought and its signatures: its text stays.
	strippedMessage := ai.NewAssistantMessage(ai.NewTextBlock("answer"))
	strippedMessage.Model = foreignMessage.Model
	expected := []*aipb.Message{userMessage, ownMessage, strippedMessage}
	actual := withoutForeignThoughts(history, "openai")
	require.Empty(t, cmp.Diff(expected, actual, protocmp.Transform()))

	// The stored message is left as it was.
	require.Len(t, foreignMessage.Blocks, 2)
	require.Equal(t, "text-signature", foreignMessage.Blocks[1].Signature)
}

func TestPairToolCalls(t *testing.T) {
	userMessage := ai.NewUserMessage(ai.NewTextBlock("hi"))
	assistantMessage := ai.NewAssistantMessage(ai.NewTextBlock("hello"))
	discoveryResult := newTestToolResult("d", "discovered")
	discoveryToolCall := newTestToolCall("d")
	discoveryToolCall.Result = discoveryResult

	for _, testCase := range []struct {
		name     string
		history  []*aipb.Message
		expected []*aipb.Message
	}{
		{
			name: "well-paired history is unchanged",
			history: []*aipb.Message{
				userMessage,
				newTestToolCallMessage(newTestToolCall("a"), newTestToolCall("b")),
				newTestToolResultMessage(newTestToolResult("a", "A"), newTestToolResult("b", "B")),
				assistantMessage,
			},
			expected: []*aipb.Message{
				userMessage,
				newTestToolCallMessage(newTestToolCall("a"), newTestToolCall("b")),
				newTestToolResultMessage(newTestToolResult("a", "A"), newTestToolResult("b", "B")),
				assistantMessage,
			},
		},
		{
			name: "trailing unanswered call is answered with an error",
			history: []*aipb.Message{
				userMessage,
				newTestToolCallMessage(newTestToolCall("a")),
			},
			expected: []*aipb.Message{
				userMessage,
				newTestToolCallMessage(newTestToolCall("a")),
				newTestToolResultMessage(newTestMissingToolResult("a")),
			},
		},
		{
			name: "unanswered call is answered in place, before later messages",
			history: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a")),
				userMessage,
			},
			expected: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a")),
				newTestToolResultMessage(newTestMissingToolResult("a")),
				userMessage,
			},
		},
		{
			name: "partially answered calls are completed in call order",
			history: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a"), newTestToolCall("b"), newTestToolCall("c")),
				newTestToolResultMessage(newTestToolResult("b", "B")),
			},
			expected: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a"), newTestToolCall("b"), newTestToolCall("c")),
				newTestToolResultMessage(newTestMissingToolResult("a"), newTestToolResult("b", "B"), newTestMissingToolResult("c")),
			},
		},
		{
			name: "results split across tool messages merge in call order",
			history: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a"), newTestToolCall("b")),
				newTestToolResultMessage(newTestToolResult("b", "B")),
				newTestToolResultMessage(newTestToolResult("a", "A")),
			},
			expected: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a"), newTestToolCall("b")),
				newTestToolResultMessage(newTestToolResult("a", "A"), newTestToolResult("b", "B")),
			},
		},
		{
			name: "unanswered server-resolved call falls back to its own result",
			history: []*aipb.Message{
				newTestToolCallMessage(discoveryToolCall),
				userMessage,
			},
			expected: []*aipb.Message{
				newTestToolCallMessage(discoveryToolCall),
				newTestToolResultMessage(discoveryResult),
				userMessage,
			},
		},
		{
			name: "duplicate results keep the first",
			history: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a")),
				newTestToolResultMessage(newTestToolResult("a", "first")),
				newTestToolResultMessage(newTestToolResult("a", "second")),
			},
			expected: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a")),
				newTestToolResultMessage(newTestToolResult("a", "first")),
			},
		},
		{
			name: "results answering no call are dropped",
			history: []*aipb.Message{
				newTestToolResultMessage(newTestToolResult("x", "X")),
				userMessage,
				newTestToolResultMessage(newTestToolResult("x", "X")),
				newTestToolCallMessage(newTestToolCall("a")),
				newTestToolResultMessage(newTestToolResult("a", "A"), newTestToolResult("x", "X")),
				assistantMessage,
				newTestToolResultMessage(newTestToolResult("a", "late")),
			},
			expected: []*aipb.Message{
				userMessage,
				newTestToolCallMessage(newTestToolCall("a")),
				newTestToolResultMessage(newTestToolResult("a", "A")),
				assistantMessage,
			},
		},
		{
			name: "answers are scoped to the turn they follow",
			history: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a")),
				newTestToolCallMessage(newTestToolCall("b")),
				newTestToolResultMessage(newTestToolResult("a", "A"), newTestToolResult("b", "B")),
			},
			expected: []*aipb.Message{
				newTestToolCallMessage(newTestToolCall("a")),
				newTestToolResultMessage(newTestMissingToolResult("a")),
				newTestToolCallMessage(newTestToolCall("b")),
				newTestToolResultMessage(newTestToolResult("b", "B")),
			},
		},
		{
			name:     "history of stray results pairs to nothing",
			history:  []*aipb.Message{newTestToolResultMessage(newTestToolResult("x", "X"))},
			expected: []*aipb.Message{},
		},
		{
			name: "multimodal tool results with image blocks survive pairing intact",
			history: []*aipb.Message{
				userMessage,
				newTestToolCallMessage(newTestToolCall("a"), newTestToolCall("b")),
				newTestToolResultMessage(
					ai.NewContentBlocksToolResult(
						"tool_b", "b",
						ai.NewToolResultTextBlock("viewport 1280x720"),
						ai.NewToolResultImageBlock(ai.NewImageFromData([]byte("\x89PNG\r\n\x1a\nshot"), "image/png")),
					),
				),
				newTestToolResultMessage(newTestToolResult("a", "A")),
			},
			expected: []*aipb.Message{
				userMessage,
				newTestToolCallMessage(newTestToolCall("a"), newTestToolCall("b")),
				newTestToolResultMessage(
					newTestToolResult("a", "A"),
					ai.NewContentBlocksToolResult(
						"tool_b", "b",
						ai.NewToolResultTextBlock("viewport 1280x720"),
						ai.NewToolResultImageBlock(ai.NewImageFromData([]byte("\x89PNG\r\n\x1a\nshot"), "image/png")),
					),
				),
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			historyBefore := make([]*aipb.Message, 0, len(testCase.history))
			for _, message := range testCase.history {
				historyBefore = append(historyBefore, proto.CloneOf(message))
			}
			pairedHistory := pairToolCalls(testCase.history)
			diff := cmp.Diff(testCase.expected, pairedHistory, protocmp.Transform())
			require.Empty(t, diff, diff)
			// The stored history is never rewritten.
			diff = cmp.Diff(historyBefore, testCase.history, protocmp.Transform())
			require.Empty(t, diff, diff)
		})
	}
}

func TestBuildFailedPartialMessage(t *testing.T) {
	errorStatus := &statuspb.Status{
		Code:    int32(codes.Canceled),
		Message: "context canceled",
	}
	extraFields, err := structpb.NewStruct(map[string]any{"id": "rs_1", "phase": "commentary"})
	require.NoError(t, err)

	t.Run("drops empty signature-only thoughts and returns nil when nothing remains", func(t *testing.T) {
		blocks := make([]*aipb.Block, 0, 500)
		largeSignature := strings.Repeat("a", 4096)
		for i := range 500 {
			blocks = append(blocks, &aipb.Block{
				Index:       int64(i),
				Signature:   largeSignature,
				ExtraFields: extraFields,
				Content:     &aipb.Block_Thought{Thought: ""},
			})
		}
		accumulated := ai.NewAssistantMessage(blocks...)
		require.Nil(t, buildFailedPartialMessage(accumulated, errorStatus, maxFailedPartialMessageBytes))
	})

	t.Run("strips signatures, extra fields, empty blocks, and partial tool calls without mutating input", func(t *testing.T) {
		toolCall := newTestToolCall("call-1")
		toolCall.Arguments = &structpb.Struct{}
		accumulated := ai.NewAssistantMessage(
			&aipb.Block{Index: 0, Signature: "enc-1", ExtraFields: extraFields, Content: &aipb.Block_Thought{Thought: ""}},
			&aipb.Block{Index: 1, Signature: "enc-2", ExtraFields: extraFields, Content: &aipb.Block_Thought{Thought: "reasoning summary"}},
			&aipb.Block{Index: 2, ExtraFields: extraFields, Content: &aipb.Block_Text{Text: ""}},
			&aipb.Block{Index: 3, Signature: "sig-text", ExtraFields: extraFields, Content: &aipb.Block_Text{Text: "commentary"}},
			&aipb.Block{Index: 4, Signature: "sig-call", Content: &aipb.Block_ToolCall{ToolCall: toolCall}},
			&aipb.Block{Index: 5, Content: &aipb.Block_PartialToolCall{PartialToolCall: &aipb.ToolCall{Id: "call-2", Name: "partial", Partial: true}}},
		)
		accumulated.Model = "providers/openai/models/gpt-6-astra"
		before := proto.CloneOf(accumulated)

		actual := buildFailedPartialMessage(accumulated, errorStatus, maxFailedPartialMessageBytes)
		expected := &aipb.Message{
			Role:   aipb.Role_ROLE_ASSISTANT,
			Status: errorStatus,
			Blocks: []*aipb.Block{
				{Index: 1, Content: &aipb.Block_Thought{Thought: "reasoning summary"}},
				{Index: 3, Content: &aipb.Block_Text{Text: "commentary"}},
				{Index: 4, Content: &aipb.Block_ToolCall{ToolCall: toolCall}},
			},
		}
		require.Empty(t, cmp.Diff(expected, actual, protocmp.Transform()))
		require.NoError(t, protovalidate.Validate(actual))
		require.Empty(t, cmp.Diff(before, accumulated, protocmp.Transform()))
	})

	t.Run("truncates oversized text on a valid UTF-8 boundary within maxBytes", func(t *testing.T) {
		// Repeat a 3-byte rune so a naive byte cut would split a rune.
		accumulated := ai.NewAssistantMessage(
			&aipb.Block{Index: 0, Content: &aipb.Block_Text{Text: strings.Repeat("語", 100)}},
			&aipb.Block{Index: 1, Content: &aipb.Block_Text{Text: "dropped trailing block"}},
		)
		const maxBytes = 128
		actual := buildFailedPartialMessage(accumulated, errorStatus, maxBytes)
		require.NotNil(t, actual)
		require.LessOrEqual(t, proto.Size(actual), maxBytes)
		require.NoError(t, protovalidate.Validate(actual))
		require.Len(t, actual.Blocks, 1)
		text := actual.Blocks[0].GetText()
		require.True(t, utf8.ValidString(text))
		require.True(t, strings.HasSuffix(text, failedPartialTruncatedSuffix))
		require.True(t, strings.HasPrefix(text, "語"))
	})

	t.Run("truncates oversized thought within maxBytes", func(t *testing.T) {
		accumulated := ai.NewAssistantMessage(
			&aipb.Block{Index: 0, Content: &aipb.Block_Thought{Thought: strings.Repeat("x", 500)}},
		)
		const maxBytes = 128
		actual := buildFailedPartialMessage(accumulated, errorStatus, maxBytes)
		require.NotNil(t, actual)
		require.LessOrEqual(t, proto.Size(actual), maxBytes)
		require.NoError(t, protovalidate.Validate(actual))
		require.Len(t, actual.Blocks, 1)
		require.True(t, strings.HasSuffix(actual.Blocks[0].GetThought(), failedPartialTruncatedSuffix))
	})

	t.Run("skips oversized non-truncatable block and keeps subsequent smaller text", func(t *testing.T) {
		accumulated := ai.NewAssistantMessage(
			&aipb.Block{Index: 0, Content: &aipb.Block_Image{Image: ai.NewImageFromData(make([]byte, 512), "image/png")}},
			&aipb.Block{Index: 1, Content: &aipb.Block_Text{Text: "kept"}},
		)
		const maxBytes = 128
		actual := buildFailedPartialMessage(accumulated, errorStatus, maxBytes)
		expected := &aipb.Message{
			Role:   aipb.Role_ROLE_ASSISTANT,
			Status: errorStatus,
			Blocks: []*aipb.Block{
				{Index: 1, Content: &aipb.Block_Text{Text: "kept"}},
			},
		}
		require.Empty(t, cmp.Diff(expected, actual, protocmp.Transform()))
		require.LessOrEqual(t, proto.Size(actual), maxBytes)
		require.NoError(t, protovalidate.Validate(actual))
	})

	t.Run("returns nil when status alone exceeds maxBytes", func(t *testing.T) {
		accumulated := ai.NewAssistantMessage(ai.NewTextBlock("hello"))
		require.Nil(t, buildFailedPartialMessage(accumulated, errorStatus, 8))
	})
}
