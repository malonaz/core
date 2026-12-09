package ai_service

import (
	"bytes"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/structpb"

	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	aitool "github.com/malonaz/core/go/ai/tool"
	"github.com/malonaz/core/go/grpc/status"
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

func TestProcessDiscoveryToolCall(t *testing.T) {
	t.Run("discovers all requested tools", func(t *testing.T) {
		toolSetIndex := newTestToolSetIndex("A", "B", "C")
		toolNameToTool := map[string]*aipb.Tool{}
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A", "B"), toolSetIndex, toolNameToTool)
		require.Nil(t, toolResult.GetError())
		require.Equal(t, "A,B", discoveredToolsAnnotation(t, toolResult))
		require.Contains(t, toolNameToTool, "A")
		require.Contains(t, toolNameToTool, "B")
	})

	t.Run("already discovered tools are omitted from the result", func(t *testing.T) {
		// Regression: a call naming a mix of new and already-discovered tools
		// returned an error result while still registering the new tools, so the
		// model was told the call failed for tools that were in fact available.
		toolSetIndex := newTestToolSetIndex("A", "B", "C")
		toolNameToTool := map[string]*aipb.Tool{"C": toolSetIndex[testToolSetName]["C"]}
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A", "B", "C"), toolSetIndex, toolNameToTool)
		require.Nil(t, toolResult.GetError())
		require.Equal(t, "A,B", discoveredToolsAnnotation(t, toolResult))
	})

	t.Run("unknown tools are reported alongside the valid ones", func(t *testing.T) {
		toolSetIndex := newTestToolSetIndex("A", "B")
		toolNameToTool := map[string]*aipb.Tool{}
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A", "Nope"), toolSetIndex, toolNameToTool)
		require.Nil(t, toolResult.GetError())
		require.Equal(t, "A", discoveredToolsAnnotation(t, toolResult))
		structuredContent := toolResult.GetStructuredContent().GetStructValue().AsMap()
		require.Equal(t, []any{"Nope"}, structuredContent["unknown_tool_names"])
	})

	t.Run("duplicate names within one call are collapsed", func(t *testing.T) {
		toolSetIndex := newTestToolSetIndex("A")
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A", "A"), toolSetIndex, map[string]*aipb.Tool{})
		require.Nil(t, toolResult.GetError())
		require.Equal(t, "A", discoveredToolsAnnotation(t, toolResult))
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

	t.Run("nothing new discovered stamps no discovered-tools annotation", func(t *testing.T) {
		// Regression: re-discovering only already-known tools stamped an
		// empty discovered-tools annotation, whose replay ("" is not a tool)
		// poisoned the chat for the rest of its life.
		toolSetIndex := newTestToolSetIndex("A")
		toolNameToTool := map[string]*aipb.Tool{"A": toolSetIndex[testToolSetName]["A"]}
		toolResult := processDiscoveryToolCall(newDiscoveryToolCall(t, "A"), toolSetIndex, toolNameToTool)
		require.Nil(t, toolResult.GetError())
		_, ok := toolResult.GetAnnotations()[aipb.Annotations.DiscoveredTools.Key]
		require.False(t, ok)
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

func TestValidateMessageToolResults(t *testing.T) {
	valid := ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
		"take_screenshot", "call-1",
		ai.NewToolResultTextBlock("ok"),
		ai.NewToolResultImageBlock(ai.NewImageFromData([]byte("\x89PNG\r\n\x1a\n"), "image/png")),
	)))
	require.NoError(t, validateMessageToolResults(valid))

	overTotalImageCap := ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
		"take_screenshot", "call-2",
		ai.NewToolResultImageBlock(ai.NewImageFromData(bytes.Repeat([]byte{1}, 4<<20), "image/png")),
		ai.NewToolResultImageBlock(ai.NewImageFromData(bytes.Repeat([]byte{2}, 4<<20), "image/png")),
		ai.NewToolResultImageBlock(ai.NewImageFromData(bytes.Repeat([]byte{3}, 4<<20), "image/png")),
	)))
	err := validateMessageToolResults(overTotalImageCap)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)
	require.ErrorContains(t, err, "total inline image data")

	overTotalTextCap := ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
		"dump", "call-3",
		ai.NewToolResultTextBlock(strings.Repeat("a", 80<<10)),
		ai.NewToolResultTextBlock(strings.Repeat("b", 80<<10)),
	)))
	err = validateMessageToolResults(overTotalTextCap)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)
	require.ErrorContains(t, err, "131072 byte maximum")

	dataURL := ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
		"take_screenshot", "call-4",
		ai.NewToolResultImageBlock(ai.NewImageFromURL("data:image/png;base64,iVBORw0KGgo=")),
	)))
	err = validateMessageToolResults(dataURL)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)
	require.ErrorContains(t, err, "https://")

	httpURL := ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
		"take_screenshot", "call-5",
		ai.NewToolResultImageBlock(ai.NewImageFromURL("http://example.com/shot.png")),
	)))
	err = validateMessageToolResults(httpURL)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)
	require.ErrorContains(t, err, "https://")
}
