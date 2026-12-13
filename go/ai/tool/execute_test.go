package tool

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/structpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
)

func TestUnwrapExecuteToolCall(t *testing.T) {
	t.Run("rewrites the call into the named tool", func(t *testing.T) {
		arguments, err := structpb.NewStruct(map[string]any{
			"name":      "get_weather",
			"arguments": map[string]any{"location": "Paris"},
		})
		require.NoError(t, err)
		toolCall := &aipb.ToolCall{Id: "1", Name: ExecuteToolName, Arguments: arguments}

		require.True(t, UnwrapExecuteToolCall(toolCall))
		require.Equal(t, "get_weather", toolCall.Name)
		require.Equal(t, map[string]any{"location": "Paris"}, toolCall.Arguments.AsMap())
	})

	t.Run("defaults missing arguments to an empty object", func(t *testing.T) {
		arguments, err := structpb.NewStruct(map[string]any{"name": "ping"})
		require.NoError(t, err)
		toolCall := &aipb.ToolCall{Name: ExecuteToolName, Arguments: arguments}

		require.True(t, UnwrapExecuteToolCall(toolCall))
		require.Equal(t, "ping", toolCall.Name)
		require.Empty(t, toolCall.Arguments.AsMap())
	})

	t.Run("reports a partial call whose name has not streamed yet", func(t *testing.T) {
		toolCall := &aipb.ToolCall{Name: ExecuteToolName, Arguments: &structpb.Struct{}, Partial: true}

		require.False(t, UnwrapExecuteToolCall(toolCall))
		require.Equal(t, ExecuteToolName, toolCall.Name)
	})
}

func TestWrapExecuteToolCall(t *testing.T) {
	t.Run("wraps tool name and arguments without mutating original", func(t *testing.T) {
		arguments, err := structpb.NewStruct(map[string]any{"location": "Paris"})
		require.NoError(t, err)
		original := &aipb.ToolCall{
			Id:          "call-1",
			Name:        "get_weather",
			Arguments:   arguments,
			Annotations: map[string]string{"k": "v"},
		}
		originalCopy := proto.CloneOf(original)

		wrapped := WrapExecuteToolCall(original)
		expectedArguments, err := structpb.NewStruct(map[string]any{
			"name":      "get_weather",
			"arguments": map[string]any{"location": "Paris"},
		})
		require.NoError(t, err)
		expected := &aipb.ToolCall{
			Id:          "call-1",
			Name:        ExecuteToolName,
			Arguments:   expectedArguments,
			Annotations: map[string]string{"k": "v"},
		}
		require.Empty(t, cmp.Diff(expected, wrapped, protocmp.Transform()))
		require.Empty(t, cmp.Diff(originalCopy, original, protocmp.Transform()))

		// Round-trips back to the original call when unwrapped.
		require.True(t, UnwrapExecuteToolCall(wrapped))
		require.Empty(t, cmp.Diff(original, wrapped, protocmp.Transform()))
	})

	t.Run("defaults nil arguments to an empty object", func(t *testing.T) {
		wrapped := WrapExecuteToolCall(&aipb.ToolCall{Id: "call-1", Name: "ping"})
		expectedArguments, err := structpb.NewStruct(map[string]any{
			"name":      "ping",
			"arguments": map[string]any{},
		})
		require.NoError(t, err)
		expected := &aipb.ToolCall{
			Id:        "call-1",
			Name:      ExecuteToolName,
			Arguments: expectedArguments,
		}
		require.Empty(t, cmp.Diff(expected, wrapped, protocmp.Transform()))
	})

	t.Run("returns nil for nil input", func(t *testing.T) {
		require.Nil(t, WrapExecuteToolCall(nil))
	})
}

func TestRewriteDiscoveryToolForExecuteTool(t *testing.T) {
	original := CreateDiscoveryTool(&CreateDiscoveryToolRequest{
		Name:        "Operations_Discover",
		Description: "Manages long-running operations.",
		Tools:       []*aipb.Tool{{Name: "Operations_WaitOperation", Description: "Waits for an operation."}},
	})
	originalCopy := proto.CloneOf(original)

	rewritten := RewriteDiscoveryToolForExecuteTool(original)
	expected := proto.CloneOf(originalCopy)
	expected.Description = "Manages long-running operations.\n\n" +
		executeToolDiscoveryInstruction + " Discover the following tools:\n" +
		"- Operations_WaitOperation: Waits for an operation."
	require.Empty(t, cmp.Diff(expected, rewritten, protocmp.Transform()))
	require.Empty(t, cmp.Diff(originalCopy, original, protocmp.Transform()))
	require.Nil(t, RewriteDiscoveryToolForExecuteTool(nil))
}
