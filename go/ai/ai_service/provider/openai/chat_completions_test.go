package openai

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	jsonpb "github.com/malonaz/core/genproto/json/v1"
	"github.com/malonaz/core/go/ai"
)

// toolWithSchemaKeywords declares a tool whose schema uses keywords that the proto and JSON Schema spell differently.
func toolWithSchemaKeywords() *aipb.Tool {
	return &aipb.Tool{
		Name: "CreateReport",
		JsonSchema: &jsonpb.Schema{
			Type: "object",
			Properties: map[string]*jsonpb.Schema{
				"title": {Type: "string", MaxLength: 256},
				"labels": {
					Type:                 "object",
					AdditionalProperties: &jsonpb.Schema{Type: "string", MaxLength: 63},
				},
			},
		},
	}
}

// The properties of toolWithSchemaKeywords as a provider must receive them.
var schemaKeywordsProperties = map[string]any{
	"title": map[string]any{"type": "string", "maxLength": float64(256)},
	"labels": map[string]any{
		"type":                 "object",
		"additionalProperties": map[string]any{"type": "string", "maxLength": float64(63)},
	},
}

func TestToolSchemaKeywords(t *testing.T) {
	openaiTool, err := pbToolToOpenAI(toolWithSchemaKeywords())
	require.NoError(t, err)
	bytes, err := json.Marshal(openaiTool)
	require.NoError(t, err)

	var wire struct {
		Function struct {
			Parameters map[string]any `json:"parameters"`
		} `json:"function"`
	}
	require.NoError(t, json.Unmarshal(bytes, &wire))
	require.Equal(t, schemaKeywordsProperties, wire.Function.Parameters["properties"])
}

func TestPbMessageToOpenAI_MultimodalToolResult(t *testing.T) {
	type wireToolMessage struct {
		Role       string `json:"role"`
		ToolCallID string `json:"tool_call_id"`
		Content    string `json:"content"`
	}

	textOnly := ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
		"inspect", "call_1",
		ai.NewToolResultTextBlock("first"),
		ai.NewToolResultTextBlock("second"),
	)))
	converted, err := pbMessageToOpenAI(context.Background(), textOnly)
	require.NoError(t, err)
	raw, err := json.Marshal(converted)
	require.NoError(t, err)
	var actual []wireToolMessage
	require.NoError(t, json.Unmarshal(raw, &actual))
	require.Equal(t, []wireToolMessage{
		{Role: "tool", ToolCallID: "call_1", Content: "first\nsecond"},
	}, actual)

	withImage := ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
		"take_screenshot", "call_2",
		ai.NewToolResultTextBlock("captured"),
		ai.NewToolResultImageBlock(ai.NewImageFromData([]byte("png"), "image/png")),
	)))
	_, err = pbMessageToOpenAI(context.Background(), withImage)
	require.ErrorContains(t, err, "image blocks")

	invalid := ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult("empty", "call_3")))
	_, err = pbMessageToOpenAI(context.Background(), invalid)
	require.ErrorContains(t, err, "at least 1 block")
}
