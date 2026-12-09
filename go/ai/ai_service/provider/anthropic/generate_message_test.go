package anthropic

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	jsonpb "github.com/malonaz/core/genproto/json/v1"
	"github.com/malonaz/core/go/ai"
)

func TestToolSchemaKeywords(t *testing.T) {
	tool := &aipb.Tool{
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
			Required: []string{"title"},
		},
	}
	anthropicTool, err := pbToolToAnthropic(tool, false)
	require.NoError(t, err)
	bytes, err := json.Marshal(anthropicTool)
	require.NoError(t, err)

	var wire struct {
		InputSchema map[string]any `json:"input_schema"`
	}
	require.NoError(t, json.Unmarshal(bytes, &wire))
	require.Equal(t, map[string]any{
		"type": "object",
		"properties": map[string]any{
			"title": map[string]any{"type": "string", "maxLength": float64(256)},
			"labels": map[string]any{
				"type":                 "object",
				"additionalProperties": map[string]any{"type": "string", "maxLength": float64(63)},
			},
		},
		"required": []any{"title"},
	}, wire.InputSchema)
}

func TestCacheControlForTTL(t *testing.T) {
	type wireCacheControl struct {
		Type string `json:"type"`
		TTL  string `json:"ttl,omitempty"`
	}

	testCases := []struct {
		name     string
		ttl      *durationpb.Duration
		expected wireCacheControl
	}{
		{
			name:     "unset defaults to ephemeral without ttl",
			expected: wireCacheControl{Type: "ephemeral"},
		},
		{
			name:     "5m maps to 5m",
			ttl:      durationpb.New(5 * time.Minute),
			expected: wireCacheControl{Type: "ephemeral", TTL: "5m"},
		},
		{
			name:     "1h maps to 1h",
			ttl:      durationpb.New(time.Hour),
			expected: wireCacheControl{Type: "ephemeral", TTL: "1h"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			raw, err := json.Marshal(cacheControlForTTL(testCase.ttl))
			require.NoError(t, err)
			var actual wireCacheControl
			require.NoError(t, json.Unmarshal(raw, &actual))
			require.Equal(t, testCase.expected, actual)
		})
	}
}

func TestCacheWriteConsumption(t *testing.T) {
	pricing := &aipb.TttModelPricing{
		InputTokenPricePerMillion:           4,
		InputTokenCacheWritePricePerMillion: 5,
	}

	// 5m-only leaves Price zero for SetModelUsagePrices to apply the model's 5m rate.
	fiveMinuteUsage := anthropic.Usage{
		CacheCreationInputTokens: 1_000_000,
		CacheCreation:            anthropic.CacheCreation{Ephemeral5mInputTokens: 1_000_000},
	}
	require.Equal(t, &aipb.ResourceConsumption{Quantity: 1_000_000}, cacheWriteConsumption(fiveMinuteUsage, pricing))

	// Blended 5m + 1h computes exact price: 500k * $5/M + 500k * $8/M = $6.50.
	blendedUsage := anthropic.Usage{
		CacheCreationInputTokens: 1_000_000,
		CacheCreation: anthropic.CacheCreation{
			Ephemeral5mInputTokens: 500_000,
			Ephemeral1hInputTokens: 500_000,
		},
	}
	require.Equal(t, &aipb.ResourceConsumption{Quantity: 1_000_000, Price: 6.5}, cacheWriteConsumption(blendedUsage, pricing))
}

func TestBuildMessages_MultimodalToolResult(t *testing.T) {
	type wireImageSource struct {
		Type      string `json:"type"`
		MediaType string `json:"media_type,omitempty"`
		Data      string `json:"data,omitempty"`
		URL       string `json:"url,omitempty"`
	}
	type wireToolResultContent struct {
		Type   string           `json:"type"`
		Text   string           `json:"text,omitempty"`
		Source *wireImageSource `json:"source,omitempty"`
	}
	type wireContentBlock struct {
		Type      string                  `json:"type"`
		Text      string                  `json:"text,omitempty"`
		ToolUseID string                  `json:"tool_use_id,omitempty"`
		IsError   bool                    `json:"is_error,omitempty"`
		Content   []wireToolResultContent `json:"content,omitempty"`
	}
	type wireMessage struct {
		Role    string             `json:"role"`
		Content []wireContentBlock `json:"content"`
	}

	pngBytes := []byte("\x89PNG\r\n\x1a\nscreenshot")
	requestMessages := []*aipb.Message{
		ai.NewUserMessage(ai.NewTextBlock("Inspect the page.")),
		ai.NewToolMessage(
			ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
				"take_screenshot", "toolu_1",
				ai.NewToolResultTextBlock("captured 1280x720"),
				ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/png")),
				ai.NewToolResultImageBlock(ai.NewImageFromURL("https://example.com/diff.png")),
			)),
			ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
				"image_only", "toolu_2",
				ai.NewToolResultImageBlock(ai.NewImageFromData([]byte("jpg"), "image/jpeg")),
			)),
			ai.NewToolResultBlock(ai.NewToolResult("echo", "toolu_3", "plain text")),
			ai.NewToolResultBlock(ai.NewErrorToolResult("fail", "toolu_4", grpcstatus.Error(codes.NotFound, "missing"))),
		),
	}

	systemBlocks, messages, err := buildMessages(requestMessages)
	require.NoError(t, err)
	require.Empty(t, systemBlocks)

	raw, err := json.Marshal(messages)
	require.NoError(t, err)
	var actual []wireMessage
	require.NoError(t, json.Unmarshal(raw, &actual))

	expected := []wireMessage{
		{
			Role: "user",
			Content: []wireContentBlock{
				{Type: "text", Text: "Inspect the page."},
			},
		},
		{
			Role: "user",
			Content: []wireContentBlock{
				{
					Type:      "tool_result",
					ToolUseID: "toolu_1",
					Content: []wireToolResultContent{
						{Type: "text", Text: "captured 1280x720"},
						{
							Type: "image",
							Source: &wireImageSource{
								Type:      "base64",
								MediaType: "image/png",
								Data:      base64.StdEncoding.EncodeToString(pngBytes),
							},
						},
						{
							Type: "image",
							Source: &wireImageSource{
								Type: "url",
								URL:  "https://example.com/diff.png",
							},
						},
					},
				},
			},
		},
		{
			Role: "user",
			Content: []wireContentBlock{
				{
					Type:      "tool_result",
					ToolUseID: "toolu_2",
					Content: []wireToolResultContent{
						{
							Type: "image",
							Source: &wireImageSource{
								Type:      "base64",
								MediaType: "image/jpeg",
								Data:      base64.StdEncoding.EncodeToString([]byte("jpg")),
							},
						},
					},
				},
			},
		},
		{
			Role: "user",
			Content: []wireContentBlock{
				{
					Type:      "tool_result",
					ToolUseID: "toolu_3",
					Content:   []wireToolResultContent{{Type: "text", Text: "plain text"}},
				},
			},
		},
		{
			Role: "user",
			Content: []wireContentBlock{
				{
					Type:      "tool_result",
					ToolUseID: "toolu_4",
					IsError:   true,
					Content:   []wireToolResultContent{{Type: "text", Text: `{"code":5,"message":"missing"}`}},
				},
			},
		},
	}
	require.Equal(t, expected, actual)

	t.Run("failure paths", func(t *testing.T) {
		failureCases := []struct {
			name          string
			toolResult    *aipb.ToolResult
			errorContains string
		}{
			{
				name: "unsupported media type",
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "toolu_bad",
					ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/bmp")),
				),
				errorContains: "unsupported image media_type",
			},
			{
				name: "oversized inline image",
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "toolu_big",
					ai.NewToolResultImageBlock(ai.NewImageFromData(bytes.Repeat([]byte{1}, ai.MaxToolResultImageBytes+1), "image/png")),
				),
				errorContains: "over the 5242880 byte maximum",
			},
			{
				name:          "empty content blocks",
				toolResult:    ai.NewContentBlocksToolResult("shot", "toolu_empty"),
				errorContains: "at least 1 block",
			},
			{
				name: "data url rejected",
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "toolu_data",
					ai.NewToolResultImageBlock(ai.NewImageFromURL("data:image/png;base64,iVBORw0KGgo=")),
				),
				errorContains: "https://",
			},
		}
		for _, testCase := range failureCases {
			t.Run(testCase.name, func(t *testing.T) {
				_, _, err := buildMessages([]*aipb.Message{ai.NewToolMessage(ai.NewToolResultBlock(testCase.toolResult))})
				require.ErrorContains(t, err, testCase.errorContains)
			})
		}
	})
}
