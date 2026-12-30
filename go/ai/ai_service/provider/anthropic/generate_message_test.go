package anthropic

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	rpcstatuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	jsonpb "github.com/malonaz/core/genproto/json/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/grpc/status"
)

const testModel = "providers/anthropic/models/claude-opus-5.6"

// fakeAnthropic answers every request with the given stream events.
type fakeAnthropic struct {
	events []string
}

func (f *fakeAnthropic) RoundTrip(request *http.Request) (*http.Response, error) {
	var body strings.Builder
	for _, event := range f.events {
		var header struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal([]byte(event), &header); err != nil {
			return nil, err
		}
		body.WriteString("event: " + header.Type + "\ndata: " + event + "\n\n")
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(body.String())),
		Request:    request,
	}, nil
}

type testMessageStream struct {
	ctx       context.Context
	responses []*aiservicepb.StreamGenerateMessageResponse
}

func (s *testMessageStream) Send(response *aiservicepb.StreamGenerateMessageResponse) error {
	s.responses = append(s.responses, response)
	return nil
}

func (s *testMessageStream) Context() context.Context { return s.ctx }

// generate runs one generation against the fake and returns the whole tool calls it streamed.
func generate(t *testing.T, events ...string) ([]*aipb.ToolCall, error) {
	t.Helper()
	ctx := context.Background()
	modelService := provider.NewModelService()
	client := NewClient("key", modelService)
	client.client = anthropic.NewClient(option.WithAPIKey("key"), option.WithHTTPClient(&http.Client{Transport: &fakeAnthropic{events: events}}))
	require.NoError(t, modelService.RegisterProvider(ctx, client))

	request := &aiservicepb.GenerateMessageRequest{
		Model:         testModel,
		Configuration: &aiservicepb.MessageGenerationConfiguration{MaxTokens: 1000, StreamPartialToolCalls: true},
	}
	stream := &testMessageStream{ctx: ctx}
	sender := provider.NewAsyncMessageContentSender(stream, 100)
	generationError := client.StreamGenerateMessage(ctx, request, []*aipb.Message{ai.NewUserMessage(ai.NewTextBlock("hello"))}, sender)
	sender.Close()
	require.NoError(t, sender.Wait(ctx))

	var toolCalls []*aipb.ToolCall
	for _, response := range stream.responses {
		if toolCall := response.GetBlock().GetToolCall(); toolCall != nil {
			toolCalls = append(toolCalls, toolCall)
		}
	}
	return toolCalls, generationError
}

// toolCallEvents opens a call and streams the start of its arguments.
var toolCallEvents = []string{
	`{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"usage":{"input_tokens":10,"output_tokens":1}}}`,
	`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"Exec","input":{}}}`,
	`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"command\":\"ls"}}`,
}

func TestToolCall(t *testing.T) {
	toolCalls, err := generate(t, append(slices.Clone(toolCallEvents),
		`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\"}"}}`,
		`{"type":"content_block_stop","index":0}`,
		`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":20}}`,
		`{"type":"message_stop"}`,
	)...)
	require.NoError(t, err)
	require.Len(t, toolCalls, 1)
	require.Equal(t, map[string]any{"command": "ls"}, toolCalls[0].GetArguments().AsMap())
}

// What a call streamed before the generation stopped is not a call.
func TestUnfinishedToolCall(t *testing.T) {
	for stopReason, lastEvents := range map[string][]string{
		"refusal":    {`{"type":"message_delta","delta":{"stop_reason":"refusal"},"usage":{"output_tokens":20}}`, `{"type":"message_stop"}`},
		"max_tokens": {`{"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":20}}`, `{"type":"message_stop"}`},
		"":           nil,
	} {
		t.Run("stop reason "+stopReason, func(t *testing.T) {
			toolCalls, err := generate(t, append(slices.Clone(toolCallEvents), lastEvents...)...)
			require.True(t, status.HasCode(err, codes.Unavailable), "error: %v", err)
			require.Empty(t, toolCalls)
			reasonToMetadata := map[string]map[string]string{}
			for errorInfo := range status.ErrorDetails[*errdetails.ErrorInfo](err) {
				reasonToMetadata[errorInfo.GetReason()] = errorInfo.GetMetadata()
			}
			require.Equal(t, map[string]map[string]string{
				ai.ErrorInfoReasonToolCallUnfinished: {"model": testModel, "tool_name": "Exec", "finish_reason": stopReason},
			}, reasonToMetadata)
		})
	}
}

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
			ai.NewToolResultBlock(&aipb.ToolResult{
				ToolName:   "fail",
				ToolCallId: "toolu_4",
				Result:     &aipb.ToolResult_Error{Error: &rpcstatuspb.Status{Code: int32(codes.NotFound), Message: "missing"}},
			}),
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

	// Anthropic takes only its own image media types.
	unsupported := ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
		"shot", "toolu_bad",
		ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/bmp")),
	)))
	_, _, err = buildMessages([]*aipb.Message{unsupported})
	require.ErrorContains(t, err, "unsupported media type image/bmp")
}
