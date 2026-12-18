package ai

import (
	"bytes"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/structpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
)

func TestToolResultBlockRules(t *testing.T) {
	pngBytes := []byte("\x89PNG\r\n\x1a\nfake-png")
	nineImages := make([]*aipb.ToolResultBlock, 9)
	for i := range nineImages {
		nineImages[i] = NewToolResultImageBlock(NewImageFromData(pngBytes, "image/png"))
	}
	seventeenTexts := make([]*aipb.ToolResultBlock, 17)
	for i := range seventeenTexts {
		seventeenTexts[i] = NewToolResultTextBlock("x")
	}

	for _, testCase := range []struct {
		name       string
		toolResult *aipb.ToolResult
		ruleID     string
	}{
		{
			name: "text and every supported image",
			toolResult: NewContentBlocksToolResult(
				"take_screenshot", "call",
				NewToolResultTextBlock("captured 1280x720"),
				NewToolResultImageBlock(NewImageFromData(pngBytes, "image/png")),
				NewToolResultImageBlock(NewImageFromData(pngBytes, "image/jpeg")),
				NewToolResultImageBlock(NewImageFromData(pngBytes, "image/webp")),
				NewToolResultImageBlock(NewImageFromData(pngBytes, "image/gif")),
				NewToolResultImageBlock(NewImageFromURL("https://example.com/shot.png")),
			),
		},
		{
			name: "image at its byte cap",
			toolResult: NewContentBlocksToolResult(
				"take_screenshot", "call",
				NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{1}, MaxToolResultImageBytes), "image/png")),
			),
		},
		{
			name:       "no blocks",
			toolResult: NewContentBlocksToolResult("tool", "call"),
			ruleID:     "repeated.min_items",
		},
		{
			name:       "too many blocks",
			toolResult: NewContentBlocksToolResult("tool", "call", seventeenTexts...),
			ruleID:     "repeated.max_items",
		},
		{
			name:       "too many images",
			toolResult: NewContentBlocksToolResult("tool", "call", nineImages...),
			ruleID:     "tool_result_content_max_images",
		},
		{
			name:       "empty inline image",
			toolResult: NewContentBlocksToolResult("tool", "call", NewToolResultImageBlock(NewImageFromData(nil, "image/png"))),
			ruleID:     "tool_result_block_image_data_non_empty",
		},
		{
			name: "image over its byte cap",
			toolResult: NewContentBlocksToolResult(
				"tool", "call",
				NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{1}, MaxToolResultImageBytes+1), "image/png")),
			),
			ruleID: "tool_result_block_image_data_max_bytes",
		},
		{
			name:       "unsupported media type",
			toolResult: NewContentBlocksToolResult("tool", "call", NewToolResultImageBlock(NewImageFromData(pngBytes, "image/bmp"))),
			ruleID:     "tool_result_block_image_supported_media_type",
		},
		{
			name:       "data url",
			toolResult: NewContentBlocksToolResult("tool", "call", NewToolResultImageBlock(NewImageFromURL("data:image/png;base64,iVBORw0KGgo="))),
			ruleID:     "tool_result_block_image_url_https",
		},
		{
			name: "url over its byte cap",
			toolResult: NewContentBlocksToolResult(
				"tool", "call",
				NewToolResultImageBlock(NewImageFromURL("https://example.com/"+strings.Repeat("a", 2048))),
			),
			ruleID: "tool_result_block_image_url_max_bytes",
		},
		{
			name:       "text over its byte cap",
			toolResult: NewContentBlocksToolResult("tool", "call", NewToolResultTextBlock(strings.Repeat("a", MaxToolResultTextBytes+1))),
			ruleID:     "tool_result_block_text_max_bytes",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			err := protovalidate.Validate(testCase.toolResult)
			if testCase.ruleID == "" {
				require.NoError(t, err)
				return
			}
			validationError := &protovalidate.ValidationError{}
			require.ErrorAs(t, err, &validationError)
			var ruleIDs []string
			for _, violation := range validationError.Violations {
				ruleIDs = append(ruleIDs, violation.Proto.GetRuleId())
			}
			require.Contains(t, ruleIDs, testCase.ruleID)
		})
	}
}

func TestValidateToolResult(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		toolResult    *aipb.ToolResult
		errorContains string
	}{
		{
			name:       "not content blocks",
			toolResult: NewToolResult("tool", "call", strings.Repeat("a", MaxToolResultTextBytes+1)),
		},
		{
			name: "images at the total cap",
			toolResult: NewContentBlocksToolResult(
				"tool", "call",
				NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{1}, MaxToolResultImageBytes), "image/png")),
				NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{2}, MaxToolResultImageBytes), "image/png")),
			),
		},
		{
			name: "images over the total cap",
			toolResult: NewContentBlocksToolResult(
				"tool", "call",
				NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{1}, 4<<20), "image/png")),
				NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{2}, 4<<20), "image/png")),
				NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{3}, 4<<20), "image/png")),
			),
			errorContains: "inline images are 12582912 bytes, over the 10485760",
		},
		{
			name: "text over the total cap",
			toolResult: NewContentBlocksToolResult(
				"tool", "call",
				NewToolResultTextBlock(strings.Repeat("a", 80<<10)),
				NewToolResultTextBlock(strings.Repeat("b", 80<<10)),
			),
			errorContains: "text is 163840 bytes, over the 131072",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			err := ValidateToolResult(testCase.toolResult)
			if testCase.errorContains == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, testCase.errorContains)
		})
	}
}

func TestParseToolResult(t *testing.T) {
	text, err := ParseToolResult(NewToolResult("tool", "call_1", "plain"))
	require.NoError(t, err)
	require.Equal(t, "plain", text)

	structuredValue, err := structpb.NewValue(map[string]any{"ok": true})
	require.NoError(t, err)
	text, err = ParseToolResult(NewStructuredToolResult("tool", "call_2", structuredValue))
	require.NoError(t, err)
	require.Equal(t, `{"ok":true}`, text)

	text, err = ParseToolResult(NewErrorToolResult("tool", "call_3", status.Errorf(codes.NotFound, "missing").Err()))
	require.NoError(t, err)
	require.Contains(t, text, `"missing"`)

	text, err = ParseToolResult(NewContentBlocksToolResult(
		"tool", "call_4",
		NewToolResultTextBlock("caption"),
		NewToolResultImageBlock(NewImageFromData([]byte("png"), "image/png")),
		NewToolResultTextBlock("footer"),
	))
	require.NoError(t, err)
	require.Equal(t, "caption\n[image omitted]\nfooter", text)
}

func TestMessageText(t *testing.T) {
	message := NewUserMessage(
		NewTextBlock("  look at these"),
		NewImageBlock(NewImageFromURL("https://example.com/a.png")),
		NewTextBlock("and this"),
		NewImageBlock(NewImageFromURL("https://example.com/b.png")),
		NewDocumentBlock(NewDocumentFromURL("https://example.com/c.pdf", "application/pdf")),
	)
	require.Equal(t, "look at these\nand this\n[2 attached image(s)]\n[1 attached document(s)]", MessageText(message))
	require.Empty(t, MessageText(NewUserMessage()))
}
