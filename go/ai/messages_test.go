package ai

import (
	"bytes"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
)

func TestToolResultValidation(t *testing.T) {
	pngBytes := []byte("\x89PNG\r\n\x1a\nfake-png")

	t.Run("valid variants", func(t *testing.T) {
		validCases := []struct {
			name       string
			toolResult *aipb.ToolResult
		}{
			{
				name: "text and inline png",
				toolResult: NewContentBlocksToolResult(
					"take_screenshot", "call_1",
					NewToolResultTextBlock("captured 1280x720"),
					NewToolResultImageBlock(NewImageFromData(pngBytes, "image/png")),
				),
			},
			{
				name: "image only",
				toolResult: NewContentBlocksToolResult(
					"take_screenshot", "call_2",
					NewToolResultImageBlock(NewImageFromData(pngBytes, "image/jpeg")),
				),
			},
			{
				name: "all supported mime types",
				toolResult: NewContentBlocksToolResult(
					"gallery", "call_3",
					NewToolResultImageBlock(NewImageFromData(pngBytes, "image/png")),
					NewToolResultImageBlock(NewImageFromData(pngBytes, "image/jpeg")),
					NewToolResultImageBlock(NewImageFromData(pngBytes, "image/webp")),
					NewToolResultImageBlock(NewImageFromData(pngBytes, "image/gif")),
				),
			},
			{
				name: "url image without media type",
				toolResult: NewContentBlocksToolResult(
					"fetch_preview", "call_4",
					NewToolResultImageBlock(NewImageFromURL("https://example.com/shot.png")),
				),
			},
			{
				name: "url image at exact 2048 byte cap",
				toolResult: NewContentBlocksToolResult(
					"fetch_preview", "call_4b",
					NewToolResultImageBlock(NewImageFromURL("https://example.com/"+strings.Repeat("a", MaxToolResultImageURLBytes-len("https://example.com/")))),
				),
			},
			{
				name: "exact single image cap",
				toolResult: NewContentBlocksToolResult(
					"take_screenshot", "call_5",
					NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{1}, MaxToolResultImageBytes), "image/png")),
				),
			},
			{
				name: "exact total image cap across two images",
				toolResult: NewContentBlocksToolResult(
					"take_screenshot", "call_6",
					NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{1}, MaxToolResultImageBytes), "image/png")),
					NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{2}, MaxToolResultImageBytes), "image/png")),
				),
			},
		}
		for _, testCase := range validCases {
			t.Run(testCase.name, func(t *testing.T) {
				require.NoError(t, protovalidate.Validate(testCase.toolResult))
				require.NoError(t, ValidateToolResult(testCase.toolResult))
			})
		}
	})

	t.Run("protovalidate and ValidateToolResult reject invalid blocks", func(t *testing.T) {
		nineImages := make([]*aipb.ToolResultBlock, MaxToolResultImages+1)
		for i := range nineImages {
			nineImages[i] = NewToolResultImageBlock(NewImageFromData(pngBytes, "image/png"))
		}
		seventeenTexts := make([]*aipb.ToolResultBlock, MaxToolResultBlocks+1)
		for i := range seventeenTexts {
			seventeenTexts[i] = NewToolResultTextBlock("x")
		}

		invalidCases := []struct {
			name          string
			toolResult    *aipb.ToolResult
			expectProto   bool
			expectLimit   bool
			errorContains string
		}{
			{
				name:          "empty content blocks",
				toolResult:    NewContentBlocksToolResult("tool", "call"),
				expectProto:   true,
				errorContains: "at least 1",
			},
			{
				name:          "too many blocks",
				toolResult:    NewContentBlocksToolResult("tool", "call", seventeenTexts...),
				expectProto:   true,
				expectLimit:   true,
				errorContains: "over the 16 maximum",
			},
			{
				name:          "too many images",
				toolResult:    NewContentBlocksToolResult("tool", "call", nineImages...),
				expectProto:   true,
				expectLimit:   true,
				errorContains: "over the 8 maximum",
			},
			{
				name: "empty inline image data",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromData(nil, "image/png")),
				),
				expectProto:   true,
				errorContains: "cannot be empty",
			},
			{
				name: "inline image missing media type",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromData(pngBytes, "")),
				),
				expectProto:   true,
				errorContains: "media_type is required",
			},
			{
				name: "unsupported image media type",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromData(pngBytes, "image/bmp")),
				),
				expectProto:   true,
				errorContains: "unsupported image media_type",
			},
			{
				name: "empty image url",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromURL("")),
				),
				expectProto:   true,
				errorContains: "url cannot be empty",
			},
			{
				name: "data url rejected",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromURL("data:image/png;base64,iVBORw0KGgo=")),
				),
				expectProto:   true,
				errorContains: "image.data",
			},
			{
				name: "uppercase DATA url rejected",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromURL("DATA:image/svg+xml;base64,PHN2Zz48L3N2Zz4=")),
				),
				expectProto:   true,
				errorContains: "image.data",
			},
			{
				name: "http url rejected",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromURL("http://example.com/shot.png")),
				),
				expectProto:   true,
				errorContains: "must use https://",
			},
			{
				name: "oversized https url rejected",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromURL("https://example.com/"+strings.Repeat("a", MaxToolResultImageURLBytes))),
				),
				expectProto:   true,
				expectLimit:   true,
				errorContains: "over the 2048 byte maximum",
			},
			{
				name: "single image over 5 MiB cap",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{1}, MaxToolResultImageBytes+1), "image/png")),
				),
				expectProto:   true,
				expectLimit:   true,
				errorContains: "over the 5242880 byte maximum",
			},
			{
				name: "text block over 128 KiB cap",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultTextBlock(strings.Repeat("a", MaxToolResultTextBytes+1)),
				),
				expectProto:   true,
				expectLimit:   true,
				errorContains: "over the 131072 byte maximum",
			},
			{
				name: "total inline images over 10 MiB cap across three images",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{1}, 4<<20), "image/png")),
					NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{2}, 4<<20), "image/png")),
					NewToolResultImageBlock(NewImageFromData(bytes.Repeat([]byte{3}, 4<<20), "image/png")),
				),
				expectProto:   false,
				expectLimit:   true,
				errorContains: "total inline image data",
			},
			{
				name: "total text over 128 KiB cap across two blocks",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					NewToolResultTextBlock(strings.Repeat("a", 80<<10)),
					NewToolResultTextBlock(strings.Repeat("b", 80<<10)),
				),
				expectProto:   false,
				expectLimit:   true,
				errorContains: "over the 131072 byte maximum",
			},
			{
				name: "block missing content oneof",
				toolResult: NewContentBlocksToolResult(
					"tool", "call",
					&aipb.ToolResultBlock{},
				),
				expectProto:   true,
				errorContains: "content is required",
			},
		}

		for _, testCase := range invalidCases {
			t.Run(testCase.name, func(t *testing.T) {
				protoErr := protovalidate.Validate(testCase.toolResult)
				if testCase.expectProto {
					require.Error(t, protoErr)
				} else {
					require.NoError(t, protoErr)
				}
				err := ValidateToolResult(testCase.toolResult)
				require.Error(t, err)
				require.ErrorContains(t, err, testCase.errorContains)
				if testCase.expectLimit {
					require.ErrorIs(t, err, ErrToolResultLimitExceeded)
				} else {
					require.NotErrorIs(t, err, ErrToolResultLimitExceeded)
				}
			})
		}
	})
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

	text, err = ParseToolResult(NewErrorToolResult("tool", "call_3", grpcstatus.Error(codes.NotFound, "missing")))
	require.NoError(t, err)
	require.Contains(t, text, `"missing"`)

	text, err = ParseToolResult(NewContentBlocksToolResult(
		"tool", "call_4",
		NewToolResultTextBlock("line 1"),
		NewToolResultTextBlock("line 2"),
	))
	require.NoError(t, err)
	require.Equal(t, "line 1\nline 2", text)

	_, err = ParseToolResult(NewContentBlocksToolResult(
		"tool", "call_5",
		NewToolResultTextBlock("caption"),
		NewToolResultImageBlock(NewImageFromData([]byte("png"), "image/png")),
	))
	require.ErrorContains(t, err, "image blocks")
}
