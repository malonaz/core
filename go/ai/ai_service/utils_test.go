package ai_service

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
)

func TestStripNulBytes(t *testing.T) {
	t.Run("nil message is a no-op", func(t *testing.T) {
		stripNulBytes(nil)
	})

	t.Run("strips NUL from strings, maps, structs, and Any details while preserving bytes", func(t *testing.T) {
		extraFields, err := structpb.NewStruct(map[string]any{
			"k\x00ey": "v\x00al",
			"nested": map[string]any{
				"items": []any{"a\x00b", float64(42)},
			},
		})
		require.NoError(t, err)

		expectedExtraFields, err := structpb.NewStruct(map[string]any{
			"key": "val",
			"nested": map[string]any{
				"items": []any{"ab", float64(42)},
			},
		})
		require.NoError(t, err)

		toolCallArgs, err := structpb.NewStruct(map[string]any{"arg": "x\x00y"})
		require.NoError(t, err)
		expectedToolCallArgs, err := structpb.NewStruct(map[string]any{"arg": "xy"})
		require.NoError(t, err)

		detailAny, err := anypb.New(&errdetails.LocalizedMessage{Locale: "en-US", Message: "bad\x00input"})
		require.NoError(t, err)
		expectedDetailAny, err := anypb.New(&errdetails.LocalizedMessage{Locale: "en-US", Message: "badinput"})
		require.NoError(t, err)

		binaryPayload := []byte{0x00, 0x89, 'P', 'N', 'G', 0x00, 0x01}

		message := &aipb.Message{
			Role: aipb.Role_ROLE_USER,
			Annotations: map[string]string{
				"ann\x00key": "ann\x00val",
				"clean":      "ok",
			},
			Blocks: []*aipb.Block{
				{
					Signature:   "sig\x001",
					ExtraFields: extraFields,
					Content:     &aipb.Block_Text{Text: "hello\x00world"},
				},
				{
					// Only a NUL byte: oneof presence must be preserved as empty text.
					Content: &aipb.Block_Text{Text: "\x00"},
				},
				{
					Content: &aipb.Block_Thought{Thought: "think\x00ing"},
				},
				{
					Content: &aipb.Block_ToolCall{
						ToolCall: &aipb.ToolCall{
							Id:          "id\x001",
							Name:        "tool\x00a",
							Arguments:   toolCallArgs,
							Annotations: map[string]string{"t\x00k": "t\x00v"},
						},
					},
				},
				{
					Content: &aipb.Block_ToolResult{
						ToolResult: &aipb.ToolResult{
							ToolName:   "tool\x00a",
							ToolCallId: "id\x001",
							Result: &aipb.ToolResult_ContentBlocks{
								ContentBlocks: &aipb.ToolResultContent{
									Blocks: []*aipb.ToolResultBlock{
										{Content: &aipb.ToolResultBlock_Text{Text: "out\x00put"}},
										{Content: &aipb.ToolResultBlock_Image{
											Image: &aipb.Image{
												Source:    &aipb.Image_Data{Data: binaryPayload},
												MediaType: "image/png",
											},
										}},
									},
								},
							},
						},
					},
				},
				{
					Content: &aipb.Block_Document{
						Document: &aipb.Document{
							Source:    &aipb.Document_Data{Data: binaryPayload},
							MediaType: "application/pdf",
							Title:     "doc\x00.pdf",
						},
					},
				},
			},
			Status: &spb.Status{
				Code:    3,
				Message: "err\x00msg",
				Details: []*anypb.Any{detailAny},
			},
		}

		expected := &aipb.Message{
			Role: aipb.Role_ROLE_USER,
			Annotations: map[string]string{
				"annkey": "annval",
				"clean":  "ok",
			},
			Blocks: []*aipb.Block{
				{
					Signature:   "sig1",
					ExtraFields: expectedExtraFields,
					Content:     &aipb.Block_Text{Text: "helloworld"},
				},
				{
					Content: &aipb.Block_Text{Text: ""},
				},
				{
					Content: &aipb.Block_Thought{Thought: "thinking"},
				},
				{
					Content: &aipb.Block_ToolCall{
						ToolCall: &aipb.ToolCall{
							Id:          "id1",
							Name:        "toola",
							Arguments:   expectedToolCallArgs,
							Annotations: map[string]string{"tk": "tv"},
						},
					},
				},
				{
					Content: &aipb.Block_ToolResult{
						ToolResult: &aipb.ToolResult{
							ToolName:   "toola",
							ToolCallId: "id1",
							Result: &aipb.ToolResult_ContentBlocks{
								ContentBlocks: &aipb.ToolResultContent{
									Blocks: []*aipb.ToolResultBlock{
										{Content: &aipb.ToolResultBlock_Text{Text: "output"}},
										{Content: &aipb.ToolResultBlock_Image{
											Image: &aipb.Image{
												Source:    &aipb.Image_Data{Data: binaryPayload},
												MediaType: "image/png",
											},
										}},
									},
								},
							},
						},
					},
				},
				{
					Content: &aipb.Block_Document{
						Document: &aipb.Document{
							Source:    &aipb.Document_Data{Data: binaryPayload},
							MediaType: "application/pdf",
							Title:     "doc.pdf",
						},
					},
				},
			},
			Status: &spb.Status{
				Code:    3,
				Message: "errmsg",
				Details: []*anypb.Any{expectedDetailAny},
			},
		}

		stripNulBytes(message)
		require.Empty(t, cmp.Diff(expected, message, protocmp.Transform()))
	})
}
