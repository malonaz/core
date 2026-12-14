package pbutil

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
)

func TestValidateNoNulBytes(t *testing.T) {
	t.Run("accepts nil, clean strings, and binary bytes containing 0x00", func(t *testing.T) {
		require.NoError(t, ValidateNoNulBytes(nil))
		require.NoError(t, ValidateNoNulBytes(&aipb.Message{
			Role:        aipb.Role_ROLE_USER,
			Annotations: map[string]string{"k": "v"},
			Blocks: []*aipb.Block{
				{Content: &aipb.Block_Text{Text: "clean"}},
				{Content: &aipb.Block_Image{Image: &aipb.Image{
					Source:    &aipb.Image_Data{Data: []byte{0x00, 0x89, 'P', 'N', 'G', 0x00}},
					MediaType: "image/png",
				}}},
			},
		}))
	})

	t.Run("rejects NUL in nested text, map key/value, struct, and Any detail", func(t *testing.T) {
		require.EqualError(t,
			ValidateNoNulBytes(&aipb.Message{
				Blocks: []*aipb.Block{{Content: &aipb.Block_Text{Text: "a\x00b"}}},
			}),
			"blocks[0].text contains a NUL byte",
		)

		require.EqualError(t,
			ValidateNoNulBytes(&aipb.Message{
				Annotations: map[string]string{"note": "a\x00b"},
			}),
			`annotations["note"] contains a NUL byte`,
		)

		extraFields, err := structpb.NewStruct(map[string]any{"k": "v\x00al"})
		require.NoError(t, err)
		require.EqualError(t,
			ValidateNoNulBytes(&aipb.Message{
				Blocks: []*aipb.Block{{ExtraFields: extraFields}},
			}),
			`blocks[0].extra_fields.fields["k"].string_value contains a NUL byte`,
		)

		detailAny := &anypb.Any{}
		require.NoError(t, anypb.MarshalFrom(detailAny, &errdetails.LocalizedMessage{Locale: "en-US", Message: "bad\x00input"}, proto.MarshalOptions{Deterministic: true}))
		require.EqualError(t,
			ValidateNoNulBytes(&aipb.Message{
				Status: &spb.Status{Details: []*anypb.Any{detailAny}},
			}),
			"status.details[0].message contains a NUL byte",
		)
	})
}

func TestStripNulBytes(t *testing.T) {
	t.Run("nil and clean messages report unmodified", func(t *testing.T) {
		require.False(t, StripNulBytes(nil))
		require.False(t, StripNulBytes(&aipb.Message{
			Role:   aipb.Role_ROLE_USER,
			Blocks: []*aipb.Block{{Content: &aipb.Block_Text{Text: "clean"}}},
		}))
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

		detailAny := &anypb.Any{}
		require.NoError(t, anypb.MarshalFrom(detailAny, &errdetails.LocalizedMessage{Locale: "en-US", Message: "bad\x00input"}, proto.MarshalOptions{Deterministic: true}))
		expectedDetailAny := &anypb.Any{}
		require.NoError(t, anypb.MarshalFrom(expectedDetailAny, &errdetails.LocalizedMessage{Locale: "en-US", Message: "badinput"}, proto.MarshalOptions{Deterministic: true}))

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
					Content: &aipb.Block_Image{
						Image: &aipb.Image{
							Source:    &aipb.Image_Data{Data: binaryPayload},
							MediaType: "image/png",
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
					Content: &aipb.Block_Image{
						Image: &aipb.Image{
							Source:    &aipb.Image_Data{Data: binaryPayload},
							MediaType: "image/png",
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

		require.True(t, StripNulBytes(message))
		require.Empty(t, cmp.Diff(expected, message, protocmp.Transform()))
	})

	t.Run("map key collisions preserve clean keys and resolve dirty keys deterministically", func(t *testing.T) {
		message := &aipb.Message{
			Annotations: map[string]string{
				"key":     "clean-value",
				"k\x00ey": "dirty-value",
				"a\x00bc": "first",
				"ab\x00c": "second",
			},
		}
		expected := &aipb.Message{
			Annotations: map[string]string{
				"key": "clean-value",
				"abc": "first",
			},
		}

		require.True(t, StripNulBytes(message))
		require.Empty(t, cmp.Diff(expected, message, protocmp.Transform()))
	})
}
