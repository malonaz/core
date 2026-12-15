package agent_service

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"

	genuipb "github.com/malonaz/core/genproto/ai/genui/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
)

func TestGenui_SecretFormRegistration(t *testing.T) {
	components, err := newGenuiComponents()
	require.NoError(t, err)

	component, ok := components.idToComponent["SecretForm"]
	require.True(t, ok, "SecretForm must be registered by id")
	require.Same(t, component, components.toolNameToComponent["Generate_SecretForm"])
	require.Equal(t, "toolSets/genui/tools/SecretForm", component.resourceName)
	require.True(t, component.input)
	require.Contains(t, component.tool.GetDescription(), "SecretForm")
	require.Contains(t, component.tool.GetDescription(), "END YOUR TURN")

	propertyNames := slices.Sorted(maps.Keys(component.tool.GetJsonSchema().GetProperties()))
	require.Equal(t, []string{"fields", "title", "tool_call_title"}, propertyNames)
}

func TestGenui_SecretFormValidation(t *testing.T) {
	validIDs := []string{
		"A",
		"A1",
		"OPENAI_API_KEY",
		"FOO_BAR_2",
		"X_1_Y",
		strings.Repeat("A", 63),
	}
	for _, id := range validIDs {
		t.Run("valid_id/"+id, func(t *testing.T) {
			form := &genuipb.SecretForm{
				Title: "API Credentials",
				Fields: []*genuipb.SecretField{
					{Id: id, Description: "API key with read access"},
				},
			}
			require.NoError(t, protovalidate.Validate(form))
		})
	}

	invalidIDs := []struct {
		name string
		id   string
	}{
		{"empty", ""},
		{"lowercase", "openai_api_key"},
		{"mixed_case", "OpenAI_Key"},
		{"leading_digit", "1ABC"},
		{"leading_underscore", "_FOO"},
		{"trailing_underscore", "FOO_"},
		{"double_underscore", "FOO__BAR"},
		{"hyphen", "FOO-BAR"},
		{"space", "FOO BAR"},
		{"too_long", strings.Repeat("A", 64)},
	}
	for _, testCase := range invalidIDs {
		t.Run("invalid_id/"+testCase.name, func(t *testing.T) {
			form := &genuipb.SecretForm{
				Fields: []*genuipb.SecretField{
					{Id: testCase.id},
				},
			}
			require.Error(t, protovalidate.Validate(form))
		})
	}

	t.Run("empty_fields_rejected", func(t *testing.T) {
		require.Error(t, protovalidate.Validate(&genuipb.SecretForm{Title: "Empty"}))
	})

	t.Run("duplicate_field_ids_rejected", func(t *testing.T) {
		form := &genuipb.SecretForm{
			Fields: []*genuipb.SecretField{
				{Id: "OPENAI_API_KEY"},
				{Id: "OPENAI_API_KEY"},
			},
		}
		require.Error(t, protovalidate.Validate(form))
	})
}

func TestGenui_SecretFormResponseValidation(t *testing.T) {
	components, err := newGenuiComponents()
	require.NoError(t, err)

	t.Run("valid_saved_ids", func(t *testing.T) {
		expected := &genuipb.InputResponse{
			ComponentId: "call-1",
			Response: &genuipb.InputResponse_SecretForm{
				SecretForm: &genuipb.SecretFormResponse{
					SavedIds: []string{"OPENAI_API_KEY", "STRIPE_SECRET_KEY"},
				},
			},
		}
		toolResult := &aipb.ToolResult{}
		require.NoError(t, genuipb.Annotations.InputResponse.Set(toolResult, expected))
		require.NoError(t, components.validateInputResponse("Generate_SecretForm", "call-1", toolResult))

		actual := &genuipb.InputResponse{}
		require.NoError(t, pbutil.JSONUnmarshal([]byte(toolResult.GetContent()), actual))
		require.Empty(t, cmp.Diff(expected, actual, protocmp.Transform()))
	})

	t.Run("empty_saved_ids_allowed", func(t *testing.T) {
		toolResult := &aipb.ToolResult{}
		require.NoError(t, genuipb.Annotations.InputResponse.Set(toolResult, &genuipb.InputResponse{
			ComponentId: "call-2",
			Response: &genuipb.InputResponse_SecretForm{
				SecretForm: &genuipb.SecretFormResponse{},
			},
		}))
		require.NoError(t, components.validateInputResponse("Generate_SecretForm", "call-2", toolResult))
	})

	t.Run("duplicate_saved_ids_rejected", func(t *testing.T) {
		toolResult := &aipb.ToolResult{}
		require.NoError(t, genuipb.Annotations.InputResponse.Set(toolResult, &genuipb.InputResponse{
			ComponentId: "call-dup",
			Response: &genuipb.InputResponse_SecretForm{
				SecretForm: &genuipb.SecretFormResponse{
					SavedIds: []string{"OPENAI_API_KEY", "OPENAI_API_KEY"},
				},
			},
		}))
		err := components.validateInputResponse("Generate_SecretForm", "call-dup", toolResult)
		require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument for duplicate saved_ids, got %v", err)
	})

	t.Run("invalid_saved_id_rejected", func(t *testing.T) {
		for _, badID := range []string{"", "lowercase_key", "BAD-KEY", "1INVALID", strings.Repeat("A", 64)} {
			toolResult := &aipb.ToolResult{}
			require.NoError(t, genuipb.Annotations.InputResponse.Set(toolResult, &genuipb.InputResponse{
				ComponentId: "call-3",
				Response: &genuipb.InputResponse_SecretForm{
					SecretForm: &genuipb.SecretFormResponse{SavedIds: []string{badID}},
				},
			}))
			err := components.validateInputResponse("Generate_SecretForm", "call-3", toolResult)
			require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument for saved_id %q, got %v", badID, err)
		}
	})

	t.Run("wrong_response_variant_rejected", func(t *testing.T) {
		toolResult := &aipb.ToolResult{}
		require.NoError(t, genuipb.Annotations.InputResponse.Set(toolResult, &genuipb.InputResponse{
			ComponentId: "call-4",
			Response: &genuipb.InputResponse_Form{
				Form: &genuipb.FormResponse{
					Values: []*genuipb.FormFieldValue{
						{FieldId: "OPENAI_API_KEY", Value: &genuipb.FormFieldValue_Text{Text: "sk-secret"}},
					},
				},
			},
		}))
		err := components.validateInputResponse("Generate_SecretForm", "call-4", toolResult)
		require.True(t, status.HasCode(err, codes.InvalidArgument))
	})
}
