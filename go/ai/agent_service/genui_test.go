package agent_service

import (
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	genuipb "github.com/malonaz/core/genproto/ai/genui/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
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

	properties := component.tool.GetJsonSchema().GetProperties()
	require.Contains(t, properties, "title")
	require.Contains(t, properties, "description")
	require.Contains(t, properties, "submit_label")
	require.Contains(t, properties, "fields")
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
				Title:       "API Credentials",
				Description: "Provide your keys.",
				SubmitLabel: "Save",
				Fields: []*genuipb.SecretField{
					{Id: id, Label: "API Key", Required: true},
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
	for _, tc := range invalidIDs {
		t.Run("invalid_id/"+tc.name, func(t *testing.T) {
			form := &genuipb.SecretForm{
				Fields: []*genuipb.SecretField{
					{Id: tc.id, Label: "API Key"},
				},
			}
			require.Error(t, protovalidate.Validate(form))
		})
	}

	t.Run("empty_fields_rejected", func(t *testing.T) {
		require.Error(t, protovalidate.Validate(&genuipb.SecretForm{Title: "Empty"}))
	})

	t.Run("missing_label_rejected", func(t *testing.T) {
		require.Error(t, protovalidate.Validate(&genuipb.SecretForm{
			Fields: []*genuipb.SecretField{{Id: "OPENAI_API_KEY"}},
		}))
	})
}

func TestGenui_SecretFormResponseValidation(t *testing.T) {
	components, err := newGenuiComponents()
	require.NoError(t, err)

	t.Run("valid_saved_ids", func(t *testing.T) {
		toolResult := &aipb.ToolResult{}
		require.NoError(t, genuipb.Annotations.InputResponse.Set(toolResult, &genuipb.InputResponse{
			ComponentId: "call-1",
			Response: &genuipb.InputResponse_SecretForm{
				SecretForm: &genuipb.SecretFormResponse{
					SavedIds: []string{"OPENAI_API_KEY", "STRIPE_SECRET_KEY"},
				},
			},
		}))
		require.NoError(t, components.validateInputResponse("Generate_SecretForm", "call-1", toolResult))
		require.Contains(t, toolResult.GetContent(), "OPENAI_API_KEY")
		require.Contains(t, toolResult.GetContent(), "STRIPE_SECRET_KEY")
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
