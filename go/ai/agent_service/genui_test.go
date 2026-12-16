package agent_service

import (
	"maps"
	"slices"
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
	t.Run("valid_resource_names", func(t *testing.T) {
		form := &genuipb.SecretForm{
			Title: "Credentials",
			Fields: []*genuipb.SecretField{
				{
					ResourceName: "organizations/hearth/users/alice/secrets/openai-api-key",
					Description:  "API key with read access",
				},
				{
					ResourceName: "organizations/hearth/users/alice/secrets/portal-password",
				},
			},
		}
		require.NoError(t, protovalidate.Validate(form))
	})

	t.Run("empty_resource_name_rejected", func(t *testing.T) {
		form := &genuipb.SecretForm{
			Fields: []*genuipb.SecretField{{ResourceName: ""}},
		}
		require.Error(t, protovalidate.Validate(form))
	})

	t.Run("empty_fields_rejected", func(t *testing.T) {
		require.Error(t, protovalidate.Validate(&genuipb.SecretForm{Title: "Empty"}))
	})

	t.Run("duplicate_resource_names_rejected", func(t *testing.T) {
		form := &genuipb.SecretForm{
			Fields: []*genuipb.SecretField{
				{ResourceName: "organizations/hearth/users/alice/secrets/openai-api-key"},
				{ResourceName: "organizations/hearth/users/alice/secrets/openai-api-key"},
			},
		}
		require.Error(t, protovalidate.Validate(form))
	})
}

func TestGenui_SecretFormResponseValidation(t *testing.T) {
	components, err := newGenuiComponents()
	require.NoError(t, err)

	t.Run("valid_resource_names", func(t *testing.T) {
		expected := &genuipb.InputResponse{
			ComponentId: "call-1",
			Response: &genuipb.InputResponse_SecretForm{
				SecretForm: &genuipb.SecretFormResponse{
					ResourceNames: []string{
						"organizations/hearth/users/alice/secrets/openai-api-key",
						"organizations/hearth/users/alice/secrets/portal-password",
					},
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

	t.Run("empty_resource_names_allowed", func(t *testing.T) {
		toolResult := &aipb.ToolResult{}
		require.NoError(t, genuipb.Annotations.InputResponse.Set(toolResult, &genuipb.InputResponse{
			ComponentId: "call-2",
			Response: &genuipb.InputResponse_SecretForm{
				SecretForm: &genuipb.SecretFormResponse{},
			},
		}))
		require.NoError(t, components.validateInputResponse("Generate_SecretForm", "call-2", toolResult))
	})

	t.Run("duplicate_resource_names_rejected", func(t *testing.T) {
		toolResult := &aipb.ToolResult{}
		require.NoError(t, genuipb.Annotations.InputResponse.Set(toolResult, &genuipb.InputResponse{
			ComponentId: "call-dup",
			Response: &genuipb.InputResponse_SecretForm{
				SecretForm: &genuipb.SecretFormResponse{
					ResourceNames: []string{
						"organizations/hearth/users/alice/secrets/openai-api-key",
						"organizations/hearth/users/alice/secrets/openai-api-key",
					},
				},
			},
		}))
		err := components.validateInputResponse("Generate_SecretForm", "call-dup", toolResult)
		require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument for duplicate resource_names, got %v", err)
	})

	t.Run("empty_resource_name_item_rejected", func(t *testing.T) {
		toolResult := &aipb.ToolResult{}
		require.NoError(t, genuipb.Annotations.InputResponse.Set(toolResult, &genuipb.InputResponse{
			ComponentId: "call-3",
			Response: &genuipb.InputResponse_SecretForm{
				SecretForm: &genuipb.SecretFormResponse{ResourceNames: []string{""}},
			},
		}))
		err := components.validateInputResponse("Generate_SecretForm", "call-3", toolResult)
		require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument for empty resource_name, got %v", err)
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
