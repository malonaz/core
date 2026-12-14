package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"

	aienginepb "github.com/malonaz/core/genproto/ai/ai_engine/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	aitool "github.com/malonaz/core/go/ai/tool"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/pbutil"
)

const serviceFullName = "malonaz.ai.ai_engine.v1.AiEngine"

func createServiceToolSet(t *testing.T, discoveredMethodNames ...string) *aipb.ToolSet {
	t.Helper()
	createServiceToolSetRequest := &aienginepb.CreateServiceToolSetRequest{
		ServiceFullName:       serviceFullName,
		DiscoveredMethodNames: discoveredMethodNames,
	}
	toolSet, err := aiEngineClient.CreateServiceToolSet(ctx, createServiceToolSetRequest)
	require.NoError(t, err)
	// The self-reflection descriptors carry no source comments, so tool
	// descriptions come back empty; backfill them to satisfy the
	// ParseToolCallRequest validation when the tool set is echoed back.
	for _, tool := range toolSet.GetTools() {
		if tool.GetDescription() == "" {
			tool.Description = tool.GetName()
		}
	}
	return toolSet
}

func toolByName(t *testing.T, toolSet *aipb.ToolSet, name string) *aipb.Tool {
	t.Helper()
	for _, tool := range toolSet.GetTools() {
		if tool.GetName() == name {
			return tool
		}
	}
	t.Fatalf("tool %q not found in tool set %q", name, toolSet.GetName())
	return nil
}

func TestCreateServiceToolSet(t *testing.T) {
	toolSet := createServiceToolSet(t, "CreateTool")
	require.Equal(t, serviceFullName, toolSet.GetName())
	require.Equal(t, "AiEngine_Discover", toolSet.GetDiscoveryTool().GetName())
	require.Equal(t, serviceFullName, toolSet.GetDiscoveryTool().GetAnnotations()[aipb.Annotations.ToolSetName.Key])

	// CreateTool is pre-discovered: available without a discovery tool call.
	preDiscoveredTool := toolByName(t, toolSet, "AiEngine_CreateTool")
	require.Equal(t, aip.LabelValueTrue, preDiscoveredTool.GetAnnotations()[aipb.Annotations.PreDiscoveredTool.Key])
	require.Equal(t, aip.LabelValueFalse, preDiscoveredTool.GetAnnotations()[aipb.Annotations.DiscoverableTool.Key])

	// Every other method is discoverable, and called directly once discovered.
	discoverableTool := toolByName(t, toolSet, "AiEngine_ParseToolCall")
	require.Equal(t, aip.LabelValueTrue, discoverableTool.GetAnnotations()[aipb.Annotations.DiscoverableTool.Key])
	require.Equal(t, aitool.ToolTypeGenerateRPCRequest, discoverableTool.GetAnnotations()[aipb.Annotations.ToolType.Key])
	require.NotNil(t, discoverableTool.GetJsonSchema())
}

func TestCreateServiceToolSetUnknownMethodName(t *testing.T) {
	// Clients older than a method's removal still name it: their error, not ours.
	createServiceToolSetRequest := &aienginepb.CreateServiceToolSetRequest{
		ServiceFullName: serviceFullName,
		MethodNames:     []string{"CreateTool", "RemovedMethod"},
	}
	_, err := aiEngineClient.CreateServiceToolSet(ctx, createServiceToolSetRequest)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestParseToolCallDiscovery(t *testing.T) {
	toolSet := createServiceToolSet(t)
	arguments, err := structpb.NewStruct(map[string]any{"tools": []any{"AiEngine_CreateTool"}})
	require.NoError(t, err)
	parseToolCallRequest := &aienginepb.ParseToolCallRequest{
		ToolCall: &aipb.ToolCall{
			Id:          "call-1",
			Name:        toolSet.GetDiscoveryTool().GetName(),
			Arguments:   arguments,
			Annotations: toolSet.GetDiscoveryTool().GetAnnotations(),
		},
		ToolSets: []*aipb.ToolSet{toolSet},
	}
	parseToolCallResponse, err := aiEngineClient.ParseToolCall(ctx, parseToolCallRequest)
	require.NoError(t, err)
	discovery := parseToolCallResponse.GetDiscovery()
	require.NotNil(t, discovery)
	require.Equal(t, serviceFullName, discovery.GetToolSetName())
	require.Equal(t, []string{"AiEngine_CreateTool"}, discovery.GetToolNames())
}

func TestParseToolCallDirect(t *testing.T) {
	// Discovered tools are called directly by name: parsing resolves the
	// tool's RPC from its own annotations.
	toolSet := createServiceToolSet(t)
	tool := toolByName(t, toolSet, "AiEngine_CreateDiscoveryTool")
	arguments, err := structpb.NewStruct(map[string]any{"name": "MyDiscover", "description": "My discovery tool"})
	require.NoError(t, err)
	parseToolCallRequest := &aienginepb.ParseToolCallRequest{
		ToolCall: &aipb.ToolCall{
			Id:          "call-1",
			Name:        tool.GetName(),
			Arguments:   arguments,
			Annotations: tool.GetAnnotations(),
		},
		ToolSets: []*aipb.ToolSet{toolSet},
	}
	parseToolCallResponse, err := aiEngineClient.ParseToolCall(ctx, parseToolCallRequest)
	require.NoError(t, err)

	rpc := parseToolCallResponse.GetRpc()
	require.NotNil(t, rpc)
	require.Equal(t, serviceFullName, rpc.GetServiceFullName())
	require.Equal(t, serviceFullName+".CreateDiscoveryTool", rpc.GetMethodFullName())
	require.Equal(t, "MyDiscover", rpc.GetRequest().AsMap()["name"])
}

func TestParseToolCallJSONNames(t *testing.T) {
	// Models sometimes emit protojson's camelCase names instead of the proto
	// names the schema shows; parsing must read them, never drop them.
	toolSet := createServiceToolSet(t)
	tool := toolByName(t, toolSet, "AiEngine_CreateTool")
	arguments, err := structpb.NewStruct(map[string]any{
		"descriptorReference": map[string]any{"message": "malonaz.ai.v1.ToolCall"},
		"schemaConfiguration": map[string]any{"withMaxDepth": 3},
	})
	require.NoError(t, err)
	parseToolCallRequest := &aienginepb.ParseToolCallRequest{
		ToolCall: &aipb.ToolCall{
			Id:          "call-1",
			Name:        tool.GetName(),
			Arguments:   arguments,
			Annotations: tool.GetAnnotations(),
		},
		ToolSets: []*aipb.ToolSet{toolSet},
	}
	parseToolCallResponse, err := aiEngineClient.ParseToolCall(ctx, parseToolCallRequest)
	require.NoError(t, err)

	request := parseToolCallResponse.GetRpc().GetRequest().AsMap()
	require.Equal(t, map[string]any{"message": "malonaz.ai.v1.ToolCall"}, request["descriptor_reference"])
	require.Equal(t, map[string]any{"with_max_depth": float64(3)}, request["schema_configuration"])
}

func TestParseToolCallInvalidFieldMask(t *testing.T) {
	toolSet := createServiceToolSet(t)
	tool := toolByName(t, toolSet, "AiEngine_CreateTool")

	for _, testCase := range []struct {
		name      string
		fieldMask string
	}{
		{name: "hyphenated path", fieldMask: "labels.payment-terms"},
		{name: "quoted path", fieldMask: `labels."subcontractor"`},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			arguments, err := structpb.NewStruct(map[string]any{
				"descriptor_reference": map[string]any{"message": "malonaz.ai.v1.ToolCall"},
				"schema_configuration": map[string]any{"field_mask": testCase.fieldMask},
			})
			require.NoError(t, err)
			parseToolCallRequest := &aienginepb.ParseToolCallRequest{
				ToolCall: &aipb.ToolCall{
					Id:          "call-1",
					Name:        tool.GetName(),
					Arguments:   arguments,
					Annotations: tool.GetAnnotations(),
				},
				ToolSets: []*aipb.ToolSet{toolSet},
			}
			_, err = aiEngineClient.ParseToolCall(ctx, parseToolCallRequest)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}

func TestParseToolCallAnyEncodingMessage(t *testing.T) {
	createToolRequest := &aienginepb.CreateToolRequest{
		DescriptorReference: &aienginepb.DescriptorReference{
			FullName: &aienginepb.DescriptorReference_Message{
				Message: "malonaz.ai.ai_engine.v1.SchemaConfiguration",
			},
		},
		SchemaConfiguration: &aienginepb.SchemaConfiguration{
			WithTitle: "Short title",
		},
	}
	tool, err := aiEngineClient.CreateTool(ctx, createToolRequest)
	require.NoError(t, err)

	for _, testCase := range []struct {
		name      string
		fieldMask string
	}{
		{name: "valid path", fieldMask: "labels.payment_terms"},
		{name: "hyphenated path", fieldMask: "labels.payment-terms"},
		{name: "backtick-quoted path", fieldMask: "labels.`payment-terms`"},
		{name: "namespaced path", fieldMask: "labels.onikisu.com/source"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			arguments, err := structpb.NewStruct(map[string]any{
				"field_mask":      testCase.fieldMask,
				"tool_call_title": "Update field mask",
			})
			require.NoError(t, err)
			parseToolCallRequest := &aienginepb.ParseToolCallRequest{
				ToolCall: &aipb.ToolCall{
					Id:          "call-1",
					Name:        tool.GetName(),
					Arguments:   arguments,
					Annotations: tool.GetAnnotations(),
				},
				PayloadEncoding: aienginepb.PayloadEncoding_PAYLOAD_ENCODING_ANY,
			}
			parseToolCallResponse, err := aiEngineClient.ParseToolCall(ctx, parseToolCallRequest)
			require.NoError(t, err)

			expectedMessage := &aienginepb.SchemaConfiguration{
				FieldMask: &fieldmaskpb.FieldMask{Paths: []string{testCase.fieldMask}},
			}
			expectedAny, err := anypb.New(expectedMessage)
			require.NoError(t, err)
			expectedResponse := &aienginepb.ParseToolCallResponse{
				Result: &aienginepb.ParseToolCallResponse_AnyMessage{AnyMessage: expectedAny},
				Title:  "Update field mask",
			}
			grpcrequire.Equal(t, expectedResponse, parseToolCallResponse)

			actualMessage, err := pbutil.ParseAny[*aienginepb.SchemaConfiguration](parseToolCallResponse.GetAnyMessage())
			require.NoError(t, err)
			grpcrequire.Equal(t, expectedMessage, actualMessage)
		})
	}
}

func TestParseToolCallAnyEncodingRPC(t *testing.T) {
	toolSet := createServiceToolSet(t)
	tool := toolByName(t, toolSet, "AiEngine_CreateTool")

	for _, testCase := range []struct {
		name      string
		fieldMask string
	}{
		{name: "valid path", fieldMask: "labels.payment_terms"},
		{name: "hyphenated path", fieldMask: "labels.payment-terms"},
		{name: "backtick-quoted path", fieldMask: "labels.`payment-terms`"},
		{name: "namespaced path", fieldMask: "labels.onikisu.com/source"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			arguments, err := structpb.NewStruct(map[string]any{
				"descriptor_reference": map[string]any{"message": "malonaz.ai.v1.ToolCall"},
				"schema_configuration": map[string]any{"field_mask": testCase.fieldMask},
			})
			require.NoError(t, err)
			parseToolCallRequest := &aienginepb.ParseToolCallRequest{
				ToolCall: &aipb.ToolCall{
					Id:          "call-1",
					Name:        tool.GetName(),
					Arguments:   arguments,
					Annotations: tool.GetAnnotations(),
				},
				ToolSets:        []*aipb.ToolSet{toolSet},
				PayloadEncoding: aienginepb.PayloadEncoding_PAYLOAD_ENCODING_ANY,
			}
			parseToolCallResponse, err := aiEngineClient.ParseToolCall(ctx, parseToolCallRequest)
			require.NoError(t, err)

			expectedCreateToolRequest := &aienginepb.CreateToolRequest{
				DescriptorReference: &aienginepb.DescriptorReference{
					FullName: &aienginepb.DescriptorReference_Message{Message: "malonaz.ai.v1.ToolCall"},
				},
				SchemaConfiguration: &aienginepb.SchemaConfiguration{
					FieldMask: &fieldmaskpb.FieldMask{Paths: []string{testCase.fieldMask}},
				},
			}
			expectedAny, err := anypb.New(expectedCreateToolRequest)
			require.NoError(t, err)
			expectedResponse := &aienginepb.ParseToolCallResponse{
				Result: &aienginepb.ParseToolCallResponse_Rpc{
					Rpc: &aipb.ToolCallRpc{
						ServiceFullName: serviceFullName,
						MethodFullName:  serviceFullName + ".CreateTool",
						AnyRequest:      expectedAny,
					},
				},
			}
			grpcrequire.Equal(t, expectedResponse, parseToolCallResponse)

			actualCreateToolRequest, err := pbutil.ParseAny[*aienginepb.CreateToolRequest](parseToolCallResponse.GetRpc().GetAnyRequest())
			require.NoError(t, err)
			grpcrequire.Equal(t, expectedCreateToolRequest, actualCreateToolRequest)
		})
	}
}

func TestParseToolCallInvalidPayloadEncoding(t *testing.T) {
	toolSet := createServiceToolSet(t)
	tool := toolByName(t, toolSet, "AiEngine_CreateTool")
	arguments, err := structpb.NewStruct(map[string]any{
		"descriptor_reference": map[string]any{"message": "malonaz.ai.v1.ToolCall"},
	})
	require.NoError(t, err)
	parseToolCallRequest := &aienginepb.ParseToolCallRequest{
		ToolCall: &aipb.ToolCall{
			Id:          "call-1",
			Name:        tool.GetName(),
			Arguments:   arguments,
			Annotations: tool.GetAnnotations(),
		},
		ToolSets:        []*aipb.ToolSet{toolSet},
		PayloadEncoding: aienginepb.PayloadEncoding(99),
	}
	_, err = aiEngineClient.ParseToolCall(ctx, parseToolCallRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
}
