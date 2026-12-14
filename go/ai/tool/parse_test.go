package tool

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"

	pb "github.com/malonaz/core/genproto/ai/ai_engine/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
	"github.com/malonaz/core/go/pbutil/pbjson"
	"github.com/malonaz/core/go/pbutil/pbreflection"
)

func TestPruneArguments(t *testing.T) {
	t.Run("drops hallucinated sibling outside the mask", func(t *testing.T) {
		// Regression: model emitted update_mask as an object on an
		// UpdateContactRequest whose schema only exposed contact.metadata.insights,
		// crashing BuildMessage before mask application.
		fieldMask := pbfieldmask.FromPaths("contact.metadata.insights")
		arguments := map[string]any{
			"update_mask": map[string]any{"paths": []any{"contact"}},
			"contact": map[string]any{
				"metadata": map[string]any{
					"insights": []any{"prefers morning appointments"},
				},
			},
		}
		prunedArguments := pruneArguments(arguments, "", fieldMask)
		require.Equal(t, map[string]any{
			"contact": map[string]any{
				"metadata": map[string]any{
					"insights": []any{"prefers morning appointments"},
				},
			},
		}, prunedArguments)
	})

	t.Run("strips disallowed siblings at every ancestor level", func(t *testing.T) {
		fieldMask := pbfieldmask.FromPaths("contact.metadata.insights")
		arguments := map[string]any{
			"contact": map[string]any{
				"name": "contacts/123",
				"metadata": map[string]any{
					"insights":       []any{"note"},
					"phone_number":   "+15551234567",
					"classification": "CONTACT_CLASSIFICATION_LEGITIMATE",
				},
			},
		}
		prunedArguments := pruneArguments(arguments, "", fieldMask)
		require.Equal(t, map[string]any{
			"contact": map[string]any{
				"metadata": map[string]any{
					"insights": []any{"note"},
				},
			},
		}, prunedArguments)
	})

	t.Run("keeps entire subtree under a mask path", func(t *testing.T) {
		fieldMask := pbfieldmask.FromPaths("contact_address.metadata.postal_address")
		arguments := map[string]any{
			"contact_address": map[string]any{
				"metadata": map[string]any{
					"postal_address": map[string]any{
						"region_code":   "US",
						"address_lines": []any{"1 Main St"},
					},
				},
			},
		}
		prunedArguments := pruneArguments(arguments, "", fieldMask)
		require.Equal(t, arguments, prunedArguments)
	})

	t.Run("keeps multiple leaf mask paths and drops the rest", func(t *testing.T) {
		fieldMask := pbfieldmask.FromPaths(
			"contact_point.name",
			"contact_point.given_name",
		)
		arguments := map[string]any{
			"contact_point": map[string]any{
				"name":         "contacts/123/points/456",
				"given_name":   "Jane",
				"family_name":  "Doe",
				"phone_number": "+15551234567",
			},
		}
		prunedArguments := pruneArguments(arguments, "", fieldMask)
		require.Equal(t, map[string]any{
			"contact_point": map[string]any{
				"name":       "contacts/123/points/456",
				"given_name": "Jane",
			},
		}, prunedArguments)
	})

	t.Run("prunes each element of a list at an ancestor position", func(t *testing.T) {
		fieldMask := pbfieldmask.FromPaths("items.title")
		arguments := map[string]any{
			"items": []any{
				map[string]any{"title": "a", "quantity": float64(1)},
				map[string]any{"title": "b"},
				"not-an-object", // Non-object elements are passed through untouched.
			},
		}
		prunedArguments := pruneArguments(arguments, "", fieldMask)
		require.Equal(t, map[string]any{
			"items": []any{
				map[string]any{"title": "a"},
				map[string]any{"title": "b"},
				"not-an-object",
			},
		}, prunedArguments)
	})

	t.Run("drops scalar where the mask expects a subtree", func(t *testing.T) {
		fieldMask := pbfieldmask.FromPaths("contact.metadata.insights")
		arguments := map[string]any{
			"contact": "contacts/123", // Cannot contain metadata.insights.
		}
		prunedArguments := pruneArguments(arguments, "", fieldMask)
		require.Empty(t, prunedArguments)
	})

	t.Run("wildcard mask keeps everything", func(t *testing.T) {
		fieldMask := pbfieldmask.FromPaths(pbfieldmask.WildcardPath)
		arguments := map[string]any{
			"anything": map[string]any{"goes": true},
			"here":     float64(1),
		}
		prunedArguments := pruneArguments(arguments, "", fieldMask)
		require.Equal(t, arguments, prunedArguments)
	})

	t.Run("empty arguments", func(t *testing.T) {
		fieldMask := pbfieldmask.FromPaths("contact.metadata.insights")
		require.Empty(t, pruneArguments(map[string]any{}, "", fieldMask))
		require.Empty(t, pruneArguments(nil, "", fieldMask))
	})
}

func TestMaskAllowsSubtree(t *testing.T) {
	fieldMask := pbfieldmask.FromPaths("contact.metadata.insights")

	t.Run("exact path", func(t *testing.T) {
		require.True(t, maskAllowsSubtree("contact.metadata.insights", fieldMask))
	})

	t.Run("descendant of mask path", func(t *testing.T) {
		require.True(t, maskAllowsSubtree("contact.metadata.insights.anything", fieldMask))
	})

	t.Run("ancestor of mask path", func(t *testing.T) {
		require.False(t, maskAllowsSubtree("contact", fieldMask))
		require.False(t, maskAllowsSubtree("contact.metadata", fieldMask))
	})

	t.Run("unrelated path", func(t *testing.T) {
		require.False(t, maskAllowsSubtree("update_mask", fieldMask))
	})

	t.Run("prefix that is not a path segment boundary", func(t *testing.T) {
		// "contact.metadata.insights_extra" must not match "contact.metadata.insights".
		require.False(t, maskAllowsSubtree("contact.metadata.insights_extra", fieldMask))
	})

	t.Run("wildcard", func(t *testing.T) {
		wildcardMask := pbfieldmask.FromPaths(pbfieldmask.WildcardPath)
		require.True(t, maskAllowsSubtree("anything.at.all", wildcardMask))
	})
}

func TestUnwrapArgumentsEnvelope(t *testing.T) {
	t.Run("unwraps a single JSON-encoded arguments key", func(t *testing.T) {
		// Regression: model emitted the whole request as one stringified
		// "arguments" field.
		arguments := map[string]any{
			"arguments": `{"parent": "organizations/malonaz/contacts/zach", "project": {"title": "Roof Replacement"}}`,
		}
		require.Equal(t, map[string]any{
			"parent":  "organizations/malonaz/contacts/zach",
			"project": map[string]any{"title": "Roof Replacement"},
		}, unwrapArgumentsEnvelope(arguments))
	})

	t.Run("unwraps despite an Execute-style tool_name sibling", func(t *testing.T) {
		// Regression: model emitted Execute-tool shape on a discovered tool.
		arguments := map[string]any{
			"tool_name": "ProjectGateway_CreateQuote",
			"arguments": `{"parent": "organizations/malonaz/contacts/zach", "quote": {"title": "Roofing Estimate"}}`,
		}
		require.Equal(t, map[string]any{
			"parent": "organizations/malonaz/contacts/zach",
			"quote":  map[string]any{"title": "Roofing Estimate"},
		}, unwrapArgumentsEnvelope(arguments))
	})

	t.Run("unwraps a nested object envelope", func(t *testing.T) {
		arguments := map[string]any{
			"arguments": map[string]any{"parent": "organizations/malonaz"},
		}
		require.Equal(t, map[string]any{"parent": "organizations/malonaz"}, unwrapArgumentsEnvelope(arguments))
	})

	t.Run("leaves genuine arguments untouched", func(t *testing.T) {
		arguments := map[string]any{"parent": "organizations/malonaz"}
		require.Equal(t, arguments, unwrapArgumentsEnvelope(arguments))
	})

	t.Run("leaves a non-JSON arguments value untouched", func(t *testing.T) {
		arguments := map[string]any{"arguments": "not json"}
		require.Equal(t, arguments, unwrapArgumentsEnvelope(arguments))
	})
}

func TestParseToolCallMessage(t *testing.T) {
	schema, err := pbreflection.NewSchema(protoregistry.GlobalFiles, []string{
		"malonaz.ai.ai_engine.v1.AiEngine",
	})
	require.NoError(t, err)
	schemaBuilder := pbjson.NewSchemaBuilder(schema)

	newToolCall := func(t *testing.T, fieldMask string) *aipb.ToolCall {
		t.Helper()
		arguments, err := structpb.NewStruct(map[string]any{
			"field_mask": fieldMask,
		})
		require.NoError(t, err)
		return &aipb.ToolCall{
			Id:        "call-1",
			Name:      "test_tool",
			Arguments: arguments,
			Annotations: map[string]string{
				aipb.Annotations.ProtoMessage.Key: "malonaz.ai.ai_engine.v1.SchemaConfiguration",
			},
		}
	}

	t.Run("valid field mask path succeeds", func(t *testing.T) {
		message, err := ParseToolCallMessage(schemaBuilder, newToolCall(t, "labels.payment_terms"))
		require.NoError(t, err)
		require.Equal(t, map[string]any{
			"field_mask": "labels.paymentTerms",
		}, message.AsMap())
	})

	t.Run("hyphenated field mask path returns InvalidArgument", func(t *testing.T) {
		_, err := ParseToolCallMessage(schemaBuilder, newToolCall(t, "labels.payment-terms"))
		require.True(t, status.HasCode(err, codes.InvalidArgument), "got: %v", err)
	})

	t.Run("quoted field mask path returns InvalidArgument", func(t *testing.T) {
		_, err := ParseToolCallMessage(schemaBuilder, newToolCall(t, `labels."subcontractor"`))
		require.True(t, status.HasCode(err, codes.InvalidArgument), "got: %v", err)
	})
}

func TestParseToolCallAny(t *testing.T) {
	schema, err := pbreflection.NewSchema(protoregistry.GlobalFiles, []string{
		"malonaz.ai.ai_engine.v1.AiEngine",
	})
	require.NoError(t, err)
	schemaBuilder := pbjson.NewSchemaBuilder(schema)

	for _, testCase := range []struct {
		name          string
		fieldMask     string
		expectedPaths []string
	}{
		{
			name:          "valid field mask path",
			fieldMask:     "labels.payment_terms",
			expectedPaths: []string{"labels.payment_terms"},
		},
		{
			name:          "hyphenated field mask path",
			fieldMask:     "labels.payment-terms",
			expectedPaths: []string{"labels.payment-terms"},
		},
		{
			name:          "backtick-quoted field mask path",
			fieldMask:     "labels.`payment-terms`",
			expectedPaths: []string{"labels.`payment-terms`"},
		},
		{
			name:          "namespaced field mask path",
			fieldMask:     "labels.onikisu.com/source",
			expectedPaths: []string{"labels.onikisu.com/source"},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			arguments, err := structpb.NewStruct(map[string]any{
				"field_mask": testCase.fieldMask,
			})
			require.NoError(t, err)
			toolCall := &aipb.ToolCall{
				Id:        "call-1",
				Name:      "test_tool",
				Arguments: arguments,
				Annotations: map[string]string{
					aipb.Annotations.ProtoMessage.Key: "malonaz.ai.ai_engine.v1.SchemaConfiguration",
				},
			}

			anyMessage, err := ParseToolCallAny(schemaBuilder, toolCall)
			require.NoError(t, err)

			actual, err := pbutil.ParseAny[*pb.SchemaConfiguration](anyMessage)
			require.NoError(t, err)
			expected := &pb.SchemaConfiguration{
				FieldMask: &fieldmaskpb.FieldMask{Paths: testCase.expectedPaths},
			}
			grpcrequire.Equal(t, expected, actual)
		})
	}
}

func TestParseToolCall(t *testing.T) {
	schema, err := pbreflection.NewSchema(protoregistry.GlobalFiles, []string{
		"malonaz.ai.ai_engine.v1.AiEngine",
	})
	require.NoError(t, err)
	schemaBuilder := pbjson.NewSchemaBuilder(schema)

	newMessageToolCall := func(t *testing.T, fieldMask string) *aipb.ToolCall {
		t.Helper()
		arguments, err := structpb.NewStruct(map[string]any{
			"field_mask":      fieldMask,
			"tool_call_title": "Configure schema",
		})
		require.NoError(t, err)
		return &aipb.ToolCall{
			Id:        "call-1",
			Name:      "schema_configuration_tool",
			Arguments: arguments,
			Annotations: map[string]string{
				aipb.Annotations.ToolType.Key:     ToolTypeGenerateMessage,
				aipb.Annotations.ProtoMessage.Key: "malonaz.ai.ai_engine.v1.SchemaConfiguration",
			},
		}
	}

	newRPCToolCall := func(t *testing.T, fieldMask string) *aipb.ToolCall {
		t.Helper()
		arguments, err := structpb.NewStruct(map[string]any{
			"descriptor_reference": map[string]any{"message": "malonaz.ai.v1.ToolCall"},
			"schema_configuration": map[string]any{"field_mask": fieldMask},
			"response_read_mask":   "name,description",
			"tool_call_title":      "Create tool",
		})
		require.NoError(t, err)
		return &aipb.ToolCall{
			Id:        "call-1",
			Name:      "AiEngine_CreateTool",
			Arguments: arguments,
			Annotations: map[string]string{
				aipb.Annotations.ToolType.Key:     ToolTypeGenerateRPCRequest,
				aipb.Annotations.GrpcService.Key:  "malonaz.ai.ai_engine.v1.AiEngine",
				aipb.Annotations.GrpcMethod.Key:   "malonaz.ai.ai_engine.v1.AiEngine.CreateTool",
				aipb.Annotations.ProtoMessage.Key: "malonaz.ai.ai_engine.v1.CreateToolRequest",
			},
		}
	}

	t.Run("message tool default and struct encoding", func(t *testing.T) {
		expectedStruct, err := structpb.NewStruct(map[string]any{
			"field_mask": "labels.paymentTerms",
		})
		require.NoError(t, err)
		expectedResponse := &pb.ParseToolCallResponse{
			Result: &pb.ParseToolCallResponse_Message{Message: expectedStruct},
			Title:  "Configure schema",
		}

		for _, encoding := range []pb.PayloadEncoding{
			pb.PayloadEncoding_PAYLOAD_ENCODING_UNSPECIFIED,
			pb.PayloadEncoding_PAYLOAD_ENCODING_STRUCT,
		} {
			parseToolCallRequest := &pb.ParseToolCallRequest{
				ToolCall:        newMessageToolCall(t, "labels.payment_terms"),
				PayloadEncoding: encoding,
			}
			parseToolCallResponse, err := ParseToolCall(schemaBuilder, parseToolCallRequest)
			require.NoError(t, err)
			grpcrequire.Equal(t, expectedResponse, parseToolCallResponse)
		}
	})

	t.Run("message tool any encoding", func(t *testing.T) {
		for _, testCase := range []struct {
			name      string
			fieldMask string
		}{
			{name: "valid field mask", fieldMask: "labels.payment_terms"},
			{name: "hyphenated field mask", fieldMask: "labels.payment-terms"},
			{name: "backtick-quoted field mask", fieldMask: "labels.`payment-terms`"},
			{name: "namespaced field mask", fieldMask: "labels.onikisu.com/source"},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				parseToolCallRequest := &pb.ParseToolCallRequest{
					ToolCall:        newMessageToolCall(t, testCase.fieldMask),
					PayloadEncoding: pb.PayloadEncoding_PAYLOAD_ENCODING_ANY,
				}
				parseToolCallResponse, err := ParseToolCall(schemaBuilder, parseToolCallRequest)
				require.NoError(t, err)

				expectedMessage := &pb.SchemaConfiguration{
					FieldMask: &fieldmaskpb.FieldMask{Paths: []string{testCase.fieldMask}},
				}
				expectedAny, err := anypb.New(expectedMessage)
				require.NoError(t, err)
				expectedResponse := &pb.ParseToolCallResponse{
					Result: &pb.ParseToolCallResponse_AnyMessage{AnyMessage: expectedAny},
					Title:  "Configure schema",
				}
				grpcrequire.Equal(t, expectedResponse, parseToolCallResponse)

				unpacked, err := pbutil.ParseAny[*pb.SchemaConfiguration](parseToolCallResponse.GetAnyMessage())
				require.NoError(t, err)
				grpcrequire.Equal(t, expectedMessage, unpacked)
			})
		}
	})

	t.Run("rpc tool default and struct encoding", func(t *testing.T) {
		expectedStruct, err := structpb.NewStruct(map[string]any{
			"descriptor_reference": map[string]any{"message": "malonaz.ai.v1.ToolCall"},
			"schema_configuration": map[string]any{"field_mask": "labels.paymentTerms"},
		})
		require.NoError(t, err)
		expectedResponse := &pb.ParseToolCallResponse{
			Result: &pb.ParseToolCallResponse_Rpc{
				Rpc: &aipb.ToolCallRpc{
					ServiceFullName: "malonaz.ai.ai_engine.v1.AiEngine",
					MethodFullName:  "malonaz.ai.ai_engine.v1.AiEngine.CreateTool",
					Request:         expectedStruct,
					ReadMask:        &fieldmaskpb.FieldMask{Paths: []string{"description", "name"}},
				},
			},
			Title: "Create tool",
		}

		for _, encoding := range []pb.PayloadEncoding{
			pb.PayloadEncoding_PAYLOAD_ENCODING_UNSPECIFIED,
			pb.PayloadEncoding_PAYLOAD_ENCODING_STRUCT,
		} {
			parseToolCallRequest := &pb.ParseToolCallRequest{
				ToolCall:        newRPCToolCall(t, "labels.payment_terms"),
				PayloadEncoding: encoding,
			}
			parseToolCallResponse, err := ParseToolCall(schemaBuilder, parseToolCallRequest)
			require.NoError(t, err)
			grpcrequire.Equal(t, expectedResponse, parseToolCallResponse)
		}
	})

	t.Run("rpc tool any encoding", func(t *testing.T) {
		for _, testCase := range []struct {
			name      string
			fieldMask string
		}{
			{name: "valid field mask", fieldMask: "labels.payment_terms"},
			{name: "hyphenated field mask", fieldMask: "labels.payment-terms"},
			{name: "backtick-quoted field mask", fieldMask: "labels.`payment-terms`"},
			{name: "namespaced field mask", fieldMask: "labels.onikisu.com/source"},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				parseToolCallRequest := &pb.ParseToolCallRequest{
					ToolCall:        newRPCToolCall(t, testCase.fieldMask),
					PayloadEncoding: pb.PayloadEncoding_PAYLOAD_ENCODING_ANY,
				}
				parseToolCallResponse, err := ParseToolCall(schemaBuilder, parseToolCallRequest)
				require.NoError(t, err)

				expectedCreateToolRequest := &pb.CreateToolRequest{
					DescriptorReference: &pb.DescriptorReference{
						FullName: &pb.DescriptorReference_Message{Message: "malonaz.ai.v1.ToolCall"},
					},
					SchemaConfiguration: &pb.SchemaConfiguration{
						FieldMask: &fieldmaskpb.FieldMask{Paths: []string{testCase.fieldMask}},
					},
				}
				expectedAny, err := anypb.New(expectedCreateToolRequest)
				require.NoError(t, err)
				expectedResponse := &pb.ParseToolCallResponse{
					Result: &pb.ParseToolCallResponse_Rpc{
						Rpc: &aipb.ToolCallRpc{
							ServiceFullName: "malonaz.ai.ai_engine.v1.AiEngine",
							MethodFullName:  "malonaz.ai.ai_engine.v1.AiEngine.CreateTool",
							AnyRequest:      expectedAny,
							ReadMask:        &fieldmaskpb.FieldMask{Paths: []string{"description", "name"}},
						},
					},
					Title: "Create tool",
				}
				grpcrequire.Equal(t, expectedResponse, parseToolCallResponse)

				unpacked, err := pbutil.ParseAny[*pb.CreateToolRequest](parseToolCallResponse.GetRpc().GetAnyRequest())
				require.NoError(t, err)
				grpcrequire.Equal(t, expectedCreateToolRequest, unpacked)
			})
		}
	})

	t.Run("unknown payload encoding returns InvalidArgument", func(t *testing.T) {
		parseToolCallRequest := &pb.ParseToolCallRequest{
			ToolCall:        newMessageToolCall(t, "labels.payment_terms"),
			PayloadEncoding: pb.PayloadEncoding(99),
		}
		_, err := ParseToolCall(schemaBuilder, parseToolCallRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}
