package tool

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/structpb"

	aienginepb "github.com/malonaz/core/genproto/ai/ai_engine/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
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
		aienginepb.AiEngine_ServiceDesc.ServiceName,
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
