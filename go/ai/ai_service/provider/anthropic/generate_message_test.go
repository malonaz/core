package anthropic

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	jsonpb "github.com/malonaz/core/genproto/json/v1"
)

func TestToolSchemaKeywords(t *testing.T) {
	tool := &aipb.Tool{
		Name: "CreateReport",
		JsonSchema: &jsonpb.Schema{
			Type: "object",
			Properties: map[string]*jsonpb.Schema{
				"title": {Type: "string", MaxLength: 256},
				"labels": {
					Type:                 "object",
					AdditionalProperties: &jsonpb.Schema{Type: "string", MaxLength: 63},
				},
			},
			Required: []string{"title"},
		},
	}
	anthropicTool, err := pbToolToAnthropic(tool, false)
	require.NoError(t, err)
	bytes, err := json.Marshal(anthropicTool)
	require.NoError(t, err)

	var wire struct {
		InputSchema map[string]any `json:"input_schema"`
	}
	require.NoError(t, json.Unmarshal(bytes, &wire))
	require.Equal(t, map[string]any{
		"type": "object",
		"properties": map[string]any{
			"title": map[string]any{"type": "string", "maxLength": float64(256)},
			"labels": map[string]any{
				"type":                 "object",
				"additionalProperties": map[string]any{"type": "string", "maxLength": float64(63)},
			},
		},
		"required": []any{"title"},
	}, wire.InputSchema)
}

func TestCacheControlForTTL(t *testing.T) {
	type wireCacheControl struct {
		Type string `json:"type"`
		TTL  string `json:"ttl,omitempty"`
	}

	testCases := []struct {
		name     string
		ttl      *durationpb.Duration
		expected wireCacheControl
	}{
		{
			name:     "unset defaults to ephemeral without ttl",
			expected: wireCacheControl{Type: "ephemeral"},
		},
		{
			name:     "5m maps to 5m",
			ttl:      durationpb.New(5 * time.Minute),
			expected: wireCacheControl{Type: "ephemeral", TTL: "5m"},
		},
		{
			name:     "1h maps to 1h",
			ttl:      durationpb.New(time.Hour),
			expected: wireCacheControl{Type: "ephemeral", TTL: "1h"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			raw, err := json.Marshal(cacheControlForTTL(testCase.ttl))
			require.NoError(t, err)
			var actual wireCacheControl
			require.NoError(t, json.Unmarshal(raw, &actual))
			require.Equal(t, testCase.expected, actual)
		})
	}
}

func TestCacheWriteConsumption(t *testing.T) {
	pricing := &aipb.TttModelPricing{
		InputTokenPricePerMillion:           4,
		InputTokenCacheWritePricePerMillion: 5,
	}

	// 5m-only leaves Price zero for SetModelUsagePrices to apply the model's 5m rate.
	fiveMinuteUsage := anthropic.Usage{
		CacheCreationInputTokens: 1_000_000,
		CacheCreation:            anthropic.CacheCreation{Ephemeral5mInputTokens: 1_000_000},
	}
	require.Equal(t, &aipb.ResourceConsumption{Quantity: 1_000_000}, cacheWriteConsumption(fiveMinuteUsage, pricing))

	// Blended 5m + 1h computes exact price: 500k * $5/M + 500k * $8/M = $6.50.
	blendedUsage := anthropic.Usage{
		CacheCreationInputTokens: 1_000_000,
		CacheCreation: anthropic.CacheCreation{
			Ephemeral5mInputTokens: 500_000,
			Ephemeral1hInputTokens: 500_000,
		},
	}
	require.Equal(t, &aipb.ResourceConsumption{Quantity: 1_000_000, Price: 6.5}, cacheWriteConsumption(blendedUsage, pricing))
}
