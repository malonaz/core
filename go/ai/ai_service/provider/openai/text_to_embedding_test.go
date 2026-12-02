package openai

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
)

func TestNewEmbeddingRequest(t *testing.T) {
	model := &aipb.Model{ProviderModelId: "text-embedding-3-small", Embedding: &aipb.EmbeddingModelConfig{Dimensions: 1536, MinDimensions: 1}}
	for _, tc := range []struct {
		name       string
		dimensions int32
		expected   string
	}{
		{name: "native size", dimensions: 1536, expected: `{"model": "text-embedding-3-small", "input": ["a", "b"], "encoding_format": "float"}`},
		{name: "shortened", dimensions: 256, expected: `{"model": "text-embedding-3-small", "input": ["a", "b"], "dimensions": 256, "encoding_format": "float"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := &aiservicepb.TextToEmbeddingRequest{Texts: []string{"a", "b"}, Task: aiservicepb.EmbeddingTask_EMBEDDING_TASK_QUERY, Dimensions: tc.dimensions}
			bytes, err := json.Marshal(newEmbeddingRequest(model, request))
			require.NoError(t, err)
			require.JSONEq(t, tc.expected, string(bytes))
		})
	}
}

func TestEmbeddingResponse(t *testing.T) {
	parse := func(t *testing.T, body string) *embeddingResponse {
		response := &embeddingResponse{}
		require.NoError(t, json.Unmarshal([]byte(body), response))
		return response
	}

	t.Run("reordered by index", func(t *testing.T) {
		response := parse(t, `{"data": [{"index": 1, "embedding": [0, 1]}, {"index": 0, "embedding": [1, 0]}], "usage": {"prompt_tokens": 7, "total_tokens": 7}}`)
		embeddings, err := response.embeddings(2)
		require.NoError(t, err)
		require.Equal(t, []float32{1, 0}, embeddings[0].GetValues())
		require.Equal(t, []float32{0, 1}, embeddings[1].GetValues())
		require.Equal(t, int64(7), response.Usage.PromptTokens)
	})

	t.Run("missing index", func(t *testing.T) {
		_, err := parse(t, `{"data": [{"index": 0, "embedding": [1]}]}`).embeddings(2)
		require.ErrorContains(t, err, "no embedding for text [1]")
	})

	t.Run("duplicate index", func(t *testing.T) {
		_, err := parse(t, `{"data": [{"index": 0, "embedding": [1]}, {"index": 0, "embedding": [1]}]}`).embeddings(2)
		require.ErrorContains(t, err, "unexpected embedding index 0")
	})
}
