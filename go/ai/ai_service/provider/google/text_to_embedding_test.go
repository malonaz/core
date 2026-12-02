package google

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
)

func TestNewBatchEmbedRequest(t *testing.T) {
	settings, err := structpb.NewStruct(map[string]any{
		"EMBEDDING_TASK_QUERY":    map[string]any{"task_type": "RETRIEVAL_QUERY"},
		"EMBEDDING_TASK_DOCUMENT": map[string]any{"prefix": "title: none | text: "},
	})
	require.NoError(t, err)
	model := &aipb.Model{
		ProviderModelId:  "gemini-embedding-001",
		Embedding:        &aipb.EmbeddingModelConfig{Dimensions: 3072, MinDimensions: 128},
		ProviderSettings: settings,
	}

	t.Run("task type and shortened", func(t *testing.T) {
		request := &aiservicepb.TextToEmbeddingRequest{Texts: []string{"a", "b"}, Task: aiservicepb.EmbeddingTask_EMBEDDING_TASK_QUERY, Dimensions: 768}
		bytes, err := json.Marshal(newBatchEmbedRequest(model, request))
		require.NoError(t, err)
		require.JSONEq(t, `{"requests": [
			{"model": "models/gemini-embedding-001", "content": {"parts": [{"text": "a"}]}, "taskType": "RETRIEVAL_QUERY", "outputDimensionality": 768},
			{"model": "models/gemini-embedding-001", "content": {"parts": [{"text": "b"}]}, "taskType": "RETRIEVAL_QUERY", "outputDimensionality": 768}
		]}`, string(bytes))
	})

	t.Run("prefix and native size", func(t *testing.T) {
		request := &aiservicepb.TextToEmbeddingRequest{Texts: []string{"a"}, Task: aiservicepb.EmbeddingTask_EMBEDDING_TASK_DOCUMENT, Dimensions: 3072}
		bytes, err := json.Marshal(newBatchEmbedRequest(model, request))
		require.NoError(t, err)
		require.JSONEq(t, `{"requests": [{"model": "models/gemini-embedding-001", "content": {"parts": [{"text": "title: none | text: a"}]}}]}`, string(bytes))
	})

	t.Run("task left out of the settings", func(t *testing.T) {
		request := &aiservicepb.TextToEmbeddingRequest{Texts: []string{"a"}, Dimensions: 3072}
		bytes, err := json.Marshal(newBatchEmbedRequest(model, request))
		require.NoError(t, err)
		require.JSONEq(t, `{"requests": [{"model": "models/gemini-embedding-001", "content": {"parts": [{"text": "a"}]}}]}`, string(bytes))
	})
}
