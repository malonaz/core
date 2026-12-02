package mock

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func cosine(a, b []float32) float64 {
	var dot, normA, normB float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		normA += float64(a[i]) * float64(a[i])
		normB += float64(b[i]) * float64(b[i])
	}
	return dot / math.Sqrt(normA*normB)
}

func TestTextToEmbedding(t *testing.T) {
	model := &aipb.Model{Embedding: &aipb.EmbeddingModelConfig{Dimensions: 1536, MinDimensions: 1, MaxInputTokens: 8}}
	request := &aiservicepb.TextToEmbeddingRequest{
		Texts: []string{
			"Fix the leaking kitchen sink",
			"the kitchen SINK is leaking!",
			"Quarterly revenue report",
			"Fix the leaking kitchen sink",
			"?!",
		},
		Dimensions: 1536,
	}
	embeddings, modelUsage, err := NewClient().TextToEmbedding(context.Background(), model, request)
	require.NoError(t, err)
	require.Len(t, embeddings, 5)
	require.Equal(t, int64(5+5+3+5+1), modelUsage.GetInputToken().GetQuantity())
	for _, embedding := range embeddings {
		require.Len(t, embedding.GetValues(), 1536)
	}
	require.Equal(t, embeddings[0].GetValues(), embeddings[3].GetValues())
	require.Greater(t, cosine(embeddings[0].GetValues(), embeddings[1].GetValues()), 0.5)
	require.Less(t, cosine(embeddings[0].GetValues(), embeddings[2].GetValues()), 0.1)
	require.NotZero(t, cosine(embeddings[4].GetValues(), embeddings[4].GetValues()))

	t.Run("words cancelling out", func(t *testing.T) {
		// One dimension: "up" and "down" hash to opposite signs.
		request := &aiservicepb.TextToEmbeddingRequest{Texts: []string{"up down"}, Dimensions: 1}
		embeddings, _, err := NewClient().TextToEmbedding(context.Background(), model, request)
		require.NoError(t, err)
		require.NotZero(t, embeddings[0].GetValues()[0])
	})

	t.Run("over the token limit", func(t *testing.T) {
		request := &aiservicepb.TextToEmbeddingRequest{Texts: []string{"one two three four five six seven eight nine"}, Dimensions: 8}
		_, _, err := NewClient().TextToEmbedding(context.Background(), model, request)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}
