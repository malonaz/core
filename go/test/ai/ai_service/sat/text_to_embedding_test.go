package sat

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func dot(a, b *aiservicepb.Embedding) float64 {
	var sum float64
	for i := range a.GetValues() {
		sum += float64(a.GetValues()[i]) * float64(b.GetValues()[i])
	}
	return sum
}

func TestTextToEmbedding(t *testing.T) {
	t.Parallel()
	request := &aiservicepb.TextToEmbeddingRequest{
		Model: mockEmbeddingModel,
		Texts: []string{"Fix the leaking kitchen sink", "Quarterly revenue report", "The kitchen sink is leaking"},
		Task:  aiservicepb.EmbeddingTask_EMBEDDING_TASK_DOCUMENT,
	}
	response, err := aiServiceClient.TextToEmbedding(ctx, request)
	require.NoError(t, err)

	// One unit vector per text, in request order, at the model's default size.
	embeddings := response.GetEmbeddings()
	require.Len(t, embeddings, 3)
	for _, embedding := range embeddings {
		require.Len(t, embedding.GetValues(), 1536)
		require.InDelta(t, 1, math.Sqrt(dot(embedding, embedding)), 1e-6)
	}
	// Unit vectors: the dot product is the cosine similarity.
	require.Greater(t, dot(embeddings[0], embeddings[2]), dot(embeddings[0], embeddings[1]))

	// Input tokens, priced at the model's rate.
	modelUsage := response.GetModelUsage()
	require.Equal(t, mockEmbeddingModel, modelUsage.GetModel())
	require.Equal(t, int64(5+3+5), modelUsage.GetInputToken().GetQuantity())
	require.InDelta(t, 13*0.02/1_000_000, modelUsage.GetInputToken().GetPrice(), 1e-15)

	t.Run("same text same embedding", func(t *testing.T) {
		t.Parallel()
		request := &aiservicepb.TextToEmbeddingRequest{Model: mockEmbeddingModel, Texts: []string{"Fix the leaking kitchen sink"}, Task: aiservicepb.EmbeddingTask_EMBEDDING_TASK_QUERY}
		response, err := aiServiceClient.TextToEmbedding(ctx, request)
		require.NoError(t, err)
		require.Equal(t, embeddings[0].GetValues(), response.GetEmbeddings()[0].GetValues())
	})

	t.Run("shortened", func(t *testing.T) {
		t.Parallel()
		request := &aiservicepb.TextToEmbeddingRequest{Model: mockEmbeddingModel, Texts: []string{"Fix the leaking kitchen sink"}, Dimensions: 256}
		response, err := aiServiceClient.TextToEmbedding(ctx, request)
		require.NoError(t, err)
		embedding := response.GetEmbeddings()[0]
		require.Len(t, embedding.GetValues(), 256)
		require.InDelta(t, 1, math.Sqrt(dot(embedding, embedding)), 1e-6)
	})

	t.Run("invalid requests", func(t *testing.T) {
		t.Parallel()
		for name, request := range map[string]*aiservicepb.TextToEmbeddingRequest{
			"no texts":               {Model: mockEmbeddingModel},
			"empty text":             {Model: mockEmbeddingModel, Texts: []string{"a", ""}},
			"too many dimensions":    {Model: mockEmbeddingModel, Texts: []string{"a"}, Dimensions: 1537},
			"not an embedding model": {Model: mockModel, Texts: []string{"a"}},
		} {
			_, err := aiServiceClient.TextToEmbedding(ctx, request)
			require.Error(t, err, name)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		}
	})

	t.Run("unknown model", func(t *testing.T) {
		t.Parallel()
		request := &aiservicepb.TextToEmbeddingRequest{Model: "providers/mock/models/unknown", Texts: []string{"a"}}
		_, err := aiServiceClient.TextToEmbedding(ctx, request)
		grpcrequire.Error(t, codes.NotFound, err)
	})
}

// The ai database has pgvector: the initializer created the extension its manifest declares.
func TestPgvector(t *testing.T) {
	t.Parallel()
	client, err := satEnvironment.GetPostgresClient(ctx, "ai")
	require.NoError(t, err)
	var distance float64
	require.NoError(t, client.QueryRow(ctx, `SELECT '[1, 0, 0]'::vector <=> '[0.6, 0.8, 0]'::vector`).Scan(&distance))
	require.InDelta(t, 0.4, distance, 1e-6)
}
