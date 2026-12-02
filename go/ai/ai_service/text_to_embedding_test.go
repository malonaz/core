package ai_service

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	aipb "github.com/malonaz/core/genproto/ai/v1"
)

func TestResolveEmbeddingDimensions(t *testing.T) {
	shortenable := &aipb.Model{Name: "shortenable", Embedding: &aipb.EmbeddingModelConfig{Dimensions: 3072, MinDimensions: 128}}
	fixed := &aipb.Model{Name: "fixed", Embedding: &aipb.EmbeddingModelConfig{Dimensions: 1024}}
	for _, tc := range []struct {
		name       string
		model      *aipb.Model
		dimensions int32
		expected   int32
		err        string
	}{
		{name: "default", model: shortenable, dimensions: 0, expected: 3072},
		{name: "native", model: shortenable, dimensions: 3072, expected: 3072},
		{name: "shortened", model: shortenable, dimensions: 768, expected: 768},
		{name: "minimum", model: shortenable, dimensions: 128, expected: 128},
		{name: "below minimum", model: shortenable, dimensions: 127, err: "shortenable returns 128 to 3072 dimensions"},
		{name: "above native", model: shortenable, dimensions: 4096, err: "shortenable returns 128 to 3072 dimensions"},
		{name: "fixed default", model: fixed, dimensions: 0, expected: 1024},
		{name: "fixed native", model: fixed, dimensions: 1024, expected: 1024},
		{name: "fixed shortened", model: fixed, dimensions: 512, err: "fixed only returns 1024 dimensions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dimensions, err := resolveEmbeddingDimensions(tc.model, tc.dimensions)
			if tc.err != "" {
				require.EqualError(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expected, dimensions)
		})
	}
}

func TestNormalizeEmbedding(t *testing.T) {
	values := []float32{3, 0, -4}
	require.NoError(t, normalizeEmbedding(values))
	require.InDeltaSlice(t, []float32{0.6, 0, -0.8}, values, 1e-7)

	require.ErrorContains(t, normalizeEmbedding([]float32{0, 0}), "norm 0")
	require.ErrorContains(t, normalizeEmbedding([]float32{float32(math.NaN())}), "norm NaN")
	require.ErrorContains(t, normalizeEmbedding([]float32{float32(math.Inf(1))}), "norm +Inf")
}
