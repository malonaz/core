package mock

import (
	"context"
	"hash/fnv"
	"strings"
	"unicode"

	"google.golang.org/grpc/codes"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// TextToEmbedding implements the provider.TextToEmbeddingClient interface
// offline: a text is the hashed bag of its lowercased words, so texts sharing
// words are close and the same text always gets the same embedding. One word is
// one token.
func (c *Client) TextToEmbedding(ctx context.Context, model *aipb.Model, request *aiservicepb.TextToEmbeddingRequest) ([]*aiservicepb.Embedding, *aipb.ModelUsage, error) {
	embeddings := make([]*aiservicepb.Embedding, 0, len(request.GetTexts()))
	var tokens int64
	for i, text := range request.GetTexts() {
		words := embeddingWords(text)
		if len(words) > int(model.GetEmbedding().GetMaxInputTokens()) {
			return nil, nil, status.Errorf(codes.InvalidArgument, "mock provider: text [%d] has %d tokens, over %d", i, len(words), model.GetEmbedding().GetMaxInputTokens()).Err()
		}
		tokens += int64(len(words))
		embeddings = append(embeddings, &aiservicepb.Embedding{Values: hashWords(words, request.GetDimensions())})
	}
	return embeddings, &aipb.ModelUsage{InputToken: &aipb.ResourceConsumption{Quantity: tokens}}, nil
}

// embeddingWords splits a text into lowercased words, or the whole text when it has none, so
// that every text has a non-zero embedding.
func embeddingWords(text string) []string {
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
	if len(words) == 0 {
		return []string{text}
	}
	return words
}

// hashWords adds a signed one-hot vector per word: the sign halves the bias of words colliding on
// a dimension.
func hashWords(words []string, dimensions int32) []float32 {
	values := make([]float32, dimensions)
	for _, word := range words {
		hash := fnv.New64a()
		hash.Write([]byte(word))
		sum := hash.Sum64()
		sign := float32(1)
		if sum>>63 == 1 {
			sign = -1
		}
		values[sum%uint64(dimensions)] += sign
	}
	return values
}
