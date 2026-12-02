package openai

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/grpc/status"
)

// The wire format of POST /embeddings.
// See: https://developers.openai.com/api/reference/resources/embeddings/methods/create
type embeddingRequest struct {
	Model          string   `json:"model"`
	Input          []string `json:"input"`
	Dimensions     int32    `json:"dimensions,omitempty"`
	EncodingFormat string   `json:"encoding_format"`
}

type embeddingResponse struct {
	Data []struct {
		Embedding []float32 `json:"embedding"`
		Index     int       `json:"index"`
	} `json:"data"`
	Usage struct {
		PromptTokens int64 `json:"prompt_tokens"`
	} `json:"usage"`
}

// TextToEmbedding implements provider.TextToEmbeddingClient.
func (c *Client) TextToEmbedding(ctx context.Context, model *aipb.Model, request *aiservicepb.TextToEmbeddingRequest) ([]*aiservicepb.Embedding, *aipb.ModelUsage, error) {
	headers := map[string]string{"Authorization": "Bearer " + c.apiKey}
	response := &embeddingResponse{}
	if err := provider.PostJSON(ctx, c.config.BaseUrl+"/embeddings", headers, newEmbeddingRequest(model, request), response); err != nil {
		return nil, nil, err
	}
	embeddings, err := response.embeddings(len(request.GetTexts()))
	if err != nil {
		return nil, nil, status.Errorf(codes.Internal, "%v", err).Err()
	}
	return embeddings, &aipb.ModelUsage{InputToken: &aipb.ResourceConsumption{Quantity: response.Usage.PromptTokens}}, nil
}

// newEmbeddingRequest leaves the task out: OpenAI's models are symmetric.
func newEmbeddingRequest(model *aipb.Model, request *aiservicepb.TextToEmbeddingRequest) *embeddingRequest {
	embeddingRequest := &embeddingRequest{
		Model:          model.GetProviderModelId(),
		Input:          request.GetTexts(),
		EncodingFormat: "float",
	}
	// Models that cannot shorten refuse the parameter, even at their own size.
	if request.GetDimensions() != model.GetEmbedding().GetDimensions() {
		embeddingRequest.Dimensions = request.GetDimensions()
	}
	return embeddingRequest
}

// embeddings returns the response's embeddings in input order, which the API does not promise.
func (r *embeddingResponse) embeddings(count int) ([]*aiservicepb.Embedding, error) {
	embeddings := make([]*aiservicepb.Embedding, count)
	for _, data := range r.Data {
		if data.Index < 0 || data.Index >= count || embeddings[data.Index] != nil {
			return nil, fmt.Errorf("unexpected embedding index %d", data.Index)
		}
		embeddings[data.Index] = &aiservicepb.Embedding{Values: data.Embedding}
	}
	for i, embedding := range embeddings {
		if embedding == nil {
			return nil, fmt.Errorf("no embedding for text [%d]", i)
		}
	}
	return embeddings, nil
}
