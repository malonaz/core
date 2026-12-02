package google

import (
	"context"

	"google.golang.org/genai"
	"google.golang.org/grpc/codes"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/grpc/status"
)

// The wire format of POST /v1beta/models/{model}:batchEmbedContents, through
// provider.PostJSON because no released genai SDK returns its usageMetadata.
// The fields sit on each request, where the SDK puts them.
// See: https://ai.google.dev/api/embeddings
type batchEmbedRequest struct {
	Requests []embedRequest `json:"requests"`
}

type embedRequest struct {
	Model                string       `json:"model"`
	Content              embedContent `json:"content"`
	TaskType             string       `json:"taskType,omitempty"`
	OutputDimensionality int32        `json:"outputDimensionality,omitempty"`
}

type embedContent struct {
	Parts []embedPart `json:"parts"`
}

type embedPart struct {
	Text string `json:"text"`
}

type batchEmbedResponse struct {
	Embeddings []struct {
		Values []float32 `json:"values"`
	} `json:"embeddings"`
	UsageMetadata struct {
		PromptTokenCount int64 `json:"promptTokenCount"`
	} `json:"usageMetadata"`
}

// TextToEmbedding implements provider.TextToEmbeddingClient, on the Gemini Developer API.
func (c *Client) TextToEmbedding(ctx context.Context, model *aipb.Model, request *aiservicepb.TextToEmbeddingRequest) ([]*aiservicepb.Embedding, *aipb.ModelUsage, error) {
	if c.config.Backend == genai.BackendVertexAI {
		return nil, nil, status.Errorf(codes.Unimplemented, "%s: embeddings are served on the Gemini Developer API only", c.ProviderId()).Err()
	}
	url := "https://generativelanguage.googleapis.com/v1beta/models/" + model.GetProviderModelId() + ":batchEmbedContents"
	headers := map[string]string{"x-goog-api-key": c.config.APIKey}
	response := &batchEmbedResponse{}
	if err := provider.PostJSON(ctx, url, headers, newBatchEmbedRequest(model, request), response); err != nil {
		return nil, nil, err
	}
	embeddings := make([]*aiservicepb.Embedding, 0, len(response.Embeddings))
	for _, embedding := range response.Embeddings {
		embeddings = append(embeddings, &aiservicepb.Embedding{Values: embedding.Values})
	}
	return embeddings, &aipb.ModelUsage{InputToken: &aipb.ResourceConsumption{Quantity: response.UsageMetadata.PromptTokenCount}}, nil
}

// newBatchEmbedRequest sends the task as the model's provider_settings say, keyed by the
// EmbeddingTask name: a `task_type` (gemini-embedding-001) or a `prefix` put before the text
// (gemini-embedding-2, which has no task type). A task the settings leave out is not sent.
func newBatchEmbedRequest(model *aipb.Model, request *aiservicepb.TextToEmbeddingRequest) *batchEmbedRequest {
	taskSettings := model.GetProviderSettings().GetFields()[request.GetTask().String()].GetStructValue().GetFields()
	taskType, prefix := taskSettings["task_type"].GetStringValue(), taskSettings["prefix"].GetStringValue()
	var outputDimensionality int32
	if request.GetDimensions() != model.GetEmbedding().GetDimensions() {
		outputDimensionality = request.GetDimensions()
	}
	modelID := "models/" + model.GetProviderModelId()
	batchRequest := &batchEmbedRequest{Requests: make([]embedRequest, 0, len(request.GetTexts()))}
	for _, text := range request.GetTexts() {
		batchRequest.Requests = append(batchRequest.Requests, embedRequest{
			Model:                modelID,
			Content:              embedContent{Parts: []embedPart{{Text: prefix + text}}},
			TaskType:             taskType,
			OutputDimensionality: outputDimensionality,
		})
	}
	return batchRequest
}
