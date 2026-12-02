package ai_service

import (
	"context"
	"fmt"
	"math"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
)

// TextToEmbedding embeds texts with an embedding model, as L2-normalized vectors.
func (s *Service) TextToEmbedding(ctx context.Context, request *pb.TextToEmbeddingRequest) (*pb.TextToEmbeddingResponse, error) {
	providerClient, model, err := s.GetTextToEmbeddingProvider(ctx, request.GetModel())
	if err != nil {
		return nil, err
	}
	if err := checkModelDeprecation(model); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "%s", err.Error()).Err()
	}
	dimensions, err := resolveEmbeddingDimensions(model, request.GetDimensions())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err).Err()
	}
	request = proto.CloneOf(request)
	request.Dimensions = dimensions

	startTime := time.Now()
	embeddings, modelUsage, err := providerClient.TextToEmbedding(ctx, model, request)
	if err != nil {
		return nil, err
	}
	if len(embeddings) != len(request.GetTexts()) {
		return nil, status.Errorf(codes.Internal, "%s returned %d embeddings for %d texts", model.GetName(), len(embeddings), len(request.GetTexts())).Err()
	}
	for i, embedding := range embeddings {
		if len(embedding.GetValues()) != int(dimensions) {
			return nil, status.Errorf(codes.Internal, "%s returned %d dimensions for text [%d], not %d", model.GetName(), len(embedding.GetValues()), i, dimensions).Err()
		}
		if err := normalizeEmbedding(embedding.GetValues()); err != nil {
			return nil, status.Errorf(codes.Internal, "%s: text [%d]: %v", model.GetName(), i, err).Err()
		}
	}
	modelUsage.Model = model.GetName()
	ai.SetModelUsagePrices(modelUsage, model.GetEmbedding().GetPricing())
	recordModelUsage(modelUsage)
	recordGenerationMetrics(model.GetName(), &aipb.GenerationMetrics{Ttlb: durationpb.New(time.Since(startTime))})
	return &pb.TextToEmbeddingResponse{Embeddings: embeddings, ModelUsage: modelUsage}, nil
}

// resolveEmbeddingDimensions returns the dimensions a request asks of a model: its default for 0.
func resolveEmbeddingDimensions(model *aipb.Model, dimensions int32) (int32, error) {
	config := model.GetEmbedding()
	switch {
	case dimensions == 0 || dimensions == config.GetDimensions():
		return config.GetDimensions(), nil
	case config.GetMinDimensions() == 0:
		return 0, fmt.Errorf("%s only returns %d dimensions", model.GetName(), config.GetDimensions())
	case dimensions < config.GetMinDimensions() || dimensions > config.GetDimensions():
		return 0, fmt.Errorf("%s returns %d to %d dimensions", model.GetName(), config.GetMinDimensions(), config.GetDimensions())
	}
	return dimensions, nil
}

// normalizeEmbedding scales values to unit L2 norm, in place: providers only normalize their native sizes, if at all.
func normalizeEmbedding(values []float32) error {
	var sumOfSquares float64
	for _, value := range values {
		sumOfSquares += float64(value) * float64(value)
	}
	norm := math.Sqrt(sumOfSquares)
	if norm == 0 || math.IsNaN(norm) || math.IsInf(norm, 0) {
		return fmt.Errorf("cannot normalize an embedding of norm %v", norm)
	}
	for i, value := range values {
		values[i] = float32(float64(value) / norm)
	}
	return nil
}
