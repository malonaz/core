package ai_service

import (
	"context"

	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// TextToEmbedding embeds texts with an embedding model.
func (s *Service) TextToEmbedding(ctx context.Context, request *pb.TextToEmbeddingRequest) (*pb.TextToEmbeddingResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "TextToEmbedding is not implemented yet").Err()
}
