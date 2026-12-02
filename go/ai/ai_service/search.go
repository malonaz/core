package ai_service

import (
	"context"

	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/gengo/ai/store"
	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	aippb "github.com/malonaz/core/genproto/aip/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
)

var searchMessagesRequestParser = aip.MustNewSearchRequestParser[*pb.SearchMessagesRequest, *aipb.Message](aip.WithFQN())

// SearchMessages fuses the generated keyword search with a semantic one over the embeddings the indexer keeps,
// when it runs; it is the keyword search alone otherwise.
func (s *Service) SearchMessages(ctx context.Context, request *pb.SearchMessagesRequest) (*pb.SearchMessagesResponse, error) {
	if s.opts.EmbeddingModel == "" {
		return s.AiServiceServer.SearchMessages(ctx, request)
	}
	chatRn, err := aipb.ParseChatRn(request.GetParent())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid parent name: %v", err).Err()
	}
	parsedRequest, err := searchMessagesRequestParser.Parse(request)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%s", err.Error()).Err()
	}
	queryEmbedding, err := s.embed(ctx, pb.EmbeddingTask_EMBEDDING_TASK_QUERY, request.GetQuery())
	if err != nil {
		return nil, status.FromError(err, "embedding the query").Err()
	}

	whereClause, whereParams := parsedRequest.GetSQLWhereClause()
	hybridSearchMessagesRequest := &store.HybridSearchMessagesRequest{
		OrganizationID:   chatRn.Organization,
		UserID:           chatRn.User,
		ChatID:           chatRn.Chat,
		ShowDeleted:      request.GetShowDeleted(),
		IncludeSnippets:  request.GetIncludeSnippets(),
		TSQuery:          parsedRequest.GetTSQuery(),
		QueryEmbedding:   queryEmbedding[0].GetValues(),
		EmbeddingModel:   s.opts.EmbeddingModel,
		SimilarityFloor:  s.opts.EmbeddingSimilarityFloor,
		WhereClause:      whereClause,
		WhereParams:      whereParams,
		PaginationClause: parsedRequest.GetSQLPaginationClause(),
	}
	dbMessages, dbSnippets, err := s.aiPostgresStore.HybridSearchMessages(ctx, hybridSearchMessagesRequest)
	if err != nil {
		return nil, status.FromError(err, "searching messages").Err()
	}
	nextPageToken := parsedRequest.GetNextPageToken(len(dbMessages))
	if nextPageToken != "" {
		dbMessages = dbMessages[:len(dbMessages)-1]
	}

	response := &pb.SearchMessagesResponse{NextPageToken: nextPageToken}
	for i, dbMessage := range dbMessages {
		message, err := dbMessage.ToPb()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "converting model.Message to Message: %v", err).Err()
		}
		response.Messages = append(response.Messages, message)
		if request.GetIncludeSnippets() {
			snippet := &aippb.SearchSnippet{}
			if match, ok := dbSnippets[i]["blocks.text"]; ok {
				snippet.Matches = append(snippet.Matches, &aippb.SearchSnippetMatch{Path: "blocks.text", Match: match})
			}
			response.Snippets = append(response.Snippets, snippet)
		}
	}
	return response, nil
}

// embed embeds texts with the embedding model, at the width of the message embeddings.
func (s *Service) embed(ctx context.Context, task pb.EmbeddingTask, texts ...string) ([]*pb.Embedding, error) {
	textToEmbeddingRequest := &pb.TextToEmbeddingRequest{
		Model:      s.opts.EmbeddingModel,
		Texts:      texts,
		Task:       task,
		Dimensions: store.MessageEmbeddingDimensions,
	}
	textToEmbeddingResponse, err := s.TextToEmbedding(ctx, textToEmbeddingRequest)
	if err != nil {
		return nil, err
	}
	if len(textToEmbeddingResponse.GetEmbeddings()) != len(texts) {
		return nil, status.Errorf(codes.Internal, "%d embeddings for %d texts", len(textToEmbeddingResponse.GetEmbeddings()), len(texts)).Err()
	}
	return textToEmbeddingResponse.GetEmbeddings(), nil
}
