package ai_service

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/gengo/ai/store"
	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// startEmbeddingIndexer checks the embedding model and starts the loop embedding messages for SearchMessages,
// when one is configured. One replica indexes at a time: the one holding the indexer lock.
func (s *Service) startEmbeddingIndexer(ctx context.Context) (func(), error) {
	if s.opts.EmbeddingModel == "" {
		return func() {}, nil
	}
	if s.opts.EmbeddingBatchSize < 1 || s.opts.EmbeddingBatchSize > 100 {
		return nil, fmt.Errorf("embedding batch size %d is not within [1, 100]", s.opts.EmbeddingBatchSize)
	}
	getModelRequest := &pb.GetModelRequest{Name: s.opts.EmbeddingModel}
	model, err := s.GetModel(ctx, getModelRequest)
	if err != nil {
		return nil, fmt.Errorf("getting embedding model %s: %w", s.opts.EmbeddingModel, err)
	}
	embedding := model.GetEmbedding()
	if embedding == nil {
		return nil, fmt.Errorf("%s is not an embedding model", s.opts.EmbeddingModel)
	}
	// The column is halfvec(MessageEmbeddingDimensions): the model must return that width, natively or shortened.
	dimensions := int32(store.MessageEmbeddingDimensions)
	if embedding.GetDimensions() != dimensions && (embedding.GetMinDimensions() == 0 || embedding.GetMinDimensions() > dimensions || embedding.GetDimensions() < dimensions) {
		return nil, fmt.Errorf("%s cannot return %d dimensions", s.opts.EmbeddingModel, dimensions)
	}

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runEmbeddingIndexer(ctx)
	}()
	return func() {
		cancel()
		<-done
	}, nil
}

// runEmbeddingIndexer indexes while it holds the indexer lock, and tries to take it every poll interval otherwise.
func (s *Service) runEmbeddingIndexer(ctx context.Context) {
	for {
		lock, err := s.aiPostgresStore.TryLockMessageIndexer(ctx)
		if err != nil {
			s.log.WarnContext(ctx, "taking the message indexer lock", "error", err)
		}
		if lock != nil {
			s.indexEmbeddings(ctx, lock)
			if err := lock.Release(context.WithoutCancel(ctx)); err != nil {
				s.log.WarnContext(ctx, "releasing the message indexer lock", "error", err)
			}
		}
		if !s.waitEmbeddingPoll(ctx) {
			return
		}
	}
}

// indexEmbeddings embeds batches of pending messages until the lock is lost or the context done.
func (s *Service) indexEmbeddings(ctx context.Context, lock *store.MessageIndexerLock) {
	for {
		if err := lock.Check(ctx); err != nil {
			s.log.WarnContext(ctx, "lost the message indexer lock", "error", err)
			return
		}
		pending, err := s.indexEmbeddingBatch(ctx)
		if err != nil {
			s.log.WarnContext(ctx, "indexing message embeddings", "error", err)
		}
		// A full batch leaves more to do at once; anything else waits for new messages.
		if err == nil && pending == s.opts.EmbeddingBatchSize {
			continue
		}
		if !s.waitEmbeddingPoll(ctx) {
			return
		}
	}
}

// indexEmbeddingBatch embeds a batch of pending messages and returns its size.
func (s *Service) indexEmbeddingBatch(ctx context.Context) (int, error) {
	pending, err := s.aiPostgresStore.ListPendingMessageEmbeddings(ctx, s.opts.EmbeddingModel, s.opts.EmbeddingBatchSize)
	if err != nil || len(pending) == 0 {
		return 0, err
	}
	texts := make([]string, len(pending))
	for i, message := range pending {
		texts[i] = message.Text
	}
	embed := func(ctx context.Context, texts ...string) ([]*pb.Embedding, error) {
		return s.embed(ctx, pb.EmbeddingTask_EMBEDDING_TASK_DOCUMENT, texts...)
	}
	embeddings, failures, err := embedIsolating(ctx, embed, texts)
	if err != nil {
		return 0, fmt.Errorf("embedding %d messages: %w", len(pending), err)
	}

	messageEmbeddings := make([]*store.MessageEmbedding, len(pending))
	for i, message := range pending {
		if failures[i] != nil {
			messageRn := &aipb.MessageRn{Organization: message.OrganizationID, User: message.UserID, Chat: message.ChatID, Message: message.MessageID}
			s.log.WarnContext(ctx, "settling a message the embedding model fails on without an embedding", "message", messageRn.String(), "error", failures[i])
		}
		messageEmbeddings[i] = &store.MessageEmbedding{
			OrganizationID: message.OrganizationID,
			UserID:         message.UserID,
			ChatID:         message.ChatID,
			MessageID:      message.MessageID,
			TextMD5:        message.TextMD5,
			Values:         embeddings[i].GetValues(),
		}
	}
	if _, err := s.aiPostgresStore.WriteMessageEmbeddings(ctx, s.opts.EmbeddingModel, messageEmbeddings); err != nil {
		return 0, err
	}
	return len(pending), nil
}

// textFailureCodes may blame one text rather than the call: only they isolate the batch's texts. Any other code,
// future ones included, retries the whole batch.
var textFailureCodes = []codes.Code{codes.InvalidArgument, codes.OutOfRange, codes.Internal}

// embedFunc embeds texts, one embedding per text in order.
type embedFunc func(ctx context.Context, texts ...string) ([]*pb.Embedding, error)

// embedIsolating embeds texts in one call; one failing with a text failure code is retried text by text. A text failing
// alone with such a code while another succeeds is poison, settled without an embedding: failures[i] says why text i
// has none. Any other failure fails the batch, retried whole later, so one poison text never stalls the queue and an
// outage never settles it.
func embedIsolating(ctx context.Context, embed embedFunc, texts []string) ([]*pb.Embedding, []error, error) {
	failures := make([]error, len(texts))
	embeddings, err := embed(ctx, texts...)
	if err == nil || len(texts) == 1 || !status.HasCode(err, textFailureCodes...) {
		return embeddings, failures, err
	}
	embeddings = make([]*pb.Embedding, len(texts))
	var embedded bool
	for i, text := range texts {
		textEmbeddings, err := embed(ctx, text)
		switch {
		case err == nil:
			embeddings[i], embedded = textEmbeddings[0], true
		case status.HasCode(err, textFailureCodes...):
			failures[i] = err
		default:
			return nil, nil, err
		}
	}
	if !embedded {
		// No text vouches for the call: the failure is systemic.
		return nil, nil, fmt.Errorf("every text failed on its own: %w", failures[0])
	}
	return embeddings, failures, nil
}

// waitEmbeddingPoll waits a poll interval, false when the context is done first.
func (s *Service) waitEmbeddingPoll(ctx context.Context) bool {
	timer := time.NewTimer(s.opts.EmbeddingPollInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
