package store

import (
	"context"
	"fmt"
	"strings"

	v5 "github.com/jackc/pgx/v5"

	"github.com/malonaz/core/gengo/ai/model"
	"github.com/malonaz/core/go/postgres"
)

const (
	// MessageEmbeddingDimensions is the width of message.embedding (halfvec): every embedding model is asked for it.
	MessageEmbeddingDimensions = 512

	// messageEmbeddingText is the text an embedding embeds; its md5 is message.embedding_text_md5 (migration
	// message/004): under every embedding model's input limit (gemini-embedding-001: 2048 tokens).
	messageEmbeddingText = `left(core_jsonb_path_text(message.blocks, 'lax $[*].text'), 6000)`

	// messageSearchText is the text MessageSearchDocumentExpression indexes, headlined into snippets.
	messageSearchText = `left(core_jsonb_path_text(message.blocks, 'lax $[*].text'), 100000)`

	// messageIndexerLockKey is the advisory lock electing the replica indexing message embeddings.
	messageIndexerLockKey int64 = 0x6169_6d73_6765_6d62 // "aimsgemb"

	// searchCandidates bounds each arm of a hybrid search: the fused ranking pages through at most twice it.
	searchCandidates = 100

	// reciprocalRankConstant is RRF's k (Cormack et al. 2009): it damps the weight of the top ranks, so a
	// row both arms find outranks one only an arm's head finds.
	reciprocalRankConstant = 60

	// headlineOptions mirror the generated snippets'.
	headlineOptions = "StartSel=**, StopSel=**, MaxFragments=2, MaxWords=12, MinWords=4"
)

// PendingMessageEmbedding is a message whose text its stored embedding does not embed.
type PendingMessageEmbedding struct {
	OrganizationID string `db:"organization_id"`
	UserID         string `db:"user_id"`
	ChatID         string `db:"chat_id"`
	MessageID      string `db:"message_id"`
	// Text is the text to embed, TextMD5 its md5.
	Text    string `db:"text"`
	TextMD5 string `db:"embedding_text_md5"`
}

// ListPendingMessageEmbeddings returns up to limit messages to embed with the model: newest first those whose
// text changed since their embedding (or never had one), then those another model embedded.
func (s *Store) ListPendingMessageEmbeddings(ctx context.Context, embeddingModel string, limit int) ([]*PendingMessageEmbedding, error) {
	columns := "message.organization_id, message.user_id, message.chat_id, message.message_id, " +
		messageEmbeddingText + " AS text, message.embedding_text_md5"
	// The first arm reads message_embedding_pending_idx; the second message_embedding_model_idx, as two ranges
	// (<> cannot use a btree). The outer LIMIT stops before the second arm when the first fills it.
	query := "(SELECT " + columns + " FROM message" +
		" WHERE message.delete_time IS NULL AND message.embedding_text_md5 IS NOT NULL" +
		" AND message.embedding_text_md5 IS DISTINCT FROM message.embedding_md5" +
		" ORDER BY message.create_time DESC LIMIT $2)" +
		" UNION ALL (SELECT " + columns + " FROM message" +
		" WHERE message.delete_time IS NULL AND message.embedding_text_md5 IS NOT NULL" +
		" AND message.embedding_text_md5 = message.embedding_md5" +
		" AND (message.embedding_model < $1 OR message.embedding_model > $1) LIMIT $2)" +
		" LIMIT $2"
	rows, err := s.client.Query(ctx, query, embeddingModel, limit)
	if err != nil {
		return nil, fmt.Errorf("selecting pending message embeddings: %w", err)
	}
	return v5.CollectRows(rows, v5.RowToAddrOfStructByName[PendingMessageEmbedding])
}

// MessageEmbedding is the embedding of a message's text whose md5 is TextMD5.
type MessageEmbedding struct {
	OrganizationID string
	UserID         string
	ChatID         string
	MessageID      string
	TextMD5        string
	// Values is nil when the model refused the text: the message is settled without an embedding.
	Values []float32
}

// WriteMessageEmbeddings stores the embeddings of the model, each only if its message's text still has the md5
// it embedded, and returns how many it stored.
func (s *Store) WriteMessageEmbeddings(ctx context.Context, embeddingModel string, embeddings []*MessageEmbedding) (int, error) {
	const query = `UPDATE message SET embedding = $1::real[]::halfvec, embedding_model = $2, embedding_md5 = $3
		WHERE organization_id = $4 AND user_id = $5 AND chat_id = $6 AND message_id = $7 AND embedding_text_md5 = $3`
	batch := &v5.Batch{}
	for _, embedding := range embeddings {
		batch.Queue(query, embedding.Values, embeddingModel, embedding.TextMD5,
			embedding.OrganizationID, embedding.UserID, embedding.ChatID, embedding.MessageID)
	}
	results := s.client.SendBatch(ctx, batch)
	defer results.Close()
	var written int
	for range embeddings {
		commandTag, err := results.Exec()
		if err != nil {
			return written, fmt.Errorf("writing message embedding: %w", err)
		}
		written += int(commandTag.RowsAffected())
	}
	return written, results.Close()
}

// MessageIndexerLock is the session advisory lock held by the replica indexing message embeddings, on a
// connection of its own. It only spares replicas duplicate work: every write is conditional anyway.
type MessageIndexerLock struct {
	connection *v5.Conn
}

// TryLockMessageIndexer takes the indexer lock, nil when another session holds it.
func (s *Store) TryLockMessageIndexer(ctx context.Context) (*MessageIndexerLock, error) {
	connection, err := s.client.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquiring connection: %w", err)
	}
	var locked bool
	if err := connection.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", messageIndexerLockKey).Scan(&locked); err != nil || !locked {
		connection.Release()
		return nil, err
	}
	// Hijacked: the lock goes with the connection when it closes, never back to the pool.
	return &MessageIndexerLock{connection: connection.Hijack()}, nil
}

// Check returns an error once the lock's connection is lost, and the lock with it.
func (l *MessageIndexerLock) Check(ctx context.Context) error {
	_, err := l.connection.Exec(ctx, "SELECT 1")
	return err
}

// Release releases the lock, closing its connection.
func (l *MessageIndexerLock) Release(ctx context.Context) error {
	return l.connection.Close(ctx)
}

// HybridSearchMessagesRequest is a hybrid search of the messages under a parent.
type HybridSearchMessagesRequest struct {
	// OrganizationID, UserID and ChatID scope the search; "-" or empty is any.
	OrganizationID, UserID, ChatID string
	ShowDeleted                    bool
	IncludeSnippets                bool
	// TSQuery is the keyword arm's query.
	TSQuery string
	// QueryEmbedding, EmbeddingModel's embedding of the query, is the semantic arm's; rows another model
	// embedded are left out.
	QueryEmbedding []float32
	EmbeddingModel string
	// SimilarityFloor is the cosine similarity a row needs to be a semantic candidate.
	SimilarityFloor float64
	// WhereClause (with its params) is the request's filter; PaginationClause pages through the fused ranking.
	WhereClause      string
	WhereParams      []any
	PaginationClause string
}

type messageHybridSearchRow struct {
	model.Message
	Snippet *string `db:"__snippet"`
}

// HybridSearchMessages ranks the messages a keyword arm (the search document) and a semantic arm (cosine
// similarity of the embeddings, exact: scoped to a user, no ANN index) find, by reciprocal rank fusion. Snippets
// headline the keyword matches, or open the text of a semantic-only hit.
func (s *Store) HybridSearchMessages(ctx context.Context, request *HybridSearchMessagesRequest) ([]*model.Message, []map[string]string, error) {
	params := request.WhereParams
	param := func(value any) string {
		params = append(params, value)
		return fmt.Sprintf("$%d", len(params))
	}
	whereClause := request.WhereClause
	for _, scope := range []struct{ column, id string }{
		{"organization_id", request.OrganizationID},
		{"user_id", request.UserID},
		{"chat_id", request.ChatID},
	} {
		if scope.id != "-" && scope.id != "" {
			whereClause = postgres.AddToWhereClause(whereClause, "message."+scope.column+" = "+param(scope.id))
		}
	}
	if !request.ShowDeleted {
		whereClause = postgres.AddToWhereClause(whereClause, "message.delete_time IS NULL")
	}
	tsQuery := "to_tsquery('simple', " + param(request.TSQuery) + ")"
	// Unit vectors: the inner product is the cosine similarity, and <#> its negation.
	distance := "(message.embedding <#> " + param(request.QueryEmbedding) + "::real[]::halfvec)"

	keywordWhereClause := postgres.AddToWhereClause(whereClause, "message.search_document @@ "+tsQuery)
	semanticWhereClause := postgres.AddToWhereClause(whereClause, "message.embedding_model = "+param(request.EmbeddingModel)+
		" AND message.embedding_md5 = message.embedding_text_md5 AND "+distance+" <= "+param(-request.SimilarityFloor)+"::float8")
	identifiers := "message.organization_id, message.user_id, message.chat_id, message.message_id"
	candidates := fmt.Sprintf("%d", searchCandidates)
	query := "WITH keyword AS (SELECT " + identifiers + ", ts_rank(message.search_document, " + tsQuery + ") AS relevance" +
		" FROM message " + keywordWhereClause + " ORDER BY relevance DESC, message.create_time DESC LIMIT " + candidates + ")," +
		" semantic AS (SELECT " + identifiers + ", " + distance + " AS distance" +
		" FROM message " + semanticWhereClause + " ORDER BY distance LIMIT " + candidates + ")," +
		" fused AS (SELECT organization_id, user_id, chat_id, message_id," +
		fmt.Sprintf(" sum(1.0 / (%d + rank)) AS score", reciprocalRankConstant) +
		" FROM (SELECT organization_id, user_id, chat_id, message_id, row_number() OVER (ORDER BY relevance DESC) AS rank FROM keyword" +
		" UNION ALL SELECT organization_id, user_id, chat_id, message_id, row_number() OVER (ORDER BY distance) AS rank FROM semantic) AS candidate" +
		" GROUP BY organization_id, user_id, chat_id, message_id)" +
		" SELECT " + postgres.QualifyColumns(MessagePostgresColumns, "message")
	if request.IncludeSnippets {
		query += ", ts_headline('simple', " + messageSearchText + ", " + tsQuery + ", '" + headlineOptions + "') AS __snippet"
	}
	query += " FROM fused JOIN message ON message.organization_id = fused.organization_id AND message.user_id = fused.user_id" +
		" AND message.chat_id = fused.chat_id AND message.message_id = fused.message_id" +
		" ORDER BY fused.score DESC, message.create_time DESC, message.message_id " + request.PaginationClause

	rows, err := s.client.Query(ctx, query, params...)
	if err != nil {
		return nil, nil, fmt.Errorf("selecting messages: %w", err)
	}
	searchRows, err := v5.CollectRows(rows, v5.RowToAddrOfStructByNameLax[messageHybridSearchRow])
	if err != nil {
		return nil, nil, fmt.Errorf("collecting rows: %w", err)
	}
	messages := make([]*model.Message, 0, len(searchRows))
	var snippets []map[string]string
	for _, searchRow := range searchRows {
		messages = append(messages, &searchRow.Message)
		if request.IncludeSnippets {
			snippet := map[string]string{}
			if searchRow.Snippet != nil && strings.TrimSpace(*searchRow.Snippet) != "" {
				snippet["blocks.text"] = *searchRow.Snippet
			}
			snippets = append(snippets, snippet)
		}
	}
	return messages, snippets, nil
}
