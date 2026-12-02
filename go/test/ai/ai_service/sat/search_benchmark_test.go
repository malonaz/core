package sat

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	v5 "github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/gengo/ai/store"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/postgres"
	"github.com/malonaz/core/go/uuid"
)

const (
	benchmarkVocabularySize = 20_000
	benchmarkChatSize       = 50
)

// BenchmarkSearchMessages measures a hybrid search of one user with 10k and 100k messages (both arms and the fusion;
// the query's embedding aside), and logs what a message costs the table and its indexes, and the arms' plans.
// Run by the :benchmark target only (it seeds 110k messages and waits for the indexer): see the BUILD file.
func BenchmarkSearchMessages(b *testing.B) {
	client, err := satEnvironment.GetPostgresClient(ctx, "ai")
	require.NoError(b, err)
	random := rand.New(rand.NewPCG(1, 2))
	vocabulary := newBenchmarkVocabulary(random)
	organizationID := uuid.MustNewV7().String()
	counts := []int{10_000, 100_000}
	userIDs := map[int]string{}
	for _, count := range counts {
		userIDs[count] = uuid.MustNewV7().String()
		seedBenchmarkMessages(b, client, random, vocabulary, organizationID, userIDs[count], count)
	}
	waitForBenchmarkEmbeddings(b, client)
	// Compacted, as autovacuum leaves a table the indexer updated row by row, and analyzed for the planner.
	_, err = client.Exec(ctx, "VACUUM (FULL, ANALYZE) message")
	require.NoError(b, err)
	logBenchmarkSizes(b, client)
	// One backend a search, as on a table where a user's messages are a sliver: here they are most of it, and
	// the planner would rather scan everyone's in parallel.
	_, err = client.Exec(ctx, "ALTER DATABASE ai SET max_parallel_workers_per_gather = 0")
	require.NoError(b, err)
	client.Reset()

	// Queries by the rank of their words: common words match thousands of messages, rare ones almost none.
	queries := map[string]string{
		"common": vocabulary[20] + " " + vocabulary[60],
		"medium": vocabulary[300] + " " + vocabulary[900],
		"rare":   vocabulary[3000] + " " + vocabulary[9000],
	}
	aiStore := store.New(client)
	for _, count := range counts {
		for name, query := range queries {
			textToEmbeddingRequest := &aiservicepb.TextToEmbeddingRequest{
				Model:      mockEmbeddingModel,
				Texts:      []string{query},
				Task:       aiservicepb.EmbeddingTask_EMBEDDING_TASK_QUERY,
				Dimensions: store.MessageEmbeddingDimensions,
			}
			textToEmbeddingResponse, err := aiServiceClient.TextToEmbedding(ctx, textToEmbeddingRequest)
			require.NoError(b, err)
			request := &store.HybridSearchMessagesRequest{
				OrganizationID:  organizationID,
				UserID:          userIDs[count],
				IncludeSnippets: true,
				TSQuery:         aip.BuildPrefixTSQuery(query),
				QueryEmbedding:  textToEmbeddingResponse.GetEmbeddings()[0].GetValues(),
				EmbeddingModel:  mockEmbeddingModel,
				// Low enough for the mock (unrelated texts near 0) to fill the semantic arm: its worst case.
				SimilarityFloor:  0.05,
				PaginationClause: "LIMIT 11",
			}
			logBenchmarkPlans(b, client, request)
			b.Run(fmt.Sprintf("messages=%d/query=%s", count, name), func(b *testing.B) {
				for b.Loop() {
					_, _, err := aiStore.HybridSearchMessages(ctx, request)
					require.NoError(b, err)
				}
			})
		}
	}
}

// newBenchmarkVocabulary returns distinct pseudo-words, drawn by rank with a Zipf law as natural text is.
func newBenchmarkVocabulary(random *rand.Rand) []string {
	const letters = "abcdefghijklmnopqrstuvwxyz"
	seen := map[string]bool{}
	vocabulary := make([]string, 0, benchmarkVocabularySize)
	for len(vocabulary) < benchmarkVocabularySize {
		word := make([]byte, 4+random.IntN(6))
		for i := range word {
			word[i] = letters[random.IntN(len(letters))]
		}
		if !seen[string(word)] {
			seen[string(word)] = true
			vocabulary = append(vocabulary, string(word))
		}
	}
	return vocabulary
}

// seedBenchmarkMessages copies count messages into the user's chats: user and assistant turns in turn, of chat-like
// lengths (log-normal around 150 and 1500 characters).
func seedBenchmarkMessages(b *testing.B, client *postgres.Client, random *rand.Rand, vocabulary []string, organizationID, userID string, count int) {
	b.Helper()
	zipf := rand.NewZipf(random, 1.07, 2, benchmarkVocabularySize-1)
	start := time.Now().Add(-365 * 24 * time.Hour)
	columns := []string{"request_id", "organization_id", "user_id", "chat_id", "message_id", "create_time", "update_time", "etag", "role", "blocks"}
	rows := make([][]any, 0, count)
	var chatID string
	for i := range count {
		if i%benchmarkChatSize == 0 {
			chatID = uuid.MustNewV7().String()
		}
		role, medianLength := aipb.Role_ROLE_USER, 150.0
		if i%2 == 1 {
			role, medianLength = aipb.Role_ROLE_ASSISTANT, 1500.0
		}
		length := min(int(medianLength*math.Exp(0.8*random.NormFloat64())), 12_000)
		var text strings.Builder
		for text.Len() < length {
			text.WriteString(vocabulary[zipf.Uint64()])
			text.WriteByte(' ')
		}
		blocks, err := json.Marshal([]map[string]string{{"text": text.String()}})
		require.NoError(b, err)
		createTime := start.Add(time.Duration(i) * 365 * 24 * time.Hour / time.Duration(count))
		rows = append(rows, []any{
			uuid.MustNewV7(), organizationID, userID, chatID, uuid.MustNewV7().String(), createTime, createTime, "etag", int16(role), blocks,
		})
	}
	copied, err := client.CopyFrom(ctx, v5.Identifier{"message"}, columns, v5.CopyFromRows(rows))
	require.NoError(b, err)
	require.Equal(b, int64(count), copied)
}

// waitForBenchmarkEmbeddings waits for the indexer to embed every message.
func waitForBenchmarkEmbeddings(b *testing.B, client *postgres.Client) {
	b.Helper()
	start := time.Now()
	for {
		var pending int
		require.NoError(b, client.QueryRow(ctx, `SELECT count(*) FROM message WHERE delete_time IS NULL
			AND embedding_text_md5 IS NOT NULL AND embedding_text_md5 IS DISTINCT FROM embedding_md5`).Scan(&pending))
		if pending == 0 {
			b.Logf("embedded every message in %s", time.Since(start).Round(time.Second))
			return
		}
		require.Less(b, time.Since(start), 30*time.Minute, "%d messages left to embed", pending)
		time.Sleep(time.Second)
	}
}

// logBenchmarkSizes logs the bytes per message of the table, its TOAST and each index.
func logBenchmarkSizes(b *testing.B, client *postgres.Client) {
	b.Helper()
	var messages float64
	var embedding, searchDocument, blocks float64
	require.NoError(b, client.QueryRow(ctx, `SELECT count(*), avg(pg_column_size(embedding)), avg(pg_column_size(search_document)),
		avg(pg_column_size(blocks)) FROM message`).Scan(&messages, &embedding, &searchDocument, &blocks))
	b.Logf("%.0f messages; average column bytes: embedding %.0f, search_document %.0f, blocks %.0f", messages, embedding, searchDocument, blocks)
	rows, err := client.Query(ctx, `SELECT relation::regclass::text, pg_relation_size(relation) FROM (
		SELECT 'message'::regclass::oid AS relation
		UNION ALL SELECT reltoastrelid FROM pg_class WHERE oid = 'message'::regclass
		UNION ALL SELECT indexrelid FROM pg_index WHERE indrelid = 'message'::regclass) AS relations ORDER BY 1`)
	require.NoError(b, err)
	var total float64
	for rows.Next() {
		var relation string
		var size float64
		require.NoError(b, rows.Scan(&relation, &size))
		total += size
		b.Logf("%-45s %8.1f MB %8.0f bytes/message", relation, size/1e6, size/messages)
	}
	require.NoError(b, rows.Err())
	b.Logf("%-45s %8.1f MB %8.0f bytes/message", "total", total/1e6, total/messages)
}

// logBenchmarkPlans logs the plans of the hybrid search's arms, as store.HybridSearchMessages queries them.
func logBenchmarkPlans(b *testing.B, client *postgres.Client, request *store.HybridSearchMessagesRequest) {
	b.Helper()
	const scope = "FROM message WHERE organization_id = $1 AND user_id = $2 AND delete_time IS NULL"
	arms := []struct {
		name, query string
		params      []any
	}{
		{
			name: "keyword",
			query: "SELECT message_id, ts_rank(search_document, to_tsquery('simple', $3)) AS relevance " + scope +
				" AND search_document @@ to_tsquery('simple', $3) ORDER BY relevance DESC, create_time DESC LIMIT 100",
			params: []any{request.TSQuery},
		},
		{
			name: "semantic",
			query: "SELECT message_id, embedding <#> $3::real[]::halfvec AS distance " + scope +
				" AND embedding_model = $4 AND embedding_md5 = embedding_text_md5 AND embedding <#> $3::real[]::halfvec <= $5::float8" +
				" ORDER BY distance LIMIT 100",
			params: []any{request.QueryEmbedding, request.EmbeddingModel, -request.SimilarityFloor},
		},
	}
	for _, arm := range arms {
		params := append([]any{request.OrganizationID, request.UserID}, arm.params...)
		rows, err := client.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) "+arm.query, params...)
		require.NoError(b, err)
		plan, err := v5.CollectRows(rows, v5.RowTo[string])
		require.NoError(b, err)
		b.Logf("%s arm for %q:\n%s", arm.name, request.TSQuery, strings.Join(plan, "\n"))
	}
}
