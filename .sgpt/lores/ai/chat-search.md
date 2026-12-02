---
title: 'Chat search: SearchMessages (keyword + semantic) and agent recall'
description: 'AiService.SearchMessages over the text blocks of messages: the generated keyword arm, the semantic arm on
  pgvector embeddings kept by a background indexer (columns, pending predicate, one indexer per cluster, refused texts,
  model changes), reciprocal rank fusion and its constants, snippets, when to add an ANN index, and the search_chats
  built-in tool agents recall with.'
labels:
    repo: core
    topic: ai, search, embeddings, agent
---

# Chat search

`AiService.SearchMessages` (parent a chat, or `organizations/{o}/users/{u}/chats/-` for a user's chats) matches the
**text blocks** only: thoughts, tool calls and results, images and documents are noise. Agents recall through it
(`search_chats`, below).

## Keyword arm (generated)

`Message`'s search option indexes `blocks.text`, capped by `max_length: 100000` (a tsvector caps at 1MB, failing the
write). A path through a repeated field fans out with the IMMUTABLE `core_jsonb_path_text(jsonb, jsonpath)`
(`lax $[*].text`), declared by migration `message/004_search.sql` (see `lores/aip/search`). Prefix-AND semantics
(`go/aip/search_query.go`): every query token must match. Without `--embedding-model`, SearchMessages is exactly the
generated method.

## Semantic arm

- **Columns** (also `message/004_search.sql`, not in the proto: an index, not resource state):
  `embedding_text_md5` (generated: md5 of the text blocks' leading 6000 characters, NULL without text),
  `embedding vector(1536)`, `embedding_model`, `embedding_md5` (md5 of the text the embedding embeds). The 6000 cap
  (`store.messageEmbeddingText`) keeps under every model's input limit (gemini-embedding-001: 2048 tokens); keep it
  equal to the migration's.
- **Fresh** = `embedding_md5 = embedding_text_md5` and `embedding_model` = the configured model: the only rows the
  semantic arm reads. An edit makes a row stale at once (the generated md5 changes): no stale vector ever answers for
  new text, whatever wrote the row (RPCs, generations, imports straight into the DB). No triggers, no hooks.
- **Pending** = live, has text, `embedding_text_md5 IS DISTINCT FROM embedding_md5`: the partial index
  `message_embedding_pending_idx` (newest first). Then rows another model embedded (`message_embedding_model_idx`,
  queried as two ranges, `<>` cannot use a btree): changing `--embedding-model` re-embeds the history by itself.
- **Indexer** (`go/ai/ai_service/embedding_indexer.go`, on with `--embedding-model`): one replica at a time, the one
  holding the session advisory lock `aimsgemb` on a connection of its own (hijacked from the pool: the lock dies with
  it; checked before every batch). The lock only spares duplicate work: every write is conditional
  (`WHERE embedding_text_md5 = <md5 embedded>`), so no row lock is held across the provider call and a lost race
  writes nothing. Batches of `--embedding-batch-size` (64, max 100) with `EMBEDDING_TASK_DOCUMENT` at 1536 dimensions;
  a full batch loops at once, else it sleeps `--embedding-poll-interval` (5s). A batch refused with INVALID_ARGUMENT
  is retried text by text; a text still refused is settled with a NULL embedding (fingerprint stored) so it never
  blocks the queue; any other error retries the batch after the poll interval.
- The startup check refuses a model that cannot return 1536 dimensions (`EmbeddingModelConfig.dimensions` /
  `min_dimensions`).

## Fusion (`store.HybridSearchMessages`, one SQL statement)

- Each arm takes its best `searchCandidates` (100) under the parent, filter and soft-delete scope: keyword by
  `ts_rank`, semantic by exact inner product (`<#>`: vectors are unit length, so it is the cosine) above
  `--embedding-similarity-floor` (0.3, tuned for text-embedding-3-small; the mock's unrelated texts sit near 0, so
  tests keep it). Reciprocal rank fusion: `score = Σ 1/(60 + rank)` (k = 60, Cormack et al.), ties by `create_time`.
- Pagination is offset over the fused list: at most 200 results ever page through (page_size <= 100).
- Snippets: `ts_headline` over the indexed text. It highlights the query terms a message holds even when the AND
  fails, so a semantic-only hit shows its overlapping words; one with none gets its opening words.
- A query is embedded (`EMBEDDING_TASK_QUERY`) on every search: a failed embedding fails the search.

## Deploying

`message/004_search.sql` adds the keyword and semantic columns in one `ALTER TABLE`: two stored generated columns
rewrite `message` once, under an ACCESS EXCLUSIVE lock (time it on a copy of prod). Build its three indexes
`CONCURRENTLY` ahead of the deploy on large databases (`IF NOT EXISTS`). The database needs pgvector (`vector` in the
manifest's `extensions`, created by `init` as the superuser: `lores/ai/embeddings`). Any later change to the search or
embedding text is a new migration dropping and re-adding the generated column.

## No ANN index (yet)

Searches are scoped to a user (`organization_id, user_id` prefix of the primary key), so the semantic arm computes the
exact distance over that user's fresh rows: a few µs per row (a 6KB vector detoasted and multiplied), fine to tens of
thousands of messages per user. Past that (or for a `-`
user), add `CREATE INDEX ... USING hnsw (embedding vector_ip_ops)` and pgvector >= 0.8 iterative scans
(`SET hnsw.iterative_scan = relaxed_order`) so the tenant filter does not starve the ANN's candidates.

## Recall: the `search_chats` built-in tool

Every agent holds `search_chats(query, limit = 10, max 50)` (`go/ai/agent_service/search_chats.go`). It calls
SearchMessages as the service (`asService`: hosts grant the agent-service account `SearchMessages`) with the parent
pinned to the agent's owner's chats (`.../users/{owner}/chats/-`: the model cannot widen it), filter
`role = ROLE_USER OR role = ROLE_ASSISTANT` (system instructions repeat across agent chats; tool messages have no
text), and drops its own chat (already in context), paging on until `limit`. Each result is one compact entry: message
name, role, time, highlighted match, and the first 400 characters of its text.

## Tests

`go/test/ai/ai_service/sat/search_test.go` runs two replicas: `ai-service` (mock embedding model, 100ms poll) and
`ai-service-keyword` (no model): keyword cases on both, semantic-only hits, fusion, re-index after UpdateMessage,
deletes, scoping, filters, model change. The mock embeds by shared words: a semantic-only case shares most words with
the query but lacks one query word (the keyword arm ANDs every term).
