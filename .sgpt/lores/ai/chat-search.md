---
title: 'Chat search: SearchMessages (keyword + semantic) and agent recall'
description: 'AiService.SearchMessages over the text blocks of messages: the generated keyword arm, the semantic arm on
  pgvector embeddings kept by a background indexer (columns, pending predicate, one indexer per cluster, refused texts,
  model changes), halfvec(512) and the tenant-scoped keyword index, reciprocal rank fusion and its constants, snippets,
  the benchmark (latency and bytes per message at 10k/100k messages a user) and when to add an ANN index, and the
  search_chats built-in tool agents recall with.'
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

The index is tenant-scoped, `gin (organization_id, user_id, search_document)` (btree_gin, `lores/aip/search`): a
user-scoped search intersects that user's postings with the query's instead of every tenant's. btree_gin is trusted,
so the migration creates it as the owner (unlike `vector`); core's postgres distribution ships contrib.

## Semantic arm

- **Columns** (also `message/004_search.sql`, not in the proto: an index, not resource state):
  `embedding_text_md5` (generated: md5 of the text blocks' leading 6000 characters, NULL without text),
  `embedding halfvec(512)`, `embedding_model`, `embedding_md5` (md5 of the text the embedding embeds). The 6000 cap
  (`store.messageEmbeddingText`) keeps under every model's input limit (gemini-embedding-001: 2048 tokens); keep it
  equal to the migration's.
- **halfvec(512)**: `store.MessageEmbeddingDimensions`, the one width every model is asked for (text-embedding-3-small
  and gemini shorten natively, the mock embeds at any width). 16-bit floats at 512: 1031 bytes stored inline in the
  heap row, where `vector(1536)` was 6148 bytes out of line in TOAST: 2.3x less storage a message, a 2.5-3.6x faster
  exact scan (benchmark below). Writes and queries cast `$n::real[]::halfvec`. Changing the width is a migration and a
  re-embedding of everything.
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
  writes nothing. Batches of `--embedding-batch-size` (64, max 100) with `EMBEDDING_TASK_DOCUMENT` at 512 dimensions;
  a full batch loops at once, else it sleeps `--embedding-poll-interval` (5s).
- **Poison texts** (`embedIsolating`): only codes that may blame one text, InvalidArgument, OutOfRange and Internal
  (zero vectors, over-long texts), retry a failed batch text by text; a text failing alone with one of them while
  another text of that pass succeeds is settled with a NULL embedding (fingerprint stored, logged with its message
  name). Every other code (outages, quotas, Unknown network errors, keys, models, future codes) retries the whole
  batch after the poll interval, as does a pass where no text succeeds or a lone pending text fails: no text vouches
  for the call, so an outage (a provider 500 may surface as Internal) never settles the backlog. A lone poison text
  costs one call a poll and is settled with the next message, which sorts ahead of it.
- The startup check refuses a model that cannot return 512 dimensions (`EmbeddingModelConfig.dimensions` /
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
`CONCURRENTLY` ahead of the deploy on large databases (`IF NOT EXISTS`; `CREATE EXTENSION btree_gin` first). The
database needs pgvector (`vector` in the manifest's `extensions`, created by `init` as the superuser:
`lores/ai/embeddings`; halfvec needs >= 0.7, RDS has 0.8). Any later change to the search or
embedding text is a new migration dropping and re-adding the generated column.

## Benchmark, and when to add an ANN index

`BenchmarkSearchMessages` (`go/test/ai/ai_service/sat/search_benchmark_test.go`, the `:benchmark` target, never run by
`plz test`; the command is in the BUILD file) copies one user with 10k and one with 100k messages into the sat postgres
(alternating user and assistant turns, log-normal lengths around 150 and 1500 characters, Zipf-drawn words), waits for
the indexer (mock model: 110k embedded in 40s), compacts, then times `store.HybridSearchMessages` (both arms, fusion,
snippets; the query's embedding aside) with one backend a search, and logs bytes per message and both arms' plans.

2026-12, i9-9900, hot cache, page of 10:

| messages a user | rare words | medium | common (13% of messages match) | `vector(1536)` before (rare / common) |
|---|---|---|---|---|
| 10k  | 25 ms  | 28 ms  | 49 ms  | 58 / 84 ms |
| 100k | 165 ms | 177 ms | 294 ms | 1140 / 900 ms |

- Semantic arm: an exact scan of the user's fresh rows, ~1.7 µs a row (10k: 21 ms through `message_pkey`; 100k: 168 ms,
  a seq scan here as that user is most of the table).
- Keyword arm: reads `message_search_document_idx` with all three keys (Bitmap Index Scan, `Index Cond` on
  organization, user and document); its cost is `ts_rank` detoasting each matching row's tsvector, ~9 µs a match
  (13k matches: 125 ms), ~1 ms for a rare query.
- Bytes a message (110k, compacted): 4.99 KB in all, heap 1635 (embedding 1031), TOAST 2749 (blocks, search
  document), search GIN 347, primary key 192, the rest 63. With `vector(1536)`: 11.66 KB (TOAST 10050).

**Revisit at ~50k messages for a user** (search ~100 ms) or a SearchMessages p95 over ~150 ms: HNSW for the semantic arm
(`CREATE INDEX ... USING hnsw (embedding halfvec_ip_ops)`, pgvector >= 0.8 iterative scans,
`SET hnsw.iterative_scan = relaxed_order`, so the tenant filter does not starve the ANN's candidates), and bounding what
the keyword arm ranks for common terms. A `-` user (an organization-wide search) needs them first.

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
