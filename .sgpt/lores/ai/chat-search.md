---
title: 'Chat search: SearchMessages (lexical) and agent recall'
description: 'AiService.SearchMessages over the text blocks of messages: the generated full-text search parsed as English,
  the per-user composite index, deploying its migration, why no embeddings (the searcher is a model widening its own
  queries with OR and phrases), measured latency, and the search_chats built-in tool agents recall with.'
labels:
    repo: core
    topic: ai, search, agent
---

# Chat search

`AiService.SearchMessages` (parent a chat, or `organizations/{o}/users/{u}/chats/-` for a user's chats) matches the
**text blocks** only: thoughts, tool calls and results, images and documents are noise. It is exactly the generated
Search method (`lores/aip/search`); agents recall through it (`search_chats`, below).

## The document

`Message`'s search option indexes `blocks.text` (weight A), capped by `max_length: 100000` (a tsvector caps at 1MB,
failing the write), with `text_search_config: "english"`: stemmed, so `freezing` finds `freeze` and `deploy` finds
`deployment`; stop words dropped. A path through a repeated field fans out with the IMMUTABLE
`core_jsonb_path_text(jsonb, jsonpath)` (`lax $[*].text`), declared by migration `message/004_search.sql`. Queries take
the framework's syntax: prefix words AND-ed, `"quoted phrases"`, `OR` between alternatives (`lores/aip/search`).

Trap: prefix matching runs on the stem, so a long word widens (`acceptability` → `accept:*` also finds `accepted`,
`university` → `univers:*` finds `universe`). Fine for recall; ranking puts the closer matches first.

## Index and deploying

`message_search_document_idx` is `gin (organization_id, user_id, search_document)` (btree_gin, trusted: the migration
creates it as the database owner), so a term's postings are read for the searched user alone. The core sat runs on
core's postgres distribution (`POSTGRES_BINARY_DIR`), the host toolchain's lacking contrib.

`004_search.sql` adds a stored generated column: it rewrites `message` once under an ACCESS EXCLUSIVE lock (time it on
a copy of prod). Build the index `CONCURRENTLY` ahead of the deploy on large databases (`IF NOT EXISTS`). Any later
change to the search fields or configuration is a new migration dropping and re-adding the column.

## Why lexical only

The searcher is a model: like a coding agent grepping, it expands a query itself (synonyms, other phrasings, a retry
with other words), so Postgres full-text search does the rest. The embeddings alternative (core branches
`ai-embeddings`/`ai-chat-recall`: pgvector, an indexer embedding every message, reciprocal rank fusion with this
keyword arm) was measured against it on 250k synthetic messages (PG16, warm cache):

| | 400-message user | 50k-message user |
|---|---|---|
| lexical (this), top 11 with snippets | 2-4 ms | 6-30 ms; 60 ms for a term in 30% of messages |
| semantic arm alone, exact cosine, 1536-d / 512-d | 7 / 5 ms | 300 / 210 ms, plus embedding the query (a provider call) |

Lexical costs ~350 bytes of index per message (88 MB for 250k) against ~1-6 KB per vector, needs no provider, no
extension a superuser installs, no background indexer, and a message is searchable the moment it is written. What it
cannot do is match meaning without a shared word ("no releases over Christmas" for "holiday code freeze"): the tool
description makes the model try the synonyms.

## Recall: the `search_chats` built-in tool

Every agent holds `search_chats(query, limit = 10, max 50)` (`go/ai/agent_service/search_chats.go`). It calls
SearchMessages as the service (`asService`: hosts grant the agent-service account `SearchMessages`) with the parent
pinned to the agent's owner's chats (`.../users/{owner}/chats/-`: the model cannot widen it), filter
`role = ROLE_USER OR role = ROLE_ASSISTANT` (system instructions repeat across agent chats; tool messages have no
text), and drops its own chat (already in context), paging on until `limit`. Each result is one compact entry: message
name, role, time, highlighted match, and the first 400 characters of its text.

One `query` string, not a list of queries: OR binds loosest, so `deploy freeze OR "release moratorium"` already is
several alternatives, ranked in one SQL pass (a message holding more of them first) with no fusion in the tool. The
description teaches the syntax and to search again with other words; an empty result says so too
(`searchChatsNoMatch`).

## Tests

`go/test/ai/ai_service/sat/search_test.go`: text blocks only, across chats, filters, deletes, scoping, and
`TestSearchMessagesLexical` (stemming, OR ranking, phrase alternatives, stop-word-only queries matching nothing).
The tool: `go/ai/agent_service/search_chats_test.go`. Syntax and ranking in general: library `sat/search_syntax_test.go`.
