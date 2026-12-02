---
title: 'ai: embeddings (TextToEmbedding, the embedding models, pgvector in the sats and the databases)'
description: 'AiService.TextToEmbedding: the contract (L2-normalized vectors whatever the provider, dimensions resolved by the service, EmbeddingTask for asymmetric retrieval, nothing persisted), EmbeddingModelConfig, the OpenAI, Gemini and mock providers and their quirks, pricing; pgvector: built into the sat postgres distribution, untrusted so created by the initializer from the manifest''s `extensions`, POSTGRES_BINARY_DIR for hermetic sats, local docker images, RDS.'
labels:
    repo: core
    tags: ai,embeddings,openai,gemini,mock,pgvector,postgres,migrations,sat
    topic: ai
---

Code: `malonaz/ai/ai_service/v1/text_to_embedding.proto`, `go/ai/ai_service/text_to_embedding.go`,
`go/ai/ai_service/provider/{openai,google,mock}/text_to_embedding.go`; sat in
`go/test/ai/ai_service/sat/text_to_embedding_test.go`.

## The contract

- `TextToEmbedding(model, texts, task, dimensions)` returns one `Embedding` per text, in request order,
  and the `ModelUsage` (input tokens only, priced with `EmbeddingModelConfig.pricing`). NO_SIDE_EFFECTS:
  nothing is persisted, there is no request id. Unauthenticated callers reach nothing: grant the method
  per caller like any other.
- **Vectors are always L2-normalized by the service**, whatever the provider returns (Gemini only
  normalizes its native 3072; OpenAI already does): cosine similarity = dot product, and pgvector's
  `<=>` / `<#>` agree. A zero or non-finite vector is an `Internal` error.
- `dimensions`: 0 is the model's `embedding.dimensions`. A model with `min_dimensions` shortens to any
  count in `[min_dimensions, dimensions]`; one without only returns `dimensions` and refuses another
  size (`InvalidArgument`). The service resolves it before the provider call, so providers never see 0,
  and checks every vector has that length.
- `task`: `DOCUMENT` for the corpus, `QUERY` for what searches it, `UNSPECIFIED` when comparing like
  with like. Store embeddings with the task they were made with: a query vector made without it lands
  measurably further from its documents on asymmetric models (Gemini).
- 1-100 non-empty texts per call: 100 is Gemini's `batchEmbedContents` cap, the smallest of the providers
  (OpenAI takes 2048 and 300k tokens). Batch above that client-side.
- Vectors from different models (or sizes) are not comparable: whoever stores them stores the model
  name with them and ignores rows made by another.
- A model is an embedding model when its config has `embedding` (`EmbeddingModelConfig`: `dimensions`,
  `min_dimensions`, `max_input_tokens`, `pricing`). A new provider implements
  `provider.TextToEmbeddingClient` and registers models with that config.

## Providers

All are one JSON POST through `provider.PostJSON` (see `lores/ai/decisions`): no retries, HTTP statuses
coded (429 → `ResourceExhausted`, 5xx → `Unavailable`, 4xx → `InvalidArgument`).

- **OpenAI** (`text-embedding-3-small` 1536, `text-embedding-3-large` 3072; any size from 1; 8192 tokens a
  text; $0.02 / $0.13 per 1M): `POST /v1/embeddings`, `encoding_format: float`. Symmetric: the task is not
  sent. `dimensions` is only sent below the native size. Results are reordered by their `index`.
- **Gemini** (`gemini-embedding-001` 2048 tokens $0.15, `gemini-embedding-2` 8192 tokens $0.20; both 3072,
  shortenable to 128; 768/1536/3072 recommended): `POST /v1beta/models/{m}:batchEmbedContents` on the
  Developer API only (`GOOGLE_API_KEY`; the Vertex client refuses with `Unimplemented`). Not through the
  genai SDK: v1.77 drops the response's `usageMetadata.promptTokenCount`. `taskType`/`outputDimensionality`
  sit on each request, where the SDK puts them. How a task is sent is data, in `provider_settings` keyed
  by the `EmbeddingTask` name: `{"task_type": "RETRIEVAL_QUERY"}` for 001, `{"prefix": "task: search
  result | query: "}` / `{"prefix": "title: none | text: "}` for 2, which has no task type (Google's
  documented prompt formats). The Developer API has no `autoTruncate`: what it does past the limit is
  unverified.
- **Mock** (`providers/mock/models/mock-embedding-1`, 1536, any size from 1, 8192 words): offline and
  deterministic. A text is the signed, hashed bag of its lowercased words (letters and digits), one word
  one token; a text with none is one token. Texts sharing words are close (4 of 5 words shared ≈ 0.8),
  unrelated ones ≈ 0 barring hash collisions (words whose signs cancel out to a zero vector embed as the
  whole text instead: a provider never returns one), and stop words count: sats asserting a similarity floor
  should keep it above ~0.1 and avoid sharing filler words. The task is ignored.
- Not called against the real APIs yet (no keys where it was built, 2026-12): the wire shapes follow the
  docs and, for Gemini, the SDK's request mapping. Verify with the decisions lore's harness before relying
  on usage numbers.

## pgvector

- **The sat postgres ships it**: `//third_party/misc/postgres` builds pgvector (`_PGVECTOR_VERSION`, RDS's
  version) from source into the theseus distribution through PGXS: a host C compiler and make
  (build-essential on importers' remote-build images). `OPTFLAGS=""` drops pgvector's `-march=native`,
  which would poison a shared cache.
- **`vector` is untrusted** (no `trusted = true`, upstream or on RDS), and migrations run as the database
  owner, who can only create trusted extensions. So a database declares it in its `manifest.yaml`:
  `extensions: [vector]`. `postgres-migrator --mode init`, which runs as the superuser (RDS: a
  rds_superuser role), connects to the target database and runs `CREATE EXTENSION IF NOT EXISTS` for each
  before any migration; `testserver.RunWithPostgres` does the same, and every `migration_sat_test` checks
  they exist. Migrations then use `vector(n)` directly; never `CREATE EXTENSION` an untrusted one in a
  migration.
- Test servers take postgres from `POSTGRES_BINARY_DIR` when set, else the `postgres` on PATH (a host
  toolchain's, whose extensions are whatever the host has). The ai sat sets it to core's distribution
  (`third_party/misc/postgres/postgres/bin`, with the target as data), as `migration_sat_test` does.
- Local docker postgres (`scripts/postgres_docker.sh`, `plz postgres`) is `pgvector/pgvector:pg17`
  (`--image` overrides). A container from the plain image fails init with `extension "vector" is not
  available`: reset it.
