---
title: Full-text search (SearchX RPCs)
description: How to add an AIP-136 Search{Plural} RPC to a resource — the search codegen option (field paths, repeated JSONB paths and max_length, the `id` resource-ID selector, the text search configuration), the migration contract (generated tsvector column, changing it), searching a resource by an ancestor's document, the query syntax (prefix words, OR alternatives, quoted phrases) and why ranking is ts_rank.
labels:
    lang: go, protobuf
    repo: core
    topic: aip, codegen, search
---

# Full-text search

Postgres FTS, fully codegen-driven. Reference implementation: library `Author`
(`SearchAuthors`) — copy it.

## To make a resource searchable

1. **Resource proto**: add `(malonaz.codegen.aip.v1.search)` with `fields`
   (`path`, `weight` A–D, optional `split`: `SPLIT_EMAIL_ADDRESS` /
   `SPLIT_PHONE_NUMBER`). See `malonaz/test/library/v1/author.proto`.
   A `path` may also be dotted to reach into a message field stored as JSONB
   via `(malonaz.codegen.model.v1.field_opts).as_json_bytes`, e.g.
   `metadata.country`: the first segment must be an as_json_bytes message
   field, and the terminal segment a string, repeated string, or message
   (whole JSON subtree indexed). The expression uses `column #>> '{...}'`
   (IMMUTABLE, safe in generated columns); JSON keys are proto field names
   (`pbutil.JSONMarshal` sets `UseProtoNames`).
   A path may traverse **repeated** message fields (`blocks.text`: the text of every
   block), ending in a string or repeated string: the expression is
   `core_jsonb_path_text(column, 'lax $[*].text')` (lax: elements lacking the key, e.g.
   other oneof variants, select nothing), an IMMUTABLE function the migration declares
   (contract on `SearchJSONBPathTextFunction`). `max_length` caps the indexed (and
   headlined) characters with `left(...)`: set it on unbounded text, as a row whose
   tsvector exceeds 1MB fails its write. Reference: `ai.v1.Message` (`lores/ai/chat-search`).
   A single-segment `path` may also name a map or message field stored with
   as_json_bytes (e.g. `labels`): its whole JSON text is indexed, keys
   included (`column #>> '{}'`), and its snippets headline its string leaves.
   A field may instead set `id: true` (oneof with `path`) to index the
   **resource ID** — the last name segment, read from its `{resource}_id` (or
   `id_column_name`) column, never the parent segments — e.g. findable
   invoice numbers (`"1042"`, `"#1042"`). Opt-in per resource: don't add it
   for meaningless UUID ids. No split; invalid on singletons. See
   `malonaz/test/library/v1/book.proto`.
   `text_search_config` names the Postgres text search configuration parsing the
   document, queries and headlines (default `simple`: lowercased words, no stemming,
   no stop words). Set `english` on prose (notes, messages): stemmed (`freezing` finds
   `freeze`, `deploy` finds `deployment`), English stop words dropped. Keep `simple` on
   names, emails, ids, codes: stemming mangles them. A buf.validate identifier pattern
   guards it (it is spliced into SQL); an ancestor searched alongside must share it.
   Reference: library `Note` + `sat/search_syntax_test.go`.
2. **Service proto**: add `Search{Plural}` request/response (like List but with
   `query`, no `order_by` — results are relevance-ranked) and the RPC with the
   usual `standard_method` option. See
   `malonaz/test/library/library_service/v1/author.proto` + `library_service.proto`.
3. **Migration**: declare a `search_document tsvector GENERATED ALWAYS AS (...)
   STORED` column + GIN index, copying the codegen-emitted
   `{Resource}SearchDocumentExpression` constant from the generated store.
   Array fields need the IMMUTABLE `core_array_to_string` wrapper function
   (`array_to_string` is only STABLE); `SPLIT_PHONE_NUMBER` fields need
   `core_phone_number_tokens` (both contracts are documented on the constants
   in `tools/protoc-gen-core/schema/search.go`). See
   `go/test/library/migrations/library/002_author_search.sql`.

## Key files

- Option: `malonaz/codegen/aip/v1/aip.proto` (`SearchOptions`).
- Expression builder: `tools/protoc-gen-core/schema/search.go`.
- Store/RPC codegen: `tools/protoc-gen-core/plugin/postgres/search.go`,
  `tools/protoc-gen-core/plugin/rpc/search.go`.
- Query → tsquery: `go/aip/search_query.go` (`BuildPrefixTSQuery`).
- SAT suite: `go/test/library/library_service/sat/search_test.go`.

## Snippets

Every search field is snippet-eligible — there is no per-field opt-in. The
codegen enforces that every Search request declares `bool include_snippets`
and every Search response declares
`repeated malonaz.aip.v1.SearchSnippet snippets` (index-aligned with the
resource list). Each snippet holds `repeated SearchSnippetMatch matches`
(`path` + `match`), ordered by field weight (A first); fragments are
highlighted with `**` via `ts_headline` (raw text, not the split variant).
Dotted JSONB paths (e.g. `metadata.country`) work — the snippet key stays
dotted. An `id` field's matches use the path `"id"` on every resource (the
match is the highlighted ID, e.g. `**1042**`); hence a resource field named
`id` cannot be searched alongside it.

Snippets are opt-in per request: when `include_snippets` is false the query is
byte-identical to a snippet-less search (no `ts_headline` cost) and the
response carries no snippets.

## Searching by an ancestor

`ancestor: "{resource type}"` on the search option makes a resource found by
an ancestor's search document too (a book by its shelf's name), with nothing
copied onto it. The ancestor must declare search options itself; only its own
fields count, never those of an ancestor it names in turn. Multi-pattern
resources cannot name one.

- Query: the ancestor row is joined on its identifier columns (reusing the
  ancestor join a joined field already declares, else adding one to the
  Search query only) and the match and rank run over
  `(child.search_document || ancestor.search_document)`, so AND-ed terms may
  match across the two (`"moby classics"`). A change to the ancestor is
  searchable at once.
- Snippets: the ancestor's fields are headlined too, under its singular
  (`shelf.display_name`, `book.id`); on equal weights the resource's own
  fields come first.
- Cost: a concatenated document cannot use the child's GIN index, so every
  row under the searched parent is matched (measured ~2 µs per row: fine for a
  tenant-scoped parent, a full scan for a `-` tenant). Do not index the
  child's `search_document`; the ancestor keeps its own index for its own
  Search. Prefer it over denormalizing while tenants stay in the tens of
  thousands of rows.
- Reference: `Book` (by its `Shelf`, already joined) and `Bookmark` (by its
  `Book`, joined by the search) + `sat/search_test.go: TestSearch_Ancestor`.

## Changing a deployed search document

Any change to the search fields changes `{Resource}SearchDocumentExpression`,
and Postgres cannot alter a generated column's expression in place: append a
migration that drops `search_document` (its GIN index goes with it), re-adds
it with the new expression (recomputing every row) and recreates the index.
See `go/test/library/migrations/library/012_book_search_id.sql`.

## Index strategy

Multi-tenant tables should use a composite GIN index —
`USING gin (parent_id, search_document)` via `CREATE EXTENSION IF NOT EXISTS btree_gin` — so
token lookups scope to the tenant instead of scanning all orgs then
bitmap-ANDing. btree_gin is a trusted extension: the migration (run as the
database owner) creates it, no superuser needed. The host toolchain postgres
lacks contrib; core's distribution (`//third_party/misc/postgres`) ships it: a
SAT uses it with `data = ["//third_party/misc/postgres"]` and
`env = {"POSTGRES_BINARY_DIR": "third_party/misc/postgres/postgres/bin"}`
(reference: `go/test/ai/ai_service/sat`, index `message_search_document_idx`).
The library SAT keeps plain GINs on the host postgres.

## Query syntax (`go/aip/search_query.go`, `BuildPrefixTSQuery`)

- **Words**: case-insensitive, split on any non-alphanumeric rune (`#1042` → `1042:*`,
  `john@gmail.com` → `john:* & gmail:* & com:*`), each prefix-matched, all AND-ed
  (`"john smi"` → `john:* & smi:*`). A query with no indexable token is InvalidArgument.
- **"Quoted phrases"**: whole words (no prefix), adjacent and in order:
  `"rollback plan"` → `(rollback <-> plan)`; a quoted single word is whole (`"plan"` misses
  `planet`). An unclosed quote runs to the end.
- **OR** (uppercase, between two terms) separates alternatives and binds loosest,
  Postgres-websearch style: `deploy freeze OR moratorium` → `(deploy:* & freeze:*) | moratorium:*`.
  Each side is a whole alternative phrasing; there are no parentheses. Lowercase `or`, or
  `OR` leading, trailing or doubled, is a plain word: any query holding a letter or digit
  still yields a tsquery (the contract onikisu's `@core/search` `hasSearchTerm` mirrors).
- Caps: 8 tokens per alternative (phrase words count), 4 alternatives; the rest is dropped.
- With a stop-word configuration (`english`), Postgres drops stop words from the parsed
  query: a query of nothing else (`the`, `the OR we`) matches no row, without error.
- `filter` (AIP-160) composes with `query`.

## Ranking: `ts_rank`, unnormalized (by measurement)

`ts_rank` scores an OR-topped query by the **distinct** terms a document holds, each
term's repeats saturating, and an AND-topped one by the **proximity** of its terms. PG16,
query `deploy OR freezing OR moratorium`: 3 distinct terms 0.061 > 2 terms 0.041 > `deploy`
x20 0.032 > 1 term 0.020; `deploy & freeze`: adjacent 0.099, 150 words apart 0.000.
`ts_rank_cd` ranks the `deploy` x20 document first on the OR query (2.0 vs 0.3: covers count
repeats), and log length normalization (flag 1) drops a long two-term message below a
short one-term one. So OR queries surface the best partial matches first as they are, and
no resource's order changed. Ties fall to `create_time DESC`.

## Limits

- No mid-token substrings, no synonyms (the searcher expands: `OR`, see
  `lores/ai/chat-search`), no fuzzy matching.
- Exception: `SPLIT_PHONE_NUMBER` fields index every suffix (length >= 3) of the
  digits-only number via `core_phone_number_tokens`, so any fragment of a phone
  number matches (`860` → `8605979801`). One unmatched token still ANDs the
  whole result set to empty — that is how "no substring" failures present.
- An ID is one token, prefix-matched (`1042` also finds `10425`, `042` finds nothing).
