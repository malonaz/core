---
title: AIP codegen (protoc-gen-core) — overview
description: How a resource proto becomes a model, a Postgres store and a gRPC server — the three plugins, the annotations that drive them, resource-tree semantics (patterns, singletons, lazy singletons, silent resources, descendants), the error and lifecycle contracts every generated RPC shares, and how to customize.
labels:
    lang: go, protobuf
    repo: core
    topic: aip, codegen
---

# AIP codegen

`tools/protoc-gen-core` turns an AIP resource proto into three Go packages;
Google's AIPs (131–136, 154, 155, 164) are the spec and are not repeated
here — this documents what our implementation decides on top of them.

| Plugin | Emits | Driven by |
|---|---|---|
| `model` | `gengo/.../model`: struct per resource with `db` tags, `FromPb`/`ToPb`, `Parse{Resource}Name`, `Err{Resource}{AlreadyExists,NotExist,AlreadyDeleted,NotDeleted,HasChildren,ETagChanged}` | `google.api.resource` + `malonaz.codegen.model.v1.model_opts` (see `lores/style/protobuf`) |
| `postgres` | `gengo/.../store`: one `Store` per proto package, `BatchInsert/Update/Get/BatchGet/List/Delete/Undelete/Search` per resource (singletons: `Update/Get/BatchGet/List` only; lazy singletons `Upsert` for `Update`), raw SQL | same, plus `field_opts` joins |
| `rpc` | `gengo/.../{service}/rpc`: `{Service}Server` embedding one `{service}_{Resource}Server` per resource, each over a `{service}_{Resource}Store` interface | `malonaz.codegen.aip.v1.standard_method` on each RPC, `pagination`/`ordering`/`filtering`/`update` on requests, `malonaz.codegen.nats.v1.event` on resources |

A method is generated iff it carries `standard_method.resource` **and** is
named `{Create,Get,Update,Delete,Undelete}{Singular}` / `{BatchCreate,List,BatchGet,Search,Import,Export}{Plural}`;
anything else is a codegen error. The matching lives in `aip.ParseStandardMethodType`
(`go/aip/standard_method.go`), shared with `pbreflection` at runtime. Wiring (`manifest.yaml` → `service.tmpl.go`)
is onyx (`malonaz/onyx/v1` manifests, `tools/onyx`, `build_defs/codegen/onyx`); the reference implementation for every
feature is `malonaz/test/library` + `go/test/library/library_service/sat`.

Core commits `genproto/` and `gengo/`, and importers (onikisu) compile those, not core's protos: after any proto
change run `plz codegen` and commit its output with the change. Core's own tests build from
the protos and stay green without it, while an importer's store then panics on the new column
(`No field with the tag ...`).

## Resource tree semantics

The `resource` package resolves every pattern in a **proto package** (the
registry is per package — cross-package parent/child links do not exist):

- **Parent** = the longest registered prefix of a pattern. Stripping the final
  `collection/{id}` pair is tried before the second-to-last variable, so a
  collection may sit under a singleton (`…/{contact}/activity/events/{event}`).
- **Singleton** = pattern ending on a literal (`…/authors/{author}/profile`).
  No `Create`/`Delete` RPCs; the row is inserted with its parent and deleted
  with it. Its `delete_time`-ness must match the parent's (codegen error).
- **Lazy singleton** = a singleton whose parent is silent in its package (the
  usual case for settings under an Organization another service owns, re-declared
  by `resource_definition`). Nothing would ever insert its row, so it exists
  implicitly (AIP-156): `Get`/`BatchGet` return a default (name + etag of
  the default, no `create_time`) until the first `Update`, which upserts the
  row (`Upsert{R}` in the store instead of `Update{R}`; stamps `create_time`).
  `List` only sees written rows. Codegen rejects a `delete_time`, a
  soft-deletable ancestor, and any join but reference joins: none can be
  honoured by a default (`schema.LazySingleton`; reference: `LibraryConfig` +
  `sat/lazy_singleton_test.go`). Multi-pattern lazy singletons are supported
  when every pattern has a silent parent (use `UNIQUE NULLS NOT DISTINCT` on
  the union identifier columns so `ON CONFLICT` upserts match nullable parent
  identifiers; reference: `SpendLimit`).
- **Multi-pattern** resources (e.g. `Note` under Organization | Author | Shelf)
  live in one table: shared identifier columns are `NOT NULL`, pattern-specific
  ones nullable, and unset identifiers match `IS NULL`. They cannot declare
  joins, and cannot have descendants. A parent may aggregate over one
  (`Shelf.note_count` over `Note`): the subquery correlates through the
  narrowest pattern extending the parent's and requires the identifier
  columns of the others to be `IS NULL`, so an initiative counts its own
  comments and not its issues' (tracker `Initiative.comment_count`). Two
  equally narrow patterns are a generation error; query joins over a
  multi-pattern descendant are still refused (no single name expression).
- **Silent** resources are declared with a file-level `resource_definition`
  (or a message without `model_opts`), e.g. the library `Organization`. They
  have no table: no store, no RPCs, and cascades traverse but skip them.
- **Identifier columns** are `{variable}_id`; `model_opts.id_column_name`
  renames only the resource's own (last) identifier. Every descendant table
  carries all ancestor identifier columns, which is what makes
  parent-scoped queries and cascades plain `WHERE` clauses.

## Contracts shared by every generated RPC

- **Names**: wildcards are rejected (`InvalidArgument`); names are parsed by
  the model's `Parse{Resource}Name`. `-` (or empty) as a parent identifier in
  `List` means "across all parents".
- **Soft delete** is opted in by a nullable `delete_time` field. Tombstones are
  returned by `Get`/`BatchGet`, hidden from `List` unless `show_deleted`,
  rejected by `Update` (`NotFound`), and restored only by `Undelete` — which
  every soft-deletable resource with a `Delete` **must** declare (AIP-164).
- **Etag** is opted in by an `etag` field: computed with `aip.ComputeETag`
  over the whole resource on every write; a mismatched client etag on
  `Update`/`Delete` is `Aborted`.
- **Model errors → codes**: `NotExist`→`NotFound`, `AlreadyExists`/
  `NotDeleted`→`AlreadyExists`, `ETagChanged`→`Aborted`, `HasChildren`→
  `FailedPrecondition`; anything else goes through `status.FromError`.
- **Store ↔ RPC contract**: the RPC layer only ever calls the generated
  `{service}_{Resource}Store` interface, so a hand-written store can replace
  the Postgres one.
- **Generated SQL is concatenated, never formatted**: every read is
  `"SELECT " + QualifyColumns(cols, table) + joinSelectExprs + " FROM t " +
  joinClause + " " + where…`; columns are always table-qualified (matching the
  filter transpiler's `WithFQN`). Only the `INSERT INTO t %s VALUES %s`
  template consumed by `postgres.BatchInsertQuery` is a format string, and the
  RETURNING list is appended after it. A `%` in a join filter (`title =
  "Draft*"` → `LIKE 'Draft%'`) or a WHERE clause is therefore just a `%`
  (`sat/query_join_test.go: TestQueryJoin_WildcardFilter`).
- **Query joins are total**: `ORDER BY <order_by>, <child id>` so `LIMIT 1`
  picks the same row in the lateral join (Get/List) and in each RETURNING
  subquery (Create/Update), or chained fields could name different rows.
- **Joins cost every read**: the lateral joins are in every Get/BatchGet/List whatever the read mask asks, one
  correlated probe per row and query join, so index the descendant on its parent columns + the join's `order_by`
  (partial on its filter). A List probes its page's rows alone unless its filter or order_by reads a joined field
  (see `lores/aip/codegen/list`). Join filters address stored scalar columns only: no presence test on a JSONB
  (`as_json_bytes`) field, so select on a scalar that carries the same meaning (`Chat.last_generated_message` filters
  `model:*`, not `model_usage:*`). A hand-written query returning a joined resource must append the generated
  `{resource}JoinSubqueryExpr` to `{Resource}WritePostgresColumns` in its RETURNING (`{Resource}PostgresColumns` names
  the joined fields as columns: `column ... does not exist`); reference: `go/ai/store/chat.go`.
- **Aggregate joins** (`join.aggregate`: `SUM`/`COUNT`/`MIN`/`MAX` over a
  descendant) are one correlated subquery per field — `LEFT JOIN LATERAL
  (SELECT SUM(book.page_count) AS value FROM … WHERE <correlation> AND
  <filter>) AS total_page_count ON TRUE` on reads, `(SELECT SUM(…) …) AS
  total_page_count` in RETURNING — so List filters and `order_by` address the
  field like any joined column (`total_page_count > 0`, `total_page_count:*`).
  The field must be nullable and `OUTPUT_ONLY` (SUM/MIN/MAX over no rows is
  NULL; COUNT is 0), typed as Postgres yields: `SUM(numeric)` → Decimal,
  `SUM(int)` → `int64` (never `int32`), `COUNT` → `int64` over `field:
  "name"`, MIN/MAX keep the source type (bool/bytes rejected: Postgres cannot
  order them). Nothing chains onto an aggregate
  (no row behind it), and there is no tombstone magic: the aggregate sees
  what its filter admits, so add `NOT delete_time:*` for soft-deletable
  descendants when only live rows should count. Reference:
  `Shelf.{total_page_count,book_count,total_price,last_book_create_time}` +
  `sat/aggregate_join_test.go`; generation errors are covered by
  `tools/protoc-gen-core/schema/aggregate_join_test.go`.
- **Aggregates along a back reference** (`aggregate.back_reference`, the
  inverse of `join.reference`): rows living elsewhere that point back, e.g.
  loans under lenders naming an application. `back_reference` is a
  resource-name field on the joined resource whose `resource_reference` is
  this resource; the correlation is `joined.<back_reference> = <this name>`, rebuilt from
  this row's identifier columns, so index the column with a full (never
  partial, e.g. `WHERE col <> ''`) index: the planner cannot prove the rebuilt
  name satisfies the predicate and scans the table per row. Equality only: to count
  rows naming a descendant, store the ancestor's name beside it (onikisu's
  `Loan.application`, derived from `application_revision`). Reference:
  `Author.book_count` (back along `Book.author`) +
  `sat/aggregate_join_test.go: TestAggregateJoin_BackReference`. Along a field
  naming the resource's own type (sub-issues counted by their parent), the
  subquery reads the same table as the row it correlates with: the inner one is
  aliased `joined_{table}` and the filter qualified by it (`static.WithAlias`);
  reference: tracker `Issue.sub_issue_count` + its sat.
- **Correlated join filters**: a query or aggregate filter may compare the
  descendant against the joining row's own stored scalar columns, spelled
  `this.{field}` — `create_time > this.last_read_time` counts what arrived
  since the last read, with no write on the parent when a child is created.
  `this` is filter vocabulary only: generation rewrites it to the outer
  table's bare name the correlation already uses (`shelf.inventory_time`), so
  reads and RETURNING alike see the row being returned — an Update's response
  already reflects its new `last_read_time`. Joined, JSONB and nested fields of
  the row are not addressable (RETURNING has no joins), `order_by` cannot use
  `this`, and a descendant field named `this` is a generation error. A
  comparison against a NULL column admits no row, so guard nullable ones:
  `NOT this.inventory_time:* OR create_time > this.inventory_time`.
  Reference: `Shelf.{uninventoried_book_count,oldest_uninventoried_book}` +
  `sat/correlated_filter_test.go`.
- **Non-nullable columns**: a `repeated`/`bytes`/map field has no proto3
  presence, so an omitted one is stored empty (`{}`), never `NULL`. A
  message-typed field (incl. `Duration`/`Timestamp`) has presence, so a
  non-nullable, non-`OUTPUT_ONLY` one **must** declare
  `(buf.validate.field).required = true` — codegen fails otherwise — so the
  omission is `InvalidArgument` at the boundary rather than an Internal error
  from `FromPb`. `nullable` shapes the column; buf.validate states the
  client's obligation; the two must agree.
- **Events**: with `malonaz.codegen.nats.v1.event` on the resource,
  `Create`/`BatchCreate`/`Update`/`Delete`/`Undelete` publish typed JetStream events after the write
  (subject = `resource_segments… . subject . subject_fields…`, optional CEL
  gate). Cascaded descendants and singleton children publish nothing.
- **Outbox**: `outbox: true` on the event options moves publishing into the
  store's write transaction. The RPC hands its store a journal fn
  (`s.{resource}{Kind}Journal`, an `outbox.JournalFn`) that runs the same
  generated `Subject.Publish` through an `outbox.Journal`, which inserts
  `(stream, subject, payload)` into `outbox.journal` rather than publishing.
  There is one journal per **database**, owned by core: the database's
  `postgres_migrations` takes `includes = ["//go/nats/outbox/migrations"]`
  (`///core//…` from a consumer) and lists `outbox/001_journal.sql` in its
  manifest like its own (`migration_hash_test` fails on any `.sql` file the
  manifest does not list, so a later journal migration cannot be missed);
  never copy the table. The `{Service}Server`
  runs one `outbox.Poller` (`Start`/`Close`): it claims the oldest rows
  `ORDER BY sequence ... FOR UPDATE SKIP LOCKED`, so replicas drain disjoint
  batches, publishes each with the row id as `Nats-Msg-Id` (JetStream drops
  the duplicate if a delete rolls back) and its `sequence` as the
  `Outbox-Sequence` header, and deletes the published ones in the same
  transaction. A failing entry holds back nothing else: alert on
  `outbox_journal_lag_seconds{poller}`, the age of the oldest entry. A write
  whose event exceeds `outbox.MaxPayload` fails (`ErrPayloadTooLarge`)
  rather than journal what NATS never accepts. A failed publish records
  `last_error`; only a rejection (`nats.IsRejected`: too large, wrong stream or sealed stream; NATS refused the message
  itself, not an outage) counts in `attempts`, and at 5 the entry is dead:
  claims skip it, `outbox_journal_dead_entries_total` counts it, and a human
  fixes the cause then resets `attempts` or deletes the row. Events
  reach the stream in no guaranteed order and `nats.Processor` consumes
  concurrently and redelivers, so order is the consumer's: `sequence` is
  assigned under the write's row lock, so it grows with a resource's writes.
  A consumer handles every event, never skipping a late one: each carries
  its own transition (`previous_resource` → `resource`), so side effects key
  on it and are idempotent on `name` + sequence (JetStream redelivers). Only
  a consumer keeping a copy of the resource stores anything: a
  `source_sequence` column on that copy, from
  `outbox.Sequence(message.Headers)`, and its upsert overwrites only
  `WHERE source_sequence < $sequence`. Sequences have gaps per resource
  (CEL-gated and unsubscribed events), so compare, never expect the
  next one. There is no inline publish, so an event lands up to ~250ms after
  commit.
  `--nats.outbox-paused` (`NATS_OUTBOX_PAUSED`) holds every poller so journals
  buffer while a cluster is drained. Lazy singletons are rejected. Reference: `Shelf`.

## Customizing

- **Override an RPC**: the hand-written `Service` embeds the generated
  `*rpc.{Service}Server`; define the method on `Service` to shadow it and
  delegate to `s.{Service}Server.{Method}` for the generic part.
- **Hooks**: `middleware.RegisterHookHandler[T]` runs typed handlers on any
  request/response message (or nested message), after authentication (they
  read the session); `WithHookRewrite` makes one a request rewrite, run before
  authentication so its decision sees the rewritten request — see
  `go/grpc/middleware/hooks.go` and `runtime.go` in the library service.
- **Extra store methods**: add them on a hand-written type that embeds the
  generated `store.Store`.

Per-RPC lores: `lores/aip/codegen/{create,batch-create,get,batch-get,list,update,delete,undelete}`;
search is `lores/aip/search`.
