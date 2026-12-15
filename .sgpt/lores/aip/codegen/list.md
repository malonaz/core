---
title: AIP codegen — List
description: What the generated List{Plural} does beyond AIP-132 — the three request-message options that drive it, offset page tokens, parent wildcards, show_deleted, how filters/order_by become SQL, and the page selected before the joins.
labels:
    lang: go, protobuf
    repo: core
    topic: aip, codegen
---

# List

Generated for `List{Plural}` (`rpc/list.go`, `postgres/list.go`). Client-side
filter syntax is in `lores/aip/querying`; this is the server side.

## Request options (all on the `List…Request` message)

```proto
option (malonaz.codegen.aip.v1.pagination) = {default_page_size: 100};
option (malonaz.codegen.aip.v1.ordering)   = {paths: ["*"], default: "create_time desc"};
option (malonaz.codegen.aip.v1.filtering)  = {paths: ["*"]};
```

- `paths` accept `*` and `prefix.*` wildcards and are validated against the
  resource at startup (`MustNew…Parser` panics on a bad path).
- `ordering.default` is mandatory and applied when `order_by` is empty;
  `ordering.paths` is the allow-list for client `order_by`.
- Filter and order_by are transpiled to SQL by `go/aip/transpiler/postgres`
  with table-qualified columns, so they compose with joins. JSONB
  (`as_json_bytes`) fields and labels are addressable by path.

## Pagination

Page tokens are einride offset tokens: `OFFSET n LIMIT page_size+1`, the
extra row only decides whether `next_page_token` is emitted. The token
embeds a checksum of the request, so changing `filter`/`order_by`/
`page_size` mid-iteration is `InvalidArgument`. Offsets are not stable
under concurrent inserts; use `aip.Paginate` (see `lores/style/go`) rather
than hand-rolled loops.

## Parent

- Single-pattern: `parent` is `Sscan`-ed; an identifier of `-` (or empty)
  drops that `WHERE` term, so `organizations/-/…` lists across parents.
- Multi-pattern: `parent` is matched against the distinct parent patterns;
  identifiers of unmatched patterns are simply not filtered on, so listing
  under an Author never returns Shelf notes.

## Soft delete

Resources with `delete_time` get `bool show_deleted` on the request;
default hides tombstones (`delete_time IS NULL`). There is no "deleted only"
mode — filter on `delete_time:*` with `show_deleted: true`.

## Joins

A resource with a LEFT join (nullable reference, query, aggregate; `schema.PagesBeforeJoins`) selects the
page first: `SELECT t.* FROM t <INNER joins> WHERE … ORDER BY … LIMIT` as a subquery aliased `t`, then
every join over its rows and the same ORDER BY again. A LEFT join matches at most one row, so it can
neither drop nor repeat one; INNER joins (ancestors, non-nullable references) decide which rows exist and
stay in the page. Only when the filter or order_by reads a joined field
(`ParsedListRequest.ReadsJoinedFields`, passed to the store's `List` as `readsJoinedFields`) do the joins
run for every candidate row, as before: on a large table that is the slow List (6.4M chats, a query join
probed per matching chat: 8.3s → 0.1s). Export's reader passes its filter's answer the same way.

## Response shaping

- **AIP-157 views**: declare `(malonaz.codegen.aip.v1.view)` on the resource
  message (listing each view's `exclude_paths`) and
  `(malonaz.codegen.aip.v1.default_view)` on any read request (`Get`,
  `BatchGet`, `List`, `Search`) that carries a `view` enum field. Paths into
  `as_json_bytes` message columns are stripped in SQL (`col #- '{...}'`);
  nullable or scalar top-level columns are omitted from `SELECT`; all other
  paths (joins, non-nullable messages, embedded fields) are pruned in Go via
  `pbfieldmask.ApplyInverse`. A repeated field is traversed through `*`
  (AIP-161: `blocks.*.image.data` addresses every element), always pruned in
  Go since `#-` cannot address every array element. Internal `Get` calls in `Update`/`Delete`/`Undelete`
  always request the full view.
- **Read masks**: not part of codegen — the `x-read-mask` gRPC metadata
  (`middleware.WithReadMask`) prunes any response, List included.
