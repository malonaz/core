---
title: 'Diff: pushed code diffs, revisions, inline review, and CI checks'
description: 'malonaz/diff: Diff (with read-time joins), numbered Revision (with zstd-compressed unified patches in an internal Postgres table), Comment (inline/file/diff/1-level replies and drafts), numbered Review verdicts, and provider-agnostic per-revision Check statuses with ReportCheck upsert.'
labels:
    repo: core
    topic: diff
---

# Diff

`malonaz/diff` tracks pushed code diffs across numbered revisions, with inline review comments,
review verdicts, and provider-agnostic per-revision CI checks. Protos live in `malonaz/diff/v1`
(resources) and `malonaz/diff/diff_service/v1` (`DiffService`), service in `go/diff/diff_service`,
database `diff` (`go/diff/migrations`, outbox included), sat in `go/test/diff/diff_service/sat`.
A host (onikisu) serves it; core's `cmd/diff-service` is the sat's binary.

## Model

- `organizations/{organization}/diffs/{diff}` with three direct children (`revisions`, `comments`,
  `reviews`) and `checks` under `revisions`:
  - **Diff** is mutable metadata (`title`, `description`, `repository`, `branch`, `base_ref`,
    `state`, `external_url`, `labels`, `annotations`) plus read-time joins for `latest_revision`
    (with chained `latest_revision_number`, `latest_revision_time`, `file_count`, `additions`,
    `deletions`), `revision_count`, `latest_review` (with chained `latest_verdict`,
    `latest_review_revision`), `open_comment_count` (unresolved root threads),
    `draft_comment_count`, and `comment_count`. Indexed for full-text `SearchDiffs` across
    `diff_id`, `title`, `branch`, `repository`, and `description`. `ListDiffs` defaults to
    `create_time desc` and `update_time` only moves on `UpdateDiff` (matching `tracker`).
  - **Revision** is an immutable numbered push (`1`, `2`, `3`…) carrying git metadata (`base_ref`,
    `base_sha`, `head_ref`, `head_sha`, `tree_sha`, `working_tree_dirty`), `base_revision`,
    `incremental_basis`, server-parsed file stats & JSONB `DiffFile` summaries (`files`,
    `incremental_files`), `omitted_paths`, and aggregate joins over `Check` (`check_count`,
    `passed_check_count`, `failed_check_count`, `running_check_count`). Raw unified patches live
    off the `Revision` resource so metadata reads and NATS outbox events stay small.
  - **Comment** supports inline (`path` + `side` + `line`/`start_line`), file-level (`path` only),
    diff-level (empty `path`), and 1-level replies (`parent_comment` set, no location fields).
    `state` defaults to `OPEN`; agent-drafted comments use `DRAFT` and move via `UpdateComment`
    (`DRAFT -> OPEN`, `OPEN <-> RESOLVED`; replies cannot be resolved).
  - **Review** is immutable and numbered `1`, `2`, `3`… per diff, recording a `ReviewVerdict`
    against a specific `revision`. Comparing `Diff.latest_review_revision` to `Diff.latest_revision`
    detects stale verdicts.
  - **Check** lives under `Revision` (`…/revisions/{revision}/checks/{check}`), stored in
    `diff.revision_check` (avoiding Postgres's reserved `check` keyword). Keyed by a stable slug so
    re-runs update the same row in place via `ReportCheck`.
- `creator` and `author` carry a user or agent resource name
  (`organizations/{organization}/users/{user}[/agents/{agent}]`) and may be left empty for the host
  to stamp from the caller's session.

## Patch storage & parser

- Unified patches are stored zstd-compressed (`github.com/klauspost/compress/zstd`) in the internal
  Postgres table `diff.revision_patch (organization_id, diff_id, revision_id, kind, patch_zstd)`,
  written atomically in the same transaction as `diff.revision` and cascaded on `DeleteDiff`.
- Limits: 10 MiB raw UTF-8 per patch (`patch`, `incremental_patch`), 16 MiB combined, and at most
  5,000 changed files per patch.
- `go/diff/diff_service/patch.go` parses `git diff` unified headers in pure Go to compute
  authoritative `DiffFile` summaries and totals on `PushRevision`, reject malformed payloads, and
  slice patches by `paths` on `FetchRevisionPatch` (reusing stored `Revision.files` without
  re-parsing when `paths` is empty).

## Hand-written parts (everything else is generated)

- **Numbering**: hidden `diff.diff.revision_sequence` and `diff.diff.review_sequence` columns.
  `InsertRevisionWithPatches` checks `request_id` for replay before bumping `revision_sequence`
  inside the same transaction as the revision row, patches, and outbox event. `CreateReview`
  rejects client-supplied `review_id` via CEL and allocates from `review_sequence`.
- **Deletes**: `DeleteDiff` refuses when comments or reviews exist unless `force` is set, and
  always cascades revisions, patches, and checks. `DeleteComment` refuses on a root comment with
  replies unless `force` is set, cascading replies atomically (honoring `etag`) when forced.
- **ReportCheck**: idempotent create-or-update by `check_id` (`GetCheck` first, then `UpdateCheck`
  honoring optional `update_mask` — or replacing all mutable fields when empty — falling back to
  validated `CreateCheck` on `NotFound`) with an etag retry loop so validation and NATS outbox
  events stay consistent.
