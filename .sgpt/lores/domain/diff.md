---
title: 'Diff: pushed code diffs, revisions, and CI checks'
description: 'malonaz/diff: Diff (with read-time joins), numbered Revision (with zstd-compressed unified patches in an internal Postgres table), and provider-agnostic per-revision Check statuses with ReportCheck upsert.'
labels:
    repo: core
    topic: diff
---

# Diff

`malonaz/diff` tracks pushed code diffs across numbered revisions with provider-agnostic
per-revision CI checks. Protos live in `malonaz/diff/v1` (resources) and
`malonaz/diff/diff_service/v1` (`DiffService`), service in `go/diff/diff_service`, database `diff`
(`go/diff/migrations`), sat in `go/test/diff/diff_service/sat`. A host (onikisu)
serves it; core's `cmd/diff-service` is the sat's binary.

## Model

- `organizations/{organization}/diffs/{diff}` with `revisions` under `diffs` and `checks` under
  `revisions`:
  - **Diff** is mutable metadata (`title`, `description`, `repository`, `branch`, `base_ref`,
    `state`, `external_url`, `labels`, `annotations`) plus read-time joins for `latest_revision`
    (with chained `latest_revision_number`, `latest_revision_time`, `file_count`, `additions`,
    `deletions`) and `revision_count`. Indexed for full-text `SearchDiffs` across `diff_id`,
    `title`, `branch`, `repository`, and `description`. `ListDiffs` defaults to `create_time desc`
    and `update_time` only moves on `UpdateDiff` (matching `tracker`).
  - **Revision** is an immutable numbered push (`1`, `2`, `3`…) carrying git metadata (`base_ref`,
    `base_sha`, `head_ref`, `head_sha`, `tree_sha`, `working_tree_dirty`), `base_revision`,
    `incremental_basis`, server-parsed file stats & JSONB `DiffFile` summaries (`files`,
    `incremental_files`), `omitted_paths`, and aggregate joins over `Check` (`check_count`,
    `passed_check_count`, `failed_check_count`, `running_check_count`). Raw unified patches live
    off the `Revision` resource so metadata reads stay compact.
  - **Check** lives under `Revision` (`…/revisions/{revision}/checks/{check}`), stored in
    `diff.revision_check` (avoiding Postgres's reserved `check` keyword). Keyed by a stable slug so
    re-runs update the same row in place via `ReportCheck`.
- `creator` and `author` carry a user or agent resource name
  (`organizations/{organization}/users/{user}[/agents/{agent}]`) and may be left empty for the host
  to stamp from the caller's session.

## Git-backed patches & parser

- No patch bytes are stored in Postgres (`002_drop_revision_patch.sql` drops `diff.revision_patch`).
- **Git cache** (`--diff-service.git-cache-dir`, `--diff-service.git-upstream-base-url`,
  `--diff-service.git-upstream-token`): stateless per-pod bare repository cache
  (`go/diff/diff_service/git_cache.go`) that fetches missing commits on demand from the
  authoritative upstream remote.
- `PushRevision` requires `diff.repository`, `revision.base_sha`, and `revision.head_sha`,
  computing authoritative `DiffFile` summaries and totals from live `git diff` (both full and
  incremental against `base_revision`, parsed by `go/diff/diff_service/patch.go` with no 10 MiB cap).
- `FetchRevisionPatch` runs `git diff` on demand (natively filtered by `paths`), and
  `FetchRevisionFile` serves raw file bytes (`git cat-file blob`) at `base_sha` or `head_sha`.

## Hand-written parts (everything else is generated)

- **Numbering**: hidden `diff.diff.revision_sequence` column. `InsertRevision` checks
  `request_id` for replay before bumping `revision_sequence` inside the same transaction as the
  revision row.
- **ReportCheck**: idempotent create-or-update by `check_id` (`GetCheck` first, then `UpdateCheck`
  honoring optional `update_mask` — or replacing all mutable fields when empty — falling back to
  validated `CreateCheck` on `NotFound`) with an etag retry loop so validation stays consistent.
