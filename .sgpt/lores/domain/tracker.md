---
title: 'Tracker: the issue tracker people and agents share'
description: 'malonaz/tracker: Project, Issue, Comment under organizations; numbered keys from a hidden per-project sequence, state moved only by TransitionIssue (AIP-216), claims by update precondition, people and agents as plain resource names (no authentication), read-time progress joins, and the design calls behind them.'
labels:
    repo: core
    topic: tracker
---

# Tracker

`malonaz/tracker` is a small issue tracker for a team and its agents: agents file, claim, split,
transition and comment on issues; people follow the same board. Protos in `malonaz/tracker/v1`
(resources) and `malonaz/tracker/tracker_service/v1` (`TrackerService`), service in
`go/tracker/tracker_service`, database `tracker` (`go/tracker/migrations`, outbox included), sat in
`go/test/tracker/tracker_service/sat`. A host (onikisu) serves it; core's `cmd/tracker-service` is the
sat's binary.

## Model

- `organizations/{organization}/projects/{project}/issues/{issue}/comments/{comment}`: one tree. Users and
  agents are referenced, never parents: a resource with two parent patterns (org | user) could have no
  descendants in codegen.
- **The project id is its key** (`edp`, `^[a-z][a-z0-9]{1,9}$`), **the issue id its number**: EDP-42 is
  `…/projects/edp/issues/42`. Search's `id` field plus the Project ancestor make `edp 42` find it.
- `assignee`, `creator`, `author` take a user or an agent name
  (`organizations/{o}/users/{u}[/agents/{a}]`, pattern-validated, no resource_reference since two
  types). An agent's name extends its user's, so `assignee = "…/users/malon/*"` is malon's fleet.
- No tags, cycles, priorities or views: `labels` to filter by, `annotations` for data (PR, branch, chat).
  `state` is a field, not a label, because the server and every client act on it (timestamps, joins,
  event subjects); labels are taxonomy.
- Deletes are hard (`force` cascades); CANCELED is how work is dropped.

## The hand-written parts (everything else is generated)

- **Numbering**: `tracker.project.issue_sequence`, a column outside the proto, bumped by
  `store.ReserveIssueNumbers` (`UPDATE … RETURNING`, no retry loop). Never decremented, so a deleted
  issue's number is not reused; a replayed or failed create burns one (gaps, never reuse). `validate_only`
  peeks. `CreateIssueRequest.issue_id` is rejected by CEL and set by the service before delegating.
- **State** is OUTPUT_ONLY and moves only through `TransitionIssue` (AIP-216, `:transition`, etag). It
  writes `state`, `transition_time`, `start_time` (first IN_PROGRESS), `close_time` (entering DONE or
  CANCELED from an open state; cleared on reopening) through the generated `store.UpdateIssue` with its own
  clause, and journals the issue's ordinary updated event (subject `…updated.{STATE}`) from the exported
  `GetIssueStream()` helpers. Same state is FAILED_PRECONDITION; no etag retries on ABORTED like Update.
- **References** (`parent_issue`, `depends_on`): same organization, existing (BatchGet), not self, and no
  parent cycle (walk up, 64 deep max). Checked on create and on updates whose mask names them.
- **Claims** are `UpdateIssue` with `precondition: previous_issue.assignee == ""`: no claim method.

## Read-time joins

`Project.open_issue_count`, `Issue.comment_count`, `sub_issue_count`, `closed_sub_issue_count`: aggregate
joins, no counters. The sub-issue ones join `issue` back onto itself along `parent_issue`; codegen aliases
the inner table `joined_issue` for that (`lores/aip/codegen/overview`).

## Traps

- A batch's nested `CreateIssueRequest.parent` is not buf-required (AIP-233 lets it inherit the batch's);
  the service's parse refuses an empty one on a single create.
- Issue ids are text: `order_by` on name is lexicographic (10 < 9); order by `create_time`.
- Deleting an issue leaves `parent_issue`/`depends_on` pointing at it from others.
