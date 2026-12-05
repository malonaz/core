---
title: 'Tracker: the issue tracker people and agents share'
description: 'malonaz/tracker: Initiative (owned by a person), Issue (with a kind), Comment (on an issue or an initiative), and the Transition/Assignment history an issue''s state and assignee are joined from; numbered keys from a hidden per-initiative sequence, TransitionIssue/AssignIssue guarded by the history''s count, people and agents as plain resource names (no authentication), and the design calls behind them.'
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
sat's binary. Resource names are written with the pattern's variables (`{organization}`, `{initiative}`, `{issue}`,
`{comment}`, `{user}`, `{agent}`), never abbreviations.

## Model

- `organizations/{organization}/initiatives/{initiative}/issues/{issue}` with three children: `comments`,
  `transitions` and `assignments`. Users and agents are referenced, never parents: a resource with two
  parent patterns (org | user) could have no descendants in codegen.
- **An Initiative is a deliverable** (not a team, and not onikisu's homeowner Project, hence the name), with a
  required `owner`: a user, never an agent, updatable. Its id is its key, the issue id its number: TRACKER-42 is
  `…/initiatives/tracker/issues/42` (keys are standard resource ids: lowercase, digits, single hyphens, ≤ 63).
  Search's `id` field plus the Initiative ancestor make `tracker 42` find it. Moving an issue to another
  initiative would renumber it: there is no move.
- **Comment has two patterns**: `organizations/{organization}/initiatives/{initiative}/comments/{comment}` (the
  initiative's discussion) and `organizations/{organization}/initiatives/{initiative}/issues/{issue}/comments/{comment}`
  (an issue's log), one table with a nullable `issue_id`.
  `Initiative.comment_count` counts its own alone (`lores/aip/codegen/overview`, multi-pattern); ListComments on
  an initiative lists its own, on `initiatives/-/issues/-` every issue's. Events are subjected on organization and
  initiative only, the segments every pattern shares.
- **`Issue.kind`** (`IDEA`, `TASK`, `SPIKE`, `BUG`) is a required enum, not a label: agents pick it from their tool
  schema and the server refuses anything else. Updatable (an idea becomes a task); a new kind is a core change on
  purpose. No state rules are tied to it yet.
- **State and assignee are not stored on the issue.** They are query joins on its latest
  `Transition` / `Assignment` (`latest_transition` → `state`, `transition_time`; `latest_assignment` →
  `assignee`), plus `transition_count`, `assignment_count` and `start_time` (MIN of the IN_PROGRESS
  transitions). The children are numbered 1, 2, 3… per issue, immutable, never deleted alone: they are
  the issue's history, and across `initiatives/-/issues/-` the organization's. Each carries an `actor`.
- `assignee`, `creator`, `author`, `actor` take a user or an agent name
  (`organizations/{organization}/users/{user}[/agents/{agent}]`, pattern-validated, no resource_reference since two
  types). `creator`, `actor` and `author` may be left empty for the host to fill from the session (onikisu
  does). An agent's name extends its user's, so `assignee = "…/users/malon/*"` is malon's fleet.
- No tags, cycles, priorities or views: `labels` to filter by, `annotations` for data (PR, branch, chat).
  `state` is a typed field, not a label, because clients act on it; labels are taxonomy.
- Deletes are hard; CANCELED is how work is dropped.

## The hand-written parts (everything else is generated)

- **Numbering**: `tracker.initiative.issue_sequence`, a column outside the proto, bumped by
  `store.ReserveIssueNumbers` (`UPDATE … RETURNING`). Never decremented, so a deleted issue's number is not
  reused; a replayed or failed create burns one (gaps, never reuse). `validate_only` peeks.
  `CreateIssueRequest.issue_id` is rejected by CEL and set by the service before delegating.
- **Transition 1** (TODO, actor = creator) is written right after the issue, with a request id derived
  from its name, so a retried create replays it: the onikisu quote/first-revision pattern.
- **TransitionIssue / AssignIssue** insert the next numbered child through the generated
  `BatchInsert{Transitions,Assignments}`, journaling its created event (subject `…created.{STATE}` for
  transitions). The guard is the count, not an etag: the issue row is not written, so its etag does not
  move. With `transition_count` / `assignment_count` set, a stale count or a child landing first on the
  same number is ABORTED; without, a lost race is decided again on the fresh issue. Same state / same
  assignee is FAILED_PRECONDITION. `assignment_count: 0` is "claim it if nobody ever had it".
- **References** (`parent_issue`, `depends_on`): same organization, existing (BatchGet), not self, and no
  parent cycle (walk up, 64 deep max). Checked on create and on updates whose mask names them.
- **DeleteIssue** always passes `force` to the generated delete (every issue has transitions, which gate)
  after refusing an issue with comments unless the caller forced.

## Read-time joins

`Issue.comment_count` and `sub_issue_count` are aggregates; `sub_issue_count` joins `issue` back onto
itself along `parent_issue`, for which codegen aliases the inner table `joined_issue`
(`lores/aip/codegen/overview`). Aggregate filters read stored columns only, so nothing counts issues *by
state* (no open or closed counts): a ListIssues filtered on `state`, a joined field, answers that.

## Traps

- A batch's nested `CreateIssueRequest.parent` is not buf-required (AIP-233 lets it inherit the batch's);
  the service's parse refuses an empty one on a single create.
- Ids are text: `order_by` on name is lexicographic (10 < 9); order by `create_time`.
- Deleting an issue leaves `parent_issue`/`depends_on` pointing at it from others.
