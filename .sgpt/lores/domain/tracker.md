---
title: 'Tracker: the issue tracker people and agents share'
description: 'malonaz/tracker: Space (where issues live, owned by a person), Issue (with a kind; a goal is an epic, always a root issue), Comment and Link (on an issue or a space), triage (a space''s issues starting in TRIAGE, left only by a user), backlog (agreed on, not scheduled: the tracker''s answer to sprints), and the Transition/Assignment history an issue''s state and assignee are joined from; numbered keys from a hidden per-space sequence, TransitionIssue/AssignIssue guarded by the history''s count, people and agents as plain resource names (no authentication), and the design calls behind them.'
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
sat's binary. Resource names are written with the pattern's variables (`{organization}`, `{space}`, `{issue}`,
`{comment}`, `{link}`, `{user}`, `{agent}`), never abbreviations.

## Model

- `organizations/{organization}/spaces/{space}/issues/{issue}` with four children: `comments`, `links`,
  `transitions` and `assignments`. Users and agents are referenced, never parents: a resource with two
  parent patterns (org | user) could have no descendants in codegen.
- **A Space is where issues live**: a stream of work (`eng`, `cases` synced from a CRM), with a required `owner`
  (a user, never an agent, updatable). Its id is its key, the issue id its number: ENG-42 is
  `…/spaces/eng/issues/42` (keys are standard resource ids: lowercase, digits, single hyphens, ≤ 63). Search's `id`
  field plus the Space ancestor make `eng 42` find it. Moving an issue to another space would renumber it: there is
  no move.
- **A goal is an issue, not a space**: an epic (`ISSUE_KIND_EPIC`) has an owner (its assignee), a discussion (its
  comments), progress (`sub_issue_count`) and links, Linear's Project without another resource. A space is named for
  where work lives, not what it is for. It replaced Initiative (a goal that also numbered its issues, so goals sat at
  the top and a stream of work had no home) in `005_space.sql`, which rebuilt the tables with nothing kept.
- **An epic is declared, never inferred from shape**: any issue may have sub-issues whatever its kind (a task with
  sub-issues stays a task), an epic may have none yet, and a kind may change. The one rule: an epic is always a root
  issue. It is the `epic_without_parent` CEL on `Issue` itself (`kind != 5 || parent_issue == ''`), not service
  code: create and batch create validate the request's issue (client and server interceptors), and the generated
  update validates the *patched* resource, so a masked `kind` or `parent_issue` update is checked against the stored
  other half. All refuse INVALID_ARGUMENT, the message `an epic cannot have a parent_issue: clear parent_issue or
  choose another kind` (the update's prefixed `validating patched resource:`). Promoting a child is one update
  masking both `kind` and `parent_issue`.
- **Streams map onto the model, not new fields**: an external record synced in (a CRM case) is an issue created
  with a request id derived from the record's id (a replay returns it) and a label to find it again.
- **Triage is a state, set by the space**: `ISSUE_STATE_TRIAGE` (7, appended) is where an issue filed in a space with
  `Space.triage` starts (transition 1), awaiting a person's decision: accepted into TODO or BACKLOG, or CANCELED. Only a user moves
  an issue out of it (`TransitionIssue` refuses any other `actor`, empty included, with PERMISSION_DENIED; a host
  stamping the actor from the session makes it the caller's); anyone may move one back into it. The flag sits on the
  space, not the request, so a filer cannot skip triage; changing it affects only issues filed after. Agents looking
  for work (`state = ISSUE_STATE_TODO`) never see an untriaged issue. It replaced triaging ideas by
  `kind = ISSUE_KIND_IDEA AND state = ISSUE_STATE_TODO`, which nothing kept an agent from claiming.
- **Backlog is a state, not a sprint**: `ISSUE_STATE_BACKLOG` (8, appended) is work agreed on but not scheduled; TODO
  is committed, up next. Scheduling is one transition, BACKLOG to TODO, so the history says who scheduled what and
  when. It is the tracker's answer to sprints (no cycles: a time box answers "what is committed", which this state
  answers without one), and keeps agreed-on work off a board of committed work and away from anyone claiming
  `state = ISSUE_STATE_TODO`. No server rule guards it: anyone moves an issue in or out.
- **Comment has two patterns**: `organizations/{organization}/spaces/{space}/comments/{comment}` (the
  space's discussion) and `organizations/{organization}/spaces/{space}/issues/{issue}/comments/{comment}`
  (an issue's log), one table with a nullable `issue_id`.
  `Space.comment_count` counts its own alone (`lores/aip/codegen/overview`, multi-pattern); ListComments on
  a space lists its own, on `organizations/{organization}/spaces/-/issues/-` every issue's. Events are subjected on organization and
  space only, the segments every pattern shares.
- **Link has Comment's two patterns** (`…/issues/{issue}/links/{link}` and `…/spaces/{space}/links/{link}`,
  one table, nullable `issue_id`): a `type` (`PULL_REQUEST`, `BRANCH`, `COMMIT`, `ARTIFACT`, `CHAT`, `DOCUMENT`), an
  absolute `uri` unique per issue or space (a duplicate is ALREADY_EXISTS, the whole batch rolled back), a
  `title` and an `actor`. Immutable, hard-deleted, not history: a deleted link disappears. `link_count` on Issue and
  Space (its own). ListLinks on `organizations/{organization}/spaces/-/issues/-` with `uri = "…"` finds every issue a PR serves.
  **AIP deviation**: only `BatchCreateLinks`, `BatchGetLinks`, `ListLinks`, `DeleteLink`. No `GetLink` (AIP-131) nor
  `CreateLink` (AIP-133): links are read beside their siblings and made by tools in batches; a batch of one does
  either. Codegen allows it: `CreateLinkRequest` is the batch's sub-request alone and carries `request_id`
  (`lores/aip/codegen/batch-create`).
- **`Issue.kind`** (`IDEA`, `TASK`, `SPIKE`, `BUG`, `EPIC`) is a required enum, not a label: agents pick it from
  their tool schema and the server refuses anything else. Updatable (an idea becomes a task); a new kind is a core
  change on purpose. It is a stored SMALLINT with no CHECK: a new value needs no migration, only `plz codegen`'s
  committed `genproto/` (and importers whose code is exhaustive over the enum, e.g. a TS `Record<IssueKind, …>`). No
  state rules are tied to it yet: an epic's state is not derived from its sub-issues.
- **`Issue.priority`** (`LOW`, `MEDIUM`, `HIGH`, `URGENT`) is an optional, updatable enum (UNSPECIFIED allowed),
  a stored SMALLINT so boards order by it: `order_by: "priority desc, create_time"`.
- **State and assignee are not stored on the issue.** They are query joins on its latest
  `Transition` / `Assignment` (`latest_transition` → `state`, `transition_time`; `latest_assignment` →
  `assignee`), plus `transition_count`, `assignment_count` and `start_time` (MIN of the IN_PROGRESS
  transitions). The children are numbered 1, 2, 3… per issue, immutable, never deleted alone: they are
  the issue's history, and across `organizations/{organization}/spaces/-/issues/-` the organization's. Each carries an `actor`.
- `assignee`, `creator`, `author`, `actor` take a user or an agent name
  (`organizations/{organization}/users/{user}[/agents/{agent}]`, pattern-validated, with the any-type
  `resource_reference.type = "*"` (AIP-122) since two types; codegen ignores it outside joins). `creator`, `actor` (Link's too) and `author` may be left empty for the host to fill from the session (onikisu
  does). An agent's name extends its user's, so `assignee = "…/users/malon/*"` is malon's fleet.
- No tags, cycles or views: `labels` to filter by, `annotations` for data (PR, branch, chat).
  `state` is a typed field, not a label, because clients act on it; labels are taxonomy.
- Deletes are hard; CANCELED is how work is dropped.

## The hand-written parts (everything else is generated)

- **Numbering**: `tracker.space.issue_sequence`, a column outside the proto, bumped by
  `store.ReserveIssueNumbers` (`UPDATE … RETURNING`). Never decremented, so a deleted issue's number is not
  reused; a replayed or failed create burns one (gaps, never reuse). `validate_only` peeks.
  `CreateIssueRequest.issue_id` is rejected by CEL and set by the service before delegating.
- **Transition 1** (TODO, or TRIAGE in a space that triages; actor = creator) is written right after the issue, with a request id derived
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
  after refusing an issue with comments or links unless the caller forced.

## Read-time joins

`Issue.comment_count`, `link_count` and `sub_issue_count` are aggregates; `sub_issue_count` joins `issue` back onto
itself along `parent_issue`, for which codegen aliases the inner table `joined_issue`
(`lores/aip/codegen/overview`). Aggregate filters read stored columns only, so nothing counts issues *by
state* (no open or closed counts): a ListIssues filtered on `state`, a joined field, answers that.

## Traps

- A batch's nested `CreateIssueRequest.parent` is not buf-required (AIP-233 lets it inherit the batch's);
  the service's parse refuses an empty one on a single create.
- Ids are text: `order_by` on name is lexicographic (10 < 9); order by `create_time`.
- Deleting an issue leaves `parent_issue`/`depends_on` pointing at it from others.
