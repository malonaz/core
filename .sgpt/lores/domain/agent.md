---
title: 'agent: the AgentService (go/ai/agent_service)'
description: 'The server-side agent framework: definitions and agents (malonaz.ai.agent.v1), a definition leaving the model and reasoning effort open to each launch (where it is enforced, the error contract), titles generated for untitled agents, turns run by leased replicas over Postgres (every write fenced on the lease), the caps on tool rounds, sub-agents, depth and schedules, queued messages, awaited calls (ApproveToolCall with always, ResolveToolCall total, APPROVAL_AUTO calls classified by a decision model, failing closed), the tool catalogue (ToolSet/Tool, derived, trimmed to what each caller could call as targets answer TestMethods, the toolbox to what the owner could) and specs granting tools by resource name (ToolGrant), sub-agents and their reports, schedules woken by the scheduler dispatcher, StreamAgent across replicas, the context gauge (`Chat.last_generated_message_model_usage`, joined), tool targets, and whose identity each call carries (the service''s own, the owner''s exchanged token on generations and tool calls, models gated by the host''s generation rule).'
labels:
    repo: core
    topic: agent, ai
---

# The AgentService

`go/ai/agent_service` serves `malonaz.ai.agent.agent_service.v1.AgentService` and runs every agent's turns itself,
on whichever replica holds the agent's lease. A host (onikisu) serves it and routes its tool targets.

Core's own host is `cmd/tsunade`, one binary for AI and agents (Malon's box, deployed from `~/toolchain/deploy`):
- AiService and AgentService on `tsunade-external` (Caddy's socket, also the advertised address), the TokenService
  (`go/authentication/v2/token_service`, subjects a static list) on the internal `token-service` socket.
- One database, `tsunade`: the `ai` and `agent` namespaces both point at it (`init.go` migrates each from its own
  directory; tables and the ledger's directories never collide).
- `authentication.jsonnet`: the `agent` issuer (HS256, `AGENT_ISSUER_SECRET`, acting only) is the `delegation_issuer`,
  granting an agent its owner's chats and the models, never their agents; the `malon` API key holds his agents, chats
  and definitions over `organizations/malonaz/users/malon` (StreamAgent, which names no parent, by a condition on
  his account's `user` attribute); `agent-service`, `scheduler-dispatcher` and `token-service` hold what they call.
  `authentication_test.go` runs every caller against every method on his resources and a stranger's.
- Schedules run on `cmd/scheduler`, core's production scheduler binary (SchedulerService and the dispatcher, behind
  the interceptor, its own database `scheduler`), dispatching to tsunade's socket over reflection.
  `cmd/scheduler-service` stays the sats' unauthenticated test binary.

## Resources

- `Definition` (`organizations/{o}/definitions/{d}`): a reusable `AgentSpec` (instructions, model, reasoning effort,
  tool grants, sub-agent depth). An agent created from one snapshots its resolved spec; only the agent's `spec.tools`
  change afterwards (UpdateAgent, or an always approval).
- Open model and auto routing: a definition fixes the model and reasoning effort it sets; one it leaves unset is
  chosen at launch. The rest is always the definition's.
  - Auto routing (`--model-routing`, jsonnet `ModelRoutingConfiguration` with named `policies` holding ordered
    `tiers` (`id`, `description`, `candidates` with optional `weight`s, cheapest → strongest) and per-policy
    thresholds (`downgrade_confidence_threshold`, `high_stakes_threshold`, `needs_context_threshold`), `default_policy`,
    `decision_model`, and `owner_to_policy` with user > org > default inheritance): setting `spec.model` to
    `providers/auto/models/{policy}` (`ai.AutoModel(policy)`) verifies routing is configured at `CreateAgent`. Before the first
    `StreamGenerateMessage`, `resolveAutoModel` picks a candidate per level by deterministic `agent.name` weighted
    sampling (or list order when weights are 0), skips classification when all levels resolve to the same
    `(model, effort)`, otherwise calls `AiService.CreateDecision` (`asService`, idempotent on `agent-route/{agent}`,
    labelled `purpose=route`, with a `ChoiceQuestion` built from the policy's tiers plus `high_stakes` and
    `needs_context`). When `needs_context >= needs_context_threshold` (e.g. a bare ticket or PR link) and the top level is not already confident (`< 0.65`), round 1 runs on
    `tiers[0]` as a scout without locking `spec.model`; once its tool results land, round 2 classifies the opening
    message plus tool results (`agent-route-resolved/{agent}`, no `needs_context`, `model_selection.scouted = true`)
    and locks `spec.model`, `spec.reasoning_effort` (if not caller-pinned) and `Agent.model_selection` under the lease
    before generation and titling (or commits the scout selection if round 1 returned no tool calls). Otherwise it picks
    the lowest tier meeting cumulative probability `>= downgrade_confidence_threshold` (else the last tier on
    escalation, high stakes, or error) and locks immediately.
  - `UpdateAgent` allows updating `spec.model` (must be a concrete model, not empty or `providers/auto/models/{policy}`)
    and `spec.reasoning_effort` for subsequent turns (refusing fields fixed by the agent's definition, except
    definitions fixing `providers/auto/models/{policy}`), preserving `Agent.model_selection` as the audit record of auto
    selection.
  - Enforced in `buf.validate` on `Agent` (`agent.ad_hoc_model`), `CreateAgent` (`definitionSpec`, `resolveSpec` in
    `agent.go`), `UpdateAgent`, and `create_agents` (`newSubAgent`, skipping parent effort inheritance for
    `providers/auto/models/{policy}`).
- CreateAgent replays: the handler first looks the request id up under the parent user
  (`store.GetAgentByRequestID`) and returns that agent before any check (spend limit, definition, payload).
  buf.validate rules still run before it, in the interceptor, as for every Create.
- `Agent` (`organizations/{o}/users/{u}/agents/{a}`): its owner is in its name; it stores no principal. It holds a
  chat (`malonaz.ai.v1`, its transcript), `state`, `latest_turn` (outcome, error, awaited tool calls),
  `queued_messages`, and `parent_agent`/`root_agent` for sub-agent trees.
- Titles: an agent created without one (create_agents requires one, CreateAgent does not) is titled from the first
  messages delivered to its empty chat (`title.go`), in the background and best-effort: failures are only logged,
  never the turn's, bounded by `titleTimeout` and cut by draining. The queued message's own text (no sender header),
  capped, goes to `AiService.GenerateMessage` with the agent's `spec.model` at REASONING_EFFORT_LOW as the owner (the
  host's rule must allow it, as for StreamGenerateMessage), in a scratch chat of the owner labelled
  `agent.ai.malonaz.com/agent` and `agent.ai.malonaz.com/purpose=title` (request id from the agent's name: a replay
  reuses it). The title lands only if the agent is still untitled (a rename meanwhile wins), then on its chat
  (`UpdateChat`, mask `title`). Agents whose spec has no model are skipped.
- The chat's system message (`instructions`, written once) opens with the preamble every agent gets
  (`agentInstructions`, the embedded `instructions.tmpl`), then the spec's instructions. The preamble names the agent and
  its user, which tools take as parents (an agent knowing neither guesses `users/-`, which hosts' owner checks refuse),
  and says agents keep no memory between conversations: a lesson goes into a repository's agent docs in a PR when the
  agent works on its code, else into wording the user could add to its instructions, never a promise. A change reaches
  new agents only.

## Turns and leases

- A turn generates on the agent's chat (`AiService.StreamGenerateMessage`), runs the tool calls concurrently,
  and repeats until the model answers without calling tools. Queued messages are delivered at its start and
  between tool rounds; messages queued meanwhile run another turn, however this one ended (a failed or cancelled
  turn goes on only for messages queued after its start: one it failed to deliver would fail again). A replayed
  `MessageAgent` (same request id) queues nothing once delivered: queueMessage looks the message up in the chat
  (`AiService.GetMessage` as the service: hosts grant it, as onikisu's `agent-service` account does).
- Replicas claim RUNNING agents without a live lease (`runClaimLoop`, up to `--max-concurrent-turns`), renew
  their leases (`runHeartbeatLoop`) and cancel the turns whose lease they lost. A replica that dies leaves its
  leases to expire; another replica takes the turns over and replays them from the chat: tool requests carry
  request ids derived from the call id, reports from the turn's last message.
- Fencing: every write of a turn holds its lease first (`turnRunner.transact`/`fence`, `txn.holdLease`: a conditional
  renewal, `UPDATE agent_lease ... WHERE replica = $me`, taken after the agent's lock). Agent-row writes check it in
  their transaction; messages, generations, tool calls and reports renew it just before. A replica that lost the lease
  cancels the turn with `errLeaseLost` and stops without ending it. The holder is the replica (per process), not the
  claim: a replica re-claiming an agent its stale run still runs lets that run go on (one run per replica anyway). A
  generation already streaming when the lease is lost still lands its message.
- Caps (service options): `--max-tool-rounds` (100: the next round's calls are refused as ResourceExhausted
  results telling the model to answer, a round after that fails the turn; counted per run, a takeover restarts it),
  `--max-sub-agents` (20 live children, checked in `createAgent` after the insert under the parent's lock so replays
  pass; create_agents reports it per sub-agent), `--max-sub-agent-depth` (3: CreateAgent clamps every agent's
  `spec.max_sub_agent_depth`, the refusal is then create_agents' "you may not launch sub-agents"),
  `--max-schedules` (20 schedules + pending one-offs per agent; a replayed schedule call at the cap is refused).
  `--owner-agent-limits` (optional jsonnet, `malonaz.ai.agent.v1.OwnerAgentLimitsConfiguration`, loaded at start)
  caps owners below the flags, keyed `organizations/{o}` (its every user) or `organizations/{o}/users/{u}` (wins over
  its organization's, field by field): `max_sub_agent_depth` (min with the global) and `max_running_sub_agents` (RUNNING
  or AWAITING sub-agents under one `root_agent`, root excluded; checked when one is created, like the per-parent cap,
  and when its task (create_agents, a schedule's sub-agent) or an agent's own `message_agent` wakes an idle sub-agent,
  under the root's lock taken after the agent's or parent's; replays pass. A task refused at the cap leaves the sub-agent
  idle: create_agents says so, a scheduled run fails). People's MessageAgent and reports to parents wake freely. Unset everywhere, a field
  keeps the flags.
- A turn pauses AWAITING on calls only a user can settle, each naming its `tool` (resource name): a gated method
  (`REASON_APPROVAL`) and input genui components (`REASON_RESULT`). Two orthogonal verbs settle them:
  `ApproveToolCall` (the service runs it; only for approval) and `ResolveToolCall` (the caller supplies the outcome, a
  result or an error status, for any awaited call: a refusal is a status, "I ran it myself" a result). Same outcome
  again is a no-op, another FAILED_PRECONDITION. An input's non-error result must carry its InputResponse.
- Genui calls: a generated message's genui calls get their arguments normalized against the component
  (`pbjson.NormalizeArguments`: models emit lists and messages as JSON strings), written back with `UpdateMessage` and
  republished (`turnRunner.normalizeGenuiToolCalls`), since clients parse them. A call whose arguments do not build the
  component (`genuiComponent.build`) is refused with an INVALID_ARGUMENT result, never rendered nor awaited.
- `MessageAgent` to an awaiting agent only queues the message (delivered once awaited calls settle). `CancelAgent`
  is the service's own resolve: every unsettled call gets a CANCELLED status. Results carry `approved-by` or
  `resolved-by`, with `actor`.
- `ApproveToolCall.always`: in the same transaction, the agent's own `spec.tools` gets (or refines) a grant of that
  one tool with `APPROVAL_NOT_REQUIRED`, and its other calls awaiting approval for the tool are approved. Scope: this
  agent and the ad-hoc sub-agents it launches afterwards (they inherit its grants); never the definition (org-wide)
  nor the set. Undone by `UpdateAgent` on `spec.tools` (validated as at creation).
- Auto approval (`approval.go`): a grant's `APPROVAL_AUTO` runs read-only tools unasked and has every other call
  classified against `AgentSpec.approval_policy` (top-level `ApprovalPolicy` in `approval_policy.proto`, holding only
  `instructions`, max 16384 chars, required by CEL `agent_spec.approval_policy_instructions` once a grant uses AUTO) by
  the `--default-approval-decision-model`. `classifyToolCalls` runs before the round's calls in `answerToolCalls` and,
  for calls never recorded as awaited, in `settle`: one `AiService.CreateDecision` per call, concurrently, `asService`
  under the owner's user, 10s timeout, labelled `agent.ai.malonaz.com/agent` and `purpose=approval`. The definition owns
  the prompt: one boolean `require_approval` whose instructions are the policy's `instructions` verbatim (neutral
  true/false descriptions); the input is data only: the last 3 user messages, the proposing assistant message (no tool
  results: they must not sway it) and the call (name, tool, description, JSON arguments), each part bounded.
  `request_id` is uuid v5 of `agent-approval/{chat}/{tool_call_id}`, so a takeover replays the persisted decision for
  free. Probability `>= 0.5` awaits with `AwaitedToolCall.approval_decision`; below, the call runs and its result
  carries `agent.ai.malonaz.com/approval-decision` (in `settle` a cleared call may have run: reattached or interrupted,
  like any ungated call). Fail closed: no model, empty instructions (e.g. set through `UpdateAgent`, whose request
  skips the CEL), a listing or RPC error, a timeout, a refusal or no answer await approval (warning logged), never run.
  `approvalStrictness`: NOT_REQUIRED < AUTO < UNSPECIFIED < REQUIRED; ad-hoc sub-agents get the parent's
  `approval_policy` and may only tighten its grants.
- Who sent, settled or cancelled is recorded as the caller's principal and actor (annotations), never the owner.

## Built-in tools

Every agent holds `create_agents` (sub-agents from a definition or ad hoc, at most `max_sub_agent_depth` deep; each
sub-agent's turn ends by sending its report to its parent as a message that wakes it), `message_agent`,
`list_agents`, `update_labels` (unprefixed keys only: a prefixed key, `*.malonaz.com` or a host's such as
`kantoku.onikisu.com/...`, belongs to whoever declares it, and refuses PERMISSION_DENIED), and `schedule` / `list_schedules` / `cancel_schedule` (scheduler schedules and
one-offs under the owner, labelled with the agent). `WakeAgent` runs a schedule's tick: it queues its message
or launches its sub-agent, and runs only when the caller is `--scheduler-dispatcher-account`. `LaunchAgent` is the
payload of a schedule no agent owns (a host's catalogue of root schedules): a definition, an owner, the model and effort
the definition leaves open, a task. Each run creates a fresh root agent of it, titled as the definition, under the owner
and sends it the task, as the agent itself; same dispatcher-only rule,
request ids derived from the job. Whoever writes such a schedule launches agents as their owner: only trusted writers.

## Streaming

`StreamAgent` sends snapshots and, if asked, the transcript's live activity. Activity comes from the replica
running the turn: this one's hub, or the lease holder's `StreamAgent`, proxied (a forwarded call is told by its
caller being the service's own account). A poll every `--stream-poll-interval` re-reads the agents for changes
made elsewhere.

## Context gauge

An agent's context is its chat's: `Chat.last_generated_message_model_usage` (AiService) is the usage of
`Chat.last_generated_message`, the chat's newest message with a `model` (a failed generation's partial message has none;
soft-deleted ones count), both joined from the message table at read, never stored (index
`message_last_generated_idx`). Its input categories (`input_token`, cache read and write, image) sum to the context the
model was sent, tools and instructions included, whatever the provider (ModelUsage's categories are disjoint); set it
against `GetModel(usage.model).ttt.context_token_limit`. It lags one step: the generation's own output and the tool
results and messages delivered since join the next one; a failed generation (an overflow among them) changes nothing.
Live: StreamAgent's `message` events (with `include_transcript`) carry each generated message's `model_usage`;
snapshots do not carry the chat.

## Tools and identity

- The catalogue: `ToolSet` (`toolSets/{id}`: a routed service by full name, or `genui`) and `Tool`
  (`toolSets/{id}/tools/{method or component}`), derived from `--tool-target pkg.Service=endpoint` and each target's
  reflection (read as the service, cached five minutes), never stored. `ListToolSets`/`GetToolSet`; `ListTools`
  (parent `toolSets/-` across sets)/`GetTool`. Facts: `read_only` (NO_SIDE_EFFECTS, every component),
  `resolved_by_client` (input components). An unreadable set carries `error`, is left out of `toolSets/-` and fails
  its own list (UNAVAILABLE). Comments travel only when the target serves reflection from a descriptor set built with
  source info (onyx's `descriptor_set`, as `cmd/workspace-gateway` and `cmd/workspace-server` do); the Go registry's
  descriptors (genui, a server without one) have none, and the AiService refuses a tool without a description.
  Built-ins are not listed.
- Reach: each caller sees the tools they could call. Per routed set the service asks its target
  `AuthorizationService.TestMethods` (core's `lores/authentication/overview`) carrying the caller's session; tools not
  returned are left out (GetTool NOT_FOUND), and a readable set left with none is hidden (GetToolSet and its ListTools
  NOT_FOUND, absent from ListToolSets). A target that cannot say (serves no AuthorizationService: UNIMPLEMENTED, or
  fails, logged) trims nothing. Each turn asks again as the owner (`toolbox.reachable`, once per set a turn, on the
  turn's owner token): a granted set offers only the returned methods (none: no discovery tool), a lone tool grant
  not returned is left out. Spec validation stays offline: an unreachable grant is accepted and trimmed at turn time.
  Trimming saves context and failed calls; every call is still the target's decision.
- A spec grants by resource name (`AgentSpec.ToolGrant`: oneof `tool_set` | `tool`, plus `approval`). A set grant
  reaches the model as a discovery tool set (`<Service>_Discover` for services, `Genui_Discover` for genui: a schema
  enters the context only once discovered); a lone tool grant as one tool, eagerly (grant the few components an agent
  always uses that way); a tool grant inside a granted set only refines its approval (the tool's grant, else its set's, else
  NO_SIDE_EFFECTS runs and anything else awaits). Validation checks the set is configured and components exist
  (no network: a wrong method fails the first turn); genui grants take no approval.
- Ad-hoc sub-agents get the parent's grants, or a subset: a held grant or a tool of a held set, approvals inherited
  and only tightened by the model; a requested set keeps the parent's refinements inside it.
- The service's own calls (creating chats, writing, reading and listing their messages, scheduler, replica to replica) go out
  as its account (`asService`).
- Schemas are read as the service: they are the same for every owner (cached five minutes per endpoint).
- Generations and tool calls are made as the agent's owner, the agent's name their actor (`toolbox.asOwner`):
  `authentication.OnBehalfOf` on the service's own context, so the service's account exchanges the token, of the
  host's `delegation_issuer` (core's `lores/authentication/overview`, Delegation, which also holds the caching, the
  renewal a call outliving its token relies on, an awaited operation's `WaitOperation` rounds, and the failure codes).
  The service knows no issuer nor TokenService. The owner's own grants decide each call; a refused exchange fails a tool
  call (its result, UNAUTHENTICATED for an owner the host does not know), and a generation's turn. The host serves the
  TokenService and decides who exchanges for whom (Exchange). The token goes to every tool target.
- Long-running tools: a method returning `google.longrunning.Operation` (AIP-151) is waited on until done
  (`operation.go`), its outcome the call's result: the response unpacked with the target's reflected schema, or the
  error status. It calls `Operations.WaitOperation` (timeout 5m, each call its own deadline just above it, not the tool
  call timeout) on the method's target, which serves Operations beside the service, as the owner; an operation done on
  return is not waited on. A cancelled turn (`errTurnCancelled`) cancels the operation, best effort; a lost lease or a
  stopping replica leaves it: the replica taking the turn over runs the unanswered call again (`reattachable`: a
  long-running method with a request_id) and gets the same operation back by its request id, where any other call
  started before is answered as interrupted.
  A long-running method's tool (only those) also takes an optional `run_in_background` (`aitool.WithRunInBackground`,
  `SchemaConfiguration.with_run_in_background`, stripped from the request): true returns the operation as soon as
  it starts, done or not, unpacked with the reflected schema, never waited on and never cancelled with the turn: the
  model checks it with the target's Operations tools. Its `response_read_mask` prunes the operation's
  response when it is done on return, never the operation's own fields. A takeover runs it again and returns the same operation.
  Any call whose target returns a pending operation, awaited or backgrounded, is stamped
  `agent.ai.malonaz.com/operation` on its persisted call (`turnRunner.stampOperation`: an `UpdateMessage` of a copy of
  the assistant message's blocks, one call at a time, republished; best effort) so clients, reloads included, follow
  its metadata and cancel it.
- Which models an owner's agents use is the host's rule on `AiService.StreamGenerateMessage` (a condition on
  `request.model`), decided per generation: a refused model fails the turn with the AiService's PERMISSION_DENIED
  ("generating message with {model} as the agent's owner: ..."). Nothing checks the model earlier: CreateAgent,
  CreateDefinition and `create_agents` accept it, and a sub-agent on a refused model fails its first turn, whose
  report ("My turn failed: ...") tells its parent, free to launch it again on another model.

## Spend limits

- `SpendLimit` is a multi-pattern lazy singleton (`organizations/{o}/spendLimit` and
  `organizations/{o}/users/{u}/spendLimit`) holding an optional `SpendCap` (`google.type.Decimal monthly_usd`, UTC
  calendar month, 0 blocks all spend; clearing `cap` reverts to defaults). Managed via `GetSpendLimit`,
  `UpdateSpendLimit`, and `BatchGetSpendLimits`.
- `SpendLimitDefaults` is a read-only singleton (`spendLimitDefaults`, fetched via `GetSpendLimitDefaults`) exposing
  `--default-organization-spend-limit` (0 = unlimited) and `--default-user-spend-limit` (0 = unlimited).
- Spend caps are cached in memory for `--spend-limit-cache-ttl` (default 30m); `UpdateSpendLimit` refreshes the local
  cache entry immediately. Computed UTC-month spend totals are fetched via `AiService.ComputeStats` with
  `STATS_VIEW_BASIC` (index-only price scans), cached in memory for `--monthly-spend-cache-ttl` (default 30s,
  invalidated on UTC month rollover), and incremented in place when each turn's generation completes. `CreateAgent`,
  `MessageAgent`, `ApproveToolCall`, `ResolveToolCall`, `WakeAgent`, and each turn's `generate` return
  `RESOURCE_EXHAUSTED` once over limit.

## Deletion and cancellation

`CancelAgent` ends the running turn wherever it runs. `DeleteAgent` soft-deletes, cancels the turn and the agent's
schedules (force takes its live descendants in one transaction, restored together by `UndeleteAgent`); chats stay.

## Known gaps (2026-11 audit)

Nothing compacts a chat that outgrows the model's context; the workspace server (`cmd/workspace-server`) is
unauthenticated. Fencing, stranded queued messages, replayed MessageAgent and the caps were fixed 2026-11-24.
