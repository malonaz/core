@alias("default")

You are working in malonaz/core: shared Go platform libraries (grpc, aip,
pbutil, postgres, ai), the Please build system, and protobuf codegen
plugins. Key areas: `build_defs/` (Please build rules and the
protoc_gen_core and onyx codegen), `go/` (platform libraries), and
generated outputs under `genproto/`/`gengo/` (never edit by hand).

# Lore index

This repo's durable knowledge, under `.sgpt/lores/`. Keep this list
updated whenever a lore is added, renamed, or removed.

- `lores/style/go` — Go style guide, reviewing failure paths, and preferred core libraries: gRPC
  errors, pbutil, field masks, AIP pagination, errgroup, resource names,
  grpc ServerOpts/ClientOpts + Listen.
- `lores/style/protobuf` — protobuf style guide: AIP resource patterns,
  naming, codegen model options, field behaviors, buf.validate.
- `lores/aip/querying` — querying AIP-compliant APIs: AIP-160 filters,
  update/read masks, Get/Batch over List.
- `lores/aip/search` — adding an AIP-136 Search{Plural} RPC: search codegen
  option, tsvector migration contract, searching a resource by an ancestor's
  document (`ancestor`), query semantics.
- `lores/aip/codegen/overview` — protoc-gen-core: the three plugins and their
  annotations, resource-tree semantics (singletons, lazy singletons under
  silent parents, multi-pattern, silent resources), contracts shared by every generated RPC (concatenated SQL, the
  no-rows probe, non-nullable = required for message fields, join kinds and
  `this.` correlated join filters), customizing.
- `lores/aip/codegen/{create,batch-create,get,batch-get,list,update,delete,undelete}`
  — per-RPC behaviour beyond the AIPs: mandatory request_id idempotency,
  atomic request-ordered BatchCreate, tombstone visibility, all-or-nothing
  BatchGet, list options, offset tokens and the page selected before the joins, update allow-list and etag
  retry, the children guard and `force` cascade, mandatory Undelete for
  soft-deletable resources (restores lifecycle singletons only).
- `lores/aip/codegen/import` — AIP-153 `Import{Plural}`: the enforced request
  shape (oneof source, mandatory InlineSource, required request_id), names
  response, shared ImportMetadata, the generated sink (stamping,
  import-source/import-time labels, per-row fallback, progress), one runner
  method per custom source, no events ever.
- `lores/aip/codegen/export` — AIP-153 `Export{Plural}`: the enforced request
  shape (oneof destination, optional filter/show_deleted), the response's
  mirroring oneof result (`{x}_destination` ↔ `{x}_result`), shared
  ExportMetadata, the keyset-paged reader of the resource, one runner method
  per destination writing it out and returning its result.
- `lores/authentication/overview` — go/authentication/v2, core's only
  authentication (v1 deleted): the Session (principal, actor, caller, grants, client), configuration, the
  decision, scoped grants (resources derived from the AIP shape, failing closed), every edge outcome, what each call logs, the server token between
  servers, adopting it through onyx, what is not built yet.
- `lores/ts/overview` — core's TypeScript: the `ts/` source package (`@malonaz/*`: aip label/annotation
  handles, field masks, the store runtime and its hooks, grpc helpers, `defaultTransport`), protoc-gen-core-ts
  behind the `GENERATE_TS_AIP`/`GENERATE_TS_STORE` switches (`{file}_aip.ts` beside the stubs; per service, a
  `{resource}_store.ts` and `_hooks.ts` per resource it serves), `ts_proto`, consuming both (peers from the
  consumer's install), checks, traps.
- `lores/niwa/overview` — `plz tidy`/`lint`/`codegen` through tools/niwa: the tasks, niwa.yaml,
  git's view, the copy label contract, the `codegen` label, known generated-Go rules, `# keep`.
- `lores/pbutil/pbreflection` — AIP schemas over descriptors: `NewSchema` over a registry (+
  `WithSourceInfo` for comments) vs `ResolveSchema` over gRPC reflection, lazy vs `Validate`, and
  pbcobra building CLI commands on demand.
- `lores/onyx/overview` — onyx: ServiceManifest/MainManifest (malonaz/onyx/v1),
  dependency and server kinds, build rules, generated flag namespaces,
  add-a-service / add-a-binary checklists, YAML traps.
- `lores/onyx/binary` — what the generated main does: one instance per
  service, in-process gRPC deps dial the server's opts, dependency-ordered
  start behind Listen(), health entries, shutdown order, cycle/collision errors.
- `lores/scheduler/producing` — enqueuing work: `scheduler.CreateJob(ctx,
  client, parent, message, options…)`, the parent the caller names,
  `request_id` (idempotent, v7 default) vs `unique_key` (coalescing;
  not-started/started slots held across retries, and why); retries: retryable
  codes, backoff precedence (RetryInfo, the method's, the configurable default);
  retention: the method annotation's `retention_duration` / `retain_forever`
  oneof over the scheduler default, left unset in the stored policy, applied at
  completion; policy overrides: `Queue.policy_override`, an expiring whole
  replacement of the declared policy that outlives releases (concurrency-only for now).
- `lores/scheduler/longrunning` — AIP-151 operations as scheduler jobs:
  annotations, generated producer/runner split, `{job parent}/operations/{job}`
  naming and why, the per-server Operations server onyx derives from the
  protos (gateways included), waiting and its two-poll latency floor, traps.
- `lores/scheduler/schedules` — recurring jobs: the Schedule resource (cron +
  payload template), what a tick materializes, run window / missed ticks /
  no catch-up, pause/resume, RunSchedule (manual runs), idempotent replay, how the sats avoid minute waits.
- `lores/domain/agent` — the AgentService: definitions and agents (a definition's unset model chosen at launch), leased turns, queued messages, awaited
  calls, sub-agents and reports, schedules, StreamAgent across replicas, tool targets, and whose identity each
  call carries (the service's own; the owner's exchanged token on tool calls).
- `lores/domain/tracker` — the issue tracker people and agents share (`malonaz/tracker`): spaces keyed
  by id where issues live (a goal is an epic, always a root issue), issues numbered from a hidden sequence, state and assignee joined from their Transition and
  Assignment history, triage (a space's issues starting in TRIAGE, left only by a user),
  TransitionIssue/AssignIssue guarded by the history's count, people and agents as
  plain names (no authentication).
- `lores/domain/genui` — generative-UI protocol: proto components exposed as AI
  tools, streamed as tool calls, rendered by client surfaces.
- `lores/ai/replay-determinism` — chat replay must be byte-stable: Anthropic
  thinking-block binding, protojson output changing per binary (deploys break replay),
  `ai.JSONMarshal` for model input, prefix-stability rules, thoughts never crossing providers.
- `lores/ai/openai` — the OpenAI provider: Responses API for openai, Chat Completions for the
  providers sharing its Client, stateless requests with encrypted reasoning kept on thought blocks,
  efforts per model in `provider_settings`, disjoint usage with cache writes, `strict_tool_names`,
  the 2026-11 model lifecycle (no OpenAI text-to-speech), SDK and API traps.
- `lores/ai/decisions` — the Decision resource and CreateDecision: the contract
  (immutable input and questions, answers in question order, no confidence field),
  request_id idempotency (lookup before the model call), the OpenAI, Gemini and TypeSafe
  Jev providers behind `provider.PostJSON` and their quirks, the provider APIs compared.
- `lores/ai/vertex-streamed-tool-calls` — Vertex's streamed tool-call arguments:
  the chunk sequence (the last call may end at STOP unclosed), calls aborted with
  MALFORMED_FUNCTION_CALL (failed, never emitted), unquoted dotted map keys resolved against the tool schema, the abort
  rate, and `ai.JSONSchemaMarshal` for every schema sent to a provider.
- `lores/tasks/search-json-fields` — task: support JSONB (as_json_bytes)
  paths in the Search framework.
- `lores/ratelimit/overview` — rate limits: the interceptor (onyx `INTERCEPTOR_RATE_LIMIT`, a
  jsonnet configuration of rules: methods, a CEL key over principal, actor, client and request,
  limits, dry runs; outside callers only, the refused caller's error, failing open, metrics) and
  RateLimitService: `AcquirePermits` over Postgres buckets shared by replicas and outliving
  deployments (several buckets taken all or none, opaque keys, GCRA under per-key advisory locks
  in one round trip, why not SERIALIZABLE, the index-free table); adopting both.
- `lores/testing/sat` — the sat standard: TestMain as one `sat.Main` call, the BUILD data keys
  (`postgres`, `migrator`, optional `app`), a test-only onyx binary's explicit ports, databases by
  namespace (or `SetUpBySUT`) and the fixed defaults, NATS streams, mock servers vs `{thing}fake` packages (both served
  as registered `HTTPServer` handlers; settings derived from their address), run-wide checks,
  per-test mock scopes and the parallel rules,
  in-process mocks for unit tests, naming, traps.

Read the relevant lore before working in an unfamiliar area.

# Commit messages

Format: `[{area}] - {lowercase summary}`

- `{area}` is the touched path or proto package: `go/ai`, `go/pbutil`,
  `tools/protoc-gen-core`, `malonaz/ai`, `.sgpt/lores`, `cmd/tsunade`.
- Summary is short, imperative, lowercase, no trailing period.
- Most commits are one line. Add a body only when the *why* is
  non-obvious: a short paragraph on the cause, then one on the fix.
