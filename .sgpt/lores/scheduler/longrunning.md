---
title: Long-running operations on the scheduler
description: How an AIP-151 rpc returning google.longrunning.Operation is run as a scheduler job — the annotations, the generated producer/runner split, the operation name ({job parent}/operations/{job}) and why it is not nested under the acted-on resource, the per-server Operations server onyx derives from the protos (gateways included) and its method scope, request_id idempotency, traps.
labels:
    lang: go, protobuf
    repo: core
    topic: scheduler, longrunning, aip
---

# Long-running operations

An operation **is** a scheduler job seen through its method's contract. There
is no operation table, column or ID: `go/scheduler/longrunning` projects jobs
onto `google.longrunning.Operation` and back. Reference implementation:
`ImportBooks` in `go/test/library/library_service` and its sats.

## Declaring one

```proto
rpc ImportBooks(ImportBooksRequest) returns (google.longrunning.Operation) {
  option (google.longrunning.operation_info) = {response_type: "ImportBooksResponse" metadata_type: "ImportBooksMetadata"};
  option (malonaz.codegen.scheduler.v1.method).policy = {attempt_timeout: {seconds: 30} max_attempts: 3};
}
```

- `operation_info` must set both types; the `scheduler.v1.method` policy is
  what makes the dispatcher create the method's queue.
- The request must carry a `parent` or `name` with a `resource_reference`:
  the job's parent derives from it — the user when the resource is a user's,
  else the organization, else the root. Only the generated `Start` path
  derives a parent (`jobParentOf` is unexported); a producer building a job by
  hand with `scheduler.CreateJob(ctx, client, parent, …)` names the parent it knows. An
  optional `request_id` (UUID) makes starting idempotent — the repeat returns
  the same operation.
- The service manifest sets `longrunning: true` on the rpc codegen and needs a
  `grpc_client` on `scheduler-service`.

## What is generated

`{Method}` on the rpc server is one handler in two roles, selected by the
scheduler's `x-scheduler-job` metadata (`longrunning.IsRun`):

| Caller | Path |
|---|---|
| a client | `longrunning.Start(ctx, client, request, opts...)` (e.g. `scheduler.WithPriority(-10)`): `scheduler.CreateJob(ctx, client, parent, payload, opts..., WithRequestID(id))`, the request id last so it always wins → returns the operation, not done |
| the dispatcher | `s.runner.Run{Method}(ctx, request)`, then `longrunning.Done`/`Failed` wrap the outcome as a **done** operation |

The service implements `Run{Method}(ctx, request) (*Response, error)`. Return
errors as gRPC statuses: the dispatcher unwraps the done operation and applies
the queue's retry policy to the error code as if the call had returned it.
`longrunning.ReportProgress(ctx, client, metadata)` records `metadata`; it
fails `FAILED_PRECONDITION` once the job left RUNNING (cancelled or reaped),
which is how a runner notices cancellation.

## Naming

```
organizations/{o}/jobs/{j}            ⇄  organizations/{o}/operations/{j}
organizations/{o}/users/{u}/jobs/{j}  ⇄  organizations/{o}/users/{u}/operations/{j}
jobs/{j}                              ⇄  operations/{j}
```

`longrunning.OperationName(jobName)` and its inverse are pure string
projections; the operation lives under the **job parent** (the organization or
user the acted-on resource belongs to), not under the resource itself. This
mirrors Google's APIs (`projects/*/locations/*/operations/*`, never under the
leaf) and is deliberate:

- one name shape → one HTTP binding, one authz rule, one `ListOperations`
  for "everything in flight in this organization";
- operations outlive or precede their resource (imports, deletes); a leaf
  parent would dangle;
- the parent is the authorization scope, which the scheduler already enforces
  on jobs.

The acted-on resource stays visible in the job's request payload.

## The Operations server

`google.longrunning.Operations` is a **server** concern: one registration per
grpc server, which onyx derives from the protos of the services it hosts
(`lores/onyx/binary`) — no manifest flag. Every rpc returning
`google.longrunning.Operation` contributes its job method: the method itself,
or, for a gateway method carrying `(malonaz.codegen.gateway.v1.opts).proxy`,
the internal method it proxies to (that is what the job row carries). The
server is `longrunning.NewServer(schedulerClient, methods)` and is **scoped by
method**: only jobs whose `method` is in the list are visible, so services
sharing a scheduler never see each other's operations — a job of another
method under the same parent is `NOT_FOUND` through it. Every job of a scoped
method is an operation, however it was enqueued.

The scheduler client is the binary's: the `grpc_client` on the
`malonaz.scheduler.scheduler_service.v1.SchedulerService` proto that the
long-running service itself declares to start its jobs (whatever its `name`),
so gateways declare nothing. Two different scheduler clients in one binary, or
none, fail generation. Calls forward the caller's context, so the scheduler
authorizes `GetJob`/`ListJobs` as the caller — exposing Operations on an
external server is just proxying the LRO method in a gateway proto.

- `GetOperation`/`WaitOperation`/`CancelOperation`/`DeleteOperation` map to
  the job RPCs; `WaitOperation`'s timeout is capped by
  `--scheduler-service.wait-job-max-timeout`.
- `ListOperations.name` is a job parent (organization, user, or empty for
  system jobs); the only filter supported is `done` / `NOT done`.

## Waiting on an operation

A caller declares the service's Operations client as a facet of its
`grpc_client` — `operations: true` injects `{name}OperationsClient` on the same
connection, i.e. the Operations of the server serving that service — and calls
`WaitOperation` (capped by `--scheduler-service.wait-job-max-timeout`, 5m) or
polls `GetOperation`. The response is an `Any` of the method's `response_type`.

The AgentService waits on LRO tools generically: an agent's call of any method returning an operation is waited on
until done, on its tool target's Operations (`lores/domain/agent`, Tools and identity).

An operation's scheduling overhead is a few milliseconds, not a poll: Postgres
LISTEN/NOTIFY wakes both ends. A trigger on `scheduler.job` (migration
`job/007_notify.sql`) notifies `scheduler_job_claimable` with the queue name
whenever a job is written PENDING, and `scheduler_job_done` with the job ID
whenever it is written terminal. Each dispatcher listens on a connection of its
own and runs a claim scan (a burst folds into one); each scheduler-service
instance listens once and wakes its `WaitJob` calls. The polls stay as the
backstop, and are all that picks up what no PENDING write announces: a lost
connection, a future `schedule_time` coming due, a queue resumed, a
`max_concurrency` slot or unique key freed: `--scheduler-dispatcher.poll-interval`
(1s) and `--scheduler-service.wait-job-poll-interval` (250ms). Sats need not
shorten them; the library sat runs the defaults and asserts sub-500ms
operations.

## Traps

- A deadline shorter than the wait fails it: `WaitOperation`/`WaitJob` hold the
  call open for the timeout asked (5m at most), and a call deadline that comes
  first is DEADLINE_EXCEEDED though the job is fine. A server or proxy limit on
  RPCs must exempt both methods or exceed
  `--scheduler-service.wait-job-max-timeout`; a caller's own deadline must
  outlast the timeout it asks for. A 30s server default broke 257 agent waits in
  onikisu on 2026-12-21 (#477, reverted in #492).
- A binary reads all its operations through one scheduler client: hosting two
  services on different scheduler deployments in one binary is rejected.
- A runner handing back an unfinished operation is a bug: the dispatcher fails
  the job `FAILED_PRECONDITION` without retry.
- Stock `operations.proto` binds `GET /v1/{name=operations/**}`; a REST
  surface for parent-nested names needs a `google.api.http` override for
  `Operations.GetOperation` etc. (as every Google API does). gRPC and grpc-web
  need nothing.
