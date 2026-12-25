---
title: Producing scheduler jobs
description: >-
  How a producer enqueues work on the scheduler — scheduler.CreateJob(ctx, client, parent, message, options…), the parent the caller names, request_id (idempotent create, v7 by default) versus unique_key (coalescing; its two slots, not-started and started, held across retries), schedule/expire/priority/labels, what the payload type decides, retries, and retention (a per-method oneof over the scheduler default: a duration or forever, never filled in), policy overrides (an operator's expiring whole replacement of the declared policy, concurrency-only for now), and namespaces (dispatchers of the same methods sharing a database).
labels:
    lang: go
    repo: core
    topic: scheduler
---

# Producing jobs

`go/scheduler` is the producer side. One call, one error:

```go
_, err := scheduler.CreateJob(ctx, s.schedulerServiceClient, organization.GetName(),
    &pb.ProvisionOrganizationRequest{Name: organization.GetName()},
    scheduler.WithUniqueKey("provision/"+organization.GetName()),
    scheduler.WithScheduleTime(at),
)
if err != nil {
    return status.FromError(err, "creating job").Err()
}
```

- **`parent`** is where the job lives and what authorizes reads of it: the
  user (`organizations/{o}/users/{u}`) or organization the work belongs to,
  `""` for a system job. The caller names it — there is no derivation helper;
  a `Call`'s job goes under `callRn.UserRn().String()`. For a job of
  a long-running method use what `Start` would derive (user, else
  organization), so the operation lists with the ones started through the rpc.
- **`message`** is the request of the method that will run; its type URL
  selects the queue, hence the method, endpoint and retry policy. A message
  that cannot be packed (invalid UTF-8 in a string field) fails the call with
  `INVALID_ARGUMENT` — the same error, not a second one to handle.

## Retries

A failed attempt is retried when its code is in the policy's `retryable_codes`
(default: UNAVAILABLE, INTERNAL, UNKNOWN, DEADLINE_EXCEEDED,
RESOURCE_EXHAUSTED, ABORTED — so an etag conflict retries) and attempts remain
under `max_attempts`, after `initial × multiplier^(failed attempts − 1)` capped
at `max`. The backoff, in precedence order:

1. A `google.rpc.RetryInfo` on the error: that attempt's delay only.
2. The method policy's `retry_backoff`: replaces the default whole (`initial`
   and `max` are required).
3. The default, for a policy declaring none:
   `--scheduler-{dispatcher,service}.default-retry-backoff.{initial,max,multiplier}`
   (10s / 10m / 2). The dispatcher's fills the queues it converges, the
   service's a policy created or patched through the API; they must match, like
   `lease-duration`.

The default is written into the stored queue (`NormalizePolicy`), not read at
retry time: a flag change lands when a dispatcher next converges the queues.
A sat whose concurrent writes race on etags shortens it (onikisu's Stripe sat:
1s); not below what the race needs within `max_attempts`, or the third abort
fails the job.

## Retention

A terminal job is deleted at its `purge_time`, stamped when it turns terminal
(success, failure, cancel, expiry) from the `retention` oneof its method
declares, else `--scheduler-{dispatcher,service}.retention` (720h; 0 keeps
forever; must match). One function decides: `transition.PurgeTime(now,
policy, default)`.

```proto
option (malonaz.codegen.scheduler.v1.method).policy = {
  attempt_timeout: {seconds: 30}
  retention_duration: {seconds: 259200}  // or: retain_forever: true
};
```

- **Declare it on the annotation, never through the API**: the dispatcher
  converges the declared policy, and the annotation is the source of truth.
- A oneof, not a sentinel duration: unset, a positive `retention_duration`,
  or `retain_forever: true` (`false` is rejected) each name one state, so
  "undeclared" can never read as "forever".
- Unlike the backoff, an undeclared retention is **not** filled into the
  stored policy: it means "the flag", read at completion, so a flag change
  reaches such queues. A changed declaration only affects jobs completing
  after the dispatcher converges it.
- The service's job transitions read the policy in the locking query
  (`store.LockedJob`, a scalar subquery on `scheduler.queue`), the dispatcher
  from the claim's join: never a query per job.
- The sweep always runs: a declared retention purges even when the default
  keeps forever.

## Policy overrides

`Queue.policy_override` is an operator's replacement for the declared policy (an
incident lever, e.g. raising `max_concurrency` to drain a backlog), set and cleared
whole through `UpdateQueue` with the mask `policy_override`.

- **Whole replacement, never merged**: `0` already means unlimited in
  `max_concurrency`, so a merge could not tell "override to unlimited" from "not
  overridden". Its jobs run under `policy_override.policy` while it is set.
- **Outlives releases**: the dispatcher converges `policy` only, never the override.
- **Expiry (AIP-214)**: `expire_time`, or an input-only `ttl` the server turns into
  one. Reads omit an expired override; the stored row keeps it until the next write.
- **For now, temporary and concurrency-only**: `UpdateQueue` rejects an override
  without an expiry or differing from `policy` in anything but `max_concurrency`
  (INVALID_ARGUMENT). Build one by copying `policy` and changing that field.
- One SQL expression decides the policy in force (`store.queuePolicyColumn`): the
  claim's concurrency, the claim's join and the locked job's policy all read it.

## Options

| Option | Field | Semantics |
|---|---|---|
| `WithRequestID(id)` | `request_id` | **Idempotent create**: the same id returns the job it first created, forever (even cancelled). `CreateJob` fills a fresh v7 when unset, so retrying one request never creates a twin. Deliberate keys derive from the resource's proto UUID namespace: `uuid.NewV5(ns, "<method>/<seed>")`. |
| `WithUniqueKey(key)` | `unique_key` | **Coalescing**: at most one job not yet started and one started job per key; a create while one has not started returns it, while one has started queues a single trailing run. Keys are global — namespace them (`"analyze_call/"+name`). See [Unique-key slots](#unique-key-slots). |
| `WithScheduleTime(t)` | `schedule_time` | earliest run |
| `WithExpireTime(t)` | `expire_time` | must have started by then, else `DEADLINE_EXCEEDED` |
| `WithPriority(p)` | `priority` | higher runs first among due jobs |
| `WithLabels(m)` | `labels` | free-form, filterable |

`request_id` answers "did *this request* already happen"; `unique_key` answers
"is *this work* already queued". A retrying webhook wants the former; a
"re-run once whatever happens" trigger wants the latter.

## Unique-key slots

A key has two slots, and a job's slot follows its **run**, not its state:

- **not started** (`start_time` unset): the trailing run. Creates coalesce onto it.
- **started** (`start_time` set): claimed at least once, and RUNNING *or*
  PENDING a retry. It keeps this slot across retries, lease reaps and shutdown
  hand-backs, until it is terminal.

`job_unique_key_live_idx` is `(unique_key, (start_time IS NULL)) WHERE state IN
(PENDING, RUNNING)`. The claim skips a not-started job while its key has a
started one, so the trailing run starts only once the current run, retries
included, is terminal. `RetryJob` clears `start_time`, so retrying a terminal
job while the key already has a trailing run is `ALREADY_EXISTS`.

Why it is built this way: slotting by state (the original index) made a retry,
which moves RUNNING back to PENDING, collide with its own trailing run, and
claiming a trailing run beside its RUNNING twin aborted the claim of every
queue, which stalled onikisu's scheduler for ~14h. Traps:

- **Never clear `start_time` on a live job** except to make it a trailing run
  (`RetryJob`): a started job that loses it collides with its trailing run.
- **Any new transition into PENDING or RUNNING must respect both slots** — a
  violation aborts the transaction it is in, and the claim batches every queue.

Recurring work is not a job re-enqueuing its successor: declare a `Schedule`
(`lores/scheduler/schedules`) and let the scheduler create one job per tick.

## Binaries

`cmd/scheduler` is the production binary: SchedulerService behind `INTERCEPTOR_AUTHENTICATION` (its
`authentication.jsonnet`: the dispatcher converges queues, each producer's account holds the schedule and job methods
it calls) and the dispatcher, migrating its database `scheduler` at setup. Each endpoint's server must let
`scheduler-dispatcher` read its reflection and call its scheduler-run methods. `cmd/scheduler-service` is test-only,
with no authentication, for the sats.

## Several dispatchers on one database

A dispatcher claims only jobs of queues whose endpoint is one of its own
`--scheduler-dispatcher.endpoint` values (and jobs whose queue is gone, which it
fails), and its startup warning about undeclared queues skips the others'. So
dispatchers reaching different endpoints (one binary's sockets, another cluster's
services) share a database: each converges and runs its own endpoints' queues.
A queue's endpoint is the exact string the dispatcher was given. An `https://` or bare
`host:port` endpoint is dialed over TLS, verified against the system roots plus the
binary's `CERTS_CA_FILE` (`certs` dependency), so in-cluster endpoints on a private CA work.

Dispatchers of the **same** methods on the same endpoint string (two clusters of
one binary) need **namespaces**: `--scheduler-dispatcher.namespace` and
`--scheduler-service.namespace` (both default `''`, the default namespace). A method gets
one queue per namespace (`UNIQUE (namespace, service, method)`, `(namespace, request_type)`);
queues and the jobs routed to them carry `namespace` (filter `ListQueues` and
`ListJobs` on it; schedules carry none, read their queue's). A
dispatcher converges and claims only its namespace's queues; a scheduler service
routes the jobs and schedules it creates, and `RunSchedule`, within its namespace, and
ticks only schedules whose queue is not another namespace's. Give a cluster's
dispatcher and service the same namespace. Reads (`GetJob`, `WaitJob`, Operations)
and upkeep (reap, sweep, roll-up) span every namespace, so the namespaces must agree on
`lease-duration`, `retention` and the default backoff. The default namespace's queue
create request ids predate namespaces; a namespace's derive from `namespace + method path`.

## On the processor side

`scheduler.JobFromIncomingContext(ctx)` returns the job name the dispatcher
sent under `x-scheduler-job`; `longrunning.IsRun` is built on it.
