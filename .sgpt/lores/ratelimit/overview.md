---
title: Rate limits
description: >-
  Rate limits in core: the interceptor (go/ratelimit, onyx INTERCEPTOR_RATE_LIMIT) holding a server's methods to a jsonnet configuration of rules (methods, a CEL key over principal, actor, client and request, limits, dry runs), what it counts and skips, the error a refused caller gets, failing open, its metrics, adopting it; and RateLimitService (malonaz.ratelimit.ratelimit_service.v1): AcquirePermits over buckets kept in Postgres, shared by replicas and outliving deployments; the contract (several buckets taken all or none, opaque keys, the limit brought by each call, a refusal as a response), the algorithm (GCRA under per-key advisory locks, one round trip, on the database clock; why not SERIALIZABLE), the table, hosting it, the measured cost, what was left out on purpose.
labels:
    lang: go, protobuf
    repo: core
    topic: ratelimit, grpc, postgres
---

# Rate limits

Two parts. The **interceptor** (`go/ratelimit`) decides who is limited: it holds the calls of a
server's methods to the rules of a configuration. The **RateLimitService**
(`go/ratelimit/ratelimit_service`) only counts: `AcquirePermits(buckets, concurrency_slots)` answers
whether a call fits every limit it is held to. Windowed limits (`period` set) and concurrency slots
(`max_concurrent`) live in a sharded in-memory store by default for sub-millisecond hot-path
latency; permanent limits (`period` unset) and opt-in `persistent: true` windowed limits are stored
in Postgres (`ratelimit.permanent_bucket` and `ratelimit.bucket`).

When deployed as a standalone service, two replicas run active/standby Kubernetes Lease leader
election (`--rate-limit-service.leader-election`): the active leader labels its own Pod
`rate-limit-service/role=leader` (cleared on handoff/shutdown) so the Kubernetes Service routes
traffic to one pod while both pods stay Ready (avoiding Deployment rollout and PDB deadlocks),
preloading `permanent_bucket` on election and write-through caching permanent counts so exhausted
keys reject from memory with zero DB queries.

## The interceptor

One per binary, on the gRPC servers listing `INTERCEPTOR_RATE_LIMIT` after
`INTERCEPTOR_AUTHENTICATION` (`lores/onyx/overview`): a host lists it on its edge. Its
configuration is one jsonnet file (`--rate-limit.config`, `malonaz.ratelimit.v1.Configuration`),
parsed strictly and **compiled entirely at startup**, like authentication's: a fault fails the
server there, never a call.

```jsonnet
{ rules: [{
  id: 'sign-in-code',
  methods: ['/app.v1.Gateway/SendCode'],          // "*" as in authentication's rules
  key_cel: 'client.ip_address',
  limits: [{ permits: 5, period: '60s' }, { permits: 50, period: '86400s' }],
  dry_run: false,
}] }
```

- **The key** is a CEL string over `principal`, `actor` (each empty when absent), `client`
  (`client.ip_address`, see the trusted proxies of `lores/authentication/overview`) and, on a
  unary method, `request`. A stream is counted once, as it opens, with no `request`. An **empty
  key counts nothing**, which is how a rule picks its calls:
  `principal.subject == "" ? client.ip_address : ""` holds the anonymous ones alone.
- A call is held to every rule naming its method, all in **one** `AcquirePermits`: a bucket per
  limit, keyed `{rule}/{period}/{sha256 of the key}`, so a refused call spends nothing anywhere
  and no address or phone number is stored. A method is held to at most 10 limits.
- **Only calls from outside are counted.** A call another server presents (a session with a
  `caller`) was counted at the edge; this also keeps the interceptor's own call to the
  RateLimitService out. Health checks are skipped, and a call authentication refuses never
  reaches the interceptor: guessing credentials is not limited here.
- **A refused call** gets RESOURCE_EXHAUSTED (HTTP 429 through the gateway) with a
  `LocalizedMessage` ("Too many requests. Try again in 2 minutes."), `google.rpc.RetryInfo`, an
  `ErrorInfo` (`ratelimit.ErrorInfoReason`, metadata `rule`), and a `retry-after` header in
  seconds, which the gateway sends as `Grpc-Metadata-Retry-After` unless the host allows the
  header through. The call's log line gains `rate_limit_rule`.
- **It fails open.** A call it cannot count within `--rate-limit.timeout` (500ms), or whose key
  fails to evaluate, goes through, logged at WARN and counted in `ratelimit_uncounted_total`:
  alert on that, as nothing else shows the limits are off. For the same reason the
  RateLimitService is in no server's health.
- **Dry runs** (`dry_run: true`) are counted apart from the enforced rules, in a second call, and
  refuse nothing: `ratelimit_refused_total{grpc_service, grpc_method, rule, dry_run}` and an INFO
  line say what they would have refused. Try a limit on real traffic before enforcing it. The
  method labels are gRPC's own server metrics', so an alert on RESOURCE_EXHAUSTED subtracts the
  enforced refusals from `grpc_server_handled_total` by them.
- Its calls to the RateLimitService ride the handler's context: made as the account serving the
  limited method, carrying the caller's session. That account needs a rule allowing
  `AcquirePermits` over `*` (a host's `carrier` role does).
- Not built: the `rn.*` functions of authentication's conditions in keys, a message per rule.

## The service

### Contract

- **A bucket is `{key, limit}`, and a call names up to 10**: one per limit it is held to (60 a
  minute and 1000 a day; per address and per principal). A permit is taken from every bucket or
  from none, so a call one limit refuses spends nothing of the others.
- **The key is opaque.** The service never parses it: the caller builds it from whatever it limits
  by (a rule's id plus an IP address, a principal, a request field) and hashes what it would rather
  not store. Keys are global: prefix them with the rule and the limit, or two share a bucket.
- **The limit comes with each call** (`Limit{permits, period, persistent}`: 5 per hour in memory,
  `persistent: true` in Postgres, or `period` unset for a permanent lifetime cap in Postgres).
  Rules may also set `max_concurrent` (with `concurrency_lease_duration`, defaulting to `60s`),
  returning a `lease_id` released via `ReleasePermits` when the handler finishes.
- **Permanent limits & auto-refund**: when the interceptor enforces a permanent limit and the
  handler returns an error, it calls `RefundPermits` (`context.WithoutCancel`) so failed calls do
  not permanently burn a caller's cap. Refusals on permanent limits omit `retry-after` and
  `RetryInfo` and return `"Limit reached."`. `ResetBuckets` clears buckets across memory and
  Postgres.
- **A refusal is a response** (`acquired = false`, `retry_delay` until every bucket has a permit,
  `exhausted_keys` in the request's order, `permanently_exhausted_keys` for permanent caps), never
  RESOURCE_EXHAUSTED: that code logs at WARN and trips error-rate alerts, and being over a limit is
  the answer asked for. Context cancellations/deadlines map to `codes.Canceled` /
  `codes.DeadlineExceeded`, not `codes.Internal`.
- A bucket holds `permits` and regains one every `period / permits`: a daily limit is a rolling
  day, never a reset at midnight. There is no separate burst.
- No HTTP binding and no resources: one custom method (AIP-136), called on the hot path.
- The request names no resource, so only a grant over `*` allows it (`lores/authentication/overview`).

### How it counts

`go/ratelimit/ratelimit_service/permit.go`, the generic cell rate algorithm. `ratelimit.bucket` is
`(key, replenish_time)`: the time the bucket is full again. A permit moves it one interval on, and
the bucket has one only while that stays within a period of `now()`.

- Two statements in one pgx batch: one round trip, one implicit transaction. The first takes an
  advisory lock per key (`pg_advisory_xact_lock`, in hash order so calls sharing buckets cannot
  deadlock); the second reads the buckets, decides, and writes them all or none.
- **Why a lock, not row locks or SERIALIZABLE.** The decision spans several rows, some not yet
  there, so no row's own `ON CONFLICT … WHERE` can make it. Without the lock, concurrent calls on
  a key all read the same bucket and all pass: the sat grants 12 to 16 permits of 10. SERIALIZABLE
  turns that race into aborts retried 3 times (`postgres.ExecuteTransaction`), over 3 round trips,
  and fails the calls of a burst on one key: the case a limit exists for.
- The clock is the database's: replicas need not agree on the time.
- A refusal writes nothing.
- The table has no index but the key's, on purpose: every update is then heap-only (HOT). An index
  on `replenish_time` would be rewritten by every permit.
- A bucket past its `replenish_time` equals none: `--rate-limit-service.purge-interval` (1m)
  deletes them, skipping locked rows, so replicas purging together never deadlock.
- `permits <= 1e6` and `period >= 1s` keep the interval at or above a microsecond, the resolution
  of the column.

Measured on one machine (gRPC over loopback, local Postgres 16, 2026-12): 0.8 to 0.9 ms a call,
one bucket or two, granted or refused.

## Adopting it

Core ships the service (`//go/ratelimit/ratelimit_service:manifest`), its migrations
(`//go/ratelimit/migrations`, database and schema `ratelimit`) and a test-only binary whose sat
(`//go/test/ratelimit/ratelimit_service/sat`) runs both parts over two replicas. A host:

1. adds the service to an internal gRPC server of its binary, runs the migrations, sets
   `RATELIMIT_POSTGRES_*`, and declares a `rate-limit-service` service account (no grants);
2. lists `INTERCEPTOR_RATE_LIMIT` after `INTERCEPTOR_AUTHENTICATION` on the servers to limit and
   sets `RATE_LIMIT_CONFIG`; onyx dials the service in-process and starts its server first;
3. lets the accounts serving the limited methods call `AcquirePermits`;
4. subtracts `ratelimit_refused_total{dry_run="false"}` from any alert on RESOURCE_EXHAUSTED, and
   alerts on `ratelimit_uncounted_total`.

The service depends on Postgres alone, so anything may depend on it without a cycle.

## Left out on purpose

A cost per call (weighted permits), a wait instead of a refusal, holding a bucket until a time a
vendor names, reading or resetting a bucket. Each fits the table as it is; none had a caller.
