---
title: Rate limits
description: >-
  Rate limits in core: the interceptor (go/ratelimit, onyx INTERCEPTOR_RATE_LIMIT) holding a server's methods to a jsonnet configuration of rules (methods, a CEL key over principal, actor, client and request, limits, dry runs), what it counts and skips, the error a refused caller gets, failing open (no retries, at most the timeout), its metrics, adopting it; and RateLimitService (malonaz.ratelimit.ratelimit_service.v1): AcquirePermits over in-memory GCRA buckets guarded by a mutex, counted by each replica on its own and forgotten on restart, the contract (several buckets taken all or none, opaque keys, the limit brought by each call, a refusal as a response), periodic purge, and what was left out on purpose.
labels:
    lang: go, protobuf
    repo: core
    topic: ratelimit, grpc
---

# Rate limits

Two parts. The **interceptor** (`go/ratelimit`) decides who is limited: it holds the calls of a
server's methods to the rules of a configuration. The **RateLimitService**
(`go/ratelimit/ratelimit_service`) only counts: `AcquirePermits(buckets)` answers whether a call
fits every limit it is held to in an in-memory map guarded by a mutex (zero database dependencies,
sub-millisecond hot-path latency). Time-unbounded/permanent quotas live in a separate domain model,
not in `RateLimitService`.

**Each replica of the service counts on its own, and a restart forgets its counts.** Hosted inside a
server that runs N replicas, a limit lets through up to N times its permits: set it with that in
mind, or deploy the service alone as one replica for a single count.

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
  alert on that, as nothing else shows the limits are off. Client retries are disabled on
  `AcquirePermits` (`grpc_retry.WithMax(0)`): a refused connection fails open at once instead of
  backing off, while a limiter that hangs, or a connection still being made, holds the call up to
  the timeout. For the same reason the RateLimitService is in no
  server's health.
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
- **The limit comes with each call** (`Limit{permits, period}`: 5 per hour, held in memory). Nothing
  is registered or stored: a bucket is one timestamp, so a changed limit applies from the next call.
- **A refusal is a response** (`acquired = false`, `retry_delay` until every bucket has a permit
  again, `exhausted_keys` in the request's order), never RESOURCE_EXHAUSTED: that code logs at WARN
  and trips error-rate alerts, and being over a limit is the answer asked for.
- A bucket holds `permits` and regains one every `period / permits`: a daily limit is a rolling
  day, never a reset at midnight. There is no separate burst.
- No HTTP binding and no resources: one custom method (AIP-136), called on the hot path.
- The request names no resource, so only a grant over `*` allows it (`lores/authentication/overview`).

### How it counts

`go/ratelimit/ratelimit_service/memory.go`, the generic cell rate algorithm in memory:
`keyToReplenishTime` maps each key to the `time.Time` the bucket is full again, guarded by a single
`sync.Mutex`. A permit moves it one interval on, and the bucket has one only while that stays within
a period of `time.Now()`.

- All buckets of a request are checked and updated under one lock acquisition: all or none, with no
  mutation on refusal and no network or database I/O.
- A bucket past its `replenish_time` equals none: `--rate-limit-service.purge-interval` (1m) sweeps
  and deletes them so memory stays bounded by active keys.
- `permits <= 1e6` and `period >= 1s` keep the interval at or above a microsecond.

## Adopting it

Core ships the service (`//go/ratelimit/ratelimit_service:manifest`) and a test-only binary whose
sat (`//go/test/ratelimit/ratelimit_service/sat`) exercises both parts with no external databases. A
host:

1. adds the service to an internal gRPC server, one count per replica of it, or deploys it alone as
   a single replica, and declares a `rate-limit-service` service account (no grants);
2. lists `INTERCEPTOR_RATE_LIMIT` after `INTERCEPTOR_AUTHENTICATION` on the servers to limit and
   sets `RATE_LIMIT_CONFIG`; onyx dials the service remotely (`RATE_LIMIT_SERVICE_GRPC_*`) when not
   hosted in-process, or in-process otherwise;
3. lets the accounts serving the limited methods call `AcquirePermits`;
4. subtracts `ratelimit_refused_total{dry_run="false"}` from any alert on RESOURCE_EXHAUSTED, and
   alerts on `ratelimit_uncounted_total`.

The service has zero database or service dependencies, so anything may depend on it without a cycle.

## Left out on purpose

Persistent/time-unbounded limits (belong in a separate domain model), concurrency leases, a cost per
call (weighted permits), a wait instead of a refusal, holding a bucket until a time a vendor names,
reading or resetting a bucket. None had a caller.
