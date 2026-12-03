---
title: Rate limit service
description: >-
  RateLimitService (malonaz.ratelimit.ratelimit_service.v1, go/ratelimit): AcquirePermits over buckets kept in Postgres, shared by replicas and outliving deployments; the contract (several buckets taken all or none, opaque keys, the limit brought by each call, a refusal as a response), the algorithm (GCRA under per-key advisory locks, one round trip, on the database clock; why not SERIALIZABLE), the table, hosting it, the measured cost, what was left out on purpose.
labels:
    lang: go, protobuf
    repo: core
    topic: ratelimit, grpc, postgres
---

# Rate limit service

`RateLimitService.AcquirePermits(buckets)` answers whether a call fits every limit it is held to,
counting in Postgres so that every replica of the caller shares the count and a deployment does
not reset it. It is a counter, not a policy: who is limited, on which methods and by how much is
the caller's (an interceptor reading its own configuration).

## Contract

- **A bucket is `{key, limit}`, and a call names up to 10**: one per limit it is held to (60 a
  minute and 1000 a day; per address and per principal). A permit is taken from every bucket or
  from none, so a call one limit refuses spends nothing of the others.
- **The key is opaque.** The service never parses it: the caller builds it from whatever it limits
  by (a rule's id plus an IP address, a principal, a request field) and hashes what it would rather
  not store. Keys are global: prefix them with the rule and the limit, or two share a bucket.
- **The limit comes with each call** (`Limit{permits, period}`: 5 per hour). Nothing is registered
  or stored: a bucket is one timestamp, so a changed limit applies from the next call.
- **A refusal is a response** (`acquired = false`, `retry_delay` until every bucket has a permit,
  `exhausted_keys` in the request's order), never RESOURCE_EXHAUSTED: that code logs at WARN and
  trips error-rate alerts, and being over a limit is the answer asked for. The caller turns it into
  its own error (RESOURCE_EXHAUSTED with `google.rpc.RetryInfo`).
- A bucket holds `permits` and regains one every `period / permits`: a daily limit is a rolling
  day, never a reset at midnight. There is no separate burst.
- No HTTP binding and no resources: one custom method (AIP-136), called on the hot path.
- The request names no resource, so only a grant over `*` allows it (`lores/authentication/overview`).

## How it counts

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

## Hosting it

Core ships the service (`//go/ratelimit/ratelimit_service:manifest`), its migrations
(`//go/ratelimit/migrations`, database and schema `ratelimit`) and a test-only binary for the sat
(`//go/test/ratelimit/ratelimit_service/sat`). A host adds the service to a gRPC server of its
binary, runs the migrations, sets `RATELIMIT_POSTGRES_*`, and, with the authentication
interceptor, declares a `rate-limit-service` service account. The service depends on Postgres
alone, so anything may depend on it without a cycle.

## Left out on purpose

A cost per call (weighted permits), a wait instead of a refusal, holding a bucket until a time a
vendor names, reading or resetting a bucket. Each fits the table as it is; none had a caller.
