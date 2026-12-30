---
title: Onyx — what the generated main does
description: The runtime model of an onyx binary — one service instance per manifest, in-process gRPC dependencies (matched by full name) dialed through the server's own opts, servers started in dependency order behind Listen(), the authentication interceptor (its TokenService client for delegated calls) and the rate limit interceptor, what each health entry checks, shutdown order (processors and stop_before_servers services ahead of the servers), and the validations (cycles, collisions) that fail generation.
labels:
    lang: go
    repo: core
    topic: onyx, codegen, grpc
---

# The generated main

`tools/onyx --mode main` resolves a `MainManifest` into a graph
(`tools/onyx/binary/model.go`) and prints it (`generate.go`). Reading the
output of `plz build //cmd/library-service:main.go` is the fastest way to
see it; this lore is the rules behind it.

## Resolution

- **One instance per service manifest.** A manifest registered on several
  servers (onikisu's `ai-service` on the internal and external servers) is
  constructed and `Start`ed once, at the first server in start order that
  hosts it, and registered on each.
- **A gRPC dependency is in-process when a grpc server of the binary
  serves that gRPC service**, matched by its full name whatever label each
  side gives its proto. The first such server wins. In-process
  clients get no `{service}-grpc` flags: they dial
  `opts.{Server}GRPC.ClientOpts()`, i.e. the server's own socket or
  `localhost:port`, TLS mirrored. Only dependencies nobody in the binary
  serves are remote and get `grpc.ClientOpts` flags, or ones declared
  `remote: true`: a proxy serving a service and forwarding to another
  deployment of it. Every manifest declaring the client must agree.
- Connections are shared per endpoint string (two remote clients pointed at
  the same address share one `grpc.Connection`); same for postgres clients.
- Stores are distinct by `target`; a store declared over two databases is an
  error. Components (`service` dependencies) are distinct by `target` and
  must agree on `name`.

## Start order

Servers start in **dependency order**: a server after every server whose
services one of its own services, or its rate limit interceptor, dials
in-process. Manifest order is kept
otherwise. Within a server: construct + `Start()` its not-yet-started
services, build the server, then `Listen(ctx)` **synchronously**, then
`Serve` in a goroutine. A `stop_before_servers: true` service (a served
service whose own routines call other servers, such as `agent-service`) is
constructed with its first server so it can register, then `Start()`ed only
once every server has bound — matching its stop ahead of them.

That `Listen` is why a service's `Start()` may call an in-process
dependency: the dependency's server is already bound (connections queue in
the backlog until `Serve` accepts), not merely scheduled. Before onyx this
was a race that showed up as "connection refused" at startup.

It holds because `grpc.Connection.Connect` dials lazily (`grpc.NewClient`):
every connection is made at the top of main, before any server is bound, and
stays idle until its first call. An eager dial (`grpc.DialContext`) is refused
there and enters gRPC's reconnect backoff, which outgrows the client retry
(~3s) on a slow start: a `Start()` call then fails `Unavailable` (`dial unix
…: no such file`) even though the server is bound.

Two things are rejected at generation time because no order satisfies them:

- **Service cycle** — `a-service -> b-service -> a-service` via in-process
  `grpc_client`s. A service dialing itself is fine and ignored.
- **Server cycle** — services acyclic but hosted so that servers depend on
  each other (`A` hosts `a→b`, `B` hosts `b'→a'`). The error suggests
  co-hosting or re-splitting.

A service's `Start()` must not call *itself* over gRPC: its own server is
bound only after `Start()` returns (deadlock, not an error).

## Authentication

With `INTERCEPTOR_AUTHENTICATION` (`lores/authentication/overview`), the
main builds one `authentication.NewInterceptor(ctx, opts.Authentication)`
first, before any connection, and calls `Serve(service, its gRPC service
names...)` for every registration on a server listing it, all before any
server is bound: the interceptor reads that mapping unguarded. A server's
`google.longrunning.Operations` is served as the in-process scheduler
service's account, or with the scheduler remote, as the one service whose
own long-running methods the binary exposes (it created their jobs, so the
scheduler grants it `GetJob`/`WaitJob`). The interceptor maps Operations to one
account per binary, so with the scheduler remote, generation fails when the
long-running methods belong to several services or are proxied (a gateway):
none of those accounts created all the jobs. Then:

- each service's `Start` receives `As("{service}")` (nil without the
  interceptor): calls made on that context present a server token as the
  service itself;
- clients are dialed exactly as without it: identity rides each call's
  context (a handler's, or `As`'s) onto any `grpc.Connection`, in-process or
  remote, so nothing about a connection is generated for it. The
  grpc-gateway and the grpc-web proxy are the HTTP edge: their requests'
  contexts carry no identity, so they relay only the caller's bearer, cookie
  or API key;
- its TokenService client: when the binary serves `malonaz.authentication.v2.TokenService` or a service
  declares a `grpc_client` on it (that one, shared; else its own in-process client), the main hands it to
  `authenticationInterceptor.ExchangeThrough` once the connections exist, before any server is bound, for the
  calls made `OnBehalfOf` a subject. It orders no server: the interceptor runs on every server, the TokenService's
  own included, and calls it only when a delegated call is sent, so the first one must come once the servers are
  bound (a `stop_before_servers` service's routines, a handler). A binary with neither gets none, and delegated calls
  fail saying so;
- its RevocationService client, only when the binary serves `malonaz.authentication.revocation.revocation_service.v1.RevocationService`: the main names
  it (`RevokeThrough`, as the account of the service serving it) before any server is bound, and reads it
  (`WatchRevocations`) once all are, before `stop_before_servers` services start and the binary is ready; it waits
  a minute at most for the first read, then starts without. It orders no server;
- every gRPC server must list it (generation fails otherwise: an unlisted
  server would serve anyone yet receive server tokens), and runs
  `Unary()`/`Stream()` as its interceptors,
  so hooks, validation and the other POST interceptors still run after it
  (rewrite hooks, `WithHookRewrite`, before it), and health checks still skip it.

A `Start` calling an in-process dependency before its own server listens
presents the `As` token to an interceptor that is already built and served:
dependency order (above) binds the callee first.

## Rate limiting

With `INTERCEPTOR_RATE_LIMIT`, the main builds one
`ratelimit.NewInterceptor(opts.RateLimit, rateLimitServiceClient)` once the
connections exist, before any server is bound, and puts it only on the servers
listing it, at its place in their list. Its client is an ordinary gRPC client of
`malonaz.ratelimit.ratelimit_service.v1.RateLimitService`, a constant of the
generator as the service is core's: the first `grpc_client` on it a service
declares (shared), else its own, in-process through the serving server's opts or
remote under `rate-limit-service-grpc`. That in-process dial orders servers as a
service's does (cycles rejected, a server serving it and listing it fine). It
fails open, so the RateLimitService is in no health entry. Like services, it
logs to `logging.Init`'s default logger. `rateLimitInterceptor` and
`opts.RateLimit`, like authentication's, are claimed against collisions.

## Health

`healthServer` (`/health`, the `health` flags) aggregates one entry per
server name. Each entry is:

| Server | Entry checks |
|---|---|
| grpc | the server's gRPC health, one service per registration: that service's postgres `Ping`s, **not** the gRPC services it dials (their health would cascade to every caller) |
| http | same, keyed by service name |
| processor | the service's own `HealthCheck` |
| grpc_web_proxy | the proxy's backend check |

## Shutdown

The first signal, or a server's `Serve` failing, runs the graceful chain:

1. the health server shuts down;
2. **processors and `stop_before_servers` services stop, all together**
   (`lifecycle.CloseAll`), ahead of every server whatever their declaration
   order: a server's graceful stop can wait on long-lived streams, and their
   work still needs the servers. A processor's stop is its own drain (the
   scheduler dispatcher stops claiming, gives in-flight jobs `drain-timeout`,
   releases the rest). A served service opts in with `stop_before_servers:
   true` when its stop releases work calling other servers or ends streams
   that would hold their graceful stop (the AgentService: stop claiming turns,
   grace in-flight tool calls, release leases, end `StreamAgent` streams).
   It stays registered while the servers drain, so its handlers must answer
   calls arriving after its stop (e.g. `UNAVAILABLE`);
3. servers in **reverse start order**: gRPC servers, gateways, http servers,
   proxies, each bounded by its `graceful-stop-timeout`.

`defer`s then close the other services (each up to every server's
`graceful-stop-timeout` later), NATS, postgres and gRPC connections; an
early-stopped service's stop is a `sync.OnceFunc`, deferred too for a failed
start.
A second signal forces the `Stop` chain.

The whole chain must fit the orchestrator's stop timeout (ECS `stopTimeout`),
so closes that each wait on a drain must not run one by one: a service closing
many NATS processors (each waits out its fetch, ~1s) uses `lifecycle.CloseAll`
too.

Binaries list their deps by hand: when the generated main starts importing a
new core package, every binary whose main uses it needs the dep, or it fails
to compile.

## Reading the output

Identifiers are derived, so you can predict them: service `twilio-service`
→ `twilioService`, `opts.TwilioService`; its gRPC client → `twilioServiceClient`,
`twilioServiceHealthCheck`; store `twilio` → `twilioStore`,
`twilioPsqlClient`; server `onikisu-external` → `onikisuExternalGRPCServer`,
`onikisuExternalGRPCGateway`, `opts.OnikisuExternalGRPC`. Collisions
between any two of these fail generation naming both owners.

A grpc server whose registered protos have methods returning
`google.longrunning.Operation` also gets one
`longrunningpb.RegisterOperationsServer` (AIP-151), scoped to those methods —
a gateway method's `proxy` target stands in for it — reading jobs through the
binary's scheduler `grpc_client` (the one the long-running service declares);
none, or two different ones, fails generation (`lores/scheduler/longrunning`).
