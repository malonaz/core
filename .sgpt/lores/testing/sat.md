---
title: Sats — the standard
description: 'System acceptance tests (sats) in core and its importers: the anatomy of a sat (TestMain is one sat.Main call), the BUILD data keys the harness reads, a test-only onyx binary (explicit ports), databases by namespace or set up by the SUT itself, NATS streams, mock servers vs fakes and how both are served, per-test mock scopes and parallel rules, in-process mocks for unit tests, naming, traps.'
labels:
    lang: go
    repo: core
    topic: testing
---

# Sats

A sat runs the real binaries (the SUTs) against a real postgres and NATS, with everything they call
but the sat does not compose replaced by mock servers, and drives them over gRPC. `go/sat` owns the
environment; a sat's own files hold only what is specific to it.

## Anatomy

```go
package sats_test // core: package sat, beside the service under go/test/{domain}/{x}_service/sat

const serverPort = 25322 // the manifest's

var (
	userServiceClient userservicepb.UserServiceClient
	satEnvironment    *sat.SAT                // only if tests read NatsStore or postgres
	collaborators     = grpcmock.New()       // every gRPC service called but not composed
	thirdParties      = httpmock.New()       // the HTTP APIs, or a {thing}fake's handler
)

func TestMain(m *testing.M) {
	config := &sat.Config{
		SUTS:         []sat.SUT{{Name: "server", Path: "user/sats/server"}}, // ready on :4040/readiness
		Databases:    []sat.Database{{Namespace: "user"}},           // dir defaults to user/migrations
		NatsStreams:  []*nats.Stream{paymentpb.GetPaymentStream().Get()}, // consumed, owned elsewhere
		NatsSubjects: []string{userpb.GetOrganizationStream().Get().Subject(">").Name()},
		GRPCMocks:    []sat.GRPCMock{{Server: collaborators, Clients: []string{"PLATFORM_SERVICE_GRPC"}}},
		HTTPServers:  []*sat.HTTPServer{{Handler: thirdParties, Variables: []string{"USER_PROCESSOR_HEARTH_BASE_URL"}}},
		EnvironmentVariables: map[string]string{"ONIKISU_INTERNAL_GRPC_DISABLE_TLS": "true"},
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		satEnvironment = s
		userServiceClient = userservicepb.NewUserServiceClient(s.MustConnect(serverPort))
		return nil
	})
}
```

- `sat.Main` is all of TestMain: data layout, start, `setup`, `m.Run`, checks, teardown in reverse, exit. A
  failed test prints its sliced server logs (capped at 32 KiB per failed test, preserving WARN/ERROR,
  `DebugInfo` stacks and panics); a failed setup, check or panic prints a 32 KiB filtered summary of `sat.log`.
  A test filter that matches 0 tests exits non-zero. SUTs default to `LOGGING_FORMAT=text` (greppable).
  Never write TestMain/run/cleanup-stack plumbing.
- Start order: mocks and HTTP stand-ins → NATS → streams → `NatsStore` → postgres + each database's init/migrate jobs →
  SUTs, started together (dependents become ready together), each ready once `/readiness` on its
  `HealthPort` (default 4040, onyx's) answers 200: the binary's own declaration that every server,
  service and health check is up, the same probe Kubernetes gates traffic on. The first SUT to fail
  stops the wait on the others. Each step registers its teardown; `s.AddCleanup` adds yours (in
  setup: torn down before the SUTs stop).
- Anything the config depends on (a directory, fixtures, an in-process gRPC server the SUTs discover at
  boot) is made in TestMain **before** `sat.Main`, from the test root (`go/test/scheduler`).
  HTTP stand-ins are not: register them (below).
- `s.MustConnect(port)` / `s.MustConnectSocket(path)`: core's client (validation, retry) on localhost or
  a unix socket, without TLS, closed on cleanup. Dialing is lazy, so it only fails on a malformed address.
  Need a raw client? Dial it and `AddCleanup`.
- `EnvironmentVariables` are the sat's own settings, applied last: they override anything derived.
- `s.AddCheck(func() error)` (in setup): a run-wide assertion, run after the tests (failed ones too)
  and before teardown; an error prints `sat: …` with the log tail and fails the run. E.g. the SUT
  reached a host nothing fakes. Never assert in a cleanup: it cannot fail the run.

## Databases
`sat.Database{Namespace, Directory}`: the harness runs `{ns}-init` and `{ns}-migrate` with the
`migrator` data before the SUTs start; `Directory` defaults to `{Namespace}/migrations`. A SUT that
creates and migrates its own databases at startup, as the deployed onikisu-server does, declares them
`SetUpBySUT: true`: the postgres server and the variables are there, the harness runs nothing, and the
sat proves the SUT's own setup from empty databases. The derived `POSTGRES_*` (superuser) and
`{NS}_POSTGRES_*` are what the migrator's `init` and `migrate` modes read, so the SUT needs nothing more.
The harness is the only API: `Main` and the `*SAT` setup receives (no `New`/`Start`/`Cleanup`).
`postgres_migrations`' generated migrations sat is one too.

## Defaults (never spelled out)
Postgres on localhost:5432 as postgres/postgres; NATS on 4222; mocks on ephemeral ports. Sats run in
please's sandbox, each in its own network namespace, so ports never clash between sats: no port
allocation, no per-sat postgres ports. `Nats` is implied by `NatsStreams`/`NatsSubjects`.

Derived variables: `POSTGRES_*` (superuser), `{NS}_POSTGRES_*` per database (database, user and password
= the namespace in snake case, `SSLMODE=disable`), `NATS_HOST/PORT`, and for each mock client namespace
`{X}_HOST`, `{X}_PORT`, `{X}_DISABLE_TLS=true`, each `HTTPServer` variable = its base URL.

## BUILD: the data keys
Please exports `DATA_{KEY}` for each key of a go_test's `data` dict; the harness reads:

| key | what | harness |
|---|---|---|
| `postgres` | `//third_party/misc/postgres` (`///core//…` in importers) | made absolute for core's test server |
| `migrator` | `//cmd/postgres-migrator` | runs every `Database`'s jobs |
| `app` | optional: ONE directory a genrule assembled | the SUTs run from it (chdir in, back at the end) |

Everything else (the binaries, migrations, configs) goes under any other key (core uses `sut`) and
lands at its repo path in the test root, where the SUTs run: `SUT.Path` and `Database.Directory` are
repo-relative. Use `app` only when the SUT needs a deployment layout (the full onikisu server); never
put several entries under `app` (`DATA_APP` would be a list). Keep `test_outputs = ["sat.log"]`.

A sat's binary is a `go_binary` beside it from `onyx_manifest(binary = "server")` (which generates
`:server_main.go`), or a `cmd/` binary. No wrapping build def: niwa manages `go_test`/`go_binary` srcs
and deps by rule kind, and would stop managing a macro's. A domain sat needs no layout genrule either:
`"sut": [":server", "//{domain}/migrations"]` lands both at their repo paths in the test root.

A test-only manifest composing several servers gives each an explicit `port`: every gRPC server
defaults to 9090, and the generated k8s base refuses two servers on one port. Manifest ports are the
generated flags' defaults, so the sat sets no `{SERVER}_GRPC_PORT` variables; it names the same port
once more, as a constant, for `MustConnect`. Ports below Linux's ephemeral range
(32768+), which the sandbox's own outbound sockets take.

## Mocks vs fakes
- **Mock servers** (`go/grpc/mock_server`, `go/http/mock_server`) stand in for collaborators: register
  them in the Config. One gRPC mock may stand in for every service a sat does not compose.
- **Fakes**: stateful simulators of a third party (Stripe, PayEngine, a git upstream) live in importable
  `{thing}fake` packages, never in `_test.go` files, so every sat and unit test shares one. An HTTP fake
  is an `http.Handler`.
- Both are served the same way: `HTTPServers: []*sat.HTTPServer{{Handler: stripe, Variables:
  []string{"STRIPE_SERVICE_API_BASE_URL"}}}` (an `*httpmock.Server` from `httpmock.New()` is a handler
  too). The harness serves each before the SUTs and closes it after them. Keep the `*sat.HTTPServer` in
  a variable when the sat or a test needs its address: `URL()` returns it once served (setup onward),
  e.g. for a fake issuing presigned URLs to itself. `Variables` lists only what the SUTs read: never
  invent one to read back with `os.Getenv`, nor `httptest.NewServer` a stand-in by hand.
- `Variables` get the bare base URL. A setting built from a stand-in's address otherwise (a versioned
  path, a bare port) goes in `DerivedEnvironmentVariables`, a function evaluated once the stand-ins
  are served (applied last), reading `URL()` / `Port()`:

```go
graph := &sat.HTTPServer{Handler: satGraph}
config.DerivedEnvironmentVariables = func() map[string]string {
	return map[string]string{"META_SERVICE_GRAPH_BASE_URL": graph.URL() + "/v26.0"}
}
```
- Declare expectations through the typed recorder generated for the service (`go_protoc_gen_core(plugin
  = "mock")`, opt-in per service); without one, `mockserver.Handle(recorder.Unary(pb.X_Y_FullMethodName),
  func(ctx, *Req) (*Resp, error))` is typed too. Unary and server-streaming endpoints are served; client
  and bidi streams are not.

## Parallel rules
- Every test calls `t.Parallel()` and works in its own tenant (`organizations/{uuid}`), so tests share
  one environment without sharing data.
- Server-wide expectations (`server.Expect()`) are defaults every test shares: `AnyTimes()` stubs, set
  once in TestMain or in the mock's declaration. Never `Reset` or `AssertExpectations` a shared server.
- A test's own expectations go on a **scope**: `server.Scope(t, mockserver.Prefix(organization))` takes
  the requests carrying a string with that prefix (any field, any depth), tries its expectations before
  the defaults, records its own `Requests()`, and asserts them (cardinality, unexpected calls) at the
  test's cleanup. HTTP: `httpmock.Contains(id)` (path, query, headers, body). A matcher may also read
  `Request.Metadata`. One line:

```go
usermock.NewUserServiceMock(collaborators.Scope(t, grpcmock.Prefix(organization))).
	Expect().GetContact().Return(contact).Times(1)
```

  No `sync.Map`s keyed by organization in the sat: that is what a scope is.

## Unit tests
`grpcmock.New().Conn()` is a `grpc.ClientConnInterface` served in process by the same expectations (no
listener): `pb.NewXServiceClient(server.Conn())`, with `server.Scope(t, nil)` taking every request and
asserting at cleanup. Use it instead of hand-written `fake*ServiceClient` structs.

## Naming
`{domain}/sats` (package `sats_test`) in importers; core keeps `go/test/{domain}/{x}_service/sat`. The
harness file is `sat_test.go`; tests are grouped by resource or flow (`invoice_test.go`).

## Traps
- A SUT dies at boot if two replicas share a health or metrics port: give each its own flags, and name
  its `--health.port` again as `HealthPort`.
- Readiness needs no `--*.health.interval` flags: each health check runs at once on start and a
  failing one is retried from 50ms, doubling to the interval; the aggregate is recomputed per check.
- SUTs and the sat run with `GOGC=400` (a sat overrides it in `EnvironmentVariables`, the
  environment's `GOGC` the sat's own); the test postgres logs no statements, and `sat.log` is
  written through a buffer flushed every 250ms (and before a dying SUT's panic).
- Assert a validation failure by its rule id on the violations (`ValidationError.Violations[i].Proto.GetRuleId()`),
  never in the error text: protovalidate prints messages alone.
- Share core's `protovalidate.GlobalValidator`: a `protovalidate.New()` per server or connection
  compiles every message's rules again, which dominated a sat's CPU and an onikisu-server's memory.
- `NatsSubjects` are wire names (`stream.Subject(">").Name()`): dots in a proto stream name become
  underscores.
