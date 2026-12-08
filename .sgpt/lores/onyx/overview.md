---
title: Onyx — services and binaries from manifests
description: How a Go service and a Go binary are assembled from YAML manifests typed as malonaz/onyx/v1 protos — ServiceManifest and MainManifest, the dependency and server kinds, what tools/onyx generates for each, the build rules, the flag namespaces the generated code exposes, and the add-a-service / add-a-binary checklists.
labels:
    lang: go, protobuf
    repo: core
    topic: onyx, codegen
---

# Onyx

Onyx is how a Go service becomes a running process without hand-written
wiring. Two manifests, both YAML typed as `malonaz/onyx/v1` protos:

| Manifest | Describes | Generates |
|---|---|---|
| `ServiceManifest` | one Go service: its package, generated servers, constructor arguments | `service.tmpl.go` — the `Service` struct, `New(opts, deps...)`, `Start` |
| `MainManifest` | one binary: the servers it runs and the services on them | `main.go` — flags, connections, services, servers, health, shutdown; and its Kubernetes base (`--mode k8s`) |

`tools/onyx` is the generator (`--mode service|main|k8s`), `malonaz/onyx/v1`
the schema, `build_defs/codegen/onyx` the rules. The reference binary is
`cmd/library-service` over `go/test/library/library_service`; what the
generated main does at runtime is `lores/onyx/binary`.

## ServiceManifest

```yaml
name: library-service            # kebab-case; flag namespace + service account
target: //go/test/library/library_service
include_runtime: false           # true: generate empty Opts/runtime/start()
export_service_fields: false     # true: exported struct fields, for embedding
stop_before_servers: false       # true: stopped with the processors, ahead of the servers' graceful stops
codegens:
  - rpc:                         # a protoc-gen-core rpc server the Service embeds
      name: library-service
      store: library             # the postgres_db_client that backs it; omit for a resource-less service
      target: //gengo/test/library/library_service/rpc
      nats: true                 # needs a `nats` dependency
      longrunning: true          # runs Operations on the scheduler; needs a grpc_client on it
dependencies:                    # constructor arguments, in this order
  - nats: {}
  - postgres_db_client:
      name: library
      target: //gengo/test/library/store
      # database: library        # defaults to name; `{database}-postgres` flags
  - grpc_client:
      service: scheduler-service
      proto: //malonaz/scheduler/scheduler_service/v1
```

Dependency kinds (`Dependency.kind`, a `oneof` — one key per list entry):

| Kind | Constructor argument | Binary provides |
|---|---|---|
| `grpc_client {service, proto, name?, operations?, remote?}` | `{name}Client pb.{Service}Client` (name defaults to service; set it when one binary hosts two same-named services on different protos); with `operations: true`, also `{name}OperationsClient longrunningpb.OperationsClient` on the same connection — the Operations of the server serving it, for waiting on the service's long-running methods (which it must have); `remote: true` dials its flags even when the binary serves the service (a proxy) | a connection, in-process or remote (see below) |
| `postgres_db_client {name, database?, target}` | `{name}PostgresStore *store.Store` | `target.New(psqlClient)` over `{database}` |
| `postgres_client {name, database?}` | `{name}PostgresClient *postgres.Client` | the raw client of `{database}` |
| `nats {}` | `natsClient *nats.Client` | the one NATS client |
| `certs {}` | `certsOpts *certs.Opts` | its `certs` flags (`CERTS_CA_FILE`, …): the CA a service trusts when dialing servers it finds itself |
| `service {name, target}` | `{name}Service *target.Service` | a plain component built from `opts.{Name}Service`, shared by the binary |

The package must define `Opts`, `runtime`, `newRuntime(*Opts)` and
`(*Service).start(ctx) (func(), error)` unless `include_runtime: true`
generates empty ones. `stop_before_servers` is for a service whose stop must
run while the servers still serve — releasing work that calls them, ending
streams that would hold their graceful stop (`lores/onyx/binary`, Shutdown);
otherwise a service stops after every server. A `longrunning` codegen
without a `scheduler-service` client is a generation error.

## MainManifest

```yaml
name: onikisu
setup: true                      # the package defines setup(ctx) error, run first
servers:
  - name: twilio-service         # flag namespace `twilio-service-grpc`
    grpc:
      interceptors: [INTERCEPTOR_AUTHENTICATION]
      descriptor_set: descriptor_set.bin   # embedded, for reflection
      services:
        - service: twilio-service
          proto: //twilio/twilio_service/v1
          manifest: //twilio/twilio_service:manifest
          gateway: true          # also serve over grpc-gateway
  - name: kanshi
    http:
      services:
        - manifest: //app/kanshi/kanshi_service:manifest   # implements RegisterRoutes
  - name: onikisu-external-grpcweb
    grpc_web_proxy: {}
  - name: intent-processor
    processor:
      manifest: //intent/intent_processor:manifest
```

Server kinds: `grpc`, `http`, `grpc_web_proxy`, `processor` (a service with
no listener — started and health-checked). Interceptors are the
`Interceptor` enum, outermost first, each listed once.
`INTERCEPTOR_AUTHENTICATION` (go/authentication/v2,
`lores/authentication/overview`) authenticates, authorizes and carries every
call: a binary listing it lists it on every gRPC server (generation fails
otherwise). `INTERCEPTOR_RATE_LIMIT` (go/ratelimit) holds the configured
methods' calls to rate limits, on the servers listing it only (a host's
external gateway), after `INTERCEPTOR_AUTHENTICATION` in the same list, whose
session it reads (generation fails otherwise). v1's seven values are reserved. **Order
servers however you like: the generator starts them in
dependency order** (`lores/onyx/binary`).

Listener fields. The generated main bakes them into its flag defaults
(`flags.ParseWithDefaults`), so the binary binds the same thing locally and
in Kubernetes; env and flags still override them:

| Field | Meaning |
|---|---|
| `port` | TCP port; defaults to grpc 9090, http 8080, grpc_web_proxy 8443 |
| `grpc.gateway_port` | the gateway's port; defaults to 8080; needs a service with `gateway` |
| `internal` | reached only within the pod: a grpc server binds `/tmp/{name}.socket` with TLS off; nothing is exposed |
| `public` | each of its listeners gets an Ingress |

A processor takes none of them, and `internal` excludes `public`. What each
server binds is resolved once, by `manifest.Listeners`.

## Kubernetes

`onyx_k8s(name, manifest, image?)` writes the binary's base next to its
manifest: `serviceaccount.yaml`, `deployment.yaml`, `service.yaml`,
`networkpolicy.yaml`, `pdb.yaml` (`maxUnavailable: 1`), `externalsecret.yaml`
(only with `secrets`), `ingress.yaml` (only with a public server) and the `kustomization.yaml` listing them.
With `workload: WORKLOAD_DAEMON_SET` (a node agent; the default is `WORKLOAD_DEPLOYMENT`) it writes `daemonset.yaml`, the same pod template, instead of
`deployment.yaml`, and no `pdb.yaml`: a DaemonSet's pod goes with its node. Host access (privileged, hostPath
volumes, sidecars) is the overlay's. The objects
are `k8s.io/api` types (Kubernetes 1.37), written through their JSON form with the `status` and unset fields
(`creationTimestamp: null`, `{}`) dropped, keys sorted. Nothing in it is
environment specific:

- The Deployment sets `envFrom` its Secret (below) and, for onyx binaries,
  the `CERTS_*` env vars pointing at `/etc/certs`; the ports come from the
  binary's defaults.
  Probes hit the `health` container port (`:4040/liveness`, `/readiness`);
  Prometheus (`:13434`) is announced by `prometheus.io/*` annotations and a
  `metrics` port. It serves plain HTTP unless `PROMETHEUS_TLS=true`, then HTTPS with the
  `CERTS_*` key pair (a binary fails to start without it): opt-in, as every scraper must switch
  scheme with the pods, so an environment sets it beside a `prometheus.io/scheme: https` pod
  annotation its scraper reads.
- The pod is hardened: it runs as the images' `appuser` (uid 10001,
  `runAsNonRoot`), with `RuntimeDefault` seccomp, no privilege escalation, all
  capabilities dropped, a read-only root filesystem with an `emptyDir` on
  `/tmp` (sockets, temp files) and on each of the manifest's `writable_dirs`,
  and no service account token (IRSA and Pod Identity project their own).
- The manifest's `shutdown_seconds` is the termination grace period, and
  `startup_seconds` (default 300) the startup probe's budget, e.g. for
  setup's migrations.
- Listener ports in the ephemeral range (32768-60999) are reserved with the
  `net.ipv4.ip_local_reserved_ports` sysctl, so an outbound connection made
  before a server binds cannot take its port.
- The NetworkPolicy allows ingress from anywhere, only to the health,
  metrics and exposed listener ports. An overlay narrows `from` (the
  namespace and ingress controller for listeners, monitoring for metrics),
  adds a namespace default deny and restricts egress (DNS, databases, AWS).
- TLS between pods is `go/certs`: each onyx binary's pod mounts the
  namespace's `external-secrets`-synced `cluster-tls` Secret (`tls.crt`,
  `tls.key`, `ca.crt`) read-only at `/etc/certs` with `optional: true` (so
  pods still start in environments without the Secret while TLS is
  disabled), mode `0440` with `fsGroup: 10001` so only the appuser reads the
  key, and sets `CERTS_CA_FILE=/etc/certs/ca.crt`,
  `CERTS_SERVER_CERT_FILE=/etc/certs/tls.crt`, and
  `CERTS_SERVER_KEY_FILE=/etc/certs/tls.key`. These `env` values override any
  `CERTS_*` set through `envFrom` (the binary's Secret). External binaries get
  neither the mount nor the env vars. The shared namespace wildcard cert
  covers `localhost`, `*.{namespace}.svc`, and
  `*.{namespace}.svc.cluster.local`, and `go/certs` live-reloads
  rotated files without restarting the pod. Clients verify the server
  against the system roots and `CA_FILE`; caller identity is the
  authentication interceptor's (the server token), not mTLS.
- The Service has a port per non-internal listener, named by its flag
  namespace (`{server}-grpc`, `{server}-grpc-gateway`, ...); a grpc server's
  own port sets `appProtocol: grpc`.
- Each public listener gets an Ingress of that name with no host, routing
  to its Service port by number (an Ingress names a port only up to 15
  characters). It carries the AWS Load Balancer Controller's per-listener
  annotations, which other controllers ignore: `listen-ports` on HTTPS at the
  listener's port, and the target group's health check. A grpc listener is
  `backend-protocol-version: GRPC`, checked on its own port at
  `/grpc.health.v1.Health/Check` for code 0; another listener of an onyx
  binary at `/readiness` on 4040, of an external binary at its `http_health_path`.
- `resources` on the MainManifest (`requests`/`limits` of `cpu` and
  `memory`, Kubernetes quantities) become the container's resources.
- `image` is a `docker_image` rule whose fqn is templated in; without it the
  image is the binary's name.
- `secrets` on the MainManifest (`store`, `blobs`) become an
  `externalsecret.yaml`: an External Secrets Operator `ExternalSecret` named
  after the binary, extracting every key of each blob (a later blob wins) from
  the `SecretStore` `store` into a Secret of that name. The container always
  has `envFrom` that Secret, `optional: true` without `secrets`, so an overlay
  appends to `envFrom` (`/envFrom/-`) instead of replacing it. The
  environment's store sets the AWS `prefix` (e.g. `staging-`), keeping the
  base environment agnostic.

A binary onyx does not generate (e.g. a Python server) gets the same base
from an `ExternalManifest` (`malonaz/onyx/v1/external.proto`) through
`onyx_k8s_external(name, manifest = "external.yaml", image?)`: its `name`,
`command`, `listeners` (`name`, `port`, `grpc`, `public`,
`http_health_path`), and the MainManifest's `resources`, `shutdown_seconds`,
`startup_seconds` and `writable_dirs`. With no onyx health or Prometheus
servers, it is probed over grpc.health.v1 on its first gRPC listener, or else
over HTTP on its first listener with a health path; CEL requires one. Its
Service ports and Ingresses are `{binary}-{listener}`.

An environment's kustomize overlay adds the rest: image tag, replicas, env,
the IRSA annotation on the ServiceAccount, the Ingress class, and the
load balancer's settings (certificates, scheme, WAF, a public port other than
the listener's), namespace. Two listeners on one port (e.g. a gateway and an http
server both defaulting to 8080) fail k8s generation.

## Build rules

```python
subinclude("//build_defs/codegen/onyx:build_defs")   # ///core//... from other repos

onyx_manifest(
    name = "manifest",
    deps = ["//gengo/test/library/store", "//malonaz/scheduler/scheduler_service/v1"],
)
onyx_service_src(name = "service.tmpl.go", manifest = ":manifest")   # a binary: `binary`, below
```

`onyx_manifest` rewrites every label in `deps` that the manifest names to
`//label(files…)`, which is how the generator finds the manifests, protos
and packages behind a label. **Every label the manifest mentions must be
in `deps`**, or it reaches the generator unresolved and fails there. A main
manifest lists the service manifests and the proto libraries; a service
manifest lists its stores, rpc packages and client protos.

Generated files carry `labels = ["codegen", "go"]`; add
`copy_generated_code::` to mirror them into the source tree like onikisu
does.

A binary running one service is that service's `deployment`: a MainManifest
inside its `manifest.yaml`, whose servers default to that service (`http: {}`,
`processor: {}`, a grpc service with no `manifest`). `binary` on the
package's `onyx_manifest` declares the binary's generated main and what
deploys it. Only the `go_binary` stays in the BUILD file, so niwa manages
its deps: it knows the macro's hidden `:<binary>_main.go` generates that file
(none without `binary`), and reads its imports from `plz-out/gen`:

```yaml
# manifest.yaml
name: lender-mock-service
target: //financing/lender_mock
deployment:
  name: lender-mock
  servers:
    - name: lender-mock
      port: 45329
      http: {}
```

```python
onyx_manifest(name = "manifest", binary = "lender-mock")   # deploys :manifest's deployment
go_binary(name = "lender-mock", srcs = [":lender-mock_main.go"], deps = [...])
```

A binary composing several services has its own MainManifest instead:
`onyx_manifest(name = "manifest", binary = <name>, deps = [...])`, every
service manifest and proto library it names in `deps`. Onyx tells the two
kinds apart by strict decoding: neither has the other's fields.

Without `binary`, `onyx_manifest` is only the manifest. With it, it also
makes `:<name>_main.go` (left in plz-out), `:<name>_k8s` (`onyx_k8s`),
`:<name>_image` (a `crane_image` of the binary in `/app`, `cmd ./<name>`,
uid 10001 as the Deployment runs) and `:<name>_local`
(`plz run :<name> -- <args>`), the last two only for a binary that is not
`test_only`. niwa resolves the go_binary's deps from the generated main.
The image and local run
default from the core plugin's config, set once per repo:

| `OnyxBaseImage` | distroless static, linux/amd64 | `base_image` |
| `OnyxRepo` | none | `repo` |
| `OnyxImage` | the binary's name | `image` |
| `OnyxLocalArgs` (repeatable) | none | `local_args`, appended |

A binary with hand-written files (`init.go`) keeps its own `cmd/<name>`
package and MainManifest.

## Flags the generated main exposes

Every namespace is also an env prefix (`twilio-service-grpc` →
`TWILIO_SERVICE_GRPC_*`):

| Namespace | Type | For |
|---|---|---|
| `logging`, `health`, `prometheus`, `certs`, `sentry` | core opts | always |
| `authentication` | `go/authentication/v2` `Opts` | when a grpc server lists `INTERCEPTOR_AUTHENTICATION` |
| `rate-limit` | `go/ratelimit` `Opts` | when a grpc server lists `INTERCEPTOR_RATE_LIMIT` |
| `{database}-postgres` | `postgres.Opts` | each database |
| `nats` | `nats.Opts` | when any service depends on nats |
| `{service}-grpc` | `grpc.ClientOpts` | **only** gRPC dependencies not served by this binary, the rate limit interceptor's included (`rate-limit-service-grpc`) |
| `{server}-grpc`, `{server}-grpc-gateway` | `grpc.ServerOpts`, `grpc.GatewayOpts` | each grpc server (+ gateway if any service has `gateway: true`) |
| `{server}-http`, `{server}-grpcwebproxy` | `http.Opts`, `grpcwebproxy.Opts` | each http / proxy server |
| `{name}-service` | component `Opts` | each `service` dependency |
| `{service}` | service `Opts` | each service |

Every main calls `go/sentry`'s `Init` once logging is set up: with
`SENTRY_DSN` set, ERROR logs are also reported to Sentry, frames under the
repo's go import path in-app. The `sentry` flags name the repo's caller
attributes and organization/user patterns, which tag each event; without a
DSN it does nothing.

A gRPC server named after the one service it serves (`name: twilio-service`
serving `twilio-service`) therefore gets exactly one set of flags,
`twilio-service-grpc`, that both binds the listener and is what in-process
clients dial. Name servers after their service when they serve one.

## Checklists

**New service**: package with `Opts`/`runtime`/`start` (or
`include_runtime`) → `manifest.yaml` → `onyx_manifest` + `onyx_service_src`
in BUILD, `:service.tmpl.go` in the `go_library` srcs → add it to a binary.

**New binary**: of one service, a `deployment` in its `manifest.yaml` →
`binary = <name>` on its `onyx_manifest`; of several, a MainManifest →
`onyx_manifest(name = "manifest", binary, deps)` (every service manifest
and proto library named).
Then a `go_binary` with `:<name>_main.go` and, when `setup: true`, a
`setup(ctx) error` in the package → deps on every package the generated file
imports (niwa adds them).

## Traps

- Unknown YAML keys are errors (strict protojson), as are `type:` style
  discriminators from the pre-onyx manifests: each dependency, codegen and
  server is a single-key map naming its kind.
- Empty kinds are written `nats: {}`, `grpc_web_proxy: {}` — YAML has no
  block form for them.
- `Dependency.service` is a plain component, not a gRPC service; gRPC
  dependencies are `grpc_client`.
- A label in a manifest that is not in the rule's `deps` is not rewritten
  and the generator fails with `non-canonical label` / `names no files`.
- Two manifests with the same `name` in one binary, a dependency cycle
  between services, or two generated identifiers colliding (e.g. a server
  named like a remote client) fail the build with the offending names.
