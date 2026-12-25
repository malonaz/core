---
title: TypeScript — core's TS package and protoc-gen-core-ts
description: Core's TS source package (ts/, `@malonaz/*`) and the TS codegen (tools/protoc-gen-core-ts) — the `GENERATE_TS_AIP`/`GENERATE_TS_STORE` switches and what each plugin writes beside the stubs, the defaultTransport generated clients call through, `ts_proto`, how a repo consumes both, the checks, and the traps.
labels:
    lang: typescript, protobuf
    repo: core
    topic: codegen, aip, frontend
---

# Core's TypeScript

Two parts, consumed together: a **TS source package** (`ts/`, imported as `@malonaz/*`) and a **protoc
plugin** (`tools/protoc-gen-core-ts`) whose output imports it. No npm package, no build step: consumers
compile the sources with their own toolchain.

## The package (`ts/`, `@malonaz/*`)

| Module | What |
|---|---|
| `@malonaz/aip/label`, `/annotation`, `/filter` | `Label<V>`, `LabelValueTrue/False`, `Annotation`, `TypedAnnotation<T>` (binary base64, Go's `aip.TypedAnnotation`), `escapeFilterValue` (AIP-160) |
| `@malonaz/aip/fieldmask`, `/search` | `applyFieldMask` (Go `pbfieldmask.Update` semantics), `hasSearchTerm` (Go `BuildPrefixTSQuery`'s tokens) |
| `@malonaz/store/*` | the store runtime the generated stores configure: `store` (`ResourceStore`), `collection`, `search`, `hooks`, `revalidation` (visibility sweeps, `appVisibility.native.ts` for React Native), `useRpc`, `live`, `useWhole`, `types` |
| `@malonaz/grpc/*` | `defaultTransport`, `errors` (ErrorInfo by domain, violations), `operations` (AIP-151 waits), `interceptors` (timeout, jwt, logging), `validate`, `formViolations` |
| `@malonaz/uuid`, `/decimal`, `/enums`, `/sleep` | v5 ids as Go's `uuid.NewV5`, google.type Decimal/Money ↔ decimal.js, enum names, a pause |

- **Deep imports only, no barrels.** Inside the package: relative within a directory, `@malonaz/...` across.
- **Peers resolve from the consumer's install** (`peerDependencies` in `ts/package.json`; react-native,
  protovalidate, decimal.js and uuid optional): a bundle never gets a second React or protobuf. Only what is
  generic goes here: nothing of an app's UI, policy or domain.
- **Proto stubs are `@proto/{proto path}_pb`** (protoc-gen-es output): the package and the generated code
  import them so, and consumers alias `@proto/*` to their stub tree (`ts_proto`, below).

### defaultTransport (`@malonaz/grpc/defaultTransport`)
Generated clients are created on `defaultTransport`, a `Transport` forwarding each call to the one
`setDefaultTransport(t)` set: generated code imports nothing of the app's, and loading a store never loads the
app's transport (no import cycle through it). An app sets its own once, where it builds it (each onikisu app's
`lib/transport`), before its first call. A call before that rejects with `no default transport: call
setDefaultTransport before the first call`; setting it again replaces it, on purpose (tests, fixtures).

## protoc-gen-core-ts

The TS twin of protoc-gen-core, wired the same way: `additional_context` switches on a proto library make
`js_proto_library` run it in the same protoc call as protoc-gen-es (`--core-ts_opt=target=ts,plugin=…`), so what
it writes sits beside the stubs and travels with them (`provides` js, `ts_proto`, `copy_generated_code`). One
plugin on `@bufbuild/protoplugin` (`createEcmaScriptPlugin`, its `GeneratedFile` import helpers, preambles and
Schema API), one generator per `plugin=` option; everything is derived from annotations and services, never from
lists. Stubs are imported relatively, as protoc-gen-es imports its own (well-known types through
`@bufbuild/protobuf/wkt`); core's TS as `@malonaz/*`.

| Switch | Plugin | Writes |
|---|---|---|
| `GENERATE_TS_AIP` (as `GENERATE_GO_AIP`) | `aip` | `{file}_aip.ts` beside `{file}_pb.ts`, as Go's `{file}_aip.pb.go` |
| `GENERATE_TS_STORE` (on a service's library, as `GENERATE_GO_GRPC`) | `store` | `{service}/{resource}_store.ts` and `_hooks.ts` beside the service's stubs |

- **`aip`**: per file, what it declares: for every resource (messages' `google.api.resource` and file-level
  `resource_definition`, as Go's; a type declared in several files of the package is named in the first) a
  `{Type}ResourceType`, a `{Type}UuidNamespace` (`malonaz.codegen.aip.v1.uuid_namespace`), a class per pattern
  (`{Type}ResourceName`; multi-pattern: prefixed with the ancestor collections, plus a union and
  `parse{Type}MultiPatternResourceName`) with ancestor accessors and child constructors across the package (a
  sibling file's classes imported from its `_aip` module; the modules of a package import each other, which only
  method bodies read; a reserved-word variable, `{case}`, takes a renamed parameter); `{Prefix}Labels`
  (`Label<V>` handles, `{Prefix}LabelValue{X}` types and `{Prefix}LabelValues` for value sets; dynamic keys have
  none) and `{Prefix}Annotations` (`TypedAnnotation` when `value_type` is set: bare = package-relative, else a
  top-level message of the compilation unit, else an error, as Go). `{Prefix}` is the package's last
  non-version segment in PascalCase (`app.kenji.v1` → `Kenji`, `payment.stripe_service.v1` → `StripeService`).
  Two labels or annotations named alike, or two patterns generating one class, are errors.
- **`store`**: for every resource a service of the library serves (it has `Get{Message}` returning it or
  `BatchGet{Plural}` answering its plural field), one module per resource under a directory named after the
  service, so a page loads the stores it reads and no others: `{resource}_store.ts` (a typed configuration of
  `ResourceStore`: Get/BatchGet/List, Create, Update, Delete (soft or hard), BatchDelete, Search (snippets or
  not), custom methods returning the resource, `Batch<Verb><Plural>` methods, query-joined fields compared by
  `sameJoins`) and `{resource}_hooks.ts` (resource-named hooks, importing their store beside them). The service is
  the source of truth: a method exists in the store only if the service declares it; a missing Get is a BatchGet
  of one, a missing BatchGet a Get per name. Each service gets its own stores: a resource two switched services
  serve has two caches. A resource whose plural is its singular (`spendLimitDefaults`) has no store: its names
  would collide. e.g. `@proto/malonaz/scheduler/scheduler_service/v1/scheduler_service/job_hooks`.

Each file starts with protoplugin's preamble (`@generated by protoc-gen-core-ts`, its source file).

Core's own libraries carry the switches where they hold handles or serve resources: `GENERATE_TS_AIP` on
`malonaz/{ai,ai/agent,ai/genui,scheduler,tracker,workspace,test/library}/v1`, `GENERATE_TS_STORE` on the ai,
agent, scheduler and tracker services and the test library's: a consumer compiling their stubs through core gets
their handles and stores with them, and switches only its own libraries.

### Build defs
- `GENERATE_TS_AIP` / `GENERATE_TS_STORE` (`build_defs/proto/js.build_defs`): the switches; the plugin is the
  `ProtocGenCoreTs` plugin config (default `//tools/protoc-gen-core-ts`).
- `ts_proto(name, deps)` (`//build_defs:ts`): the stubs of `deps` and all they import, generated modules
  included, under `proto/` by proto path, `third_party/proto/` stripped: what `@proto/*` points at.

### The plugin's build
`tools/protoc-gen-core-ts` is bundled once by esbuild (`--format=cjs`) into `main.cjs`, beside a copy of the
pinned node and the launcher protoc runs. Its own install (`package.json` + `pnpm-lock.yaml`) pins
protoplugin and protobuf to core's protoc-gen-es version; the stubs of the options it reads come from
`:proto`.

## Consuming it (onikisu is the reference)
1. Set `GENERATE_TS_AIP` on the proto libraries whose handles the apps read, `GENERATE_TS_STORE` on the services
   they call through stores; import them as `@proto/{pkg}/{file}_aip` and
   `@proto/{pkg}/{service}/{resource}_store` / `_hooks`.
2. Place `///core//ts` **under the directory whose `node_modules` holds the peers** (a filegroup there re-roots
   it: onikisu's `//app:malonaz` → `app/malonaz`), and alias `@malonaz/*` to it. Files left at `ts/` resolve no
   peers. The generated modules under `proto/` resolve them as the stubs do.
3. Call `setDefaultTransport` with the app's transport at startup.

## Checks (in core)
- `plz test //ts:typecheck //ts:test`: tsgo over every file (web and `.native`) and node:test (tsx) over every
  `__tests__`, against `ts/`'s pinned install; `:proto` collects every switched core library with what it
  generates, so the typecheck proves generated code against the runtime, and
  `{aip,store}/__tests__/generated.test.ts` run the test library's.
- `plz test //tools/protoc-gen-core-ts:typecheck`.

## Traps
- protoplugin imports typescript (its `transpile`, for js/dts targets): an ESM bundle fails on its dynamic
  `require("fs")`, hence `--format=cjs`.
- Vite's `tsconfigPaths` resolves only files its tsconfig includes: generated code outside `src` needs real
  aliases (`resolve.alias`) for every prefix it imports.
- A test clearing `require.cache` to reload module state must clear `@malonaz/*`'s files too.
