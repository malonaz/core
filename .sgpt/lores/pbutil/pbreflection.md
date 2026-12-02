---
title: pbreflection and pbcobra — AIP schemas over descriptors
description: How go/pbutil/pbreflection interprets services along AIP (NewSchema over a registry vs ResolveSchema over gRPC reflection), comments from WithSourceInfo, what is lazy and what Validate makes eager, and how pbcobra builds CLI commands on demand.
labels:
    lang: go
    repo: core
    topic: reflection, cli, ai tools
---

# pbreflection

A `Schema` interprets services' descriptors along AIP: comments (with the filtering, ordering,
pagination, update and parent-format docs appended), standard method types (a gateway method takes
its proxy's), resource descriptors and parent formats. Its consumers: AI tool descriptions
(`go/ai/tool`, the ai engine, agent_service) and CLIs (`pbcobra`).

## Two ways to build one

| | `NewSchema(files, serviceNames, opts...)` | `ResolveSchema(ctx, reflectionClient, opts...)` |
|---|---|---|
| When | the binary links the protos (pass `protoregistry.GlobalFiles`) or holds a descriptor set | the services live in another server, reached over gRPC reflection |
| Descriptors | the registry passed in: nothing parsed | fetched over reflection, then built |
| Comments | only if the registry has source info: Go-linked descriptors have none (`protoc-gen-go` strips it), so pass `WithSourceInfo(descriptorSetBytes)` | the server's descriptor set |
| Errors | lazy: bad AIP metadata surfaces when that method is described | `Validate()` runs up front: a server fails at startup |
| Caching | build it once | `WithMemCache(key, ttl)`; a process resolving on every start (a CLI like sgpt) uses `WithDiskCache(key, dir, ttl)` |

- Everything is worked out on first use and memoized; a Schema is safe for concurrent use. Call
  `Validate()` yourself after `NewSchema` when bad metadata should fail at startup (the ai engine
  does, over its local descriptor sets).
- `WithSourceInfo` only indexes the set by file name; a file's `SourceCodeInfo` is parsed the first
  time one of its comments is read, and a descriptor's comment is looked up by its source path.
- `ResolveSchema` exists for remote servers: never stand up an in-process reflection server over
  descriptors you already hold (it serializes and rebuilds them twice); use `NewSchema`.
- The gateway plugin requires a gateway to import the proto of every method it `proxy`s, so
  `GetStandardMethodType` errors when a proxy target is missing.

# pbcobra

`(*CommandBuilder).AddCommands(root, args)` adds a command per service and method with only its name
and summary, and completes (flags, long help, response doc) only the method `args` resolve to, also
behind `help` and `__complete`. A response doc expands a recursive message once per branch. Client and
bidi methods send the one request built from flags, close the send side and print every response.
Parent flags default to the parent's wildcard format when it accepts exactly one
(`Schema.ParentFormats`).

# Traps

- A file reached only through an `Any` or a `child_type` must be linked (a blank import) to be in
  `GlobalFiles`; onikisu's `//cli:test` checks every request's resource references resolve.
- `pbfieldmask.FromPaths` copies the paths it is given: option slices belong to shared descriptors.
