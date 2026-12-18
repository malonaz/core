---
title: niwa — tidy, lint and codegen
description: How `plz tidy`, `plz lint` and `plz codegen` work in core and its importers through tools/niwa — the pipeline and its tasks, niwa.yaml, what niwa sees (git's view), the copy label contract, the codegen label, the generated rules niwa knows, `# keep`, and the failure rules.
labels:
    lang: go
    repo: core
    topic: build, tooling
---

# niwa

`tools/niwa` keeps a repository's derived files in step: the third-party Go rules, the srcs and deps
of every Go rule, the committed copies of generated code, and the formatting of Go and protos. Core
and every importer run the same binary (importers alias `run ///core//tools/niwa:{tidy,lint,codegen}`).

| Command | Tasks |
|---|---|
| `plz lint` | `buf format` → `codegen` → `copy` → (`build files` ∥ `gofmt` ∥ `buf lint` ∥ `api-linter` ∥ advisory `buf breaking` ∥ `go lint`), alongside niwa.yaml's lint commands |
| `plz tidy` | lint, with `go mod tidy` → `go modules` after `copy` |
| `plz codegen` | `codegen` → `copy` |
| `///core//tools/niwa:breaking` | `buf breaking` (`WIRE_JSON`) against the merge-base descriptor image |

Codegen builds the formatted protos, and buf lint resolves imports from its outputs. Tidy resolves modules after the copy so committed generated code (onyx mains importing a new core
package after a bump) counts in one run. The flip side: after bumping the module of a plugin the
repository builds itself, codegen ran with the old one; lint once more. Each task prints one line as
it finishes. A failure stops its own sequence, never independent tasks.

## niwa.yaml (repo root)
Only what niwa cannot derive:
- `go.third_party` (default `third_party/go`): where `go modules` writes one `go_module` per imported
  third-party package. Generated: never edit it by hand.
- `go.remap`: import prefixes rewritten before resolving, for generated code imported from its
  committed copy (`…/genproto` → where it is built).
- `go.imports`: import paths no go.mod module builds (protos compiled under `third_party/proto`).
- `go.patches`: module path → patch targets.
- `codegen.uncommitted`: when `true`, generated copies are gitignored rather than committed. `plz lint`
  builds only what lint reads (proto `#srcs` and first-party generated Go) without copying into the
  tree and reads generated Go directly from `plz-out/gen`; `plz codegen` and `plz tidy` still
  materialize copies on demand (with `plz tidy` feeding the copied `.go` files to `go modules`).
- `lint.commands`: name → shell command, run alongside the lint (e.g. biome).
- `lint.go`: enables `go lint` (`go vet`, `staticcheck` `SA*` + `U1000`, and convention analyzers `corelibs`, `uuidns`, `rnconcat`, `ctxdetach`) on changed packages locally, changed packages plus all transitive reverse-importers on PR/`merge_group` CI runs (falling back to full-repo on `master` pushes or when `go.mod`, `niwa.yaml`, `plugins/`, `.plzconfig*`, or `tools/niwa/golint/` change), resolving `gengo/`-remapped directories and stubbing missing `//go:embed` targets in memory via `packages.Config.Overlay`. Accepts `baseline` (YAML per-file/check count ratchet), `exclude` (skipped paths), and `disable` (disabled check names/globs). Individual exceptions use `//lint:ignore <check> <reason>`.

## Rules worth knowing
- **niwa only sees what git would track** (`git ls-files`, ignored files excluded): `.gitignore` is
  the one ignore list. `go mod tidy` walks the tree itself (keep big untracked trees out with
  go.mod's `ignore` directive, e.g. `ignore node_modules`); `go modules` walks git-tracked Go files
  and third-party modules in a single pass across all four target platforms.
- **The import index is the third-party BUILD file itself** (+ `go.imports`); there is no handoff
  file. A tidy is never needed before a lint.
- **`codegen` builds every target labelled `codegen`, hidden ones included, in one plz build**, and
  `build files` reads generated Go from plz-out/gen. Anything lint needs materialised (e.g. third-party
  `.proto` files buf resolves imports from, on remote-build runners) is labelled `codegen` too.
  That build passes `--download`, so remote execution materialises them even where builds default
  to `--nodownload` (agent workspaces).
- **Copies follow `copy_generated_code:{strip_prefix}:{dest_dir}` labels.** A declared output belongs
  to its own target; outputs of output-dir-only targets to the nearest such target above them. Only
  changed files are written; stale files, BUILD.plz files and empty dirs under each dest are deleted.
  `build files` reads a copied generator's Go from its copy, which the copy step just synced.
- **A failed codegen build touches no copy.** An unparseable Go file or an import no target builds
  fails `build files` (its package is left unwritten); nothing is dropped silently.
- **Generated-Go rule kinds are known natively** in `tools/niwa/buildfile/generated.go`
  (`onyx_main_src`, `onyx_service_src`, `onyx_manifest`, `go_protoc_gen_core`). A new
  build def generating Go sources is added there.
- **None of the commands eagerly download the Go toolchain** (~400MB). Lint, codegen and tidy all
  take `:gofmt` (~3MB); lint and tidy carry `:go_version` (the toolchain's `GOVERSION`) and reuse
  `go` on `PATH` when its `GOVERSION` matches (with `GOTOOLCHAIN=local`), only building and
  downloading `plugin.go.gotool` via `plz build --download` when the host lacks that version (and
  lint resolves `go` only when `lint.go` is configured).
- **Outside CI, `buf format`, `gofmt`, `buf lint`, `api-linter` and `go lint` take only the files changed since the
  merge-base with origin/master** (untracked included; editing `api-linter.yaml` lints all protos): CI (`$CI` set) runs them over every file,
  so master stays clean. Without an origin/master they take every file too. `api-linter` starts from core's embedded `tools/niwa/format/api-linter.yaml` and appends `<repo>/api-linter.yaml` when present. `plz lint` also runs `buf breaking` (`WIRE_JSON`) in advisory mode against `origin/master` (scoped to modified `.proto` files unless one was deleted or renamed).
- **`--changed-codegen` (`NIWA_CHANGED_CODEGEN`) builds only the codegen targets changed since the
  merge-base**, plus those copied nowhere, which lint reads from plz-out. The changed files go to
  `plz query changes --inexact` (exact mode checks the merge-base out in the working tree, and fails
  on a dirty one); an edited BUILD file adds its package's targets and their `revdeps`. The committed
  copies stand in for the rest: `build files` reads generated Go through its copy, and copy deletes
  stale files only after a full build. CI, no origin/master, a deleted or renamed file, or a change to
  `.plzconfig*`, build definitions or `plugins/` builds everything. For agent workspaces: plz-out/gen
  keeps the rest stale, which IDEs read.
- **`# keep`** on a deps entry keeps it as written; before a rule, leaves that rule untouched.
- `third_party/go/dummy/dummy.go` imports modules only BUILD rules use (protoc plugins), so
  `go mod tidy` keeps them in go.mod.

## Subrepo consumption & host third-party redirects (`///core`)
Importers (like `onikisu`) consume `core` Go and proto packages directly from `///core` instead of
`go_mod_download` + `go_module`:
- **`go.host_redirect_config`** (set to `CORE.THIRD_PARTY_GO` in `core/niwa.yaml`): wraps
  `core/third_party/go/BUILD.plz` in `if CONFIG.CORE.THIRD_PARTY_GO:` so importers setting
  `ThirdPartyGo = third_party/go` and `ThirdPartyProto = third_party/proto` under `[Plugin "core"]`
  redirect `///core//third_party/{go,proto}` back to the host repo's targets (zero duplicate Go
  archives). **`go.host_redirect_exclude_dirs`** (set to `[tools, cmd]` in `core/niwa.yaml`) keeps
  third-party targets used exclusively by subrepo tools/binaries built inside `///core` instead of
  redirecting them, so host repos never need `dummy.go` imports or bootstrap steps when a core tool
  adds a dependency.
- **`go.subrepo_modules`** (set to `github.com/malonaz/core: core` in the importer's `niwa.yaml`):
  skips emitting `go_mod_download`/`go_module` for that module and resolves imports directly to
  `///core//...` (after `go.remap`).
- **Visibility**: non-internal `core/go/` packages must keep `visibility = ["PUBLIC"]` so importers
  can depend on `///core//go/...` across the subrepo boundary.
- **Testing `core` changes locally in an importer**: point the importer's `///core` at your local
  `core` checkout via `.plzconfig.local` (`[buildconfig]\ncore-local-path = /workspace/core`, or
  `-o buildconfig.core-local-path:/path/to/core`) — no GitHub push needed while iterating.
