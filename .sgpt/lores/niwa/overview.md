---
title: niwa — tidy, lint and codegen
description: How `plz tidy`, `plz lint` and `plz codegen` work in core and its importers through tools/niwa — the pipeline and its tasks, niwa.yaml, what niwa sees (git's view), the copy label contract, the codegen label, the generated rules niwa knows, `# keep`, the failure rules, and the api-linter (AIP lint) task with its defaults, repository config and baseline.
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
| `plz lint` | `buf format` → `codegen` → `copy` → (`build files` ∥ `gofmt` ∥ `buf lint` ∥ `api lint`), alongside niwa.yaml's lint commands |
| `plz tidy` | lint, with `go mod tidy` → `go modules` after `copy` |
| `plz codegen` | `codegen` → `copy` |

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
- `lint.commands`: name → shell command, run alongside the lint (e.g. biome).
- `lint.api_linter`: turns the `api lint` task on (`{}` alone does): `config`, the repository's api-linter
  config; `exclude`, files and directories never compiled (fixtures redeclaring real symbols).

## api lint (Google's api-linter)
The api-linter runs as a library inside niwa (no binary), over the changed protos (all in CI), importing
from the repository and `plz-out/gen/third_party/proto`. One line per problem: `file:line:col: message (rule)`.
- **Configs apply in order, the last match winning:** niwa's defaults (`tools/niwa/apilint/defaults.yaml`:
  the rules core's protobuf style guide departs from, e.g. requiredness by `buf.validate`, not
  `field_behavior`), then the repository's file, which may re-enable any of them (`enabled_rules`).
  A rule named in the defaults must exist (`TestDefaultConfig`): an api-linter bump renaming one fails there.
- **A deliberate departure on one element:** `(-- api-linter: <rule>=disabled --)` in its leading comment.
- **Adopting it with existing findings: a per-file baseline** at the end of the repository's config, one
  `included_paths: [file]` entry per file with the rules it broke. A file not listed lints whole; fixing a
  file's rule drops its line. Generate it from `CI=1 plz lint`'s output (`file:line:col: … (rule)`), grouped
  by file. Core's own `api-linter.yaml` is the example.
- **All files compile as one**, sharing one symbol table: a fixture redeclaring a real symbol fails the task
  (`already defined at …`) until listed in `exclude`.
- The rules need `google/api/field_info.proto` among the third-party protos `google.golang.org/genproto/googleapis/api/annotations`
  maps to; an importer compiling its own copy needs it too.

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
  take `:gofmt` (~3MB); tidy also carries `:go_version` (the toolchain's `GOVERSION`) and reuses
  `go` on `PATH` when its `GOVERSION` matches (with `GOTOOLCHAIN=local`), only building and
  downloading `plugin.go.gotool` via `plz build --download` when the host lacks that version. A new
  task needing `go` belongs to tidy, or gives its command `go = True`.
- **Outside CI, `buf format`, `gofmt` and `buf lint` take only the files changed since the
  merge-base with origin/master** (untracked included): CI (`$CI` set) runs them over every file,
  so master stays clean. Without an origin/master they take every file too.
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
