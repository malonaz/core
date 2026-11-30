---
title: tools/deploy — EKS deploys from a DeployConfig
description: How tools/deploy detects changes, pushes images, applies EKS clusters with images pinned by digest and records deployed tags, from a repository's malonaz.deploy.v1.DeployConfig; its commands, the tags it reads and moves, and how it pins manifests without kustomize.
labels:
    lang: go, protobuf
    repo: core
    topic: deploy, k8s, ci
---

# tools/deploy

One binary for a repository's EKS deploys, driven by a YAML
`malonaz.deploy.v1.DeployConfig` (`malonaz/deploy/v1/config.proto`). The
config is loaded like an onyx manifest (`tools/onyx/manifest.Load`: strict
protojson, then protovalidate), then `tools/deploy/config.Validate` checks
the cross references (unique names, a service's cluster and environments
exist, regexes compile, one environment per branch per cluster).

`deploy_config()` (`//build_defs:deploy`) runs `deploy validate` at build
time, so an invalid config fails `plz build`.

## Model

```
DeployConfig
 ├─ clusters: name, environments{env: eks_cluster, branch}, applysets[], rollouts[], change
 ├─ services: name, cluster, environments[], image, workloads[], sentry_project, env_pins[], change
 └─ units:    name, tags{branch: tag}, change     (deployed elsewhere: change detection only)
```

Rendering stays in plz: an applyset's `manifests` label (`{env}` replaced)
is built and read; the tool only pins, applies, waits and records.

## Tags

| Tag | Moved by | Meaning |
| --- | --- | --- |
| `<service>-<sha>` (image tag) | `deploy image` | the service's image built at `sha` |
| `<service>/deployed/<env>` | `deploy record` | commit the service runs in `env` |
| `<cluster>-eks/deployed/<env>` | `deploy record` | commit the cluster was last applied at |

Tags move only after a successful apply, so a failed apply leaves its
services changed for the next run.

## Commands

- `changes --branch B [--force a,b]`: each service, cluster and unit diffed
  against its own tag: `plz query changes --since <sha> --level=-1` once per
  distinct sha matched against `change.targets`, `git diff` over
  `change.paths`. No tag: changed. Writes `<unit>`, `<cluster>_services`,
  `<cluster>_eks` and `matrix` to `$GITHUB_OUTPUT`.
- `image --service S --sha SHA`: `plz run <image>_push`, then crane tags the
  `_fqn` as `<service>-<sha>`.
- `apply --cluster C --env E --sha SHA [--dry-run]`: each service's digest
  from ECR (`<service>-<sha>`, else its deployed tag's image), then each
  applyset in order with `kubectl apply --server-side --prune --applyset=`,
  creating the ApplySet parent (the `applyset_crd` kind) as kubectl
  requires, then waits for every service workload and the cluster's
  `rollouts`. `--dry-run` prints the pinned manifests and applies with
  `--dry-run=server`.
- `record`, `check-superseded`: move the tags; refuse to re-run a deploy a
  descendant commit already superseded.

## Pinning (`tools/deploy/pin`)

Equivalent to kustomize's `images` plus a strategic merge env patch, on
yaml.v3 nodes, with no kustomization written:

- every `containers`/`initContainers` entry, in any document, whose image
  name (tag and digest stripped) is a workload's name gets
  `<repository>@<digest>`: the convention is that a workload's image is
  named after it (onyx's default image);
- `SENTRY_RELEASE=<service>@<image sha>` on the workload's container of its
  name when the service has a `sentry_project`;
- `env_pins` set an env var to the pinned image, for a workload that starts
  pods of another service's image.

An image or env pin matching nothing is an error, not a silent no-op.

## Testing

Commands go through `runner.Runner`; tests fake plz, aws and kubectl and
run real git in a temporary repository. Goldens in `tools/deploy/testdata`
are rewritten with `UPDATE_GOLDEN=1` by running the compiled test binary
from the repository root (`go test -c`), as the tests read
`tools/deploy/testdata/...`.
