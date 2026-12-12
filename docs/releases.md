# Releases

One version covers the workspace, the container images and the chart: chart `version` and `appVersion` equal the Cargo workspace version, and the git tag is `v<version>`. [release-please](https://github.com/googleapis/release-please) bumps all of them together from Conventional Commit messages; CI fails when they disagree (`.github/scripts/check-versions.sh`). Releases publish multi-arch images (linux/amd64 and linux/arm64) and the chart:

| Artifact | Location |
|---|---|
| Operator | `ghcr.io/kindlingai/kindling-operator:<version>` |
| Node agent | `ghcr.io/kindlingai/kindling-node-agent:<version>`, built on the Tessera image so `tesserax` and the GPU libraries are present |
| Gateway (0.2.0 and later) | `ghcr.io/kindlingai/kindling-gateway:<version>` |
| Chart | `oci://ghcr.io/kindlingai/charts/kindling-operator`, version `<version>` |

## Stages

The operator ships in two releases, because the gateway depends on a portal protocol that does not exist when the infrastructure half is ready.

| | 0.1.0 | 0.2.0 |
|---|---|---|
| Operator, node agent, chart | yes | yes |
| Node classes, model-loader, NAS seed store, mentat | yes | yes |
| `KindlingWeights`, `KindlingModel` with `Manual` placement, multi-box ranks | yes | yes |
| Offline mode | yes | yes |
| Gateway (`kindling-gateway` image, Deployment, Service) | no | yes |
| Portal link, sync, `Auto` placement, failover re-placement, usage, API keys | no | yes |
| Encoder donate and contributions | no | after the portal protocol, as a minor release |

What that means in 0.1.0:

- `cluster.portal` is accepted by the schema but the operator never contacts a portal: `status.mode` is `Offline` and the condition `PortalLinked` is `False`. Do not set it yet.
- `gateway.*` and `encoder.*` values are accepted and unused. The chart already contains the gateway's ServiceAccount, RBAC and NetworkPolicy; they are inert until the gateway exists. The usage endpoint that policy protects is part of 0.2.0.
- `placement.mode: Auto` is rejected on hand-written models (`placement_requires_portal`).

Upgrading 0.1.0 to 0.2.0 is a `helm upgrade`; nothing in a 0.1.0 install has to change. API version stays `v1alpha1`; while the major version is 0, a minor release may change CRD fields, and release notes say so.

## Versions the operator pins

| Component | Default | Notes |
|---|---|---|
| model-loader | `0.3.0` | Needs `--seed-store`, per-pass availability refresh and catalog hot reload, all in 0.3.0. |
| mentatd | `0.29.0` | |
| Tessera (engine) | `0.7.2` | Model pods are started with `--api-key-file`; an engine image set in `cluster.engine.image` or `KindlingModel.spec.image` must support that flag when `apiKeySecretRef` is used. |
| exlr8enc | `<commit>` from the portal | Encoder images ship in a later stage; the ROCm image is tagged `-rocm`. |
| `kindling` crate | `kindlingai/cli` revision in `Cargo.toml` | Development builds can pin a commit. Releases require a published tag. |

Change a pin deliberately, one box at a time for mentat (see the rollout rule in [install.md](install.md)).

## Verification before a release

CI runs `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`, `crdgen --check` (generated CRDs equal the committed chart templates), `helm lint --strict`, `helm template`, an image build of every shipped image on both architectures, and the kind end-to-end scripts (`hack/e2e/infra.sh test`, `hack/e2e/models.sh`) against a three-worker cluster with the fake engine.
