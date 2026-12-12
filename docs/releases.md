# Releases

One version covers the workspace, the container images and the chart: chart `version` and `appVersion` equal the Cargo workspace version, and the git tag is `v<version>`. [release-please](https://github.com/googleapis/release-please) bumps all of them together from Conventional Commit messages; CI fails when they disagree (`.github/scripts/check-versions.sh`). Releases publish multi-arch images (linux/amd64 and linux/arm64) and the chart:

| Artifact | Location |
|---|---|
| Operator | `ghcr.io/kindlingai/kindling-operator:<version>` |
| Node agent | `ghcr.io/kindlingai/kindling-node-agent:<version>`, built on the Tessera image so `tesserax` and the GPU libraries are present |
| Gateway (0.2.0 and later) | `ghcr.io/kindlingai/kindling-gateway:<version>` |
| Chart | `oci://ghcr.io/kindlingai/charts/kindling-operator`, version `<version>` |

Before 1.0, `feat:` and `fix:` commits bump the patch version. Breaking changes (`feat!:` or a `BREAKING CHANGE:` footer) bump the minor version.

## Artifact Hub

Register the chart once in the [Artifact Hub control panel](https://artifacthub.io/control-panel/repositories) under the Kindling AI organization. Choose **Helm charts** and use `oci://ghcr.io/kindlingai/charts/kindling-operator` without a version. Artifact Hub indexes new releases from the public OCI tags. Publish a new chart version to update the listing rather than replacing an existing tag.

For [verified publisher status](https://artifacthub.io/docs/topics/repositories/#verified-publisher), copy the repository ID from its card. Run [Verify Artifact Hub publisher](https://github.com/kindlingai/kindling-operator/actions/workflows/artifacthub.yml) on `main` with that ID. The workflow publishes `artifacthub-repo.yml` to the separate `artifacthub.io` tag. Check the badge after the next indexing pass.

## Stages

| | 0.1.0 | 0.2.0 and later |
|---|---|---|
| Operator, node agent, chart | yes | yes |
| Node classes, model-loader, NAS seed store, mentat | yes | yes |
| `KindlingWeights`, `KindlingModel` with `Manual` placement, multi-box ranks | yes | yes |
| Offline mode | yes | yes |
| Gateway (`kindling-gateway` image, Deployment, Service) | no | yes |
| Portal link, sync, `Auto` placement, failover re-placement, usage, API keys | no | yes |
| Encoder donate and contributions | no | yes |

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
| Tessera (engine) | `0.7.2` | Uses the legacy `--api-key` flag. Newer and unversioned images must support `--api-key-file` when `apiKeySecretRef` is set. |
| exlr8enc | `<commit>` from the portal | The ROCm image uses the `-rocm` suffix. Private images require an image pull secret. |
| `kindling` crate | `kindlingai/cli` revision in `Cargo.toml` | Development builds can pin a commit. Releases require a published tag. |

Change a pin deliberately, one box at a time for mentat (see the rollout rule in [install.md](install.md)).

## Verification before a release

CI runs `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`, `crdgen --check` (generated CRDs equal the committed chart templates), `helm lint --strict`, `helm template`, an image build of every shipped image on both architectures, and the kind end-to-end scripts (`hack/e2e/infra.sh test`, `hack/e2e/models.sh`) against a three-worker cluster with the fake engine.
