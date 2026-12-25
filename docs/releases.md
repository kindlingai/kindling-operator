# Releases

One version covers the workspace, the container images and the chart: chart `version` and `appVersion` equal the Cargo workspace version, and the git tag is `v<version>`. [release-please](https://github.com/googleapis/release-please) bumps all of them together from Conventional Commit messages; CI fails when they disagree (`.github/scripts/check-versions.sh`). Releases publish multi-arch images (linux/amd64 and linux/arm64) and the chart. The locations below are the stable ones:

| Artifact | Location |
|---|---|
| Operator | `ghcr.io/kindlingai/kindling-operator:<version>` |
| Node agent | `ghcr.io/kindlingai/kindling-node-agent:<version>`, built on the Tessera image so `tesserax` and the GPU libraries are present |
| Gateway (0.2.0 and later) | `ghcr.io/kindlingai/kindling-gateway:<version>` |
| Chart | `oci://ghcr.io/kindlingai/charts/kindling-operator`, version `<version>` |

## Canary and stable

Every release follows a simple two-step flow:

1. **Canary.** Merging the release-please PR creates the `vX.Y.Z` tag and a draft GitHub Release. That tag triggers `release.yml`, which builds each multi-arch image once (`linux/amd64` + `linux/arm64`), tags `:<version>` and `:canary`, packages and pushes the Helm chart to `oci://ghcr.io/kindlingai/charts-canary/kindling-operator` (`<version>` and `canary`), uploads the chart tarball and `SHA256SUMS`, and publishes the GitHub Release as a non-latest prerelease.
2. **Stable.** Run [Promote](https://github.com/kindlingai/kindling-operator/actions/workflows/promote.yml) from `main` with the canary `version` (e.g. `0.3.19`). Without rebuilding, Promote copies the staged chart manifest into `oci://ghcr.io/kindlingai/charts/kindling-operator:<version>`, tags each image's `:latest` pointer to the same `:<version>` digest, and marks the GitHub Release as latest.

Before 1.0, `feat:` and `fix:` commits bump the patch version. Breaking changes (`feat!:` or a `BREAKING CHANGE:` footer) bump the minor version. Releasing requires the release app (`RELEASE_PLEASE_APP_ID`, `RELEASE_PLEASE_APP_PRIVATE_KEY`) so tags created by release-please trigger the tag workflow.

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
| model-loader | `0.3.2` | Reports stored revisions and supports removal of unpinned copies. |
| mentatd | `0.29.0` | |
| Tessera (engine) | `0.8.3` | Supports `--api-key-file` when `apiKeySecretRef` is set (tags through `0.7.2` fall back to the legacy `--api-key` flag). |
| exlr8enc | `<commit>` from the portal | The portal picks the build from the cluster's channel. `pinned` clusters follow `stable`. The ROCm image uses the `-rocm` suffix. Private images require an image pull secret. |
| `kindling` crate | `kindlingai/cli` revision in `Cargo.toml` | Development builds can pin a commit. Releases require a published tag. |

Change a pin deliberately, one box at a time for mentat (see the rollout rule in [install.md](install.md)).

## Verification before a release

Every PR checks version agreement, workflow and shell syntax, and release scripts. Documentation and release automation changes stop there. Chart and e2e changes also run Helm checks and the three-worker kind tests. Generated CRDs, Rust, image inputs and unrecognized changes run the full suite, including `cargo fmt`, Clippy, tests, `crdgen --check`, native multi-arch image builds, and kind e2e. Because PR CI already gates every merge to `main`, tagged releases build and publish artifacts once without re-running CI or booting duplicate kind clusters.
