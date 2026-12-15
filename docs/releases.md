# Releases

One version covers the workspace, the container images and the chart: chart `version` and `appVersion` equal the Cargo workspace version, and the git tag is `v<version>`. [release-please](https://github.com/googleapis/release-please) bumps all of them together from Conventional Commit messages; CI fails when they disagree (`.github/scripts/check-versions.sh`). Releases publish multi-arch images (linux/amd64 and linux/arm64) and the chart. The locations below are the stable ones:

| Artifact | Location |
|---|---|
| Operator | `ghcr.io/kindlingai/kindling-operator:<version>` |
| Node agent | `ghcr.io/kindlingai/kindling-node-agent:<version>`, built on the Tessera image so `tesserax` and the GPU libraries are present |
| Gateway (0.2.0 and later) | `ghcr.io/kindlingai/kindling-gateway:<version>` |
| Chart | `oci://ghcr.io/kindlingai/charts/kindling-operator`, version `<version>` |

## Candidate, canary and stable

A release moves through three states. Only the last one changes a default.

1. **Candidate.** Merging the release-please PR creates the `vX.Y.Z` tag and a draft GitHub release. The tag starts the `release` workflow on the tagged commit. It runs the unit tests, the dependency check (below), builds both architectures, writes `ghcr.io/kindlingai/<image>:<version>` once, and stages the chart in `oci://ghcr.io/kindlingai/charts-canary/kindling-operator`. It then starts every packaged image on its own architecture and installs the staged chart, with the registry's operator image, on a kind cluster. The job `Candidate ready` fails unless all of that succeeded and the evidence matches the registry and GitHub. Only then does the release become a prerelease that is not the latest release. The evidence is `candidate.json` and `SHA256SUMS` next to the chart on the release: repository, tagged commit, producer run and attempt, image and chart digests, dependency pins and Kubernetes range. A rerun never overwrites it. An existing image tag must hold the same per-architecture digests.
2. **Canary.** The `Canary` job moves the `canary` alias of each image and of the staged chart, installs the previous stable chart on kind, upgrades it to the candidate, restarts the operator and runs the model checks. The canary chart has no semver range to resolve: install it with an explicit `--version` from `charts-canary`.
3. **Stable.** An owner runs [Promote](https://github.com/kindlingai/kindling-operator/actions/workflows/promote.yml) from `main` with the candidate version and the version that is stable now (`none` before the first stable release). Promote re-reads the evidence, the producer run (including `Candidate ready` and `Canary`), the digests, the dependency pins and any `WITHDRAWN` asset on the release, prints the diff, and stops before writing when something differs from what the owner expected. It then copies the staged chart manifest into `oci://ghcr.io/kindlingai/charts/kindling-operator`, points each image's `latest` tag at the recorded digest, marks the GitHub release as latest, and reads every destination back. A failed run can be re-run with the same inputs; destinations that already carry the candidate are skipped.

To withdraw a candidate, attach an asset named `WITHDRAWN` to its release. Promote refuses it from then on.

### Dependency check

The chart and the node-agent image pin model-loader, mentatd and Tessera, and `Cargo.toml` pins a released `kindling` crate. Each pin must have an image for `linux/amd64` and `linux/arm64` and a published GitHub release. A candidate may depend on a prerelease. Promote requires every pin to be a stable release, and requires the digests to equal the ones recorded in the evidence.

### Limits

- The binaries take no flags, so the image smoke proves that each one starts on its architecture. Behavior is covered by the kind checks, which use the fake engine. GPU backends are covered by the Tessera release that the node-agent image builds on.
- The upgrade check installs the previous stable chart with the current e2e values. A release that changes a chart value the old chart rejects fails it and needs a reviewed change to `hack/e2e`.
- Releasing needs the release app (`RELEASE_PLEASE_APP_ID`, `RELEASE_PLEASE_APP_PRIVATE_KEY`). Tags made with the default token would not start the candidate workflow, so the release-please job fails without the app.
- GitHub release assets can be edited by repository writers. Promote verifies them against the producer run and the registry, so a changed asset fails the check.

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
| model-loader | `0.3.2` | Reports stored revisions and supports removal of unpinned copies. |
| mentatd | `0.29.0` | |
| Tessera (engine) | `0.7.7` | Supports `--api-key-file` when `apiKeySecretRef` is set (tags through `0.7.2` fall back to the legacy `--api-key` flag). |
| exlr8enc | `<commit>` from the portal | The ROCm image uses the `-rocm` suffix. Private images require an image pull secret. |
| `kindling` crate | `kindlingai/cli` revision in `Cargo.toml` | Development builds can pin a commit. Releases require a published tag. |

Change a pin deliberately, one box at a time for mentat (see the rollout rule in [install.md](install.md)).

## Verification before a release

Every PR and push to `main` checks version agreement, workflow and shell syntax, and release scripts. Documentation and release automation changes stop there. Chart and e2e changes also run Helm checks and the three-worker kind tests. Generated CRDs, Rust, image inputs and unrecognized changes run the full suite, including `cargo fmt`, Clippy, tests, `crdgen --check` and native builds of every image on both architectures.

Tagged releases always run the full release checks. Canary reuses the test node agent and fake engine from the packaged chart smoke test. Both stages use the published operator image by digest.
