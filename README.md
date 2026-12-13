# kindling-operator

[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/kindling-operator)](https://artifacthub.io/packages/search?repo=kindling-operator)

A Kubernetes operator and Helm chart that run [Kindling](https://github.com/kindlingai/cli) on a cluster: model-loader on every GPU node, a mentat mesh for multi-box runs, Tessera model pods, and a node agent that reports each box's hardware and free memory. One chart replaces per-box manifests.

Licensed AGPL-3.0-only (see [LICENSE](LICENSE)).

## What it does

- **Nodes.** Kindling finds GPU workers. You select which ones join. Every joined Node gets a `KindlingNode`, a node agent, a model-loader and a mentat pod.
- **Model store.** Weights are declared as `KindlingWeights` and fetched by model-loader. With a shared NAS (`modelStore.seed`) one root pod mirrors origin to the NAS and every node reads it read-only.
- **Models.** A `KindlingModel` is a Tessera recipe plus replicas. The operator renders one pod per replica and rank on the nodes you choose and restarts multi-box replicas as a unit.
- **Portal mode.** Choose a model and replica count. Kindling finds nodes with enough free memory, replaces failed replicas and balances requests through an API gateway.

## Install

Use Kubernetes 1.29 or newer and a dedicated namespace that allows privileged workloads. Save the example below as `values.yaml`, adjusting the selector to match the workers you want to use.

```sh
helm install kindling-operator oci://ghcr.io/kindlingai/charts/kindling-operator \
  --namespace kindling-system --create-namespace -f values.yaml
```

A minimal `values.yaml` (offline mode, GPU workers you label `kindlingai.dev/inference=true`):

```yaml
cluster:
  discovery:
    inferenceSelector: {matchLabels: {kindlingai.dev/inference: "true"}}
```

Then `kubectl get kindlingnodes`. The full walkthrough, with the portal mode, is in [docs/install.md](docs/install.md).

For [Argo CD](docs/install.md#argo-cd), set `applyJob.enabled: false` so the application tree shows the cluster and its workloads.

## Documentation

| Doc | Content |
|---|---|
| [install.md](docs/install.md) | Offline and portal install, upgrade, uninstall |
| [node-classes.md](docs/node-classes.md) | Node classes, GPU access modes, hardware dependency toggles |
| [model-store.md](docs/model-store.md) | `KindlingWeights`, the NAS seed store, model-loader discovery |
| [crds.md](docs/crds.md) | CRD reference: the four `kindlingai.dev/v1alpha1` kinds |
| [portal-protocol.md](docs/portal-protocol.md) | Operator-to-portal sync protocol and desired state |
| [security.md](docs/security.md) | Privileges, network exposure, NetworkPolicies, secrets |
| [migration.md](docs/migration.md) | Moving hand-written manifests onto the operator |
| [releases.md](docs/releases.md) | Release stages and image versions |

## Develop

```sh
cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
cargo run -p kindling-api --bin crdgen        # regenerate the CRDs
hack/e2e/infra.sh all                         # kind cluster, chart, model store, mentat mesh
hack/e2e/models.sh                            # KindlingModel with the fake engine
```

The e2e scripts need `kind`, `kubectl`, `helm`, `docker` and `jq`; see the header of [hack/e2e/lib.sh](hack/e2e/lib.sh) for their environment variables.
