# Security notes

Kindling needs the host's GPU, memory counters, disks and network, so part of it is privileged by design. Read this before installing on a shared cluster. Put it in its own namespace and keep other workloads out.

## Privileged namespace

The operator sets `pod-security.kubernetes.io/enforce: privileged` on the release namespace at startup. Reasons per workload:

| Workload | Privileges | Why |
|---|---|---|
| Node agent | `privileged`, `hostNetwork`, `hostPID`, hostPath `/dev`, `/sys` (read-only) and the store (read-only), no memory limit | Runs `tesserax machine` and probes memory, disk and interfaces of the host; `hostPID` lets it tell its own GPU processes from others. |
| model-loader | root user, hostPath store | Writes model files; owned by root on the node. |
| mentat | `hostNetwork` (ports 6379 and 6380 on the node) | Mesh for multi-box runs and RDMA island probing. |
| Model pods | unprivileged with a device-plugin GPU (`gpu.access: Resource`). `Runtime` access without a `runtimeClassName` is privileged with hostPath `/dev`; `compactMemory` adds a privileged init container | GPU access without a plugin. |
| Multi-box rank pods | `hostNetwork`, `IPC_LOCK`; only manual classes without `rdma.resourceName` use privileged access to `/dev` | RDMA. |

Prefer `Resource` access plus a device plugin: model pods then need no privilege at all. The operator Deployment itself runs as non-root with a read-only root filesystem and all capabilities dropped.

Portal deployments cannot request privileged host compaction unless you set `cluster.engine.allowPortalCompaction`, which defaults to `false`. Model pods have no memory limit by default, so a model can exhaust node memory. Use measured peak needs in `memoryBytes` and leave room for other processes, or set `memoryPolicy: Enforced`. `cluster.engine.allowReservationOnly` is deprecated and ignored.

## What the operator can do

The operator ServiceAccount can, cluster-wide: list RuntimeClasses, get, list and watch Nodes and Pods, patch Nodes (the `kindlingai.dev/` class and [DaemonSet group labels](node-classes.md#shared-daemonsets)), patch the release namespace, and do anything with the four `kindlingai.dev` CRDs. In the release namespace only: full access to Pods, Services, ConfigMaps, Secrets, DaemonSets and Deployments. Anyone who can create a `KindlingModel` or `KindlingWeights` there can therefore run a privileged-namespace pod (through `extraArgs`, `env` and `image`) and read the cluster's weights. Restrict create access to these kinds with RBAC as you would for Pods in the namespace.

Control who can set the labels used for enrollment. On shared clusters use NodeRestriction with administrator-only labels such as `example.org.node-restriction.kubernetes.io/inference`. A worker that can label itself could otherwise opt in to running workloads.

The operator can get and create PersistentVolumeClaims in the release namespace, not patch or delete them. Only the cluster administrator can bind model data to an existing claim. Give each deployment a dedicated claim. Any model running in that deployment can read and write its files.

The operator never creates RBAC. The node agent can only get, list, watch `kindlingnodes` and patch their status. The gateway (0.2.0) can only read `kindlingmodels` and two named Secrets. By default a Job applies `KindlingCluster` using the operator ServiceAccount, with no extra permissions. With `applyJob.enabled: false`, the installer needs permission to apply the cluster-scoped `KindlingCluster` directly.

## Network exposure

**These ports are unauthenticated:**

- model-loader `7762` (`/status`, segment serving): anyone who can reach it can read model files and the loader status.
- mentat `6379` (control) and `6380` (HTTP `/status`, `/healthz`, `/metrics`) and UDP `6382` (announce). The mesh key stops a foreign node from joining the mesh, but the HTTP status port is open.
- Model pods `8080` accept requests without a key unless `apiKeySecretRef` is set. Set it on every model that is reachable from outside the namespace.
- Multi-box peer ports `29500` to `29599` (rank pods, host network).

The chart ships NetworkPolicies (`networkPolicy.enabled`, default true; needs a CNI that enforces them). All are ingress-only; egress stays open.

| Policy | Allows |
|---|---|
| `kindling-operator`, `kindling-node-agent` | nothing in |
| `kindling-model-loader` | `7762` from every pod in the release namespace, plus `networkPolicy.modelLoader.extraFrom` (for example clients in other namespaces that wait for a model, or the namespace of an LLM router) |
| `kindling-model` | `8080` from the gateway, the operator, encoders and `networkPolicy.model.extraFrom` |
| `kindling-gateway` (0.2.0) | `8080` from `networkPolicy.gateway.clientsFrom` (empty: everyone) plus `gateway.ingress.ingressFrom` / `gateway.httpRoute.ingressFrom` when enabled; the usage port `9090` from the operator only |
| `kindling-encoder` | `9090` from the operator only |

`hostNetwork` pods are outside NetworkPolicy on most CNIs: the node agent, mentat (`6379`, `6380`, UDP `6382`), multi-box rank pods and loaders when `discovery: Mentat`. Restrict those ports on the nodes themselves (host firewall or cloud security group) to the cluster's node addresses.

`monitoring.podMonitor.enabled` requires the Prometheus Operator CRD. With network policies enabled, set `monitoring.podMonitor.ingressFrom` to the Prometheus peers. For direct access to a named model, set `networkPolicy.modelExposures.<model>` to a list of peers. Use both namespace and pod selectors in the same peer to restrict access. These rules allow the full HTTP API on port 8080, not just `/metrics`. They do not apply to host-network ranks. Prefer the authenticated gateway for inference.

When `cluster.portal` is configured, enabling the monitor grants Prometheus the internal model bearer credential. A separate PodMonitor uses it only for portal-labeled model pods and refuses redirects. Restrict pod writers in this namespace: a writer could spoof the labels and capture that key. The manual monitor sends no credentials. Configure a separate authenticated scrape for manual models with their own API key.

## Secrets

| Secret | Contents | Notes |
|---|---|---|
| `cluster.portal.tokenSecretRef` | Portal cluster token (`kdk_...`) | Portal mode only. Rotate in the portal, update the Secret. The operator is the only component that talks to the portal. |
| `cluster.mentat.secretRef` or `kindling-mentat` | Mesh key | Anyone with it can join the mesh. Generated once when you set none. |
| `cluster.modelStore.hfTokenSecretRef` | Hugging Face token | Mounted into the root loader (with a seed) or node loaders (without one). |
| `apiKeySecretRef` of a model | Key for that model | Mounted as a file for `--api-key-file`. With Tessera tags through 0.7.2, Kubernetes expands a Secret-backed environment variable into `--api-key`; anyone able to inspect process arguments can see the key. |
| `kindling-portal-state`, `kindling-gateway-keys`, `kindling-internal-key`, `kindling-encoder-key-<node>` | Last desired state from the portal, hashed client keys, the gateway-to-model bearer, per-node encoder keys | Created by the operator in portal mode (0.2.0 and later). |

Secrets are plain Kubernetes Secrets in the release namespace; enable encryption at rest on the API server if the portal token and mesh key matter to you.

## Supply chain

Images are `ghcr.io/kindlingai/{kindling-operator,kindling-node-agent,kindling-gateway}` and the chart is `oci://ghcr.io/kindlingai/charts/kindling-operator`, published with provenance. Pin digests in production (`operator.image`, `cluster.engine.image`, `cluster.modelStore.image`, `cluster.mentat.image`), as the chart already does for the device-plugin images.
