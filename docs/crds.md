# CRD reference

Group `kindlingai.dev`, version `v1alpha1`. The schemas are generated from `crates/api` (`cargo run -p kindling-api --bin crdgen`) into `charts/kindling-operator/templates/crds/`; read them with `kubectl explain <kind>.spec`. They constrain types and enums only: business rules are checked by the operator and reported in `status.conditions`. Every status keeps unknown fields. Conditions are `{type, status, reason, message, lastTransitionTime, observedGeneration}`.

| Kind | Scope | Written by | Purpose |
|---|---|---|---|
| `KindlingCluster` | cluster | you (the chart) | One object named `default`: node classes, model store, mentat, engine, portal link |
| `KindlingNode` | cluster | operator, node agent | One per joined Node: inventory, live memory, components, allocation |
| `KindlingWeights` | namespaced | you | Weights for workloads the operator does not run |
| `KindlingModel` | namespaced | you, or the portal | A Tessera model: recipe, replicas, ranks, placement |

Namespaced kinds are reconciled only in the release namespace.

## KindlingCluster

The operator reconciles only the object named `default`; any other gets condition `Ignored` (`NotDefault`). Defaults below are applied by the schema.

| Field | Default | |
|---|---|---|
| `portal.url` | `https://app.kindlingai.dev` | Absent `portal` = offline mode. |
| `portal.tokenSecretRef` | | `{name, key}` of the cluster token Secret. Required with `portal`. |
| `portal.reportManualModels` | `false` | Also report hand-written `KindlingModel`s to the portal, read-only: name, workload, replicas, memory budget and each rank's node, state and resident bytes. No recipes, arguments, environment, secrets or logs. |
| `nodeClasses[]` | `[]` | `name`, `selector`, `tolerations`, `gpu`, `rdma`, `storeHostPath`, `stateHostPath`, `diskBudget`, `headroomBytes`, `mentatAnnounceIfaces`. See [node-classes.md](node-classes.md). |
| `modelStore.image` | `ghcr.io/kindlingai/model-loader:0.3.0` | |
| `modelStore.hfTokenSecretRef` | none | `{name, key}`. |
| `modelStore.discovery` | `K8s` | `K8s` or `Mentat`. |
| `modelStore.mentatPreferTags` | `[]` | With `Mentat` discovery. |
| `modelStore.hostNetwork` | `false` | Forced on with `Mentat` discovery. |
| `modelStore.extraArgs` | `[]` | Extra `model-loader serve` flags on node loaders. |
| `modelStore.seed` | none | `claimName`, `subPath`, `mirror` (`OnDemand` or `All`), `rootAffinity`, `rootExtraArgs`, `rootResources`. See [model-store.md](model-store.md). |
| `mentat.enabled` | `true` | |
| `mentat.image` | `ghcr.io/kindlingai/mentatd:0.29.0` | |
| `mentat.universe` | `default` | `MENTAT_UNIVERSE`. |
| `mentat.secretRef` | none | Mesh key `{name, key}`; a 64-hex key is generated into Secret `kindling-mentat` when absent. |
| `mentat.announcePort` | `6382` | `0` disables UDP announce. |
| `engine.image` | `ghcr.io/kindlingai/tessera:0.7.2` | Default engine of every `KindlingModel`. |
| `nodeAgent.image` | `ghcr.io/kindlingai/kindling-node-agent:<operator version>` | |
| `gateway.image`, `.replicas`, `.serviceType` | chart version, `2`, `ClusterIP` | Portal mode only; the gateway ships from 0.2.0 ([releases.md](releases.md)). |
| `encoder.repository` | `ghcr.io/kindlingai/exlr8enc` | Donate and contribution workloads (portal mode). |
| `imagePullSecrets` | `[]` | `[{name}]`. |
| `failoverAfterSeconds` | `120` | How long a Node may be not Ready before its replicas are re-placed. |

Status: `mode` (`Portal` or `Offline`), `portal` (`clusterId`, `generation`, `appliedGeneration`, `lastSyncTime`, `lastAttemptTime`, `consecutiveFailures`, `error`), `nodes.joined`, `nodes.ready`, conditions `Ready`, `PortalLinked`, `MeshReady`, `ModelStoreReady`. `kubectl get kindlingcluster` prints mode, joined and ready.

## KindlingNode

Created by the operator for each Node that matches a class, same name as the Node, owned by it. The only spec field is `schedulable` (default `true`): `false` stops new replicas and re-places existing ones, like a cordon for Kindling.

The status is written by two field managers. The node agent writes `inventory` (`hostname`, `os`, `arch`, `device`, `backend`, `deviceArch`, `driver`, `sharesHostMemory`, `deviceMemoryBytes`, `hostMemoryBytes`, `tesseraxVersion`), `live` (`hostAvailableBytes`, `deviceFreeBytes`, `diskFreeBytes`, `observedAt`), `net` (`interfaces[]` with `name`, `addrs`, `defaultRoute`, `rdma`; `memlockUnlimited`) and `encoder`. The operator writes `nodeClass`, `address` (Node InternalIP), `machineId` (portal), `components` (`modelLoader.state`; `mentat.state`, `headNodeId`, `peersSeen`), `allocatedBytes`, `reservedFor` and the `Ready` condition, which is true when the Node is Ready and `live.observedAt` is under 60 s old. The agent refreshes `live` every 10 s (patching on a 1 GiB change or every 30 s) and `inventory` every 10 min.

## KindlingWeights

See [model-store.md](model-store.md). Spec: `source` (exactly one of `huggingFace.repo` or `http.url`), `revision` (required, pinned), `name`, `include`, `exclude`, `segmentSizes`, `nodes` (`names` or `selector`). Status: `path`, `nodes[]` (`name`, `state`, `bytesDone`, `bytesTotal`, `error`), conditions `Ready`, `Conflict`, `InvalidSource`.

## KindlingModel

| Field | Default | |
|---|---|---|
| `recipe.toml` | required | A Tessera recipe, validated by `kindling::recipe::validate_recipe`; its `[weights]` must pin a commit. |
| `workload` | `llm` | `llm`, `embed`, `image`, `transcribe`, `diarize`, `speech`. |
| `servedModelName` | recipe's | Else the recipe's `served_model_name`, its `name`, or the object name. |
| `knobs` | | `maxModelLen`, `slots`, `kvCacheTokens`, `defaultReasoningEffort` (passed as `--default-reasoning-effort`; tesserax checks it against the model's chat template). |
| `profile` | none | A `[profile.<name>]` of the recipe, passed as `--profile` ahead of `serve`. Absent lets tesserax pick. The recipe must define it. |
| `memoryBytes` | none | Memory budget for placement; required with `Auto`. Also sets pod memory requests and limits on unified-memory nodes. |
| `replicas` | `1` | |
| `ranks` | `1` | Greater than 1: each replica spans this many nodes (at most 16) over mentat. |
| `mentatShape` | `mesh` | `mesh` or `ring` (ring: 2 to 4 ranks). |
| `placement.mode` | `Manual` | `Manual`, or `Auto` (portal-managed objects only). |
| `placement.nodes` | `[]` | `Manual`: one list per replica, `ranks` node names each, the first is the head. |
| `image` | cluster engine image | For a model pinned to another Tessera version. |
| `apiKeySecretRef` | none | `{name, key}`; see [key handling](security.md) for older engines. Absent: no key. |
| `compactMemory` | `false` | Run `tesserax compact-memory` in an init container before every start. |
| `startSeq` | `1` | Raise to restart every replica. |
| `extraArgs`, `env` | `[]` | Extra `tesserax serve` flags and container env. |

Rendered objects: ConfigMap `<model>-recipe`, Service `<model>` (port 8080 to the serving pod) and pods `<model>-<replica>-<rank>`, owned by the model. Single-box pods restart in place and are probed on `GET /health` (startup window 6 h, since the port is closed while weights are fetched); a multi-box rank pod uses the host network, a peer port in 29500 to 29599 (HTTP is peer port plus 100) and restarts as a unit, with backoff `0, 2, 4, 8, 16, 32` s and failure `rank_exit` after 5 attempts. Only the head rank carries `kindlingai.dev/serving=true`, so the Service reaches it alone.

Status: `replicas[]` (`index`, `startSeq`, `state`, `reason`, `message`, `attempts`, `endpoint`, `peerPort`, `ranks[]` with `rank`, `node`, `pod`, `instanceId`, `state`, `progress`, `residentBytes`, `loadSeconds`), `readyReplicas` and conditions `Ready`, `Placed`. `state` and `reason` are `kindling::proto::InstanceState` and `InstanceReason` values: `pending`, `fetching`, `armed`, `loading`, `running`, `stopped`, `failed`, with reasons such as `no_fit`, `crashed`, `rank_exit` and the operator's own `no_free_port`.

A model that fails validation gets `Ready=False` and creates nothing. Reasons:

| Reason | Cause |
|---|---|
| `invalid_recipe` | Bad recipe, knobs, profile or workload; `Manual` node lists not matching `replicas` x `ranks` or repeating a node; a named node that is not a joined `KindlingNode`; `ranks > 1` with mentat disabled; `ranks > 16`; ring outside 2 to 4 ranks; `Auto` without `memoryBytes`. |
| `placement_requires_portal` | `Auto` on an object the portal does not own. |
| `name_conflict` | Two models with one served name placed on one node. |
| `catalog_conflict` | The recipe pins a (name, revision) another object sources differently. |
| `not_in_portal` | A portal-managed model whose deployment the portal no longer lists (condition `NotInPortal`). |

Portal-managed models carry labels `kindlingai.dev/managed-by: portal` and `kindlingai.dev/deployment-id` and the annotation `kindlingai.dev/match` (hardware match as JSON). Treat them as read-only.
