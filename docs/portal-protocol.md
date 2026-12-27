# Portal protocol

How a linked operator talks to the Kindling portal. This is the contract for 0.2.0 ([releases.md](releases.md)); the 0.1.0 operator is offline and does not speak it. The operator is the only component that contacts the portal. Gateways, node agents and model pods never do.

## Principles

- **The portal sends intent, the operator decides placement.** A desired deployment says what to run (model, revision, replicas, ranks, budget, knobs, hardware match), never which node.
- **Pull only, outbound only.** The operator polls; the portal never connects in. One HTTPS endpoint, no websockets.
- **Desired state is versioned by a generation.** The portal sends `desired` only when the operator's `applied_generation` differs from the portal's `generation`.
- **Stale is safe.** The last desired state is kept in the cluster, so a portal outage stops nothing.

## Authentication

`Authorization: Bearer kdk_<token>`, the cluster token created with the cluster in the portal and shown once. Only tokens matching `^kdk_[A-Za-z0-9_-]{16,256}$` are accepted on the routes below, and a `kdk_` token is never accepted as a machine or user token. Requests carry `X-Protocol-Version`. The portal stores the SHA-256 of the token. The operator reads the token from `cluster.portal.tokenSecretRef`.

## Sync

`POST /v1/kubernetes/sync`, every `interval_s` seconds (default 10).

```json
{"operator_version": "0.2.0", "kube_version": "v1.34.1", "applied_generation": 0, "hf_token_set": true,
 "nodes": [{"name": "spark-4", "class": "dgx-spark", "ready": true, "schedulable": true,
            "tesserax_version": "0.7.2",
            "machine": {}, "live": {}, "net": {},
            "encoder": {"kind": "donate", "id": null, "state": "idle", "active_s_total": 0}}],
 "replicas": [{"deployment_id": "…", "replica": 0, "start_seq": 1, "state": "running", "reason": null,
               "ranks": [{"rank": 0, "node": "spark-4", "instance_id": "abc123def456", "state": "running",
                          "progress": null, "resident_bytes": 0, "load_seconds": 12.3}]}],
 "manual_models": [{"name": "embeddings", "workload": "embed", "replicas": 1, "memory_bytes": null,
                    "ranks": [{"node": "spark-4", "replica": 0, "rank": 0, "state": "running",
                               "resident_bytes": null}]}],
 "buckets": []}
```

- `nodes` comes from `KindlingNode`: `machine` is `status.inventory`, `live` is `status.live` (`null` when the agent has no recent figures), `net` is `status.net`, in the shapes of the portal's agent protocol (`MachineInventory`, `LiveTelemetry`, `NetInventory`). `encoder` is `null` or the node's encoder state, whose `active_s_total` counts only seconds an encoder pod really encoded. `donation_policy` is one of `portal` (the cluster allows donation and the portal grant decides), `blocked` (a `donationSelector` does not match the node), `legacy` (the cluster predates the default and has no selector) or `unsupported` (no CUDA or ROCm GPU). An operator that predates the field omits it. Treat a missing value as unknown and infer nothing from it.
- `live_workload: true` indicates that the operator accepts deployments with `workload: live`. An operator that predates it omits the field, so send a live deployment only when it is `true`; an older operator cannot apply the model. The operator still refuses a live model whose engine image is older than 0.8.0 and says so in the model condition.
- `cache_control: true` indicates support for cache selections and model data recovery. `nodes[].live.cache` reports `used_bytes`, `budget_bytes`, `evictable_bytes` and, if available, `min_free_bytes` and `evicted_bytes` (since loader startup). The operator omits this object when the loader has no current report.
- `float_control: true` indicates support for floating deployments with multiple hardware variants. Send `deployments[].variants[]` only when this flag is `true`.
- `recipe_json: true` indicates that the operator reads `recipe_json`, a schema v2 `model.json` text with exactly one variant, on `deployments[]`, `deployments[].variants[]` and `prewarm[]` (and `prewarm[].variants[]`). An operator that predates it omits the field and reads only `recipe_toml`, the old format, which stays accepted. Either text alone is enough. While both are sent, the TOML is what the operator compares against its running pods, and `recipe_json` is added to the model beside it; stopping `recipe_toml` later restarts nothing. Pods read `model.json` from engine 0.8.20 and `recipe.toml` before it, so send `recipe_toml` as well until every engine is 0.8.20 or later: a model with `recipe_json` alone on an engine image tagged older is rejected as `invalid_recipe`. The `profile` of a deployment applies to the TOML only; a JSON recipe has its profile applied already, so the operator ignores `profile` with it.
- `retained_data` contains `{deployment_id, claim_uid}` for the bound, operator-managed claims that match the deleted deployment IDs in `desired.retained_data`. The operator checks up to 100 IDs. The portal can request an explicit restore with `restore_claim_uid` on a deployment. The operator refuses to create an empty claim or mount another volume in its place.
- `replicas` comes from the status of portal-managed `KindlingModel` objects. `instance_id` is the stable 12-character id of each (replica, rank). For a floating deployment, `replicas[].catalog_id` reports the variant name that replica (or its in-flight HA successor) runs; it is omitted when the model has no variants. While an HA replacement (`status.replicas[].next`) is in flight, the report sends `start_seq: next.startSeq`, the successor's state, node, progress and step, and a rank `detail` (at most 200 characters) noting that the previous replica is still serving.
- `replicas[].engine` is sent only while a new engine image is blocked because it failed to start and the replica uses its last working image instead, in any replica state. It is `{version, blocked: {version, message}}`: `version` is the engine the replica fell back to, `blocked.version` the one that failed, and `blocked.message` the cause (at most 260 characters). A version is `null` when the image tag is not a release. Image names are not sent as fields. `nodes[].tesserax_version` stays the cluster's target version, so show `engine.version` for a replica that has it. The field goes away when the target image changes, or when a new `start_seq` tries the image again. An operator that predates the field omits it.
- A rejected start reports `failed` with empty `ranks` and reason `invalid_recipe`, `missing_speech_codec`, `storage_unavailable`, `catalog_conflict` or `name_conflict`. A replica waiting for a loader reports `waiting_for_catalog`. The affected rank reports `report_missing`, `report_stale`, `loader_unreachable` or `catalog_missing`. Claim names, catalog entries, condition messages and logs stay in the cluster, except one log line: the `detail` of a rank that is not running can end with the last line its engine logged, at most 200 characters in all, and so can `engine.blocked.message`, at most 260.
- `manual_models` is optional. The operator sends it only when `cluster.portal.reportManualModels` is `true`, and the portal replaces what it held for the cluster with each array it receives. A sync without the field clears it. It lists hand-written `KindlingModel`s as `name` (the resource name), `workload`, `replicas` (the desired count, 0 included), `memory_bytes` (per-rank `spec.memoryBytes`, `null` when unset) and `ranks`. Each rank has `node`, `replica`, `rank`, `state` (the rank state, else the replica state, else `pending`) and `resident_bytes` (`null` when the engine has not reported a figure). Ranks come from `status`, or from `spec.placement.nodes` before the first status, for replica indexes below `replicas`. Portal-managed, `placement.mode: Auto` and deleting models are left out. The field carries no recipes, arguments, environment, secrets or logs. These models stay under their owner's control: they are not part of desired state, placement accounting, instances or gateway routing.
- `buckets` are usage buckets (requests, tokens, busy time) merged from gateways; see Usage.
- `download_inventory` is `{seed, entries, applied_ids}`; see Downloads.

Response:

```json
{"server_time": 0, "generation": 1, "interval_s": 10, "cluster_id": "…",
 "nodes": {"spark-4": "<machine id>"},
 "desired": null}
```

or, when `applied_generation != generation`:

```json
{"desired": {
   "keys": [{"id": "key_ab12cd34", "sha256": "…"}],
   "mentat_secret": "<64 hex>",
   "deployments": [{"deployment_id": "…", "name": "qwen4", "start_seq": 1, "catalog_id": "…", "revision": 1,
                    "workload": "llm", "gated": false, "recipe_json": "…", "recipe_toml": "…", "budget_bytes": 0, "disk_bytes": 0,
                    "min_tesserax": "0.7.2", "profile": null, "knobs": {}, "replicas": 2, "ranks": 1, "requires_rdma": false,
                    "match": {"backend": "cuda", "device_match": "", "arch_match": "",
                              "min_memory_bytes": null, "max_memory_bytes": null,
                              "min_host_memory_bytes": null}}],
   "donate": null, "contributions": []}}
```

`ranks` is the model's node count; `keys` are the account's live API keys as `{id, sha256}` (never plaintext); `mentat_secret` derives from the cluster, so every operator of that cluster agrees on it. `donate` and `contributions` belong to the encoder stage and are `null` and empty until then.

- `execution_control` in the request advertises execution settings and reports the cluster policy as `allow_portal_compaction` and `allow_reservation_only` booleans (the second is always `true`). A deployment may specify `execution` with `guided`, `default_thinking_budget`, `memory_policy` (`enforced` or `reservation`, the default), `compact_memory`, `node_class`, `mentat_shape` (`mesh` or `ring`) and `realtime` (`transcribe` and `live` workloads). The operator checks policy and workload before starting the model; a `live` deployment also needs `ranks` 1, `realtime`, a memory budget and an engine of 0.8.0 or later. No field accepts arbitrary command arguments.
- `rollout_control` in the request advertises rollout controls supported by the operator. `rollout_control.maintenance` reports the effective maintenance window as `source` (`cluster`, `portal`, or `none`), `state` (`open`, `closed`, `unrestricted`, or `invalid`), `next_start` (Unix seconds or `null`), `windows` (`[{days, start, duration_minutes}]` in UTC with lowercase weekday names `mon`..`sun` naming the UTC start day), and `pending` (`{engine, model_loader, mentat}`). `rollout_control.ha` reports the effective cluster HA default as `source` (`cluster`, `portal`, or `none`) and `default` (boolean). In `desired`, `rollout.maintenance` supplies the portal-managed UTC schedule (`windows`) when `KindlingCluster.spec.maintenance` is unset (the portal converts to and from local time for display), `rollout.ha` supplies the cluster HA default when `KindlingCluster.spec.rollout.highAvailability` is unset, and a deployment's optional `ha` boolean overrides the default via `KindlingModel.spec.rollout.highAvailability`. The operator validates `desired.rollout.maintenance` with the same rules as the CRD field, treats an invalid schedule as closed without applying it, and reports rollout validation errors in `status.portal.error`. On a pass where the portal desired state has not been loaded yet, the operator treats the window as closed so restarts cannot leak updates.

`replicas` counts independent copies. Each copy needs `ranks` nodes. A ring needs two to four ranks per copy. A stopped deployment stays in the portal but not in `desired.deployments`.

Machine ids returned in `nodes` are stored in `KindlingNode.status.machineId`.

## Applying desired state

The operator writes `{generation, desired}` to Secret `kindling-portal-state` first, then reconciles, then reports `applied_generation` on the next sync. At startup it loads that Secret and reconciles from it before the first sync.

| Desired | Becomes |
|---|---|
| each `deployments[]` entry | a `KindlingModel` named `name`, labels `kindlingai.dev/managed-by: portal` and `kindlingai.dev/deployment-id`, annotation `kindlingai.dev/match` (the `match` JSON); `recipe.json` and `recipe.toml` (from `recipe_json` and `recipe_toml`, either alone is enough), `workload`, `profile` (when set), `knobs` (including `default_reasoning_effort`), `memoryBytes = budget_bytes`, `replicas`, `ranks`, `startSeq`, `placement.mode: Auto`, optional `variants[]` (mapping each entry's `catalog_id` to `name`, `recipe_json`, `recipe_toml`, `budget_bytes`, `profile`, `knobs`, `match`, `min_tesserax` while keeping top-level fields equal to the primary variant); `apiKeySecretRef` to Secret `kindling-internal-key` (32 random bytes, generated once) |
| a portal-managed model absent from `deployments[]` | deleted |
| a model with the portal labels whose id is not in `deployments[]` | not reconciled; condition `NotInPortal` |
| `prewarm[]` | `{deployment_id, recipe_json, recipe_toml, profile, nodes}` (plus `variants[]` in the same shape as `deployments[].variants[]` for floating deployments) requests the full pinned revisions for the profile on the named nodes, even for stopped deployments. When `variants` is present, each named node gets the first variant whose `match` passes on that node; otherwise the item's own recipe (`recipe_json`, else `recipe_toml`) and `profile` are used. With no profile the loader requests all pins. Explicit `KindlingWeights` selections take precedence. Removing a node releases the selection; eviction still follows the loader's safety rules. |
| `downloads[]` | a `KindlingWeights` per pin, see Downloads. Absent leaves the portal's pins as they are; `[]` means none |
| `keys` | Secret `kindling-gateway-keys` (JSON array of `{id, sha256}`), read by the gateways |
| `mentat_secret` | Secret `kindling-mentat`, unless `cluster.mentat.secretRef` is set |
| `rollout.maintenance` | Effective maintenance window schedule when `KindlingCluster.spec.maintenance` is unset; invalid values are held closed and reported in `status.portal.error` |
| `rollout.ha` | Effective cluster HA rollout default when `KindlingCluster.spec.rollout.highAvailability` is unset |
| `deployments[].ha` | `KindlingModel.spec.rollout.highAvailability` (omitted or `null` inherits the cluster default) |

Hand-written `KindlingModel`s are never touched, and are reported only with `reportManualModels`. Nodes appear in the portal as machines keyed by (cluster, node); a node missing from a sync is revoked there.

## Downloads

Weights can be kept on the nodes and the shared store without running a model.

`desired.downloads` is a list of `{id, repo, revision, nodes, include, remove}`. `id` is 12 lowercase letters or digits and is new for every change. `repo` is `owner/name`, `revision` a full 40-character commit, `nodes` Kubernetes node names (at most 128), `include` globs (at most 128, each up to 256 characters). The operator validates every field and reports a bad entry in `status.portal.error` without touching the object it names.

| Pin | Becomes |
|---|---|
| `remove: false`, `nodes` set | `KindlingWeights` `kindling-dl-<id>` (labels `kindlingai.dev/managed-by: portal` and `kindlingai.dev/download-pin: <id>`) selecting the revision on those nodes. With a seed, the shared store selects it too, also in `OnDemand` mode |
| `remove: false`, `nodes: []` | the same object with no node: the revision is kept on the shared store only (needs a seed) |
| dropped from the list | the object is deleted. Files stay on disk (unpinned) |
| `remove: true` | the object is deleted and the exact repo and revision is purged from every node store and the shared store |

The operator creates only objects with its own labels and owner reference. Hand-written `KindlingWeights` are never changed, deleted or adopted, so a pin may coexist with a manual object for the same revision.

A purge adds `[[remove]]` entries (`id`, `model`, `revision`) to the selection of every loader that reports `download_control: true`, and to the shared store's selection. It is not sent while any hand-written object (reported or not), another pin, a recipe or a `prewarm` item names the revision. A purge removes only the loader model named after the repo (`owner/name` as `owner--name`); a hand-written object with another `name` is a different model and is not touched. The entry is repeated until the loader reports `removed`. Purges are sent only while the desired state is fresh: nothing is sent after a restart until the first successful sync, nor after an outage longer than three sync intervals and a minute, since the user may have cancelled the removal meanwhile. The files of an unpinned revision are never touched by that. Loaders without `download_control` get no `remove` field and report `pending` with `loader_unsupported`.

`download_inventory` is sent on every sync:

```json
{"seed": true, "applied_ids": ["a1b2c3d4e5f6"],
 "entries": [{"repo": "org/model", "revision": "<40 hex>", "nodes": ["node-1"], "include": ["*.json"],
              "external": false, "in_use": false,
              "locations": [{"node": "node-1", "state": "ready", "bytes_done": 10, "bytes_total": 10},
                            {"node": "@seed", "state": "removed", "bytes_done": 0, "bytes_total": 0, "removal_id": "a1b2c3d4e5f6"}]}]}
```

- `seed` is whether a shared store is configured. The inventory is always present.
- An entry merges every source of one repo and revision: hand-written objects (`external: true` as long as one exists, with their exact `nodes` and `include`), pins, recipes and `prewarm` (`in_use: true`) and copies a loader holds that nothing selects any more. At most 512 entries and 128 locations each.
- A hand-written object is reported only when a pin can restate it exactly: one object for the repo and revision, Hugging Face source, the default name, a 40-character commit, named nodes and `include` within the limits above, and no `exclude`, node selector, `segmentSizes` or conflict. For any other object the revision is left out of `entries` entirely, whatever else names it (a pin, a recipe, a loader's status or held copies, a removal), because a row for it could be imported without the object's filters. Such an object still blocks a purge of its revision, and a removal asked for that revision stays unacknowledged. The operator never changes or deletes an object it did not create.
- `locations` come from each loader's `/status`: `node` is the node name or `@seed` for the shared store. `state` is the loader's (`pending`, `downloading`, `partial`, `ready`, `error`), or `removed`, `blocked` for a purge. A target no loader answers for is `pending` with `error` `loader_unreachable` or `node_not_joined`. `error` is one of `origin_denied`, `not_found`, `disk_full`, `origin_unreachable`, `transfer_failed`, `removal_failed`, `in_use`, `loader_unreachable`, `loader_unsupported`, `node_not_joined`: never a path or a token.
- A live selection takes precedence over a cached copy at the same location. For `partial`, `selection_ready: true` means the loader has every requested file or file segment. A cached subset without a selection can also report `partial` with equal byte counts. Those counts alone do not establish readiness.
- A purge is reported with `removal_id` equal to the pin's `id` on every node and `@seed`, for as long as the pin is desired, including copies that were already absent. A missing location never confirms a purge.
- `applied_ids` are the pins whose object exists with exactly the pin's spec, plus removals whose object is gone.
- The repo of a held copy is remembered in ConfigMap `kindling-download-index` for as long as a loader holds the revision, because loaders report names only.

## Placement

The portal expresses fit; the operator decides. For each unplaced replica rank, a node is eligible when all of the following hold:

- its `KindlingNode` is Ready and `spec.schedulable` is true, and it is not `reservedFor` an exclusive contribution;
- the `match` fields pass: backend equal, `device_match` a case-insensitive substring of the device name, `arch_match` a glob on the device architecture, the memory range on total device memory, and `min_host_memory_bytes` (null or 0 adds no limit; a positive value needs a node whose inventory reports at least that much `hostMemoryBytes`, so an unreported or zero total fails); and `min_tesserax` is not above the engine version;
- `allocated + budget + headroom <= total` and `budget + headroom <= free`, where `free` is the device's free memory (the smaller of device free and host available memory on unified-memory boxes);
- in `Resource` GPU mode the node has a free device-plugin slot;
- no other replica of the same model is on the node, and the node did not already fail this replica at this `startSeq`;
- for `requires_rdma`, the node reports at least one RDMA interface.

Unplaced replicas are ordered by `memoryBytes` descending (largest variant budget for floating models), then model name, then index. When a model carries `variants`, each candidate node runs the first variant whose `match` and memory check pass with its own budget; the chosen variant name is recorded in `status.replicas[].variant` and its budget is charged to the node. A single-box replica goes to the eligible node with the most free memory (ties by node name). A multi-box replica picks the first group of eligible nodes that share a node class and (with RDMA) a network, takes the `ranks` nodes with the most free memory, and makes the lowest address the head. With no choice the replica stays `pending` with reason `no_fit` and is retried on every reconcile, so a node added later picks up waiting replicas.

Failover: a replica whose node has not been Ready for `failoverAfterSeconds`, or whose node is set `schedulable: false`, is deleted and placed again. A single-box replica that crashes records its node as failed for that `startSeq`. Healthy replicas are never moved.

High-availability rollouts: when HA is enabled for a single-rank `Auto` model (without a `ReadWriteOnce` model-data claim) and a replica is `running`, updates, `startSeq` restarts, cordoned or wrong-class moves on a Ready node, and rebalancing open a successor in `status.replicas[].next` instead of deleting the serving pod. Placement charges both the serving pod and the successor, prefers the replica's current node when it fits (unless the move/rebalance reason rules it out) and never rebalances on behalf of a successor. In `Resource` GPU mode, a successor never counts the serving pod's device-plugin slot as already held. Rebalancing relocates an HA-eligible serving replica only when another node can fit its successor; the old pod keeps serving until the successor swaps in and retires it, while the waiting larger model stays in `rebalancing`. If no destination node has spare capacity for the successor, the HA replica stays untouched and the larger model stays `no_fit`. If a successor fails or its node is lost or cordoned before it runs, its pod is deleted and its node is recorded in `failedNodes` while the old pod keeps serving (and a failed `rebalance` successor is cleared so rebalancing can pick another node or stop). If the old pod stops serving mid-replacement, the operator swaps to the placed successor immediately. In `/sync`, the replica keeps reporting its serving primary rank while attaching an optional `next` object (`trigger`, `start_seq`, `state`, `reason`, `node`, `catalog_id`, `progress`, `step`, `detail`) for the in-flight successor.

Pinning a replica to named nodes from the portal is not part of this protocol. `KindlingModel.spec.placement.nodes` already carries such a list for hand-written models; a later optional `nodes` field on a desired deployment would map onto it unchanged.

## Lending

The operator reports lending sessions and reconciles them against `desired.lend`.
For each running session, the operator opens an outbound tunnel to the relay and forwards SSH connections to port 22 on the Pod, keeping the tunnel open during eviction until the session ends.

The optional sync request field `lend` contains `enabled` and `sessions`. Consent comes from `KindlingCluster.spec.lend.enabled` (Helm `cluster.lend.enabled`, default `false`). Each session reports `{id, state, reason, host_key, node}` until the portal drops it. The node is `null` until placement.

The portal sends `desired.lend` only with consent and complete portal configuration. It contains `relay_url`, `relay_public_key`, `nodes` and `sessions`. Each session specifies `{id, label, class, image, memory_bytes, expires_at, token, evict}`. The node list limits new placements only. The portal uses `reclaim` to end existing sessions. If `desired.lend` or a session disappears, the operator deletes the affected Pods immediately.

The operator picks the first eligible node by name from `nodes`. Its `status.nodeClass` must match the requested class. The node must be Ready and schedulable with an empty `status.reservedFor`. It must have no model Pod or Pod requesting the GPU. The class must provide GPU access by resource or runtime class without privilege. The operator reserves the node with `status.reservedFor = "lend/<session id>"` until the session ends. If none fits, it reports `failed` with reason `no_idle_node` and never retries.

Each session gets one Pod named `kindling-lend-<16 hex of the session id>` in the release namespace. Only images starting with `ghcr.io/kindlingai/lend:` are allowed. The Pod never restarts. A non-null `memory_bytes` sets both the memory request and limit. Its `/work` is ephemeral. A read-only ConfigMap at `/run/kindling` supplies session and eviction files. The operator reports `running` once the Pod is Running and it has read the SSH host key from the Pod log. It records the final state in the ConfigMap until the portal drops the session.

## Usage

Gateways only route and count. Each gateway pod serves `GET :9090/internal/usage` (reachable by the operator only, see [security.md](security.md)) with its boot id and sealed 5-minute buckets. The operator sums request counters across gateway boot ids, joins them with token counts it scrapes from each running model's `/metrics` (`tessera:prompt_tokens_total`, `tessera:generation_tokens_total` and `tessera:prompt_tokens_cached_total`, using the internal key), and sends the result as `buckets`, resending a bucket only when it changed and acknowledging the token store after a successful sync. Cached prompt tokens are a subset of prompt tokens. An engine that omits the cached counter reports 0.

Counted requests live in operator memory: if the operator and a gateway both restart inside one bucket, that bucket undercounts.

## Errors

| Response | Operator behavior |
|---|---|
| network error, 5xx | back off 10, 20, 40, then 60 s; keep running the last desired state |
| 401 | condition `PortalLinked=False`, keep the last desired state, retry every 60 s |
| 426 | condition `PortalLinked=False` naming the supported protocol versions; same retry |
| 2xx | `status.portal.lastSyncTime`, `generation`, `appliedGeneration` updated; `PortalLinked=True` |

`kubectl get kindlingcluster default -o jsonpath='{.status.portal}'` shows the link state: `clusterId`, `generation`, `appliedGeneration`, `lastSyncTime`, `consecutiveFailures`, `error`.
