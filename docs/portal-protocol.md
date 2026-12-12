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
 "buckets": []}
```

- `nodes` comes from `KindlingNode`: `machine` is `status.inventory`, `live` is `status.live` (`null` when the agent has no recent figures), `net` is `status.net`, in the shapes of the portal's agent protocol (`MachineInventory`, `LiveTelemetry`, `NetInventory`). `encoder` is `null` or the node's encoder state.
- `replicas` comes from the status of portal-managed `KindlingModel` objects. `instance_id` is the stable 12-character id of each (replica, rank).
- `buckets` are usage buckets (requests, tokens, busy time) merged from gateways; see Usage.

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
                    "workload": "llm", "gated": false, "recipe_toml": "…", "budget_bytes": 0, "disk_bytes": 0,
                    "min_tesserax": "0.7.2", "knobs": {}, "replicas": 2, "ranks": 1, "requires_rdma": false,
                    "match": {"backend": "cuda", "device_match": "", "arch_match": "",
                              "min_memory_bytes": null, "max_memory_bytes": null}}],
   "donate": null, "contributions": []}}
```

`ranks` is the model's node count; `keys` are the account's live API keys as `{id, sha256}` (never plaintext); `mentat_secret` derives from the cluster, so every operator of that cluster agrees on it. `donate` and `contributions` belong to the encoder stage and are `null` and empty until then.

Machine ids returned in `nodes` are stored in `KindlingNode.status.machineId`.

## Applying desired state

The operator writes `{generation, desired}` to Secret `kindling-portal-state` first, then reconciles, then reports `applied_generation` on the next sync. At startup it loads that Secret and reconciles from it before the first sync.

| Desired | Becomes |
|---|---|
| each `deployments[]` entry | a `KindlingModel` named `name`, labels `kindlingai.dev/managed-by: portal` and `kindlingai.dev/deployment-id`, annotation `kindlingai.dev/match` (the `match` JSON); `recipe.toml`, `workload`, `knobs`, `memoryBytes = budget_bytes`, `replicas`, `ranks`, `startSeq` and `placement.mode: Auto`; `apiKeySecretRef` to Secret `kindling-internal-key` (32 random bytes, generated once) |
| a portal-managed model absent from `deployments[]` | deleted |
| a model with the portal labels whose id is not in `deployments[]` | not reconciled; condition `NotInPortal` |
| `keys` | Secret `kindling-gateway-keys` (JSON array of `{id, sha256}`), read by the gateways |
| `mentat_secret` | Secret `kindling-mentat`, unless `cluster.mentat.secretRef` is set |

Hand-written `KindlingModel`s are never touched. Nodes appear in the portal as machines keyed by (cluster, node); a node missing from a sync is revoked there.

## Placement

The portal expresses fit; the operator decides. For each unplaced replica rank, a node is eligible when all of the following hold:

- its `KindlingNode` is Ready and `spec.schedulable` is true, and it is not `reservedFor` an exclusive contribution;
- the `match` fields pass: backend equal, `device_match` a case-insensitive substring of the device name, `arch_match` a glob on the device architecture, the memory range on total device memory; and `min_tesserax` is not above the engine version;
- `allocated + budget + headroom <= total` and `budget + headroom <= free`, where `free` is the device's free memory (the smaller of device free and host available memory on unified-memory boxes);
- in `Resource` GPU mode the node has a free device-plugin slot;
- no other replica of the same model is on the node, and the node did not already fail this replica at this `startSeq`;
- for `requires_rdma`, the node reports at least one RDMA interface.

Unplaced replicas are ordered by `memoryBytes` descending, then model name, then index. A single-box replica goes to the eligible node with the most memory left after the budget (ties by node name). A multi-box replica picks the first group of eligible nodes that share a node class and (with RDMA) a network, takes the `ranks` nodes with the most free memory, and makes the lowest address the head. With no choice the replica stays `pending` with reason `no_fit` and is retried on every reconcile, so a node added later picks up waiting replicas.

Failover: a replica whose node has not been Ready for `failoverAfterSeconds`, or whose node is set `schedulable: false`, is deleted and placed again. A single-box replica that crashes records its node as failed for that `startSeq`. Healthy replicas are never moved.

Pinning a replica to named nodes from the portal is not part of this protocol. `KindlingModel.spec.placement.nodes` already carries such a list for hand-written models; a later optional `nodes` field on a desired deployment would map onto it unchanged.

## Usage

Gateways only route and count. Each gateway pod serves `GET :9090/internal/usage` (reachable by the operator only, see [security.md](security.md)) with its boot id and sealed 5-minute buckets. The operator sums request counters across gateway boot ids, joins them with token counts it scrapes from each running model's `/metrics` (`tessera:` counters, using the internal key), and sends the result as `buckets`, resending a bucket only when it changed and acknowledging the token store after a successful sync.

Counted requests live in operator memory: if the operator and a gateway both restart inside one bucket, that bucket undercounts.

## Errors

| Response | Operator behavior |
|---|---|
| network error, 5xx | back off 10, 20, 40, then 60 s; keep running the last desired state |
| 401 | condition `PortalLinked=False`, keep the last desired state, retry every 60 s |
| 426 | condition `PortalLinked=False` naming the supported protocol versions; same retry |
| 2xx | `status.portal.lastSyncTime`, `generation`, `appliedGeneration` updated; `PortalLinked=True` |

`kubectl get kindlingcluster default -o jsonpath='{.status.portal}'` shows the link state: `clusterId`, `generation`, `appliedGeneration`, `lastSyncTime`, `consecutiveFailures`, `error`.
