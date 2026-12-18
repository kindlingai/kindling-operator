# Model store

model-loader keeps verified model segments on every node (`storeHostPath`) and serves them to Tessera over a unix socket in that directory and to other nodes over HTTP on port 7762. The operator runs it as the DaemonSet `kindling-model-loader-<class>` and gives it two ConfigMaps in the release namespace:

- `kindling-model-catalog` (`catalog.toml`): every known (name, revision) and where it comes from. Built from every `KindlingWeights` and every `KindlingModel` recipe (`[weights] hf`, optional `[weights] magnet`, and extra repos pinned as `owner/name@<commit>`). A model with `spec.profile` adds only the weights that profile resolves to; without one, the weights of every `[profile.*]` are added.
- `kindling-model-selection` (`<node>.toml`, one key per joined node): what each node must hold. Built from the `nodes` of each `KindlingWeights`.

Loaders re-read both files every pass, so adding or editing a model never restarts a loader pod. When a loader's `/status` reports `download_control: true`, its selection may also carry `[[remove]]` entries (`id`, `model`, `revision`) that purge an exact revision the portal asked to remove (see [portal-protocol.md](portal-protocol.md#downloads)); the loader answers in `removals` and lists everything it holds in `held`. Older loaders never get the field.

Tessera pods need no selection entry: they ask the node's loader for exactly the files and ranges their recipe needs.

Two objects naming the same (name, revision) with different sources conflict: the later-created one gets condition `Conflict` and is left out.

## Starting a model

A new replica starts only after the loader on every node of its ranks lists the weights the recipe pins (`[weights] hf` and `[weights.extra]`, narrowed by `spec.profile` and its overlays). The loader re-reads the catalog ConfigMap on its own schedule, so a model created a moment ago can reach a node before the loader has seen it. Tessera then asks a loader that has not seen the model yet. The gate removes that race. It reads no weights: Tessera still fetches only the ranges it needs.

Each node agent reads its loader's catalog through the local socket (`model-loader.sock` in the store directory, which the agent mounts) and writes `KindlingNode.status.catalog`:

```yaml
status:
  catalog:
    observedAt: "2026-12-12T10:00:00Z"
    pins: ["0f3a9c2b7d41e865", ...]   # one hash per catalog entry, sorted
```

A hash covers name, revision and source, so the status carries no repository names, magnet URIs, or URLs. When the loader does not answer, `pins` is replaced by `error: loader_unreachable`.

While a replica waits, it has `state: pending`, `reason: waiting_for_catalog`, and `catalogWait`, a list with `node`, `phase`, `reason`, `message` and, for a missing pin, `repo` and `revision`. The model gets the condition `CatalogReady` with the first reason and the message. Reasons by `phase`:

| phase | reason | meaning |
| --- | --- | --- |
| `agent` | `report_missing` | the node agent has not reported a catalog (an agent older than the operator) |
| `agent` | `report_stale` | the last report is older than 90 s |
| `loader` | `loader_unreachable` | the agent cannot read the loader's socket |
| `catalog` | `catalog_missing` | the loader does not list `repo@revision` yet |

Waiting spends no restart attempt and creates no pod. A multi-node replica creates all its ranks in one pass or none. A running replica is never restarted by the gate: when a spec edit would restart it while a loader lags, it keeps serving with `catalogWait` and a message that starts with `update held`, and rolls once the loaders list the new pins.

A Qwen3-TTS recipe must pin its tokenizer as `codec_path = "Qwen/Qwen3-TTS-Tokenizer-12Hz@<commit>"` under `[weights.extra]` or the selected `[profile.<name>.weights.extra]`. Without a `spec.profile`, the base and every profile are checked. A recipe that lacks it gets `missing_speech_codec`. Other recipes have no extra requirement.

## `KindlingWeights`

For workloads the operator does not run (ComfyUI, hand-written Deployments, anything that waits on the loader), and to pre-seed weights before a model starts.

```yaml
apiVersion: kindlingai.dev/v1alpha1
kind: KindlingWeights
metadata: {name: qwen3-vl-30b, namespace: kindling-system}
spec:
  source:
    huggingFace: {repo: Qwen/Qwen3-VL-30B-A3B-Instruct-FP8}              # optional with p2p
    p2p: {magnet: "magnet:?xt=urn:btmh:1220..."}                         # optional; or {http: {url: ...}} alone
  revision: d9748a51ae66354c4dad665aab2c71f26cf2c8cd                     # pinned, required
  include: ["*.safetensors", "*.json"]                                   # globs; both empty = everything
  nodes: {names: [spark-5]}                                              # or {selector: {...}}; empty = catalog only
```

`status.nodes` mirrors the loader state per node (`bytesDone`, `bytesTotal`, `error`); the object is `Ready` when every targeted node is ready or partial. The files live at `<storeHostPath>/models/<name>/<revision>` (`status.path`). `name` defaults to the Hugging Face repo with `/` replaced by `--`, or `metadata.name` for `http` and `p2p`-only sources. `source` accepts `huggingFace` alone, `p2p` alone, `huggingFace` and `p2p` together, or `http` alone (`http` cannot combine with `huggingFace` or `p2p`, and `p2p.magnet` must be a `magnet:?` URI with a valid `urn:btmh:1220...` or `urn:btih:...` info-hash). `segmentSizes` (`[{path, size}]`) overrides the transfer segment of a file; sizes are multiples of 4096 between 4096 and 64 MiB, otherwise the object is `InvalidSource`.

Gated Hugging Face repos need `cluster.modelStore.hfTokenSecretRef`. Mount-time extras go in `cluster.modelStore.extraArgs` (for example `["--dedup=copy"]`).

## Peer-to-peer distribution

Peer-to-peer downloads are enabled by default in `model-loader` for catalog entries with a `p2p.magnet` URI (or `[weights].magnet` in a `KindlingModel` recipe), and seeding is off by default. Configure cluster-wide peer-to-peer behavior under `cluster.modelStore.p2p`:

```yaml
cluster:
  modelStore:
    p2p:
      enabled: true                  # false passes --no-p2p to root and node loaders
      seed: false                    # true passes --p2p-seed (opt in to public seeding)
      downloadRate: "50M"            # --p2p-rate (optional bytes/sec cap)
      seedRate: "10M"                # --p2p-seed-rate (optional upload cap)
      port: 6881                     # --p2p-port and container port `p2p` (optional)
```

When `p2p.enabled` is `false`, `model-loader` receives `--no-p2p`: dual-source (`huggingFace` + `p2p`) entries fall back to Hugging Face, and `p2p`-only `KindlingWeights` objects receive condition `Ready=False` (`InvalidSource`) reporting that peer-to-peer downloads are disabled on the cluster. NAT-PMP port mapping (`--p2p-port-map`) is never enabled in Kubernetes. When `networkPolicy.enabled` is `true`, egress is already open for outbound peer-to-peer downloads; setting a non-zero `p2p.port` also exposes container port `p2p` and opens TCP ingress on that port in the `kindling-model-loader` NetworkPolicy.

## Shared NAS seed store

By default the scheduler prefers joined nodes with a fast default route. RDMA link speed and count break ties. This is a preference, not a requirement. If the NAS uses a different network, set `modelStore.seed.rootAffinity` to choose the root's placement instead.

Without a seed, every node pulls from the origin (or from peers that already hold a segment). With one, the bytes cross the WAN once and every node reads them from the NAS:

```
origin ──> root loader ──> NAS volume ──(read-only mount)──> every node loader ──> Tessera
```

```yaml
cluster:
  modelStore:
    seed:
      claimName: models-nas          # ReadWriteMany PVC in the release namespace
      subPath: model-loader
      mirror: All                    # All: mirror the whole catalog; OnDemand: only what nodes ask for
      rootAffinity:                  # core/v1 Affinity, e.g. keep the root next to the NAS
        nodeAffinity: {...}
      rootExtraArgs: ["--dedup=copy", "--pull-workers=16"]
      rootResources: {}              # default memory limit 2Gi
```

The operator adds one Deployment `kindling-model-loader-root` (one replica, `Recreate`, the volume read-write, `--mode=root`, node id `kindling-root`) and starts node loaders in `--mode=peer` with `--seed-store=/seed` (the PVC mounted read-only). Node loaders read verified segments from the seed first, then from peers, and only the root (or a node without a seed) talks to the origin; `HF_TOKEN` goes to the root only.

To provision a retained `kindling-seed` claim, replace `claimName` with `size: 2Ti` and `storageClassName: shared`. Choose a class that supports ReadWriteMany. Omit the class to use the default. For a preallocated volume, use `volumeName` with `size`. The operator leaves the claim in place when you disable the seed or remove the cluster. Creation settings must match on reinstall. To switch stores, use an existing `claimName`. Back up the store before deleting the namespace.

For an existing NFS export, Helm can also create a static volume. Install the NFS CSI driver first or enable `csi-driver-nfs.enabled`. Point `subPath` at the directory that contains the loader store. Keep only one writer on that directory.

```yaml
cluster:
  modelStore:
    seed:
      size: 2Ti
      nfs: {server: nas.example.org, share: /models, mountOptions: [nfsvers=4.1]}
      subPath: model-loader
      mirror: OnDemand
```

The default `OnDemand` mode fetches weights as nodes request them. Cache limits apply to local loaders only. The shared store needs its own capacity monitoring. A weights pin made in the portal also selects its revision (with its `include` globs) on the root, so a pin with no node keeps the files on the shared store only.

NFS caveat: nodes read files the root is still writing. A segment is marked held only after it is synced, and a reader that sees a held segment whose bytes are not yet visible fails the hash check and falls through to the next source. If that happens often, mount the volume with `actimeo=0` in the PV `mountOptions`.

## Discovery

`cluster.modelStore.discovery` selects how loaders find each other:

- `K8s` (default): the headless Service `kindling-model-loader` (port 7762) lists every loader pod.
- `Mentat`: loaders use the node's mentat (`--discovery=mentat --mentat-url=http://127.0.0.1:6380`, optional `mentatPreferTags` such as `["connectx","lan"]` to prefer a fabric). This runs the loaders on the host network.

The Service `kindling-model-loader-local` has `internalTrafficPolicy: Local`, so clients (including pods in other namespaces, for example `wait-model` init containers) reach the loader on their own node. Reach it across namespaces through an `ExternalName` Service and allow the namespace in `networkPolicy.modelLoader.extraFrom` ([security.md](security.md)).
