# Model store

model-loader keeps verified model segments on every node (`storeHostPath`) and serves them to Tessera over a unix socket in that directory and to other nodes over HTTP on port 7762. The operator runs it as the DaemonSet `kindling-model-loader-<class>` and gives it two ConfigMaps in the release namespace:

- `kindling-model-catalog` (`catalog.toml`): every known (name, revision) and where it comes from. Built from every `KindlingWeights` and every `KindlingModel` recipe (`[weights] hf` and extra repos pinned as `owner/name@<commit>`). A model with `spec.profile` adds only the weights that profile resolves to; without one, the weights of every `[profile.*]` are added.
- `kindling-model-selection` (`<node>.toml`, one key per joined node): what each node must hold. Built from the `nodes` of each `KindlingWeights`.

Loaders re-read both files every pass, so adding or editing a model never restarts a loader pod. Tessera pods need no selection entry: they ask the node's loader for exactly the files and ranges their recipe needs.

Two objects naming the same (name, revision) with different sources conflict: the later-created one gets condition `Conflict` and is left out.

## `KindlingWeights`

For workloads the operator does not run (ComfyUI, hand-written Deployments, anything that waits on the loader), and to pre-seed weights before a model starts.

```yaml
apiVersion: kindlingai.dev/v1alpha1
kind: KindlingWeights
metadata: {name: qwen3-vl-30b, namespace: kindling-system}
spec:
  source: {huggingFace: {repo: Qwen/Qwen3-VL-30B-A3B-Instruct-FP8}}   # or {http: {url: ...}}
  revision: d9748a51ae66354c4dad665aab2c71f26cf2c8cd                   # pinned, required
  include: ["*.safetensors", "*.json"]                                  # globs; both empty = everything
  nodes: {names: [spark-5]}                                            # or {selector: {...}}; empty = catalog only
```

`status.nodes` mirrors the loader state per node (`bytesDone`, `bytesTotal`, `error`); the object is `Ready` when every targeted node is ready or partial. The files live at `<storeHostPath>/models/<name>/<revision>` (`status.path`). `name` defaults to the repo with `/` replaced by `--`. `segmentSizes` (`[{path, size}]`) overrides the transfer segment of a file; sizes are multiples of 4096 between 4096 and 64 MiB, otherwise the object is `InvalidSource`.

Gated Hugging Face repos need `cluster.modelStore.hfTokenSecretRef`. Mount-time extras go in `cluster.modelStore.extraArgs` (for example `["--dedup=copy"]`).

## Shared NAS seed store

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

The seed requires model-loader 0.3.0 or newer. The PVC and its PersistentVolume are yours: the chart can install `csi-driver-nfs` (`csi-driver-nfs.enabled`) but never creates the volume.

NFS caveat: nodes read files the root is still writing. A segment is marked held only after it is synced, and a reader that sees a held segment whose bytes are not yet visible fails the hash check and falls through to the next source. If that happens often, mount the volume with `actimeo=0` in the PV `mountOptions`.

## Discovery

`cluster.modelStore.discovery` selects how loaders find each other:

- `K8s` (default): the headless Service `kindling-model-loader` (port 7762) lists every loader pod.
- `Mentat`: loaders use the node's mentat (`--discovery=mentat --mentat-url=http://127.0.0.1:6380`, optional `mentatPreferTags` such as `["connectx","lan"]` to prefer a fabric). This runs the loaders on the host network.

The Service `kindling-model-loader-local` has `internalTrafficPolicy: Local`, so clients (including pods in other namespaces, for example `wait-model` init containers) reach the loader on their own node. Reach it across namespaces through an `ExternalName` Service and allow the namespace in `networkPolicy.modelLoader.extraFrom` ([security.md](security.md)).
