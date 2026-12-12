# Migrating hand-written manifests

For clusters that run Kindling pieces by hand today: a model-loader Deployment plus peer DaemonSet with per-node selection files, a mentat DaemonSet, and one Deployment per Tessera model pinned to a node. The operator replaces all of them with objects it owns. Do it in the order below; each step is safe to stop after.

The example is the home-ops layout (NAS-backed store, Sparks, Strix Halo, one RTX box). Adapt names to yours.

## 1. Keep the identities

Three things keep a migration cheap. Keep them identical and nothing is downloaded again and the mesh never splits:

- **Store path.** Set each class's `storeHostPath` to the directory the old DaemonSet used (for example `/var/mnt/models/model-loader`).
- **Node ids and the NAS subPath.** The operator starts loaders with `--node-id=$(NODE_NAME)`, as hand-written manifests usually do, and mounts the seed volume at `modelStore.seed.subPath`. Use the old subPath.
- **Mentat key.** Point `cluster.mentat.secretRef` at the Secret the old mentat used. Same key, same mesh; mentat pods replaced one at a time rejoin it.

## 2. Install the operator beside the old stack

Describe the hardware as node classes ([node-classes.md](node-classes.md)): one class per kind of box, with the tolerations the old DaemonSets used, `gpu.resourceName` equal to what old pods requested, and `rdma.resourceName` for multi-box. Add `modelStore.seed` when you have a NAS ([model-store.md](model-store.md)), `hfTokenSecretRef` for gated repos and the old extra loader flags in `modelStore.extraArgs` and `seed.rootExtraArgs`. Leave the hardware dependency toggles off when device plugins already exist; the operator uses the resources they advertise.

Install in a new namespace and leave the old workloads running. The two stacks conflict on the host ports of mentat (6379 and 6380) and on the NAS volume. The new root loader stays Pending until its PVC binds (step 3); new mentat pods stay not Ready on a node while the old mentat still holds the ports (step 6).

## 3. Move the NAS volume

A `Retain` PersistentVolume claimed by the old namespace cannot bind a new claim until released:

1. Scale the old root loader to 0 and delete the old PVC.
2. Release the volume: `kubectl patch pv models-nas --type=json -p '[{"op":"remove","path":"/spec/claimRef"}]'`.
3. Create the PVC in the release namespace with the same `volumeName` (and `storageClassName: ""`), so it binds to the same PV.

Never let a GitOps prune or delete the PV or PVC while moving them (`argocd.argoproj.io/sync-options: Prune=false,Delete=false`).

## 4. Weights: catalog and selections become `KindlingWeights`

For every catalog entry and revision, create one `KindlingWeights` ([model-store.md](model-store.md)). `nodes.names` is the set of nodes whose selection file names that entry; `include` comes from the selection's `[[partial]]`. Where nodes differ in `include` for one (name, revision), emit one object per distinct include list. Entries on no node get `nodes: {names: []}` (catalog only, so they still land on the NAS with `mirror: All`). Weights of models served by a `KindlingModel` need no object: their recipes pin them.

Check that every `KindlingWeights` becomes `Ready` and that disk use on the nodes did not grow before moving on: the held segments are found at the same store path, so nothing should be fetched.

## 5. Keep clients that wait on the loader

Init containers that poll `http://model-loader-local.<ns>.svc:7762/status` keep working if the old Service name resolves to the new one. Leave one object in the old namespace:

```yaml
apiVersion: v1
kind: Service
metadata: {name: model-loader-local, namespace: models}
spec: {type: ExternalName, externalName: kindling-model-loader-local.kindling-system.svc.cluster.local}
```

and allow those namespaces to reach the loader in `networkPolicy.modelLoader.extraFrom` ([security.md](security.md)). Remove it when no manifest references it.

## 6. Retire the loader and mentat manifests

Delete the old loader Deployment and DaemonSet, the headless Service and the catalog and selection ConfigMaps. Retire mentat one node at a time, for example by narrowing the old DaemonSet's `nodeSelector` node by node: the old pod on a node must be gone before the new one there can bind the host ports. Wait for `kubectl get kindlingnodes` to show the node Ready before the next, then delete the old DaemonSet. Later mentat template changes are rolled by the operator itself.

## 7. Tessera models become `KindlingModel`

Per app: one `KindlingModel` in the release namespace with `placement.mode: Manual` and the node the Deployment was pinned to.

- The recipe is the app's recipe, or a minimal one: `[weights] hf = "<repo>@<revision>"` plus `[serve]` keys equal to today's flags. A flag with no recipe key goes in `extraArgs`.
- `image` only where the app pins another Tessera than `cluster.engine.image`. `compactMemory: true` where the old Deployment had a `compact-memory` init container.
- `apiKeySecretRef` points at the app's key Secret, copied into the release namespace.
- Drop the model's `wait-model` init container, the selection file and the `--model` path: the operator and Tessera's loader socket replace them.
- The Service is `<model>.<release namespace>.svc:8080`. Update routers (for example LiteLLM `api_base`) to `http://<model>.<ns>.svc:8080/v1` and allow the router's namespace in `networkPolicy.model.extraFrom`.
- Convert one model at a time: delete the old Deployment first, because two pods cannot hold the same GPU memory. On unified-memory boxes, never start two models on one node that together exceed the box; overcommit has taken nodes NotReady.

Workloads that are not Tessera (ComfyUI, other engines) keep their manifests and use `KindlingWeights` to get their files; they read the store through hostPath exactly as before.

## 8. Portal

Linking a migrated cluster is a values change ([install.md](install.md)): create the cluster in the portal, store the token, set `cluster.portal`. Hand-written `KindlingModel`s keep running unchanged with the offline limits. Where you want automatic placement, create the deployment in the portal and delete the hand-written object. This step needs the 0.2.0 operator; see [releases.md](releases.md).

## Rollback

Until step 6, the old stack runs untouched: delete the `KindlingCluster` and the release and nothing is lost. After step 6, the files are still on the nodes and the NAS, so redeploying the old manifests with the same store paths starts without a download.
