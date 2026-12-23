# Install

The chart is `oci://ghcr.io/kindlingai/charts/kindling-operator`. It installs the operator, the four CRDs and a `KindlingCluster` named `default`; the operator renders everything else (node agents, model-loader, mentat, models) into the release namespace. Requires Kubernetes 1.29 or newer.

Pick the release namespace once: every object the operator creates lives there (these docs use `kindling-system`). The operator labels it `pod-security.kubernetes.io/enforce: privileged` itself, because node agents, model-loader and mentat use `hostPath`, `hostNetwork` and privileged containers. When a GitOps tool owns the namespace, set that label there too.

## Two modes

| | Offline | Portal |
|---|---|---|
| `cluster.portal` | absent | `url` and `tokenSecretRef` |
| Node classes, node agents, model-loader, NAS seed store, mentat | yes | yes |
| `KindlingWeights` (pre-seed weights on chosen nodes) | yes | yes |
| `KindlingModel` with `placement.mode: Manual` (pinned by hand) | yes | yes |
| Multi-box models (`ranks > 1`) | yes | yes |
| Automatic placement, replica balancing, failover re-placement | no | yes |
| Gateway, API keys, usage, catalog, donate, contributions | no | yes |

Offline mode needs no account and makes no outbound calls beyond what model-loader does to fetch weights. Portal mode is described in [portal-protocol.md](portal-protocol.md); which release ships which part is in [releases.md](releases.md). A cluster can start offline and be linked later by setting `cluster.portal`; hand-written models keep working with the offline limits (pinned by hand, own Service, not routed by the gateway, not metered, not reported unless `portal.reportManualModels` is set).

## Offline

Pick the GPU workers to use. For example, run `kubectl label node worker-1 kindlingai.dev/inference=true` and save the following as `values.yaml`. Without an inference selector or a [manual class](node-classes.md), Kindling lists hardware in `KindlingCluster.status.discoveredNodes` but does not join workers.

```yaml
cluster:
  discovery:
    inferenceSelector: {matchLabels: {kindlingai.dev/inference: "true"}}
  # modelStore:
  #   hfTokenSecretRef: {name: model-loader-hf-token, key: token}   # gated Hugging Face repos
```

```sh
helm install kindling-operator oci://ghcr.io/kindlingai/charts/kindling-operator \
  --namespace kindling-system --create-namespace -f values.yaml
kubectl get kindlingcluster default
kubectl get kindlingnodes
```

Every key under `cluster` except `create` is a field of the `KindlingCluster` spec ([crds.md](crds.md)). Because the CRDs and their custom resource cannot be created in one Helm manifest on first install, the chart applies the `KindlingCluster` with a post-install/post-upgrade Job (`applyJob.image`, default `registry.k8s.io/kubectl`). The object is not part of the release.

Next steps: declare weights ([model-store.md](model-store.md)), then models:

```yaml
apiVersion: kindlingai.dev/v1alpha1
kind: KindlingModel
metadata: {name: embeddings, namespace: kindling-system}
spec:
  recipe:
    json: |
      {"schema": "2.0.1", "kind": "model",
       "model": {"id": "my-embedder", "title": "my-embedder", "workload": "embed"},
       "variants": [{"name": "default",
         "weights": {"hf": "org/model@<40-hex commit>"},
         "serve": {"task": "embed"}}]}
  workload: embed
  replicas: 1
  placement: {mode: Manual, nodes: [[spark-4]]}
```

The operator creates Service `embeddings` on port 8080. `kubectl get kindlingmodel embeddings -o yaml` shows each replica's state (`fetching`, `loading`, `running`, ...).

## Argo CD

Set this in the chart values so Argo CD tracks `KindlingCluster/default` and follows its owner references to the mentat, model-loader and encoder workloads:

```yaml
applyJob:
  enabled: false
```

Allow `kindlingai.dev/KindlingCluster` in the AppProject's `clusterResourceWhitelist`. Sync the CRDs with the chart or install them first. Argo CD applies the cluster manifest directly, without a bootstrap Job. Plain `helm install` needs the default Job unless the CRDs already exist.

On the Argo CD **Application**, enable server-side diff. Kubernetes fills in defaults inside `spec.nodeClasses`; comparing the raw list can leave a healthy cluster `OutOfSync` after a successful sync.

```yaml
metadata:
  annotations:
    argocd.argoproj.io/compare-options: ServerSideDiff=true
```

For an existing Argo CD install, keep the same release name, namespace and cluster values and sync in place. Do not use Force or Replace. Verify the UID with `kubectl get kindlingcluster default -o jsonpath='{.metadata.uid}'` before and after. The cluster is protected from pruning and application deletion because deleting it removes the workloads it owns. `cluster.create: false` still omits the cluster in either mode.

## Portal

1. Open [Kubernetes](https://app.kindlingai.dev/kubernetes), choose **Connect a cluster**, name it and select **Get setup token**. Copy the token now. You won't see it again.
2. Follow the portal instructions to store the token in the `kindling-portal` Secret in the release namespace. Keep it out of `values.yaml` and shell history.
3. Add `portal` under the existing `cluster` key in `values.yaml` and run `helm upgrade`:

```yaml
cluster:
  portal:
    url: https://app.kindlingai.dev
    tokenSecretRef: {name: kindling-portal, key: token}
```

Deployments are then created in the portal; the operator receives them as portal-managed `KindlingModel` objects (label `kindlingai.dev/managed-by: portal`) with `placement.mode: Auto`. Do not edit those objects; the portal owns them.

Models you wrote by hand stay private by default. Set `portal.reportManualModels: true` to list them in the portal as read-only entries. The operator sends only each model's name, workload, desired replica count (including 0), memory budget, and the node, state and resident bytes of each rank. Recipes, arguments, environment, secrets and logs are never sent. The portal does not manage these models, count them in its placement or route traffic to them. Setting the field back to `false` stops the reports, and the portal drops what it held.

### Exposing the gateway

In portal mode, the operator creates `Service/kindling-gateway` on port `8080` (`cluster.gateway.serviceType`, default `ClusterIP`; `cluster.gateway.replicas`, default `2`). To expose it outside the cluster, enable either `gateway.ingress` (`networking.k8s.io/v1`) or `gateway.httpRoute` (`gateway.networking.k8s.io/v1`):

```yaml
gateway:
  httpRoute:
    enabled: true
    parentRefs:
      - group: gateway.networking.k8s.io
        kind: Gateway
        name: public
        namespace: nginx-gateway
        sectionName: https
    hostnames: [api.example.com]
    # Required when networkPolicy.enabled and networkPolicy.gateway.clientsFrom is set:
    ingressFrom:
      - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: nginx-gateway}}
```

The gateway buffers request bodies up to 64 MiB and proxies SSE and WebSocket streams, so configure your Ingress or Gateway controller timeouts and body-size limits accordingly. Use `extraObjects` for controller-specific companion resources such as `SnippetsFilter`, `ClientSettingsPolicy`, or `ReferenceGrant`.

## Image pull secrets

Set `imagePullSecrets: [{name: regcred}]`. It applies to the operator and every pod the chart and operator create, unless `cluster.imagePullSecrets` is set.

## Upgrade

`helm upgrade` with the new `--version`. CRDs carry `helm.sh/resource-policy: keep` and are upgraded by the chart (`crds.install: true`). Set `crds.install: false` when you manage CRDs yourself and apply `charts/kindling-operator/templates/crds/*.yaml` first (strip the Helm `if` wrapper). The operator runs as one replica with `Recreate`; a restart pauses reconciliation, not the pods it created.

Changing `modelStore.image`, `mentat.image` or node class fields rolls the matching DaemonSets. Mentat is the exception: its DaemonSet uses `OnDelete`, and the operator replaces mentat pods one at a time, only on nodes that host no multi-box rank, so a running multi-box model is never cut. Nodes that wait carry the condition `MentatUpdatePending`.

Changes to model pod settings such as the engine image or pull secrets replace one replica at a time across the cluster. A single-replica service is unavailable while it reloads. If an update stalls, check `status.replicas[].updating` on the KindlingModels and fix or roll back the affected settings before the next service rolls.

## Release channels

Portal-connected clusters automatically track signed component releases (`tessera`, `model-loader`, and `mentat`) on the `stable` channel by default. Set `cluster.channel` to `canary` to opt into canary releases, or `pinned` to keep all configured image tags fixed:

```yaml
cluster:
  channel: stable   # stable (default) | canary | pinned
  portal: {tokenSecretRef: {name: kindling-portal, key: token}}
```

You can also override only the engine track via `cluster.engine.channel` (`stable` or `canary`), or pin any single component by specifying a digest (`@sha256:...`) or custom repository on its `image` field. A `KindlingModel` with its own `image` stays pinned. Offline clusters (without `cluster.portal`) never contact a portal and keep configured images pinned.

The operator checks the signed channels at startup and every 5 minutes, using each component's configured image tag as a minimum floor. If `canary` cannot be verified, it falls back to `stable`. Resolved versions are recorded in `status.channel`, `status.engineChannel`, `status.engineVersion`, `status.loaderVersion`, and `status.mentatVersion` (with condition `ChannelsReady`) before workloads roll, so versions never move backwards within a channel across restarts or portal outages.

To freeze a cluster on specific versions, set `cluster.channel: pinned` (and remove any `cluster.engine.channel` override) with the image tags you want.

### Maintenance windows

To hold automatic channel updates, hash-driven model replica restarts, and mentat pod rolls until a scheduled time, configure `cluster.maintenance`:

```yaml
cluster:
  maintenance:
    windows:
      - days: [Sat, Sun]
        start: "02:00"
        durationMinutes: 240
```

- All times and days are UTC; the portal shows and edits them in your local time. Each window opens on a matching UTC day at `start` (`HH:MM`, 24-hour UTC) and stays open for `durationMinutes` (1 to 1440), so a window may cross midnight. Omit `days` or leave it empty to match every day. At most 16 windows are allowed.
- Leaving `maintenance` unset or `windows` empty means always open. An invalid schedule counts as closed and sets condition `MaintenanceWindow=False` with reason `Invalid`.
- Outside the window, the operator keeps the recorded channel versions (listing offered newer versions under `status.maintenance.pending`), holds hash-driven restarts of running model replicas with a message showing the next opening time, and holds mentat pod deletes. A brand-new cluster with no recorded channel version adopts at once, and a replica that started rolling inside the window finishes after it closes.
- Explicit user actions and recovery are never held: new deployments, scaling, `startSeq` restarts (including portal edits and Restart), failover, crash restarts, cordon and class moves, and rebalancing apply at once. Chart upgrades still roll the operator, gateway, node agents, and loaders through Kubernetes while model pods wait for the window.
- When connected to the portal, a cluster-level `cluster.maintenance` takes precedence over the portal schedule and is shown read-only in the portal. Without `cluster.maintenance`, the operator applies the schedule from the portal.

### High-availability rollouts

To replace running single-node `Auto` replicas without dropping traffic, enable `cluster.rollout.highAvailability`:

```yaml
cluster:
  rollout:
    highAvailability: true
```

- When enabled, updates, `startSeq` restarts, cordoned or wrong-class node moves on a Ready node, and rebalancing start a replacement pod first, wait until it serves, swap traffic to it, and retire the old pod on the following pass.
- Applies to `placement.mode: Auto` single-rank (`ranks: 1`) replicas that mount no model-data claim or a `ReadWriteMany` claim. Multi-node (`ranks > 1`) and `Manual` models continue restarting in place.
- Starting a second copy needs spare memory (and a spare GPU slot in `Resource` mode) on the current node or another eligible node. When no node fits, the change waits while the old pod keeps serving; free capacity or turn HA off for that deployment to restart in place.
- Precedence is `KindlingModel.spec.rollout.highAvailability`, then `cluster.rollout.highAvailability`, then the portal cluster default, then `false`. Toggling HA never restarts running pods.

## Uninstall

```sh
helm uninstall kindling-operator -n kindling-system
```

This leaves the CRDs, the `KindlingCluster` and everything the operator runs, so a failed upgrade never takes models down. To remove the workloads, delete the cluster object first, then the release:

```sh
kubectl delete kindlingcluster default
helm uninstall kindling-operator -n kindling-system
kubectl delete crd kindlingclusters.kindlingai.dev kindlingnodes.kindlingai.dev \
  kindlingweights.kindlingai.dev kindlingmodels.kindlingai.dev   # deletes every custom resource
```

Model files stay on each node at `storeHostPath` and on the seed volume; delete them by hand when you no longer need them.
