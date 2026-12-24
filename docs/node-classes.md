# Node classes and GPU access

## Hardware discovery

Start with `kubectl get kindlingcluster default -o yaml`. `status.discoveredNodes` shows detected GPU workers and why they joined or stayed out. Discovery reads Kubernetes labels, device resources and RuntimeClasses. It does not install a probe on unselected workers or send their inventory to the portal.

```yaml
cluster:
  discovery:
    inferenceSelector: {matchLabels: {kindlingai.dev/inference: "true"}}
    donationSelector: {matchLabels: {kindlingai.dev/donation: "true"}}
    excludeSelector: {matchLabels: {kindlingai.dev/exclude: "true"}}
    profiles:
      amd-strix-halo:
        gpu: {resourceName: squat.ai/amdgpu, supplementalGroups: [44]}
        diskBudget: "65%"
```

Use nonempty Kubernetes label selectors. Only matching GPU workers join automatically. Exclusion wins even over manual classes. Removing consent stops affected replicas, including all ranks of a distributed replica. Set `enabled: false` to use manual classes alone.

### Donation

Donation is the portal's decision for each worker through a separate grant. Joining never grants it. The operator reports one `donation_policy` per worker, and the portal shows the reason when it blocks a grant:

| Policy | Meaning |
|---|---|
| `portal` | The cluster allows donation. The portal grant decides. |
| `blocked` | `donationSelector` is set and does not match this worker. |
| `legacy` | The cluster predates the portal default and has no `donationSelector`. Opt in below. |
| `unsupported` | The worker has no CUDA or ROCm GPU, or its class sets `gpu.access: None`. |

Rules, in order:

1. A nonempty `donationSelector` always restricts automatically joined workers, on every cluster. Matching workers are `portal`, the rest are `blocked`.
2. Without a selector, a cluster created with this feature is `portal` for every automatically joined GPU worker. A cluster the operator had already observed stays `legacy`.
3. `excludeSelector` removes the worker from the cluster, so it never donates.
4. Workers in a [manual class](#manual-classes) keep today's rule: the portal grant alone decides. A selector does not widen or narrow them.

The operator records the default once, in `status.donationDefault` (`Portal` or `Legacy`), before it joins any worker, and waits for the API server to return it. It never rewrites the value, and Helm, Argo CD and `kubectl apply` leave status alone. An unknown value reads as `Legacy`. If the record cannot be written, the operator stops that pass and retries, so no worker donates on an unrecorded decision. A CRD that does not keep the field stops the operator with `KindlingCluster status did not keep donationDefault`. Upgrade the chart so the CRDs update first.

A cluster counts as observed before when its status holds anything besides `donationDefault`, including only error conditions, or when any `KindlingNode` exists, including leftovers. Deleting and recreating the `KindlingCluster` (for example with an Argo CD `Replace` sync or after pruning it) makes a new cluster that gets the `Portal` default. Keep `Prune=false` on it, as the chart does when `applyJob.enabled` is `false`.

To opt an existing cluster in, set a selector that matches the enrolled workers. The same selector later keeps working as a restriction:

```yaml
cluster:
  discovery:
    donationSelector:
      matchLabels: {kindlingai.dev/inference: "true"}   # the label your inferenceSelector uses
```

To keep a new cluster from donating, set a selector no worker matches, such as `matchLabels: {kindlingai.dev/donation: "true"}` and label no node. Selectors that are empty, misspelled or malformed fail validation (`InvalidDiscovery`). They are never read as unset.

`status.discoveredNodes[].donationPolicy` shows the policy per worker. `status.donatedSeconds` on each `KindlingNode` counts only the seconds an encoder pod really encoded. Time the gate allowed while the pod was pending, crashing or idle is not counted.

The profiles are `nvidia`, `dgx-spark`, `amd` and `amd-strix-halo`. Override only differences: `name`, `gpu.resourceName`, `gpu.runtimeClassName`, `gpu.supplementalGroups`, `rdma.resourceName`, `storeHostPath`, `diskBudget`, `minFree` or `mentatAnnounceIfaces`. Use `discovery.storeHostPath` to keep an existing shared path convention across profiles. Automatic classes use device resources, not privileged host access for missing GPU or RDMA resources. For special runtime requirements or a control-plane GPU, configure a manual class.

## Manual classes

The first matching manual class wins over any automatic profile. An empty manual selector matches every Node. The operator creates a `KindlingNode` for each matching Node and labels it `kindlingai.dev/node-class=<class>`.

```yaml
cluster:
  nodeClasses:
    - name: amd-strix-halo
      selector: {matchLabels: {node.kubernetes.io/instance-type: amd-strix-halo}}
      tolerations: [{key: amd.com/gpu, operator: Exists, effect: NoSchedule}]
      gpu:
        access: Resource                 # Resource | Runtime | None
        resourceName: squat.ai/amdgpu
        runtimeClassName: ""
        supplementalGroups: [44]         # gid that owns /dev/kfd and /dev/dri
      rdma: {resourceName: ""}
      storeHostPath: /var/mnt/models/model-loader
      stateHostPath: /var/lib/kindling
      diskBudget: "70%"
      minFree: "15%"
      headroomBytes: null
      mentatAnnounceIfaces: ""
```

| Field | Meaning |
|---|---|
| `selector` | Standard `LabelSelector` over Node labels. |
| `tolerations` | Added to every pod of the class: agent, loader, mentat, models. |
| `gpu` | How pods reach the GPU, below. |
| `rdma.resourceName` | Device-plugin resource that multi-box rank pods request (for example `rdma/spark_roce`). Empty on a manual class: rank pods run privileged with hostPath `/dev`. |
| `storeHostPath` | model-loader store on the node (default `/var/lib/model-loader`). Model pods mount it read-write because the loader's socket lives there. Keep it unchanged when migrating so nothing is downloaded again. |
| `stateHostPath` | Operator state: the kernel cache (`<path>/cache`) that survives pod restarts. |
| `diskBudget` | Local cache limit, for example `500G` or `70%` (default). `""` disables it. |
| `minFree` | Space to keep free on the local store filesystem, including space used by other apps. The bundled loader defaults to `15%`. Set this explicitly with a custom image that supports `--min-free`. Use `""` to disable it. |
| `headroomBytes` | Memory kept free per node for automatic placement. Default: `kindling::proto::default_headroom_bytes` for the device. |
| `mentatAnnounceIfaces` | `MENTAT_ANNOUNCE_IFACES`, interface tags for RDMA island probing, for example `en*f*np*=connectx+rdma,enP7s7=lan`. |

## Shared DaemonSets

Each enrolled worker still runs one node agent, one local loader and, if enabled, one Mentat. Classes share DaemonSets when their pod settings agree:

- Node agents split by GPU access (`None` vs GPU), AMD resource names, runtime class, state path and store path.
- Loaders split by store path and effective disk limits. The optional seed remains a separate Deployment.
- The bundled Mentat reads interface tags by node from `kindling-mentat-interfaces`. Custom images keep their entrypoint and use separate sets for different tags.
- Standard NVIDIA and AMD `Exists` / `NoSchedule` GPU tolerations can share a set. Different custom tolerations stay separate.

Use `kubectl get ds -n kindling-system -L app.kubernetes.io/name` rather than matching a class suffix. The `kindlingai.dev/classes` annotation lists the classes each set serves. The operator assigns and removes the `kindlingai.dev/agent-group`, `loader-group` and `mentat-group` node labels; don't set them by hand.

During upgrades from per-class sets, the operator waits for the previous pod to exit before admitting its replacement. It waits for readiness before moving another worker for that component. A host-network rank defers its Mentat change (`MentatUpdatePending`); the old set remains until the rank stops. Don't delete the old sets manually.

## GPU access

Chosen per class with `gpu.access`.

**`Resource` (default).** Pods request `1` of `gpu.resourceName` (default `nvidia.com/gpu`) from a device plugin. The kubelet enforces sharing, so time-sliced replicas (for example `nvidia.com/gpu: 4`) and shared AMD slices (`squat.ai/amdgpu`) work as slots. Use this whenever a device plugin exists.

**`Runtime`.** No device-plugin resource. Pods get `NVIDIA_VISIBLE_DEVICES=all` and `NVIDIA_DRIVER_CAPABILITIES=compute,utility`, which the NVIDIA container runtime honors for unprivileged pods. Without a `runtimeClassName` (AMD, or a runtime that is the node default) the pod runs privileged with hostPath `/dev` instead. Nothing limits how many pods share the device, so placement relies on memory budgets alone. If a cluster disables `NVIDIA_VISIBLE_DEVICES` for unprivileged pods, use `Resource`.

**`None`.** CPU-only node class (`backend: host`). Model pods and the node agent skip GPU resource limits, `runtimeClassName`, `supplementalGroups` and NVIDIA environment variables; placement uses host memory (`hostMemoryBytes` / `hostAvailableBytes`) with default host headroom.

`Resource` and `Runtime` honor `runtimeClassName` (for example `nvidia`) and `supplementalGroups` (AMD: `/dev/kfd` and `/dev/dri` are usually mode 0660 `root:video`, gid 44).

The node agent always runs privileged, with `hostNetwork` and `hostPID`, because `tesserax machine` must see the host's GPU, memory and network and the agent matches GPU processes to their owners. It has no memory limit so it reports host memory, not a cgroup cap.

**NVIDIA GPU Operator with the NRI plugin** (`cdi.nriPluginEnabled: true`). The GPU Operator deletes the `nvidia` RuntimeClass, so leave `runtimeClassName` unset and use `Resource`. The node agent then asks the plugin for the GPU with the `nvidia.cdi.k8s.io/container.node-agent` annotation, which the plugin honors only in allowed namespaces. Add Kindling's namespace in the GPU Operator values:

```yaml
toolkit:
  env:
    - {name: NRI_MANAGEMENT_CDI_DEVICE_NAMESPACES, value: kindling-system}
```

Without it the node agent restarts with `the NVIDIA NRI plugin injected no GPU`. Clusters without the plugin need no change: nothing reads the annotation, and it is not set on AMD classes or classes with a `runtimeClassName`.

## Memory on unified-memory boxes

A model pod requests `1Gi` and has no memory limit. `memoryBytes` only counts against the node for placement. When a `KindlingModel` sets `memoryPolicy: Enforced` and the node's GPU shares host memory (GB10, Strix Halo), the pod gets `requests.memory = memoryBytes` and `limits.memory = memoryBytes + 2 GiB`. If the engine is OOM-killed under that limit, go back to `Reservation`.

## Hardware dependencies the chart can bring

All off by default; existing installs of these components keep working untouched. Turn on only what the cluster lacks.

| Value | Installs | Provides |
|---|---|---|
| `gpu-operator.enabled` | NVIDIA GPU Operator subchart (`https://helm.ngc.nvidia.com/nvidia`) | `nvidia.com/gpu`. `values.yaml` carries a commented time-slicing preset (4 slots, 8 with node label `nvidia.com/device-plugin.config=time-slicing-8`). |
| `amdDevicePlugin.enabled` | ROCm `k8s-device-plugin` DaemonSet | `amd.com/gpu`. Default node selector uses Node Feature Discovery labels. |
| `sharedAmdGpu.enabled` | `generic-device-plugin` DaemonSet sharing `/dev/kfd` and `/dev/dri/renderD128` | `<resourceDomain>/amdgpu` x `count` (defaults `squat.ai`, 4): the AMD equivalent of time-slicing for a single iGPU. |
| `rdmaSharedDevicePlugin.enabled` | `k8s-rdma-shared-dev-plugin` DaemonSet and its ConfigMap | `rdma/<resourceName>` from `rdmaSharedDevicePlugin.config`. |
| `csi-driver-nfs.enabled` | `csi-driver-nfs` subchart | NFS volumes, for a NAS seed store. |

Each plugin DaemonSet takes `nodeSelector`, `tolerations` and `image`. Example, Strix Halo with one shared iGPU:

```yaml
sharedAmdGpu: {enabled: true, count: 4, nodeSelector: {node.kubernetes.io/instance-type: amd-strix-halo}}
cluster:
  nodeClasses:
    - name: strix
      selector: {matchLabels: {node.kubernetes.io/instance-type: amd-strix-halo}}
      gpu: {access: Resource, resourceName: squat.ai/amdgpu, supplementalGroups: [44]}
```

The AMD GPU Operator is not bundled (it needs cert-manager and targets Instinct cards); install it separately and point `gpu.resourceName` at `amd.com/gpu`.

## Mentat

Mentat runs as a hostNetwork DaemonSet on every joined node (control port 6379, status 6380, UDP announce 6382). Its peer list is every `KindlingNode.status.address`, so nodes added later join through gossip without a rollout. The mesh key is the Secret named by `cluster.mentat.secretRef`, or a generated `kindling-mentat` Secret; reuse an existing key to keep an existing mesh alive. Set `cluster.mentat.enabled: false` to run without it; multi-box models then fail validation.
