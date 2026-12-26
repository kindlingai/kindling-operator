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
| `channel` | `stable` | `stable`, `canary`, or `pinned`. Automatically updates Tessera, `model-loader`, and `mentat` from signed Portal channels when `portal` is set. See [release channels](install.md#release-channels). |
| `maintenance` | none (always open) | Cluster-wide maintenance window schedule in UTC: `windows[]` (up to 16 entries with optional `days` in `Mon`..`Sun` naming the UTC start day, 24-hour UTC `start` `HH:MM`, and `durationMinutes` 1 to 1440). The portal shows and edits windows in local time. Outside the window, channel adoptions, hash-driven model replica restarts, and mentat pod rolls are held. Takes precedence over portal maintenance settings. |
| `rollout.highAvailability` | `false` | Cluster default for high-availability rollouts: start a replacement pod and wait until it serves before removing the old pod. Takes precedence over portal HA defaults. |
| `portal.tokenSecretRef` | | `{name, key}` of the cluster token Secret. Required with `portal`. |
| `portal.reportManualModels` | `false` | Also report hand-written `KindlingModel`s to the portal, read-only: name, workload, replicas, memory budget and each rank's node, state and resident bytes. No recipes, arguments, environment, secrets or logs. |
| `discovery` | Inventory only | `enabled`, `inferenceSelector`, `donationSelector` (see [donation](node-classes.md#donation)), `excludeSelector`, `storeHostPath` and `profiles`. See [hardware discovery](node-classes.md#hardware-discovery). |
| `nodeClasses[]` | `[]` | `name`, `selector`, `tolerations`, `gpu`, `rdma`, `storeHostPath`, `stateHostPath`, `diskBudget`, `minFree`, `headroomBytes`, `mentatAnnounceIfaces`. See [node-classes.md](node-classes.md). |
| `modelStore.image` | `ghcr.io/kindlingai/model-loader:0.3.2` | |
| `modelStore.hfTokenSecretRef` | none | `{name, key}`. |
| `modelStore.discovery` | `K8s` | `K8s` or `Mentat`. |
| `modelStore.mentatPreferTags` | `[]` | With `Mentat` discovery. |
| `modelStore.hostNetwork` | `false` | Forced on with `Mentat` discovery. |
| `modelStore.extraArgs` | `[]` | Extra `model-loader serve` flags on node loaders. |
| `modelStore.p2p` | enabled, no seeding | Peer-to-peer distribution settings: `enabled` (default `true`; `false` passes `--no-p2p`), `seed` (default `false`; `true` passes `--p2p-seed`), `downloadRate` (`--p2p-rate`), `seedRate` (`--p2p-seed-rate`), `port` (`--p2p-port` and container port `p2p`). See [model-store.md](model-store.md#peer-to-peer-distribution). |
| `modelStore.seed` | none | `claimName` or `size` with optional `storageClassName` or `volumeName`, `subPath`, `mirror` (`OnDemand` or `All`), `rootAffinity`, `rootExtraArgs`, `rootResources`. See [model-store.md](model-store.md). |
| `storage.modelData` | disabled | Per-deployment application files. See [persistent model data](#persistent-model-data). |
| `mentat.enabled` | `true` | |
| `mentat.image` | `ghcr.io/kindlingai/mentatd:0.29.0` | |
| `mentat.universe` | `default` | `MENTAT_UNIVERSE`. |
| `mentat.secretRef` | none | Mesh key `{name, key}`; a 64-hex key is generated into Secret `kindling-mentat` when absent. |
| `mentat.announcePort` | `6382` | `0` disables UDP announce. |
| `engine.image` | `ghcr.io/kindlingai/tessera:0.8.3` | Default engine of every `KindlingModel`. |
| `engine.channel` | none | Optional `stable` or `canary` override for Tessera only. Absent inherits `channel`. |
| `nodeAgent.image` | `ghcr.io/kindlingai/kindling-node-agent:<operator version>` | |
| `gateway.image`, `.replicas`, `.serviceType` | chart version, `2`, `ClusterIP` | Portal mode only; the gateway ships from 0.2.0 ([releases.md](releases.md)). |
| `gateway.maxMultipartBodyBytes` | `104857600` (100 MiB) | Maximum `multipart/form-data` request body buffered by the gateway for model-name routing. |
| `gateway.retries` | `maxRetries: 2`, `retry5xx: true`, `unhealthyThreshold: 3`, `cooldownSeconds: 30`, `connectTimeoutSeconds: 5` | Upstream failover across healthy replicas and passive replica health cooldowns. |
| `encoder.repository` | `ghcr.io/kindlingai/exlr8enc` | Donate and contribution workloads (portal mode). |
| `imagePullSecrets` | `[]` | `[{name}]`. |
| `failoverAfterSeconds` | `120` | How long a Node may be not Ready before its replicas are re-placed. |

Status: `mode` (`Portal` or `Offline`), `portal` (`clusterId`, `generation`, `appliedGeneration`, `lastSyncTime`, `lastAttemptTime`, `consecutiveFailures`, `error`), `discoveredNodes` (hardware and enrollment decisions), `donationDefault` (`Portal` or `Legacy`, recorded once), `channel`, `engineChannel`, `engineVersion`, `loaderVersion`, and `mentatVersion` (last resolved component versions kept across restarts and outages), `maintenance` (`state` in `Open`, `Closed`, `Unrestricted`, `Invalid`; `nextStart` as RFC 3339; `source` in `Cluster`, `Portal`, `None`; `pending` with `engineVersion`, `loaderVersion`, `mentatVersion`), `nodes.joined`, `nodes.ready`, conditions `Ready`, `PortalLinked`, `MeshReady`, `ModelStoreReady`, `ChannelsReady`, `MaintenanceWindow`. `kubectl get kindlingcluster` prints mode, joined and ready.

## Persistent model data

Set `cluster.storage.modelData` in Helm (`spec.storage.modelData` on the cluster). Keep weights in `modelStore`. The following gives speech and live deployments a 1 GiB claim each and reuses an existing claim for one deployment:

```yaml
cluster:
  storage:
    modelData:
      enabled: true
      workloads: [speech, live]
      size: 1Gi
      accessModes: [ReadWriteMany]
      retentionPolicy: Retain
      bindings:
        portal-abc123def456:
          existingClaim: my-speech-data
```

- `workloads` defaults to `[speech, live]`. Set `[]` to mount only explicit bindings. A binding works for any workload. The engine mounts the filesystem at `/model-data`; speech and live also set `TESSERA_VOICES_DIR` to that path, so uploaded reference voices survive restarts.
- Use `portal-<deployment ID>` for portal deployments and `model-<UID>` for manual models. Find both with `kubectl get kindlingmodels -n <namespace> -o custom-columns='NAME:.metadata.name,UID:.metadata.uid,DEPLOYMENT:.metadata.labels.kindlingai\.dev/deployment-id'`. Stop and Start keep the portal ID. Deleting and recreating a deployment or manual model gives it a new identity, even with the same name.
- Supply an existing filesystem claim in the release namespace or let the operator create `kindling-data-<key>`. Each binding must name a different claim. A missing supplied claim blocks startup instead of creating an empty store. Back up and copy any node-local files first. Remove conflicting environment overrides and exclude these pods from any admission rule adding the same mount before switching.
- Omit `storageClassName` to use the default class. Choose a class that supports `ReadWriteMany` across nodes. `ReadWriteOnce` requires one replica and one rank. A pending claim may need a pod before it can bind. Check PVC events if it stays pending.
- Creation settings apply only to new claims. `Retain` leaves them in the namespace after deployment or cluster removal. `DeleteWithCluster` makes the `KindlingCluster` the owner, so deleting it also deletes those claims. Supplied claims are never changed. Namespace deletion still deletes claims. The storage class reclaim policy controls the underlying data.

To recover data after deleting a portal deployment, select its retained data when you deploy the same catalog model on the same cluster. The operator checks the bound claim's identity before mounting it. If the claim has disappeared or changed, startup fails. A new deployment without this selection gets fresh storage. Keep separate backups of application data. Cache eviction only applies to weights.

## KindlingNode

Created by the operator for each Node that matches a class, same name as the Node, owned by it. The only spec field is `schedulable` (default `true`): `false` stops new replicas and re-places existing ones, like a cordon for Kindling.

The status is written by two field managers. The node agent writes `inventory` (`hostname`, `os`, `arch`, `device`, `backend`, `deviceArch`, `driver`, `class`, `ramStep`, `sharesHostMemory`, `deviceMemoryBytes`, `hostMemoryBytes`, `tesseraxVersion`, and `engineSurface`: the `schema`, `routes` and `recipe` of the cluster engine image's `tesserax --cli-json`, from which the operator and the gateway take the engine's routes and the recipe keys a shared recipe may set), `live` (`hostAvailableBytes`, `deviceFreeBytes`, `diskFreeBytes`, `observedAt`), `net` (`interfaces[]` with `name`, `addrs`, `defaultRoute`, `rdma`; `memlockUnlimited`) and `encoder`. The operator writes `nodeClass`, `address` (Node InternalIP), `machineId` (portal), `components` (`modelLoader.state`; `mentat.state`, `headNodeId`, `peersSeen`), `allocatedBytes`, `reservedFor` and the `Ready` condition, which is true when the Node is Ready and `live.observedAt` is under 60 s old. The agent refreshes `live` every 10 s (patching on a 1 GiB change or every 30 s) and `inventory` every 10 min.

## KindlingWeights

See [model-store.md](model-store.md). Spec: `source` (`huggingFace.repo` alone, `p2p.magnet` alone, `huggingFace.repo` + `p2p.magnet` together, or `http.url` alone), `revision` (required, pinned), `name`, `include`, `exclude`, `segmentSizes`, `nodes` (`names` or `selector`). Status: `path`, `nodes[]` (`name`, `state`, `bytesDone`, `bytesTotal`, `error`), conditions `Ready`, `Conflict`, `InvalidSource`.

## KindlingModel

| Field | Default | |
|---|---|---|
| `recipe.json` | one of `json` and `toml` | A Tessera recipe as a schema v2 `model.json` text with exactly one variant and nothing left to resolve, validated by `kindling::recipe::validate_recipe`; its `weights` must pin a commit. A JSON recipe has its profile applied already, so `profile` is ignored with it. Engine images tagged older than 0.8.20 re-size the KV a `model.json` states: they need `toml` too, and `json` alone is rejected as `invalid_recipe` for them. |
| `recipe.toml` | one of `json` and `toml` | The old format, still accepted: a Tessera recipe in TOML. With both fields, pods read the `json` on engine images of 0.8.20 or later and the `toml` otherwise, and only the `toml` decides whether a running pod is current. |
| `workload` | `llm` | `llm`, `embed`, `image`, `transcribe`, `diarize`, `speech`, `detect`, `live`. See [Live Voice](#live-voice). |
| `servedModelName` | recipe's | Else the recipe's `served_model_name`, its `name`, or the object name. |
| `knobs` | | `maxModelLen`, `slots`, `kvCacheTokens`, `defaultReasoningEffort` (passed as `--default-reasoning-effort`; tesserax checks it against the model's chat template). |
| `profile` | none | A `[profile.<name>]` of the recipe, passed as `--profile` ahead of `serve`. Absent lets tesserax pick. The recipe must define it. |
| `memoryBytes` | none | Declared memory need per rank, for placement. Required with `Auto`. |
| `memoryPolicy` | `Reservation` | `Reservation` uses `memoryBytes` for placement only: the pod requests 1 GiB and has no runtime or pod memory limit. `Enforced` makes `memoryBytes` a hard limit: `TESSERA_MEMORY` for `llm` and `live`, and the pod memory request and limit on unified-memory nodes. Hand-written models created before this default changed keep the `Enforced` that the API stored. Set `Reservation` to move them, which restarts their pods. |
| `placement.nodeClass` | none | Restrict every rank to a named cluster class. Changing class can move running replicas. |
| `guided` | `false` | Enable structured output for LLMs. |
| `defaultThinkingBudget` | none | Thinking token limit for LLM requests without their own budget, from 1 to 2147483647. |
| `realtime` | `false` | Advertise a streaming `transcribe` or `live` recipe at `/v1/realtime?model=<name>`. With `[weights.extra].diarizer` a `transcribe` model also serves `POST /v1/diarize`. `live` requires it. This does not add streaming support to a file-only model. |
| `replicas` | `1` | |
| `ranks` | `1` | Greater than 1: each replica spans this many nodes (at most 16) over mentat. |
| `mentatShape` | `mesh` | `mesh` or `ring` (ring: 2 to 4 ranks). |
| `placement.mode` | `Manual` | `Manual`, or `Auto` (portal-managed objects only). |
| `placement.nodes` | `[]` | `Manual`: one list per replica, `ranks` node names each, the first is the head. |
| `image` | cluster engine image | For a model pinned to another Tessera version. |
| `apiKeySecretRef` | none | `{name, key}`; see [key handling](security.md) for older engines. Absent: no key. |
| `compactMemory` | `false` | Run `tesserax compact-memory` in an init container before every start. |
| `startSeq` | `1` | Raise to restart every replica. |
| `rollout.highAvailability` | inherits cluster | Override cluster high-availability rollouts for this model (`true` or `false`). Toggling it never restarts running pods. Applies only to `Auto`, single-rank (`ranks: 1`) replicas that mount no model-data claim or a `ReadWriteMany` claim. |
| `extraArgs`, `env` | `[]` | Extra `tesserax serve` flags and container env. |
| `variants` | `[]` | Ordered hardware variants `{name, recipe, memoryBytes, hostMemoryBytes, profile, knobs, match, minTesserax}` for floating `Auto` deployments across architectures (supports `match.sharesHostMemory`, multi-rank homogeneous `(class, rdma_net)` groups, `live` workloads, and canonical v2 names containing `/` and `:`). Empty uses the top-level fields; `Manual` placement rejects non-empty `variants`. |

Rendered objects: ConfigMap `<model>-recipe` (with `model.json` and `recipe.toml`, whichever are set, and the same per variant when `variants` is set; each pod mounts exactly one of them, as `tesserax --recipe` reads `recipe.toml` first), Service `<model>` (port 8080 to the serving pod) and pods `<model>-<replica>-<rank>`, owned by the model. Single-box pods restart in place and are probed on `GET /health` (startup window 6 h, since the port is closed while weights are fetched); a multi-box rank pod uses the host network, a peer port in 29500 to 29599 (HTTP is peer port plus 100) and restarts as a unit, with backoff `0, 2, 4, 8, 16, 32` s and failure `rank_exit` after 5 attempts. Before each of these restarts, and before the final failure, the operator saves the last 200 log lines (at most 32 KiB) of every rank to the ConfigMap `<model>-<replica>-logs`, one `rank-<n>.log` key per rank. The key is empty when that log could not be read. The next lost rank replaces it. Only the head rank carries `kindlingai.dev/serving=true`, so the Service reaches it alone.

Status: `replicas[]` (`index`, `startSeq`, `state`, `reason`, `message`, `attempts`, `endpoint`, `peerPort`, `variant`, `goodImage`, `blocked` with `image` and `message`, `ranks[]` with `rank`, `node`, `pod`, `instanceId`, `state`, `progress`, `residentBytes`, `loadSeconds`, and `next` while an HA replacement is in flight: `reason` in `update`, `restart`, `move`, `rebalance`, `startSeq`, `state`, `message`, `variant`, `ranks[]`), `readyReplicas`, `stickySessions` (set automatically by the operator when a prompt-cache-sensitive `llm` or `live` model scales to `replicas > 1`, enabling cache-aware sticky routing in `kindling-gateway` and `ClientIP` session affinity on the model Service), and conditions `Ready`, `Placed`, `RolloutBlocked`. `state` and `reason` are `kindling::proto::InstanceState` and `InstanceReason` values: `pending`, `fetching`, `armed`, `loading`, `running`, `stopped`, `failed`, with reasons such as `no_fit`, `crashed`, `rank_exit` and the operator's own `no_free_port`.

With HA rollouts enabled on an eligible serving replica (`placement.mode: Auto`, `ranks: 1`, and no `ReadWriteOnce` model-data claim), updates, `startSeq` restarts, cordoned or wrong-class moves on a Ready node, and rebalancing open `status.replicas[].next` and start a second pod (`<model>-<replica>-<rank>-b` or the standard name, whichever is unused). The replica entry keeps serving from the old pod until the successor is `running`, then swaps in place while preserving `instanceId` and retires the old pod on the following pass. If no node has spare capacity for a second copy, the replacement waits while the old pod keeps serving; HA never drops serving capacity. Multi-node (`ranks > 1`) and `Manual` models restart in place as usual, and a successor has no load timeout.

### Live Voice

`workload: live` runs one `tesserax` process with the recipe's text model, a streaming ASR and, optionally, a speech model, and serves full voice sessions on `/v1/realtime`. The recipe sets `[serve] task = "live"`, pins the ASR as `[weights.extra].asr` and may pin `tts` and `vad`; every pin is `owner/name@<40-hex commit>`. The optional `[serve]` keys are `asr_manifest`, `tts_manifest`, `asr_batch`, `asr_priority`, `tts_slots`, `tts_context` and `live_tts_ahead_ms`. The recipe is validated by `kindling::recipe::validate_recipe`, which rejects speech keys without `tts` and a live profile without `asr`. Use `knobs.slots` and `knobs.maxModelLen` for the number of sessions and the context length. There are no other live fields, and `guided` and `defaultThinkingBudget` stay `llm` only.

The operator accepts a `live` model only when:

- the recipe's effective profile runs `task = "live"`, and a recipe that runs it has workload `live`;
- `ranks` is `1`;
- `realtime` is `true`;
- `memoryBytes` is set to the need of all models and their slots together;
- the engine image carries a release tag of `0.8.0` or later (a digest-only image, a pre-release tag or an older release tag is refused);
- without `profile`, every profile the recipe defines agrees on whether it has `tts`.

The model loader caches the text, ASR, speech and VAD pins like any other recipe pins. The gateway advertises the model on `GET /v1/models` as `kindling_workload: live` with `realtime: true` and `conversation: true`, plus `speech: true` when the recipe has a speech model. `/v1/realtime?model=<name>&intent=conversation` and `GET /v1/audio/voices?model=<name>` select by those flags, so a transcription-only model never answers a conversation. Chat completions reach the text model. See the CLI guides [live.md](https://github.com/kindlingai/cli/blob/main/docs/live.md) and [realtime.md](https://github.com/kindlingai/cli/blob/main/docs/realtime.md) for the recipe, protocol and client details.

```yaml
apiVersion: kindlingai.dev/v1alpha1
kind: KindlingModel
metadata: {name: talk}
spec:
  workload: live
  realtime: true
  image: ghcr.io/kindlingai/tessera:0.8.0
  memoryBytes: 56000000000
  knobs: {slots: 2, maxModelLen: 4096}
  placement: {nodes: [[spark-1]]}
  recipe:
    json: |
      {"schema": "2.0.1", "kind": "model",
       "model": {"id": "talk", "title": "talk", "workload": "live", "default_model_name": "talk"},
       "variants": [{"name": "default",
         "weights": {"hf": "owner/llm@0123456789abcdef0123456789abcdef01234567",
                     "extra": {"asr": "owner/asr@1111111111111111111111111111111111111111",
                               "tts": "owner/tts@2222222222222222222222222222222222222222"}},
         "serve": {"task": "live"}}]}
```

A model that fails validation gets `Ready=False` and creates nothing. Reasons:

| Reason | Cause |
|---|---|
| `invalid_recipe` | Bad recipe (or neither `recipe.json` nor `recipe.toml`; `recipe.json` alone on an engine image tagged older than 0.8.20), knobs, profile or workload; `Manual` node lists not matching `replicas` x `ranks` or repeating a node; a named node that is not a joined `KindlingNode`; `ranks > 1` with mentat disabled; `ranks > 16`; ring outside 2 to 4 ranks; `Auto` without `memoryBytes`; a `live` workload that breaks the [Live Voice](#live-voice) rules; `variants` with `Manual` placement or invalid variant entries; P2P-only active weights when `modelStore.p2p.enabled` is `false`. |
| `storage_unavailable` | Check the model condition, claim, access modes and storage class. |
| `missing_speech_codec` | Pin the Qwen3-TTS tokenizer in `weights.extra.codec_path`. Applies to a Qwen3-TTS `hf` and to a `weights.extra.tts` of a live recipe. |
| `node_not_joined` | A previously assigned manual node left the cluster. Its replica waits for it to rejoin. |
| `node_cordoned` | A manual replica is waiting for the node to accept new pods. |
| `waiting_for_catalog` | Check `status.replicas[].catalogWait` for the node, missing pin or loader error. |
| `placement_requires_portal` | `Auto` on an object the portal does not own. |
| `name_conflict` | Two models with one served name placed on one node. |
| `catalog_conflict` | The recipe pins a (name, revision) another object sources differently. |
| `not_in_portal` | A portal-managed model whose deployment the portal no longer lists (condition `NotInPortal`). |

Portal-managed models carry labels `kindlingai.dev/managed-by: portal` and `kindlingai.dev/deployment-id` and the annotation `kindlingai.dev/match` (hardware match as JSON). Treat them as read-only.
