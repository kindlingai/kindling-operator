//! Pure renderers for the objects of one `KindlingModel`: recipe ConfigMap, Service and one
//! Pod per (replica, rank). Owner references and pruning are the caller's job.

use kindling_core::guard::{CGROUP_EXTRA_BYTES, knob_args, mentat_cluster_args};
use kindling_core::proto::InstanceKnobs;
use kindling_core::recipe::{
    MIN_TESSERAX_JSON_RECIPE, engine_at_least, is_json_recipe, parse_recipe, pick_recipe,
    recipe_file_name,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use kindling_api::{
    LABEL_MANAGED_BY as MANAGED_BY, LABEL_OWNER, MANAGED_BY_OPERATOR, OWNER_PORTAL,
};

use crate::infra::MENTAT_CONTROL_PORT;
use crate::{hash, name};

pub const HTTP_PORT: u16 = 8080;
/// Peer ports of multi-box replicas; the HTTP port of a replica is its peer port plus 100.
pub const PEER_PORT_FIRST: u16 = 29500;
pub const PEER_PORT_COUNT: u16 = 100;

pub use kindling_api::{LABEL_MODEL, LABEL_RANK, LABEL_REPLICA, LABEL_SERVING};
/// Total rank count of the replica, as a string: the mentat rollout skips nodes hosting `> 1`.
pub const LABEL_RANKS: &str = "kindlingai.dev/ranks";
pub const ANN_NODE: &str = "kindlingai.dev/node";
pub const ANN_START_SEQ: &str = "kindlingai.dev/start-seq";
pub const ANN_ATTEMPT: &str = "kindlingai.dev/attempt";
pub const ANN_PORT: &str = "kindlingai.dev/port";
pub const ANN_PEER_PORT: &str = "kindlingai.dev/peer-port";
pub const ANN_HASH: &str = "kindlingai.dev/spec-hash";
/// The engine image the pod was made for.
pub const ANN_IMAGE: &str = "kindlingai.dev/image";
pub const ANN_HOST_MEMORY_BYTES: &str = "kindlingai.dev/host-memory-bytes";
/// What the pod hash saw of the recipe, and the hash of the JSON text, as a [`RecipeRecord`].
pub const ANN_RECIPE: &str = "kindlingai.dev/recipe";

pub fn pod_name(model: &str, replica: u32, rank: u32) -> String {
    format!("{model}-{replica}-{rank}")
}

/// Alternate pod name for an HA successor: `<model>-<replica>-<rank>` or that plus `-b`,
/// whichever the current pod does not have.
pub fn alternate_pod_name(model: &str, replica: u32, rank: u32, current: Option<&str>) -> String {
    let base = pod_name(model, replica, rank);
    match current {
        Some(c) if c != base => base,
        _ => format!("{base}-b"),
    }
}

pub fn recipe_name(model: &str) -> String {
    format!("{model}-recipe")
}

/// Variant name: legacy (`[A-Za-z0-9._-]`) or canonical v2 (`/` and `:`, no path traversal).
pub fn valid_variant_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.starts_with(|c: char| c.is_ascii_alphanumeric())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/' | b':'))
        && !s.ends_with('/')
        && !s.contains("//")
        && s.split('/').all(|seg| !matches!(seg, "" | "." | ".."))
}

/// ConfigMap data key for one variant's recipe TOML, or its JSON when `json`.
/// Canonical v2 IDs containing `/` or `:` use disjoint `v2-<sanitized>-<sha256_16>.toml` keys so
/// they stay valid Kubernetes ConfigMap keys and never collide with legacy `variant-<name>.toml`.
pub fn recipe_key(variant: &str, json: bool) -> String {
    let ext = if json { "json" } else { "toml" };
    if !variant.contains(['/', ':']) {
        return format!("variant-{variant}.{ext}");
    }
    let sanitized: String = variant
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect();
    let digest = hex::encode(&Sha256::digest(variant.as_bytes())[..8]);
    format!("v2-{sanitized}-{digest}.{ext}")
}

/// Effective recipe fields for one replica (falls back to the top-level spec fields when
/// `spec.variants` is empty or the replica has no variant yet).
pub struct EffectiveVariant<'a> {
    pub name: Option<&'a str>,
    /// The `recipe` object, with `toml` and `json`.
    pub recipe: &'a Value,
    pub profile: Option<&'a str>,
    pub knobs: &'a Value,
    pub memory_bytes: Option<u64>,
    pub host_memory_bytes: Option<u64>,
}

/// The `(toml, json)` texts of a `recipe` object, empty when absent.
pub fn texts(recipe: &Value) -> (&str, &str) {
    let text = |k: &str| recipe[k].as_str().unwrap_or_default();
    (text("toml"), text("json"))
}

impl<'a> EffectiveVariant<'a> {
    pub fn toml(&self) -> &'a str {
        texts(self.recipe).0
    }

    pub fn json(&self) -> &'a str {
        texts(self.recipe).1
    }

    /// The text to parse: see [`kindling_api::recipe_text`].
    pub fn text(&self) -> &'a str {
        let (toml, json) = texts(self.recipe);
        kindling_api::recipe_text(toml, json)
    }
}

/// Hash of a JSON recipe over what it says, not its bytes: Portal writes the text at send time, so
/// key order, a title or a note may change with no change to the recipe. Falls back to the text
/// when it does not parse. The tables are sorted maps (no `preserve_order`), so key order is gone.
pub fn json_hash(text: &str) -> String {
    match parse_recipe(text)
        .ok()
        .and_then(|t| serde_json::to_value(t).ok())
    {
        Some(parsed) => hash(&parsed),
        None => hash(&json!(text)),
    }
}

/// The parts of a pod's hash that come from its recipe. Pods are never rolled for a change of
/// recipe format, so this is what the hash sees while a recipe is sent as TOML, as TOML with
/// JSON, or as JSON alone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecipeId {
    /// Hash of the recipe TOML, or of the JSON when there is no TOML.
    pub hash: String,
    pub profile: Option<String>,
    /// ConfigMap key of the variant's TOML when it is not the top-level recipe.
    pub key: Option<String>,
}

impl RecipeId {
    pub fn of(model: &Value, v: &EffectiveVariant) -> Self {
        let (toml, json) = texts(&model["spec"]["recipe"]);
        let top_text = kindling_api::recipe_text(toml, json);
        RecipeId {
            // The TOML is hashed as text, as pods in the field carry it.
            hash: match v.toml().is_empty() {
                true => json_hash(v.json()),
                false => hash(&v.recipe["toml"]),
            },
            profile: v.profile.map(String::from),
            key: v
                .name
                .filter(|_| v.text() != top_text)
                .map(|n| recipe_key(n, false)),
        }
    }
}

/// [`ANN_RECIPE`] of a pod: the id its hash was made with next to the hash of its JSON, so a
/// recipe sent as JSON alone is known to be the one the pod runs.
#[derive(Serialize, Deserialize)]
pub struct RecipeRecord {
    pub json: String,
    pub id: RecipeId,
}

impl RecipeRecord {
    pub fn of(v: &EffectiveVariant, id: &RecipeId) -> Option<Self> {
        (!v.json().is_empty()).then(|| RecipeRecord {
            json: json_hash(v.json()),
            id: id.clone(),
        })
    }

    pub fn of_pod(pod: &Value) -> Option<Self> {
        serde_json::from_str(pod["metadata"]["annotations"][ANN_RECIPE].as_str()?).ok()
    }
}

/// Whether `image` is known to run a `tesserax` too old to keep the KV a `model.json` states. A
/// digest-only or non-semver tag is not known; a pre-release is older, as for `live`.
pub fn json_recipe_too_old(image: &str) -> bool {
    engine_version(image)
        .is_some_and(|v| !engine_at_least(&v.to_string(), MIN_TESSERAX_JSON_RECIPE))
}

/// Minimum host memory request applied to discrete-GPU pods with an explicit positive
/// `hostMemoryBytes` budget, matching the legacy `"1Gi"` default pod request.
pub const MIN_DISCRETE_HOST_MEMORY_BYTES: u64 = 1 << 30;

/// Normalizes an optional discrete-GPU `hostMemoryBytes` budget identically for placement
/// accounting and Pod `resources.requests.memory`:
/// - `None` or `Some(0)` -> `None` (preserves legacy `"1Gi"` pod request and zero host tracking)
/// - `Some(b)` with `b > 0` -> `Some(b.max(1 GiB))`
pub fn discrete_host_memory_bytes(raw: Option<u64>) -> Option<u64> {
    raw.filter(|&b| b > 0)
        .map(|b| b.max(MIN_DISCRETE_HOST_MEMORY_BYTES))
}

pub fn variant_of<'a>(model: &'a Value, replica: Option<&Value>) -> EffectiveVariant<'a> {
    if let Some(chosen) = replica
        .and_then(|r| r["variant"].as_str())
        .filter(|v| !v.is_empty())
        && let Some(v) = crate::array(&model["spec"]["variants"])
            .iter()
            .find(|v| v["name"].as_str() == Some(chosen))
    {
        return EffectiveVariant {
            name: v["name"].as_str(),
            recipe: &v["recipe"],
            profile: v["profile"].as_str().filter(|p| !p.is_empty()),
            knobs: &v["knobs"],
            memory_bytes: v["memoryBytes"].as_u64().filter(|b| *b > 0),
            host_memory_bytes: v["hostMemoryBytes"].as_u64().filter(|b| *b > 0),
        };
    }
    EffectiveVariant {
        name: None,
        recipe: &model["spec"]["recipe"],
        profile: str_at(model, "/spec/profile"),
        knobs: &model["spec"]["knobs"],
        memory_bytes: u64_at(model, "/spec/memoryBytes"),
        host_memory_bytes: u64_at(model, "/spec/hostMemoryBytes"),
    }
}

pub struct PodIn<'a> {
    pub ns: &'a str,
    pub model: &'a Value,
    /// Replica (or `next`) status carrying `variant`; `None` uses top-level spec fields.
    pub replica_status: Option<&'a Value>,
    pub cluster: &'a Value,
    pub class: &'a Value,
    /// The `KindlingNode` this rank is pinned to.
    pub node: &'a Value,
    pub recipe: &'a RecipeId,
    pub replica: u32,
    pub rank: u32,
    pub ranks: u32,
    pub start_seq: u64,
    /// Restart attempt the mentat group name carries.
    pub attempt: u32,
    /// Multi-box only.
    pub peer_port: u16,
    /// Address of rank 0's node (`--head`), multi-box only.
    pub head_addr: &'a str,
}

fn str_at<'a>(v: &'a Value, ptr: &str) -> Option<&'a str> {
    v.pointer(ptr)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

fn list_at(v: &Value, ptr: &str) -> Vec<Value> {
    v.pointer(ptr)
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn strings_at(v: &Value, ptr: &str) -> Vec<String> {
    list_at(v, ptr)
        .iter()
        .filter_map(|s| s.as_str().map(String::from))
        .collect()
}

fn u64_at(v: &Value, ptr: &str) -> Option<u64> {
    v.pointer(ptr).and_then(Value::as_u64).filter(|n| *n > 0)
}

/// Whether the model may use a chart-gated option (`engine.allowPortalCompaction`): models the
/// portal manages need the flag, hand-written ones do not.
pub fn allowed(model: &Value, cluster: &Value, flag: &str) -> bool {
    let portal = model["metadata"]["labels"][LABEL_OWNER].as_str() == Some(OWNER_PORTAL);
    !portal || cluster["spec"]["engine"][flag].as_bool() == Some(true)
}

fn flag_at(v: &Value, ptr: &str) -> bool {
    v.pointer(ptr).and_then(Value::as_bool) == Some(true)
}

/// The engine image of a model: its own, else the cluster's.
pub fn image(model: &Value, cluster: &Value) -> String {
    str_at(model, "/spec/image")
        .or_else(|| str_at(cluster, "/spec/engine/image"))
        .unwrap_or(kindling_api::DEFAULT_ENGINE_IMAGE)
        .to_string()
}

/// The block that any replica of `model` recorded for the `wanted` image at the current `startSeq`.
pub fn rollout_blocked<'a>(model: &'a Value, wanted: &str) -> Option<&'a Value> {
    let seq = model["spec"]["startSeq"].as_u64().unwrap_or(1);
    crate::array(&model["status"]["replicas"])
        .iter()
        .filter(|r| r["startSeq"] == seq)
        .map(|r| &r["blocked"])
        .find(|b| str_at(b, "/image") == Some(wanted))
}

/// The image one replica runs. A block on any replica keeps the others on their working image too.
fn replica_image(model: &Value, replica: Option<&Value>, cluster: &Value) -> String {
    let wanted = image(model, cluster);
    match replica.and_then(|r| str_at(r, "/goodImage")) {
        Some(good) if rollout_blocked(model, &wanted).is_some() => good.to_string(),
        _ => wanted,
    }
}

/// The release in an engine image's tag; `None` for a digest-only or non-semver tag.
pub fn engine_version(image: &str) -> Option<semver::Version> {
    let (_, tag) = image.split('@').next()?.rsplit_once(':')?;
    semver::Version::parse(tag.trim_start_matches('v')).ok()
}

pub fn recipe_configmap(model: &Value, ns: &str) -> Value {
    let m = name(model);
    // Both texts when both are set: each pod mounts the one its engine reads.
    let mut data = Map::new();
    let mut put = |toml_key: String, json_key: String, recipe: &Value| {
        for (key, text) in [(toml_key, &recipe["toml"]), (json_key, &recipe["json"])] {
            if let Some(text) = text.as_str().filter(|t| !t.is_empty()) {
                data.insert(key, json!(text));
            }
        }
    };
    put(
        "recipe.toml".into(),
        "model.json".into(),
        &model["spec"]["recipe"],
    );
    for v in crate::array(&model["spec"]["variants"]) {
        if let Some(vname) = v["name"].as_str().filter(|s| !s.is_empty()) {
            put(
                recipe_key(vname, false),
                recipe_key(vname, true),
                &v["recipe"],
            );
        }
    }
    json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": recipe_name(m), "namespace": ns,
                     "labels": {LABEL_MODEL: m, MANAGED_BY: MANAGED_BY_OPERATOR}},
        "data": Value::Object(data),
    })
}

pub fn rank_logs_name(model: &str, replica: u32) -> String {
    format!("{model}-{replica}-logs")
}

/// Last logs of each rank of a replica that lost a rank, one `rank-<n>.log` key per rank.
pub fn rank_logs_configmap(
    model: &Value,
    ns: &str,
    replica: u32,
    data: Map<String, Value>,
) -> Value {
    let m = name(model);
    json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": rank_logs_name(m, replica), "namespace": ns,
                     "labels": {LABEL_MODEL: m, MANAGED_BY: MANAGED_BY_OPERATOR}},
        "data": Value::Object(data),
    })
}

pub fn service(model: &Value, ns: &str) -> Value {
    let m = name(model);
    let session_affinity = if crate::models::sticky_sessions_enabled(model) {
        "ClientIP"
    } else {
        "None"
    };
    json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": m, "namespace": ns,
                     "labels": {LABEL_MODEL: m, MANAGED_BY: MANAGED_BY_OPERATOR}},
        "spec": {
            "type": "ClusterIP",
            "sessionAffinity": session_affinity,
            "selector": {LABEL_MODEL: m, LABEL_SERVING: "true"},
            "ports": [{"name": "http", "port": HTTP_PORT, "targetPort": "http"}],
        },
    })
}

/// `tesserax` arguments of one rank.
fn args(
    i: &PodIn,
    v: &EffectiveVariant,
    profile: Option<&str>,
    port: u16,
    multi: bool,
    key_args: &[&str],
) -> Vec<String> {
    let mut a: Vec<String> = vec!["--recipe".into(), "/recipe".into()];
    // Like the daemon, the profile leads the verb.
    if let Some(p) = profile {
        a.extend(["--profile".into(), p.into()]);
    }
    a.extend(["serve", "--host", "0.0.0.0", "--port"].map(String::from));
    a.push(port.to_string());
    a.extend(knob_args(&InstanceKnobs {
        max_model_len: u64_at(v.knobs, "/maxModelLen"),
        slots: u64_at(v.knobs, "/slots"),
        kv_cache_tokens: u64_at(v.knobs, "/kvCacheTokens"),
        served_model_name: str_at(i.model, "/spec/servedModelName").map(String::from),
        default_reasoning_effort: str_at(v.knobs, "/defaultReasoningEffort").map(String::from),
    }));
    if flag_at(i.model, "/spec/guided") {
        a.push("--guided".into());
    }
    if let Some(b) = u64_at(i.model, "/spec/defaultThinkingBudget") {
        a.extend(["--default-thinking-budget".into(), b.to_string()]);
    }
    a.extend(key_args.iter().copied().map(String::from));
    if multi {
        let group = format!(
            "{}-{}-{}-{}",
            name(i.model),
            i.replica,
            i.start_seq,
            i.attempt
        );
        a.extend(mentat_cluster_args(
            &format!("$(HOST_IP):{MENTAT_CONTROL_PORT}"),
            &group,
            i.ranks,
            i.head_addr,
            str_at(i.model, "/spec/mentatShape").unwrap_or("mesh"),
            i.peer_port,
        ));
        a.extend(["--join-timeout".into(), "900".into()]);
    }
    a.extend(strings_at(i.model, "/spec/extraArgs"));
    a
}

/// Workloads whose engine adapts an elastic KV pool to `TESSERA_MEMORY`. Fixed-shape workloads
/// (`embed`, `detect`, `transcribe`, `speech`, `image`, `decide`, `diarize`, `video`) cannot
/// shrink to fit a tighter cap, so passing an enforced `memoryBytes` as `TESSERA_MEMORY` only
/// causes false startup or mid-request OOMs when activation scratch shifts across releases.
fn enforces_engine_memory(model: &Value) -> bool {
    matches!(
        str_at(model, "/spec/workload").unwrap_or("llm"),
        "" | "llm" | "live"
    )
}

pub fn pod(i: &PodIn) -> Value {
    pod_named(i, None)
}

/// Renders a rank pod, hashing with the standard name first so an alternate `-b` pod name is not
/// seen as stale against the standard-name desired pod.
pub fn pod_named(i: &PodIn, name_override: Option<&str>) -> Value {
    let model = name(i.model);
    let multi = i.ranks > 1;
    let head = i.rank == 0;
    let port = if multi { i.peer_port + 100 } else { HTTP_PORT };
    let node = name(i.node);
    let key = i
        .model
        .pointer("/spec/apiKeySecretRef")
        .filter(|r| r.is_object());
    let gpu = i.class.get("gpu").unwrap_or(&Value::Null);
    let gpu_access = str_at(gpu, "/access").unwrap_or("Resource");
    let runtime = gpu_access == "Runtime";
    let no_gpu = gpu_access == "None";
    let runtime_class = (!no_gpu)
        .then(|| str_at(gpu, "/runtimeClassName"))
        .flatten();
    let rdma = str_at(i.class, "/rdma/resourceName");
    let state_path = str_at(i.class, "/stateHostPath").unwrap_or("/var/lib/kindling");
    let store_path = str_at(i.class, "/storeHostPath").unwrap_or("/var/lib/model-loader");
    let image = replica_image(i.model, i.replica_status, i.cluster);

    let v = variant_of(i.model, i.replica_status);

    let mut env = vec![
        json!({"name": "HOME", "value": "/cache"}),
        json!({"name": "TESSERA_RECIPES", "value": "/cache/recipes"}),
        json!({"name": "TESSERA_KERNEL_CACHE", "value": "/cache/kernels"}),
        json!({"name": "MODEL_LOADER_STORE", "value": "/var/lib/model-loader"}),
    ];
    // `memoryBytes` is for placement only, unless a person made it a limit with `Enforced`.
    let memory = v
        .memory_bytes
        .filter(|_| str_at(i.model, "/spec/memoryPolicy") == Some("Enforced"));
    if let Some(m) = memory.filter(|_| enforces_engine_memory(i.model)) {
        env.push(json!({"name": "TESSERA_MEMORY", "value": m.to_string()}));
    }
    if multi {
        env.push(
            json!({"name": "HOST_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.hostIP"}}}),
        );
    }
    if runtime {
        env.push(json!({"name": "NVIDIA_VISIBLE_DEVICES", "value": "all"}));
        env.push(json!({"name": "NVIDIA_DRIVER_CAPABILITIES", "value": "compute,utility"}));
    }
    env.extend(list_at(i.model, "/spec/env"));

    // What the hash sees: the recipe as TOML. `recipe_volume` below is what the pod mounts.
    let hashed_volume = match &i.recipe.key {
        Some(key) => json!({
            "name": "recipe",
            "configMap": {
                "name": recipe_name(model),
                "items": [{"key": key, "path": "recipe.toml"}],
            }
        }),
        None => json!({"name": "recipe", "configMap": {"name": recipe_name(model)}}),
    };
    let mut volumes = vec![
        hashed_volume,
        json!({"name": "store", "hostPath": {"path": store_path, "type": "DirectoryOrCreate"}}),
        json!({"name": "cache", "hostPath": {"path": format!("{state_path}/cache"), "type": "DirectoryOrCreate"}}),
    ];
    let mut mounts = vec![
        json!({"name": "recipe", "mountPath": "/recipe", "readOnly": true}),
        json!({"name": "store", "mountPath": "/var/lib/model-loader"}),
        json!({"name": "cache", "mountPath": "/cache"}),
    ];
    if let Some(claim) = str_at(i.model, "/modelDataClaim") {
        volumes.push(json!({"name":"model-data","persistentVolumeClaim":{"claimName":claim}}));
        mounts.push(json!({"name":"model-data","mountPath":"/model-data"}));
        if crate::storage::reads_voices(i.model) {
            env.push(json!({"name":"TESSERA_VOICES_DIR","value":"/model-data"}));
        }
    }
    let mut key_args: &[&str] = &[];
    if let Some(k) = key {
        // Tessera releases through 0.7.2 only accept a key via argv.
        let legacy = engine_version(&image).is_some_and(|v| v <= semver::Version::new(0, 7, 2));
        if legacy {
            env.push(json!({"name": "KINDLING_API_KEY", "valueFrom": {"secretKeyRef": k}}));
            key_args = &["--api-key", "$(KINDLING_API_KEY)"];
        } else {
            volumes.push(json!({"name": "key", "secret": {"secretName": k["name"],
                "items": [{"key": k["key"], "path": "api-key"}]}}));
            mounts.push(json!({"name": "key", "mountPath": "/key", "readOnly": true}));
            key_args = &["--api-key-file", "/key/api-key"];
        }
    }

    // Privileged covers /dev (and so /dev/infiniband); otherwise only the missing pieces are added.
    let mut privileged = runtime && runtime_class.is_none();
    let mut limits = Map::new();
    if gpu_access == "Resource"
        && let Some(r) = str_at(gpu, "/resourceName")
    {
        limits.insert(r.into(), json!(1));
    }
    if multi {
        match rdma {
            Some(r) => {
                limits.insert(r.into(), json!(1));
            }
            // Only manual classes can opt into the legacy host-device fallback.
            None if i.class.get("_nodes").is_none() => privileged = true,
            None => {}
        }
    }
    if privileged {
        volumes.push(json!({"name": "dev", "hostPath": {"path": "/dev"}}));
        mounts.push(json!({"name": "dev", "mountPath": "/dev"}));
    }
    let mut requests = Map::new();
    let shares_host = crate::shares_host_memory(&i.node["status"]["inventory"]);
    let mut explicit_host_mem = None;
    if let (Some(m), true) = (memory, shares_host) {
        requests.insert("memory".into(), json!(m.to_string()));
        limits.insert("memory".into(), json!((m + CGROUP_EXTRA_BYTES).to_string()));
    } else if let (Some(h), false) = (discrete_host_memory_bytes(v.host_memory_bytes), shares_host)
    {
        requests.insert("memory".into(), json!(h.to_string()));
        explicit_host_mem = Some(h);
    } else {
        requests.insert("memory".into(), json!("1Gi"));
    }

    let mut sc = Map::new();
    if privileged {
        sc.insert("privileged".into(), json!(true));
    }
    if multi {
        sc.insert("capabilities".into(), json!({"add": ["IPC_LOCK"]}));
    }
    let mut container = json!({
        "name": "tessera", "image": image,
        "args": args(i, &v, i.recipe.profile.as_deref(), port, multi, key_args),
        "env": env, "volumeMounts": mounts,
        "resources": {"requests": requests, "limits": limits},
    });
    if !sc.is_empty() {
        container["securityContext"] = Value::Object(sc);
    }
    if head {
        container["ports"] = json!([{"name": "http", "containerPort": port}]);
        container["startupProbe"] = json!({"httpGet": {"path": "/health", "port": "http"},
            "periodSeconds": 5, "failureThreshold": 4320});
        container["readinessProbe"] =
            json!({"httpGet": {"path": "/health", "port": "http"}, "periodSeconds": 10});
        container["livenessProbe"] = json!({"httpGet": {"path": "/health", "port": "http"},
            "periodSeconds": 30, "failureThreshold": 6});
    }

    let mut init = vec![];
    if flag_at(i.model, "/spec/compactMemory")
        && allowed(i.model, i.cluster, "allowPortalCompaction")
    {
        init.push(json!({
            "name": "compact-memory", "image": image,
            "command": ["sh", "-c", "tesserax compact-memory || echo \"compact-memory failed; starting anyway\""],
            "securityContext": {"runAsUser": 0, "privileged": true},
        }));
    }

    let mut labels = json!({
        LABEL_MODEL: model, LABEL_REPLICA: i.replica.to_string(),
        LABEL_RANK: i.rank.to_string(), LABEL_RANKS: i.ranks.to_string(),
        MANAGED_BY: MANAGED_BY_OPERATOR,
    });
    if head {
        labels[LABEL_SERVING] = json!("true");
    }
    let mut annotations = json!({
        ANN_NODE: node, ANN_START_SEQ: i.start_seq.to_string(), ANN_ATTEMPT: i.attempt.to_string(),
        ANN_PORT: port.to_string(), "kindlingai.dev/recipe-hash": i.recipe.hash,
    });
    if multi {
        annotations[ANN_PEER_PORT] = json!(i.peer_port.to_string());
    }
    if let Some(h) = explicit_host_mem {
        annotations[ANN_HOST_MEMORY_BYTES] = json!(h.to_string());
    }

    let mut spec = Map::new();
    spec.insert(
        "restartPolicy".into(),
        json!(if multi { "Never" } else { "Always" }),
    );
    spec.insert(
        "terminationGracePeriodSeconds".into(),
        json!(if multi { 15 } else { 60 }),
    );
    spec.insert("automountServiceAccountToken".into(), json!(false));
    spec.insert("enableServiceLinks".into(), json!(false));
    spec.insert(
        "affinity".into(),
        json!({"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
        "nodeSelectorTerms": [{"matchExpressions": [
            {"key": "kubernetes.io/hostname", "operator": "In", "values": [node]}]}]}}}),
    );
    let tolerations = list_at(i.class, "/tolerations");
    if !tolerations.is_empty() {
        spec.insert("tolerations".into(), Value::Array(tolerations));
    }
    if let Some(r) = runtime_class {
        spec.insert("runtimeClassName".into(), json!(r));
    }
    if !no_gpu {
        let groups = list_at(gpu, "/supplementalGroups");
        if !groups.is_empty() {
            spec.insert(
                "securityContext".into(),
                json!({"supplementalGroups": groups}),
            );
        }
    }
    let pull = list_at(i.cluster, "/spec/imagePullSecrets");
    if !pull.is_empty() {
        spec.insert("imagePullSecrets".into(), Value::Array(pull));
    }
    if multi {
        spec.insert("hostNetwork".into(), json!(true));
        spec.insert("dnsPolicy".into(), json!("ClusterFirstWithHostNet"));
    }
    if !init.is_empty() {
        spec.insert("initContainers".into(), Value::Array(init));
    }
    spec.insert("containers".into(), json!([container]));
    spec.insert("volumes".into(), Value::Array(volumes));

    let mut pod = json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": pod_name(model, i.replica, i.rank), "namespace": i.ns,
                     "labels": labels, "annotations": annotations},
        "spec": spec,
    });
    // Pods are immutable: the hash tells the lifecycle when the desired pod no longer matches.
    let h = hash(&pod);
    pod["metadata"]["annotations"][ANN_HASH] = json!(h);
    if let Some(real_name) = name_override {
        pod["metadata"]["name"] = json!(real_name);
    }
    // These are set after the hash, so that an upgrade does not restart running pods.
    pod["metadata"]["annotations"][ANN_IMAGE] = json!(image);
    pod["spec"]["containers"][0]["terminationMessagePolicy"] = json!("FallbackToLogsOnError");
    if let Some(record) = RecipeRecord::of(&v, i.recipe) {
        pod["metadata"]["annotations"][ANN_RECIPE] = json!(json!(record).to_string());
    }
    // The recipe the engine reads. A pod mounts one file, as `tesserax` reads `recipe.toml` first.
    let tag = engine_version(&image)
        .map(|v| v.to_string())
        .unwrap_or_default();
    let json = (!v.json().is_empty()).then_some(v.json());
    let (text, profile) = pick_recipe(v.toml(), json, i.recipe.profile.as_deref(), &tag);
    let file = recipe_file_name(text);
    let key = match v.name {
        Some(n) if texts(v.recipe) != texts(&i.model["spec"]["recipe"]) => {
            recipe_key(n, is_json_recipe(text))
        }
        _ => file.into(),
    };
    pod["spec"]["volumes"][0] = json!({
        "name": "recipe",
        "configMap": {"name": recipe_name(model), "items": [{"key": key, "path": file}]},
    });
    pod["spec"]["containers"][0]["args"] = json!(args(i, &v, profile, port, multi, key_args));
    // Scrape authentication is selected by mutable metadata, not a pod restart.
    if i.model["metadata"]["labels"][LABEL_OWNER] == OWNER_PORTAL {
        pod["metadata"]["labels"][LABEL_OWNER] = json!(OWNER_PORTAL);
    }
    pod
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, shares: bool) -> Value {
        json!({"metadata": {"name": name}, "status": {"address": "10.0.0.1",
            "inventory": {"sharesHostMemory": shares}}})
    }

    fn cluster() -> Value {
        json!({"spec": {"engine": {"image": "tessera:1"}, "imagePullSecrets": [{"name": "pull"}]}})
    }

    fn class(gpu: Value) -> Value {
        json!({"name": "c", "gpu": gpu, "tolerations": [{"key": "g", "operator": "Exists"}],
               "stateHostPath": "/state", "storeHostPath": "/store", "rdma": {"resourceName": ""}})
    }

    fn input<'a>(
        model: &'a Value,
        cluster: &'a Value,
        class: &'a Value,
        node: &'a Value,
        rank: u32,
        ranks: u32,
    ) -> PodIn<'a> {
        PodIn {
            ns: "ns",
            model,
            replica_status: None,
            cluster,
            class,
            node,
            recipe: recipe_id(model, None),
            replica: 0,
            rank,
            ranks,
            start_seq: 3,
            attempt: 1,
            peer_port: if ranks > 1 { 29501 } else { 0 },
            head_addr: "10.0.0.9",
        }
    }

    /// A fixed hash, so pinned pod hashes keep checking that the pod itself is unchanged.
    fn recipe_id(model: &Value, replica: Option<&Value>) -> &'static RecipeId {
        Box::leak(Box::new(RecipeId {
            hash: "r".into(),
            ..RecipeId::of(model, &variant_of(model, replica))
        }))
    }

    fn args_of(p: &Value) -> Vec<&str> {
        p["spec"]["containers"][0]["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a.as_str().unwrap())
            .collect()
    }

    #[test]
    fn model_data_follows_the_replica_and_speech_and_live_set_the_voice_path() {
        let c = cluster();
        let gpu = class(json!({}));
        let mut m = json!({"metadata":{"name":"reader"},"spec":{}});
        let render = |m: &Value, n: &str| pod(&input(m, &c, &gpu, &node(n, true), 0, 1));
        let before = render(&m, "a");
        m["modelDataClaim"] = json!("data-reader");
        for (workload, n) in [("speech", "a"), ("speech", "b"), ("live", "a")] {
            m["spec"]["workload"] = json!(workload);
            let p = render(&m, n);
            let container = &p["spec"]["containers"][0];
            assert!(
                crate::array(&p["spec"]["volumes"])
                    .iter()
                    .any(|v| v["name"] == "model-data"
                        && v["persistentVolumeClaim"]["claimName"] == "data-reader")
            );
            assert!(
                crate::array(&container["volumeMounts"])
                    .iter()
                    .any(|v| v["name"] == "model-data" && v["mountPath"] == "/model-data")
            );
            assert!(
                crate::array(&container["env"])
                    .iter()
                    .any(|v| v["name"] == "TESSERA_VOICES_DIR" && v["value"] == "/model-data")
            );
            assert_ne!(
                p["metadata"]["annotations"][ANN_HASH],
                before["metadata"]["annotations"][ANN_HASH]
            );
        }
        m["spec"]["workload"] = json!("llm");
        let p = render(&m, "b");
        assert!(
            crate::array(&p["spec"]["containers"][0]["env"])
                .iter()
                .all(|v| v["name"] != "TESSERA_VOICES_DIR")
        );
    }

    #[test]
    fn single_box_resource_pod_matches_plan() {
        let model = json!({"metadata": {"name": "qwen"}, "spec": {
            "recipe": {"toml": "x"}, "memoryBytes": 1000, "servedModelName": "q",
            "memoryPolicy": "Enforced",
            "knobs": {"slots": 4}, "extraArgs": ["--guided"], "compactMemory": true,
            "apiKeySecretRef": {"name": "k", "key": "token"}}});
        let (cl, cluster, n) = (
            class(
                json!({"access": "Resource", "resourceName": "nvidia.com/gpu",
            "supplementalGroups": [44]}),
            ),
            cluster(),
            node("spark-4", true),
        );
        let p = pod(&input(&model, &cluster, &cl, &n, 0, 1));
        let c = &p["spec"]["containers"][0];
        assert_eq!(p["metadata"]["name"], "qwen-0-0");
        assert_eq!(p["metadata"]["labels"][LABEL_SERVING], "true");
        assert_eq!(p["metadata"]["labels"][LABEL_RANKS], "1");
        assert_eq!(
            args_of(&p),
            [
                "--recipe",
                "/recipe",
                "serve",
                "--host",
                "0.0.0.0",
                "--port",
                "8080",
                "--slots",
                "4",
                "--served-model-name",
                "q",
                "--api-key-file",
                "/key/api-key",
                "--guided"
            ]
        );
        assert_eq!(c["resources"]["limits"]["nvidia.com/gpu"], 1);
        assert_eq!(c["resources"]["requests"]["memory"], "1000");
        assert_eq!(
            c["resources"]["limits"]["memory"],
            (1000 + CGROUP_EXTRA_BYTES).to_string()
        );
        assert_eq!(p["spec"]["initContainers"][0]["name"], "compact-memory");
        assert_eq!(p["spec"]["securityContext"]["supplementalGroups"][0], 44);
        assert!(p["metadata"]["annotations"][ANN_HASH].is_string());
        assert!(c["startupProbe"].is_object() && p["spec"].get("hostNetwork").is_none());
    }

    #[test]
    fn profile_leads_the_verb_and_effort_follows_the_knobs() {
        let model = json!({"metadata": {"name": "m"}, "spec": {"recipe": {"toml": "x"},
            "profile": "ctx-128k", "knobs": {"slots": 2, "defaultReasoningEffort": "high"}}});
        let (cl, cluster, n) = (class(json!({})), cluster(), node("n", false));
        let p = pod(&input(&model, &cluster, &cl, &n, 0, 1));
        let a = args_of(&p);
        assert_eq!(
            &a[..5],
            ["--recipe", "/recipe", "--profile", "ctx-128k", "serve"]
        );
        assert!(
            a.windows(2)
                .any(|w| w == ["--default-reasoning-effort", "high"])
        );
        let plain = json!({"metadata": {"name": "m"}, "spec": {"recipe": {"toml": "x"},
            "profile": "", "knobs": {"defaultReasoningEffort": null}}});
        let p = pod(&input(&plain, &cluster, &cl, &n, 0, 1));
        let a = args_of(&p);
        assert_eq!(&a[..3], ["--recipe", "/recipe", "serve"]);
        assert!(
            !a.iter()
                .any(|x| x.contains("reasoning") || *x == "--profile")
        );
        let mut other = input(&model, &cluster, &cl, &n, 0, 1);
        let before = pod(&other)["metadata"]["annotations"][ANN_HASH].clone();
        let changed = json!({"metadata": {"name": "m"}, "spec": {"recipe": {"toml": "x"},
            "profile": "ctx-32k", "knobs": {"slots": 2, "defaultReasoningEffort": "high"}}});
        other.model = &changed;
        other.recipe = recipe_id(&changed, None);
        assert_ne!(pod(&other)["metadata"]["annotations"][ANN_HASH], before);
    }

    /// The recipe file and arguments of a pod of `model` on engine image `image`.
    fn recipe_mount(model: &Value, image: &str) -> (Value, Vec<String>) {
        let mut model = model.clone();
        model["spec"]["image"] = json!(image);
        let (cl, cluster, n) = (class(json!({})), cluster(), node("n", true));
        let p = pod(&input(&model, &cluster, &cl, &n, 0, 1));
        let args = args_of(&p).iter().map(|a| a.to_string()).collect();
        (p["spec"]["volumes"][0]["configMap"]["items"].clone(), args)
    }

    #[test]
    fn each_pod_mounts_the_one_recipe_file_its_engine_reads() {
        let both = json!({"metadata": {"name": "m"}, "spec": {"profile": "fast",
            "recipe": {"toml": "name = \"m\"\n", "json": "{\"schema\":\"2.0.1\"}"}}});
        let cm = recipe_configmap(&both, "ns");
        assert_eq!(cm["data"]["recipe.toml"], "name = \"m\"\n");
        assert_eq!(cm["data"]["model.json"], "{\"schema\":\"2.0.1\"}");

        let toml = json!([{"key": "recipe.toml", "path": "recipe.toml"}]);
        let json = json!([{"key": "model.json", "path": "model.json"}]);
        let has_profile = |a: &[String]| a.windows(2).any(|w| w == ["--profile", "fast"]);
        // The engine reads `model.json` from 0.8.20; older, digest-only and pre-release images
        // keep reading the TOML, with its profile.
        for (image, items) in [
            ("tessera:0.8.20", &json),
            ("tessera:0.9.0", &json),
            ("tessera:0.8.19", &toml),
            ("tessera:0.8.20-rc.1", &toml),
            ("tessera@sha256:abc", &toml),
            ("tessera:latest", &toml),
        ] {
            let (got, args) = recipe_mount(&both, image);
            assert_eq!(
                (&got, has_profile(&args)),
                (items, items == &toml),
                "{image}"
            );
        }

        // JSON alone is read from wherever the engine is.
        let only = json!({"metadata": {"name": "m"}, "spec": {"profile": "fast",
            "recipe": {"json": "{}"}}});
        let cm = recipe_configmap(&only, "ns");
        assert!(cm["data"].get("recipe.toml").is_none());
        for image in ["tessera:0.8.20", "tessera@sha256:abc"] {
            let (got, args) = recipe_mount(&only, image);
            assert_eq!((&got, has_profile(&args)), (&json, false), "{image}");
        }
    }

    #[test]
    fn a_variant_with_its_own_json_mounts_its_own_key() {
        let model = json!({"metadata": {"name": "m"}, "spec": {
        "recipe": {"toml": "a", "json": "{\"a\":1}"},
        "variants": [
            {"name": "same", "recipe": {"toml": "a", "json": "{\"a\":1}"}},
            {"name": "other", "recipe": {"toml": "b", "json": "{\"b\":1}"}},
        ]}});
        let cm = recipe_configmap(&model, "ns");
        assert_eq!(cm["data"]["variant-other.json"], "{\"b\":1}");
        assert_eq!(cm["data"]["variant-other.toml"], "b");
        let (cl, cluster, n) = (class(json!({})), cluster(), node("n", true));
        let mount = |variant: &str, image: &str| {
            let (rep, mut model) = (json!({"variant": variant}), model.clone());
            model["spec"]["image"] = json!(image);
            let mut i = input(&model, &cluster, &cl, &n, 0, 1);
            i.replica_status = Some(&rep);
            i.recipe = recipe_id(&model, i.replica_status);
            pod(&i)["spec"]["volumes"][0]["configMap"]["items"].clone()
        };
        assert_eq!(
            mount("other", "tessera:0.8.20"),
            json!([{"key": "variant-other.json", "path": "model.json"}])
        );
        assert_eq!(
            mount("other", "tessera:0.8.19"),
            json!([{"key": "variant-other.toml", "path": "recipe.toml"}])
        );
        assert_eq!(
            mount("same", "tessera:0.8.20"),
            json!([{"key": "model.json", "path": "model.json"}])
        );
    }

    #[test]
    fn the_hash_does_not_see_which_recipe_file_is_mounted() {
        let (cl, cluster, n) = (class(json!({})), cluster(), node("n", true));
        let hash_of = |recipe: Value, image: &str| {
            let model = json!({"metadata": {"name": "m"}, "spec": {"profile": "fast",
                "image": image, "recipe": recipe}});
            // The real recipe hash, so that the TOML and the JSON would differ if they were seen.
            let mut i = input(&model, &cluster, &cl, &n, 0, 1);
            i.recipe = Box::leak(Box::new(RecipeId::of(&model, &variant_of(&model, None))));
            pod(&i)["metadata"]["annotations"][ANN_HASH].clone()
        };
        let toml = json!({"toml": "name = \"m\"\n"});
        let both = json!({"toml": "name = \"m\"\n", "json": "{}"});
        // The image decides the file, not the hash: only the image is hashed.
        assert_eq!(
            hash_of(toml.clone(), "tessera:0.8.25"),
            hash_of(both.clone(), "tessera:0.8.25")
        );
        assert_eq!(
            hash_of(toml, "tessera:0.8.19"),
            hash_of(both, "tessera:0.8.19")
        );
    }

    #[test]
    fn legacy_engine_reads_key_from_secret_env() {
        let key = json!({"name": "model-api", "key": "token"});
        for tag in ["0.7.2", "v0.6.6@sha256:abc"] {
            let model = json!({"metadata": {"name": "m"}, "spec": {
                "image": format!("tessera:{tag}"), "apiKeySecretRef": key}});
            let p = pod(&input(
                &model,
                &cluster(),
                &class(json!({})),
                &node("n", false),
                0,
                1,
            ));
            assert!(args_of(&p).ends_with(&["--api-key", "$(KINDLING_API_KEY)"]));
            let env = p["spec"]["containers"][0]["env"].as_array().unwrap();
            assert!(
                env.iter()
                    .any(|e| e["name"] == "KINDLING_API_KEY"
                        && e["valueFrom"]["secretKeyRef"] == key)
            );
        }
    }

    #[test]
    fn discrete_gpu_node_gets_request_only() {
        const GIB: u64 = 1 << 30;
        let (cl, cluster, n) = (class(json!({})), cluster(), node("n", false));

        // Without hostMemoryBytes, keeps the 1Gi default request and no memory limit.
        let model = json!({"metadata": {"name": "m"}, "spec": {"recipe": {"toml": "x"}, "memoryBytes": 1000}});
        let p = pod(&input(&model, &cluster, &cl, &n, 0, 1));
        let r = &p["spec"]["containers"][0]["resources"];
        assert_eq!(r["requests"]["memory"], "1Gi");
        assert!(r["limits"].get("memory").is_none());
        assert!(
            p["metadata"]["annotations"]
                .get(ANN_HOST_MEMORY_BYTES)
                .is_none()
        );

        // With hostMemoryBytes > 1 GiB (e.g. 40 GiB PLE tables), requests that many bytes.
        let ple = 40 * GIB;
        let model_ple = json!({"metadata": {"name": "m"}, "spec": {
            "recipe": {"toml": "x"}, "memoryBytes": 24 * GIB, "hostMemoryBytes": ple}});
        let p_ple = pod(&input(&model_ple, &cluster, &cl, &n, 0, 1));
        let r_ple = &p_ple["spec"]["containers"][0]["resources"];
        assert_eq!(r_ple["requests"]["memory"], ple.to_string());
        assert!(r_ple["limits"].get("memory").is_none());
        assert_eq!(
            p_ple["metadata"]["annotations"][ANN_HOST_MEMORY_BYTES],
            ple.to_string()
        );

        // With hostMemoryBytes < 1 GiB, clamps up to 1 GiB (as bytes string).
        let model_small = json!({"metadata": {"name": "m"}, "spec": {
            "recipe": {"toml": "x"}, "memoryBytes": 8 * GIB, "hostMemoryBytes": 512 * 1024 * 1024}});
        let p_small = pod(&input(&model_small, &cluster, &cl, &n, 0, 1));
        let r_small = &p_small["spec"]["containers"][0]["resources"];
        assert_eq!(r_small["requests"]["memory"], GIB.to_string());
        assert!(r_small["limits"].get("memory").is_none());
        assert_eq!(
            p_small["metadata"]["annotations"][ANN_HOST_MEMORY_BYTES],
            GIB.to_string()
        );

        // Variant-level hostMemoryBytes overrides top-level on discrete GPU.
        let model_var = json!({
            "metadata": {"name": "m"},
            "spec": {
                "recipe": {"toml": "x"},
                "memoryBytes": 24 * GIB,
                "variants": [{
                    "name": "v-ple",
                    "recipe": {"toml": "x"},
                    "memoryBytes": 24 * GIB,
                    "hostMemoryBytes": 32 * GIB,
                }]
            }
        });
        let rep = json!({"variant": "v-ple"});
        let mut pin = input(&model_var, &cluster, &cl, &n, 0, 1);
        pin.replica_status = Some(&rep);
        let p_var = pod(&pin);
        let r_var = &p_var["spec"]["containers"][0]["resources"];
        assert_eq!(r_var["requests"]["memory"], (32 * GIB).to_string());
        assert!(r_var["limits"].get("memory").is_none());
    }

    #[test]
    fn runtime_access_without_runtime_class_is_privileged() {
        let model = json!({"metadata": {"name": "m"}, "spec": {"recipe": {"toml": "x"}}});
        let (cl, cluster, n) = (
            class(json!({"access": "Runtime"})),
            cluster(),
            node("n", true),
        );
        let p = pod(&input(&model, &cluster, &cl, &n, 0, 1));
        let c = &p["spec"]["containers"][0];
        assert_eq!(c["securityContext"]["privileged"], true);
        assert!(c["resources"]["limits"].get("nvidia.com/gpu").is_none());
        assert!(
            c["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["name"] == "NVIDIA_VISIBLE_DEVICES")
        );
    }

    #[test]
    fn follower_rank_has_no_probes_or_serving_label() {
        let model = json!({"metadata": {"name": "big"}, "spec": {"recipe": {"toml": "x"}, "mentatShape": "ring"}});
        let (cl, cluster, n) = (
            class(json!({"resourceName": "nvidia.com/gpu"})),
            cluster(),
            node("n", true),
        );
        let p = pod(&input(&model, &cluster, &cl, &n, 1, 2));
        let c = &p["spec"]["containers"][0];
        assert!(p["metadata"]["labels"].get(LABEL_SERVING).is_none());
        assert!(c.get("startupProbe").is_none() && c.get("ports").is_none());
        assert_eq!(p["spec"]["hostNetwork"], true);
        assert_eq!(p["spec"]["restartPolicy"], "Never");
        assert_eq!(p["metadata"]["labels"][LABEL_RANKS], "2");
        assert_eq!(c["securityContext"]["privileged"], true); // no RDMA resource: privileged /dev
        let a = args_of(&p);
        assert!(a.windows(2).any(|w| w == ["--port", "29601"]));
        assert!(a.windows(2).any(|w| w == ["--mentat", "$(HOST_IP):6379"]));
        assert!(a.windows(2).any(|w| w == ["--group", "big-0-3-1"]));
        assert!(a.windows(2).any(|w| w == ["--head", "10.0.0.9"]));
        assert!(a.windows(2).any(|w| w == ["--mentat-shape", "ring"]));
        assert!(a.windows(2).any(|w| w == ["--join-timeout", "900"]));
    }

    #[test]
    fn discovered_rank_without_rdma_resource_does_not_get_host_devices() {
        let model = json!({"metadata":{"name":"m"},"spec":{"recipe":{"toml":"x"}}});
        let mut cl = class(json!({"resourceName":"nvidia.com/gpu"}));
        cl["_nodes"] = json!(["n"]);
        let p = pod(&input(&model, &cluster(), &cl, &node("n", true), 1, 2));
        let c = &p["spec"]["containers"][0];
        assert_ne!(c["securityContext"]["privileged"], true);
        assert_eq!(c["resources"]["limits"]["nvidia.com/gpu"], 1);
        assert!(
            !p["spec"]["volumes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v["hostPath"]["path"] == "/dev")
        );
    }

    #[test]
    fn gpu_access_none_skips_gpu_settings_and_caps_host_memory() {
        let model = json!({"metadata": {"name": "yolo"}, "spec": {
            "recipe": {"toml": "x"}, "workload": "detect", "memoryBytes": 500_000_000,
            "memoryPolicy": "Enforced"}});
        let cl = class(json!({
            "access": "None",
            "resourceName": "nvidia.com/gpu",
            "runtimeClassName": "nvidia",
            "supplementalGroups": [44]
        }));
        let n = json!({"metadata": {"name": "cpu-node"}, "status": {"address": "10.0.0.2",
            "inventory": {"backend": "host", "sharesHostMemory": false}}});
        let p = pod(&input(&model, &cluster(), &cl, &n, 0, 1));
        let c = &p["spec"]["containers"][0];
        assert!(c["resources"]["limits"].get("nvidia.com/gpu").is_none());
        assert!(p["spec"].get("runtimeClassName").is_none());
        assert!(p["spec"].get("securityContext").is_none());
        assert!(c.get("securityContext").is_none());
        assert!(
            !c["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["name"] == "NVIDIA_VISIBLE_DEVICES")
        );
        assert_eq!(c["resources"]["requests"]["memory"], "500000000");
        assert_eq!(
            c["resources"]["limits"]["memory"],
            (500_000_000u64 + CGROUP_EXTRA_BYTES).to_string()
        );
    }

    #[test]
    fn hash_ignores_nothing_that_changes_the_pod() {
        let model = json!({"metadata": {"name": "m"}, "spec": {"recipe": {"toml": "x"}}});
        let (cl, cluster, n) = (class(json!({})), cluster(), node("n", true));
        let a = pod(&input(&model, &cluster, &cl, &n, 0, 1));
        let mut other = input(&model, &cluster, &cl, &n, 0, 1);
        other.recipe = Box::leak(Box::new(RecipeId {
            hash: "r2".into(),
            ..other.recipe.clone()
        }));
        let b = pod(&other);
        assert_ne!(
            a["metadata"]["annotations"][ANN_HASH],
            b["metadata"]["annotations"][ANN_HASH]
        );
    }

    #[test]
    fn execution_options_render_args_and_default_to_the_legacy_pod() {
        let (cl, cluster, n) = (class(json!({})), cluster(), node("n", true));
        let legacy = json!({"metadata": {"name": "m"}, "spec": {"recipe": {"toml": "x"},
            "memoryBytes": 1000}});
        // What the operator reads back from the typed API: every new field at its default.
        let mut defaulted = legacy.clone();
        for (k, v) in [
            ("guided", json!(false)),
            ("realtime", json!(false)),
            ("memoryPolicy", json!("Reservation")),
            ("compactMemory", json!(false)),
            ("mentatShape", json!("mesh")),
        ] {
            defaulted["spec"][k] = v;
        }
        defaulted["spec"]["placement"] = json!({"mode": "Auto", "nodeClass": "gpu"});
        let hash_of = |m: &Value| {
            pod(&input(m, &cluster, &cl, &n, 0, 1))["metadata"]["annotations"][ANN_HASH].clone()
        };
        assert_eq!(hash_of(&legacy), hash_of(&defaulted));

        let mut set = legacy.clone();
        set["spec"]["guided"] = json!(true);
        set["spec"]["defaultThinkingBudget"] = json!(2048);
        let p = pod(&input(&set, &cluster, &cl, &n, 0, 1));
        let a = args_of(&p);
        assert!(a.contains(&"--guided"));
        assert!(
            a.windows(2)
                .any(|w| w == ["--default-thinking-budget", "2048"])
        );
        assert_ne!(hash_of(&set), hash_of(&legacy));
        // The realtime declaration is routing metadata and never restarts a pod.
        let mut live = legacy.clone();
        live["spec"]["realtime"] = json!(true);
        assert_eq!(hash_of(&live), hash_of(&legacy));
    }

    #[test]
    fn memory_bytes_limit_the_pod_only_when_enforced() {
        let (cl, cluster, n) = (class(json!({})), cluster(), node("n", true));
        let mut m = json!({"metadata": {"name": "m"}, "spec": {"recipe": {"toml": "x"},
            "memoryBytes": 60_000_000_000u64, "memoryPolicy": "Enforced"}});
        let enforced = pod(&input(&m, &cluster, &cl, &n, 0, 1));
        let c = &enforced["spec"]["containers"][0];
        assert_eq!(c["resources"]["requests"]["memory"], "60000000000");
        assert!(
            c["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["name"] == "TESSERA_MEMORY")
        );

        for policy in [Value::Null, json!("Reservation")] {
            m["spec"]["memoryPolicy"] = policy;
            let p = pod(&input(&m, &cluster, &cl, &n, 0, 1));
            let c = &p["spec"]["containers"][0];
            assert_eq!(c["resources"]["requests"]["memory"], "1Gi");
            assert!(c["resources"]["limits"].get("memory").is_none());
            assert!(
                c["env"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|e| e["name"] != "TESSERA_MEMORY")
            );
        }
    }

    #[test]
    fn enforced_non_llm_workloads_skip_engine_memory_cap_but_keep_pod_limit() {
        let (cl, cluster, n) = (class(json!({})), cluster(), node("n", true));
        for wl in [
            "embed",
            "detect",
            "transcribe",
            "speech",
            "image",
            "decide",
            "diarize",
            "video",
        ] {
            let m = json!({"metadata": {"name": "m"}, "spec": {"memoryPolicy": "Enforced",
                "workload": wl, "recipe": {"toml": "x"}, "memoryBytes": 6_000_000_000u64}});
            let p = pod(&input(&m, &cluster, &cl, &n, 0, 1));
            let c = &p["spec"]["containers"][0];
            assert!(
                c["env"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|e| e["name"] != "TESSERA_MEMORY"),
                "workload {wl} should not inject TESSERA_MEMORY"
            );
            assert_eq!(c["resources"]["requests"]["memory"], "6000000000");
            assert_eq!(
                c["resources"]["limits"]["memory"],
                (6_000_000_000u64 + CGROUP_EXTRA_BYTES).to_string()
            );
        }
        for wl in ["llm", "live"] {
            let m = json!({"metadata": {"name": "m"}, "spec": {"memoryPolicy": "Enforced",
                "workload": wl, "recipe": {"toml": "x"}, "memoryBytes": 6_000_000_000u64}});
            let p = pod(&input(&m, &cluster, &cl, &n, 0, 1));
            let c = &p["spec"]["containers"][0];
            assert!(
                c["env"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|e| e["name"] == "TESSERA_MEMORY" && e["value"] == "6000000000"),
                "workload {wl} should keep TESSERA_MEMORY"
            );
        }
    }

    #[test]
    fn portal_scrape_label_does_not_roll_existing_pods() {
        let (cl, n, c) = (class(json!({})), node("n", true), cluster());
        let mut m = json!({"metadata":{"name":"m"},"spec":{}});
        let manual = pod(&input(&m, &c, &cl, &n, 0, 1));
        m["metadata"]["labels"] = json!({LABEL_OWNER: OWNER_PORTAL});
        let portal = pod(&input(&m, &c, &cl, &n, 0, 1));
        assert!(manual["metadata"]["labels"][LABEL_OWNER].is_null());
        assert_eq!(portal["metadata"]["labels"][LABEL_OWNER], OWNER_PORTAL);
        assert_eq!(
            manual["metadata"]["annotations"][ANN_HASH],
            portal["metadata"]["annotations"][ANN_HASH]
        );
    }

    #[test]
    fn termination_message_policy_does_not_change_pod_hash() {
        let model = json!({"metadata": {"name": "m"}, "spec": {"recipe": {"toml": "x"}}});
        let p = pod(&input(
            &model,
            &cluster(),
            &class(json!({})),
            &node("n", true),
            0,
            1,
        ));
        assert_eq!(
            p["spec"]["containers"][0]["terminationMessagePolicy"],
            "FallbackToLogsOnError"
        );
        let mut without = p.clone();
        let annotations = without["metadata"]["annotations"].as_object_mut().unwrap();
        annotations.remove(ANN_HASH);
        annotations.remove(ANN_IMAGE);
        // The hash sees the recipe as a whole ConfigMap of TOML, as before the JSON recipes.
        without["spec"]["volumes"][0] =
            json!({"name": "recipe", "configMap": {"name": "m-recipe"}});
        without["spec"]["containers"][0]
            .as_object_mut()
            .unwrap()
            .remove("terminationMessagePolicy");
        assert_eq!(p["metadata"]["annotations"][ANN_HASH], hash(&without));
    }

    #[test]
    fn portal_models_compact_only_when_the_chart_allows_it() {
        let (cl, n) = (class(json!({})), node("n", true));
        let mut m = json!({"metadata": {"name": "m", "labels": {LABEL_OWNER: OWNER_PORTAL}},
            "spec": {"recipe": {"toml": "x"}, "compactMemory": true}});
        let has_init = |m: &Value, cluster: &Value| {
            pod(&input(m, cluster, &cl, &n, 0, 1))["spec"]
                .get("initContainers")
                .is_some()
        };
        let mut cluster = cluster();
        assert!(!has_init(&m, &cluster));
        cluster["spec"]["engine"]["allowPortalCompaction"] = json!(true);
        assert!(has_init(&m, &cluster));
        // Hand-written models keep compacting without the flag.
        m["metadata"]["labels"] = json!({});
        cluster["spec"]["engine"]["allowPortalCompaction"] = json!(false);
        assert!(has_init(&m, &cluster));
    }

    #[test]
    fn service_enables_client_ip_affinity_only_for_scaled_cache_sensitive_models() {
        let single =
            json!({"metadata": {"name": "qwen"}, "spec": {"workload": "llm", "replicas": 1}});
        assert_eq!(service(&single, "ns")["spec"]["sessionAffinity"], "None");

        let scaled =
            json!({"metadata": {"name": "qwen"}, "spec": {"workload": "llm", "replicas": 2}});
        assert_eq!(
            service(&scaled, "ns")["spec"]["sessionAffinity"],
            "ClientIP"
        );

        let scaled_embed =
            json!({"metadata": {"name": "emb"}, "spec": {"workload": "embed", "replicas": 2}});
        assert_eq!(
            service(&scaled_embed, "ns")["spec"]["sessionAffinity"],
            "None"
        );
    }

    #[test]
    fn spec_hash_is_pinned_and_ignores_alternate_name_and_rollout() {
        const PINNED: &str = "697d88c805105c0df67a01704952b6bf7166d049d372109fa1d5c20876793315";
        // Models stored by older CRDs carry Enforced and must not restart on an operator update.
        let model = json!({"metadata": {"name": "qwen"}, "spec": {
            "recipe": {"toml": "x"}, "memoryBytes": 1000, "servedModelName": "q",
            "memoryPolicy": "Enforced",
            "knobs": {"slots": 4}, "placement": {"mode": "Auto"}}});
        let (cl, cluster, n) = (
            class(json!({"access": "Resource", "resourceName": "nvidia.com/gpu"})),
            cluster(),
            node("spark-4", true),
        );
        let p = pod(&input(&model, &cluster, &cl, &n, 0, 1));
        assert_eq!(p["metadata"]["name"], "qwen-0-0");
        assert_eq!(p["metadata"]["annotations"][ANN_HASH], PINNED);

        // Alternate name toggles cleanly and hashes identically to the standard name.
        assert_eq!(alternate_pod_name("qwen", 0, 0, None), "qwen-0-0-b");
        assert_eq!(
            alternate_pod_name("qwen", 0, 0, Some("qwen-0-0")),
            "qwen-0-0-b"
        );
        assert_eq!(
            alternate_pod_name("qwen", 0, 0, Some("qwen-0-0-b")),
            "qwen-0-0"
        );
        let alt = pod_named(&input(&model, &cluster, &cl, &n, 0, 1), Some("qwen-0-0-b"));
        assert_eq!(alt["metadata"]["name"], "qwen-0-0-b");
        assert_eq!(alt["metadata"]["annotations"][ANN_HASH], PINNED);

        // Toggling rollout.highAvailability on cluster or model never changes the pod hash.
        let mut m_ha = model.clone();
        m_ha["spec"]["rollout"] = json!({"highAvailability": true});
        let mut c_ha = cluster.clone();
        c_ha["spec"]["rollout"] = json!({"highAvailability": true});
        assert_eq!(
            pod(&input(&m_ha, &c_ha, &cl, &n, 0, 1))["metadata"]["annotations"][ANN_HASH],
            PINNED
        );
        m_ha["spec"]["rollout"]["highAvailability"] = json!(false);
        assert_eq!(
            pod(&input(&m_ha, &c_ha, &cl, &n, 0, 1))["metadata"]["annotations"][ANN_HASH],
            PINNED
        );
    }

    #[test]
    fn variant_of_selects_recipe_profile_knobs_and_budget_per_replica() {
        let model = json!({
            "metadata": {"name": "clef"},
            "spec": {
                "recipe": {"toml": "name = \"primary\"\n"},
                "memoryBytes": 1000,
                "memoryPolicy": "Enforced",
                "profile": "base",
                "knobs": {"slots": 2},
                "variants": [
                    {
                        "name": "clef-spark",
                        "recipe": {"toml": "name = \"spark\"\n"},
                        "memoryBytes": 2000,
                        "profile": "cuda-fast",
                        "knobs": {"slots": 4, "maxModelLen": 8192},
                    },
                    {
                        "name": "clef-strix",
                        "recipe": {"toml": "name = \"strix\"\n"},
                        "memoryBytes": 3000,
                        "knobs": {"slots": 3},
                    }
                ]
            }
        });
        let cm = recipe_configmap(&model, "ns");
        assert_eq!(cm["data"]["recipe.toml"], "name = \"primary\"\n");
        assert_eq!(cm["data"]["variant-clef-spark.toml"], "name = \"spark\"\n");
        assert_eq!(cm["data"]["variant-clef-strix.toml"], "name = \"strix\"\n");

        let (cl, c, n) = (class(json!({})), cluster(), node("n", true));
        let rep_spark = json!({"variant": "clef-spark"});
        let mut pin = input(&model, &c, &cl, &n, 0, 1);
        pin.replica_status = Some(&rep_spark);
        pin.recipe = recipe_id(&model, pin.replica_status);
        let p_spark = pod(&pin);
        let a_spark = args_of(&p_spark);
        assert_eq!(
            &a_spark[..5],
            ["--recipe", "/recipe", "--profile", "cuda-fast", "serve"]
        );
        assert!(a_spark.windows(2).any(|w| w == ["--slots", "4"]));
        assert!(a_spark.windows(2).any(|w| w == ["--max-model-len", "8192"]));
        assert_eq!(
            p_spark["spec"]["containers"][0]["resources"]["requests"]["memory"],
            "2000"
        );
        assert_eq!(
            p_spark["spec"]["volumes"][0]["configMap"]["items"],
            json!([{"key": "variant-clef-spark.toml", "path": "recipe.toml"}])
        );

        let rep_strix = json!({"variant": "clef-strix"});
        pin.replica_status = Some(&rep_strix);
        pin.recipe = recipe_id(&model, pin.replica_status);
        let p_strix = pod(&pin);
        let a_strix = args_of(&p_strix);
        assert_eq!(&a_strix[..3], ["--recipe", "/recipe", "serve"]);
        assert!(a_strix.windows(2).any(|w| w == ["--slots", "3"]));
        assert_eq!(
            p_strix["spec"]["containers"][0]["resources"]["requests"]["memory"],
            "3000"
        );
        assert_eq!(
            p_strix["spec"]["volumes"][0]["configMap"]["items"],
            json!([{"key": "variant-clef-strix.toml", "path": "recipe.toml"}])
        );

        // Without a replica variant, falls back to the top-level spec fields.
        pin.replica_status = None;
        pin.recipe = recipe_id(&model, None);
        let p_base = pod(&pin);
        assert_eq!(
            p_base["spec"]["containers"][0]["resources"]["requests"]["memory"],
            "1000"
        );
        assert_eq!(
            p_base["spec"]["volumes"][0]["configMap"]["items"],
            json!([{"key": "recipe.toml", "path": "recipe.toml"}])
        );

        // Adopting a variant whose recipe, profile, knobs and budget match top-level keeps the
        // exact same spec hash so an already-running pinned pod does not restart.
        let mut same = model.clone();
        same["spec"]["variants"] = json!([
            {
                "name": "clef-primary",
                "recipe": {"toml": "name = \"primary\"\n"},
                "memoryBytes": 1000,
                "profile": "base",
                "knobs": {"slots": 2},
            }
        ]);
        let rep_primary = json!({"variant": "clef-primary"});
        let mut pin_same = input(&same, &c, &cl, &n, 0, 1);
        pin_same.replica_status = Some(&rep_primary);
        assert_eq!(
            pod(&pin_same)["metadata"]["annotations"][ANN_HASH],
            p_base["metadata"]["annotations"][ANN_HASH]
        );
    }

    #[test]
    fn v2_variant_recipe_keys_are_valid_disjoint_and_metal_shares_host_memory() {
        assert!(valid_variant_name("qwen3/cuda-sm_121:exlr8"));
        assert!(!valid_variant_name("qwen3/../bad"));
        assert!(!valid_variant_name("qwen3/bad/"));
        let k1 = recipe_key("a/b:c", false);
        let k2 = recipe_key("a:b/c", false);
        assert!(k1.starts_with("v2-a-b-c-") && k1.ends_with(".toml"));
        assert_ne!(k1, k2);
        assert_ne!(k1, recipe_key("a-b-c", false));
        assert!(
            k1.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        );

        let metal = json!({"metadata": {"name": "mac"}, "status": {"address": "10.0.0.1",
            "inventory": {"backend": "metal", "sharesHostMemory": false}}});
        let m = json!({"metadata": {"name": "m"}, "spec": {
            "recipe": {"toml": "x"}, "memoryBytes": 1000, "memoryPolicy": "Enforced",
            "variants": [{"name": "a/b:c", "recipe": {"toml": "y"}, "memoryBytes": 2000}]}});
        let (cl, c) = (class(json!({})), cluster());
        let rep = json!({"variant": "a/b:c"});
        let mut pin = input(&m, &c, &cl, &metal, 0, 1);
        pin.replica_status = Some(&rep);
        let p = pod(&pin);
        assert_eq!(
            p["spec"]["volumes"][0]["configMap"]["items"],
            json!([{"key": k1, "path": "recipe.toml"}])
        );
        assert_eq!(
            p["spec"]["containers"][0]["resources"]["requests"]["memory"],
            "2000"
        );
        assert_eq!(
            p["spec"]["containers"][0]["resources"]["limits"]["memory"],
            (2000 + CGROUP_EXTRA_BYTES).to_string()
        );
    }
}
