//! Pure renderers for the cluster-wide infrastructure of a `KindlingCluster`.
//!
//! `render` takes the cluster spec (camelCase JSON, as stored), the release namespace and the
//! sorted node IPs, and returns every namespaced object the operator applies: the mentat
//! interfaces ConfigMap; node-agent, model-loader and mentat DaemonSets, one per distinct
//! role-specific pod (classes that render the same pod share it); the model-loader root
//! Deployment (seed store only) with its selection ConfigMap; and the two model-loader Services.
//! A DaemonSet runs only on enrolled nodes (`NODE_CLASS_LABEL` set) labelled
//! `<component group label>=<its name>`; the caller assigns those labels from the
//! `CLASSES_ANNOTATION` of each DaemonSet. Owner references, pruning, the catalog, selections and
//! the mentat Secret are the caller's job.

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

mod seed;
pub use seed::prefer_seed;

pub const NODE_CLASS_LABEL: &str = "kindlingai.dev/node-class";
pub const LOADER_GROUP: &str = "kindlingai.dev/loader-group";
pub const MENTAT_GROUP: &str = "kindlingai.dev/mentat-group";
pub const AGENT_GROUP: &str = "kindlingai.dev/agent-group";
/// On a DaemonSet: comma-separated sorted names of the node classes it serves.
pub const CLASSES_ANNOTATION: &str = "kindlingai.dev/classes";
pub const TEMPLATE_HASH: &str = "kindlingai.dev/template-hash";
pub const AGENT_NAME: &str = "kindling-node-agent";
pub const LOADER_NAME: &str = "kindling-model-loader";
pub const LOADER_LOCAL_NAME: &str = "kindling-model-loader-local";
pub const ROOT_NAME: &str = "kindling-model-loader-root";
pub const ROOT_SELECTION: &str = "kindling-model-root-selection";
pub const CATALOG_CONFIGMAP: &str = "kindling-model-catalog";
pub const SELECTION_CONFIGMAP: &str = "kindling-model-selection";
pub const MENTAT_SECRET: &str = "kindling-mentat";
pub const MENTAT_NAME: &str = "kindling-mentat";
pub const MENTAT_CONTROL_PORT: u16 = 6379;
const LOADER_PORT: u16 = 7762;
const MENTAT_HTTP_PORT: u16 = 6380;
const MANAGED_BY: &str = "app.kubernetes.io/managed-by";
const NAME_LABEL: &str = "app.kubernetes.io/name";
const ROLE_LABEL: &str = "kindlingai.dev/role";
const OWN_VERSION: &str = env!("CARGO_PKG_VERSION");

pub fn render(
    spec: &Value,
    ns: &str,
    peers: &[String],
    nodes: &[Value],
    root: &crate::downloads::Root,
) -> Vec<Value> {
    let classes: Vec<&Value> = spec
        .get("nodeClasses")
        .and_then(Value::as_array)
        .map(|c| c.iter().filter(|c| str_at(c, "/name").is_some()).collect())
        .unwrap_or_default();
    // Names hash only per-class settings (never global flags such as the seed toggle), so a
    // global change updates DaemonSets in place instead of renaming them.
    let agents = group(
        AGENT_GROUP,
        AGENT_NAME,
        &classes,
        |c| {
            let no_gpu = str_at(c, "/gpu/access") == Some("None");
            let runtime = (!no_gpu)
                .then(|| str_at(c, "/gpu/runtimeClassName"))
                .flatten();
            let amd = is_amd(c);
            // Cosmetic; the hash keeps names unique. Must stay a short, valid label fragment.
            let tag = if no_gpu {
                "cpu"
            } else {
                runtime.map_or(if amd { "amd" } else { "default" }, |r| {
                    let ok = r.len() <= 20
                        && r.bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                        && !r.starts_with('-')
                        && !r.ends_with('-');
                    if ok { r } else { "custom" }
                })
            };
            // Keep NVIDIA classes' variant key unchanged so upgrades do not rename their
            // DaemonSets; isolate `GpuAccess::None` and AMD classes, which get no NVIDIA settings.
            let variant = if no_gpu {
                json!([store_path(c), state_path(c), runtime, "none"])
            } else if amd {
                json!([store_path(c), state_path(c), runtime, "amd"])
            } else {
                json!([store_path(c), state_path(c), runtime])
            };
            (Some(tag.to_string()), variant)
        },
        |c| node_agent(spec, c, ns),
    );
    let loaders = group(
        LOADER_GROUP,
        LOADER_NAME,
        &classes,
        |c| (None, json!([store_path(c), loader_limits(spec, c)])),
        |c| loader_peer(spec, c, ns),
    );
    let mut mentats = if mentat_enabled(spec) {
        group(
            MENTAT_GROUP,
            MENTAT_NAME,
            &classes,
            |c| (None, json!(direct_ifaces(spec, c))),
            |c| mentat(spec, c, ns, peers),
        )
    } else {
        vec![]
    };
    let ifaces = mentat_interfaces(spec, ns, nodes);
    if let Some(cm) = &ifaces {
        let hashes = json!(mentat_iface_hashes(cm));
        for ds in &mut mentats {
            ds["spec"]["template"]["metadata"]["annotations"][MENTAT_IFACES_HASHES] =
                hashes.clone();
        }
    }
    let mut out: Vec<Value> = ifaces
        .into_iter()
        .chain(agents)
        .chain(loaders)
        .chain(mentats)
        .collect();
    if let Some(deployment) = loader_root(spec, &classes, ns) {
        out.push(deployment);
        out.push(root_selection(spec, ns, root));
    }
    out.push(service(
        ns,
        LOADER_NAME,
        json!({NAME_LABEL: LOADER_NAME}),
        false,
    ));
    out.push(service(
        ns,
        LOADER_LOCAL_NAME,
        json!({NAME_LABEL: LOADER_NAME, ROLE_LABEL: "peer"}),
        true,
    ));
    out
}

fn str_at<'a>(v: &'a Value, ptr: &str) -> Option<&'a str> {
    v.pointer(ptr)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

/// An object only when it has content; `{}` and `null` count as absent.
fn obj_at<'a>(v: &'a Value, ptr: &str) -> Option<&'a Value> {
    v.pointer(ptr)
        .filter(|o| o.as_object().is_some_and(|m| !m.is_empty()))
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

fn mentat_enabled(spec: &Value) -> bool {
    spec.pointer("/mentat/enabled")
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

fn discovery_is_mentat(spec: &Value) -> bool {
    str_at(spec, "/modelStore/discovery") == Some("Mentat")
}

fn loader_host_network(spec: &Value) -> bool {
    discovery_is_mentat(spec)
        || spec
            .pointer("/modelStore/hostNetwork")
            .and_then(Value::as_bool)
            .unwrap_or(false)
}

fn class_name(class: &Value) -> &str {
    str_at(class, "/name").unwrap_or_default()
}

fn meta(ns: &str, name: &str, labels: Value) -> Value {
    let mut l = labels;
    l[MANAGED_BY] = json!("kindling-operator");
    json!({"name": name, "namespace": ns, "labels": l})
}

fn store_path(class: &Value) -> &str {
    str_at(class, "/storeHostPath").unwrap_or("/var/lib/model-loader")
}

fn state_path(class: &Value) -> &str {
    str_at(class, "/stateHostPath").unwrap_or("/var/lib/kindling")
}

/// Partitioned AMD GPUs have other `amd.com/` resource names.
fn is_amd(class: &Value) -> bool {
    str_at(class, "/gpu/resourceName")
        .is_some_and(|r| crate::discovery::AMD_RESOURCES.contains(&r) || r.starts_with("amd.com/"))
}

/// Tolerations every GPU class carries that DaemonSets may share; any other splits groups.
pub const GPU_TAINTS: [&str; 2] = ["amd.com/gpu", "nvidia.com/gpu"];

/// A class's tolerations as (standard GPU taint keys, every other toleration verbatim).
fn split_tolerations(class: &Value) -> (Vec<&'static str>, Vec<Value>) {
    let (mut gpu, mut other) = (vec![], vec![]);
    for t in list_at(class, "/tolerations") {
        let std = GPU_TAINTS
            .iter()
            .find(|k| t == json!({"key": k, "operator": "Exists", "effect": "NoSchedule"}));
        match std {
            Some(k) => gpu.push(*k),
            None => other.push(t),
        }
    }
    (gpu, other)
}

/// One DaemonSet per distinct `variant` (the class settings the pod derives from, with an
/// optional cosmetic name tag) and custom-toleration list; classes with the same pair share it.
/// Its name, `<base>[.<tag>][.<hash>]`, depends on nothing else (not the class list, order or
/// images; no hash for a trivial variant), and it is scheduled by node label `label=<name>` on
/// nodes that carry a node class. `build` renders the pod from the group's first class; the
/// group adds the merged tolerations.
fn group(
    label: &str,
    base: &str,
    classes: &[&Value],
    variant: impl Fn(&Value) -> (Option<String>, Value),
    build: impl Fn(&Value) -> Value,
) -> Vec<Value> {
    struct Group<'a> {
        tag: Option<String>,
        custom: Vec<Value>,
        gpu: BTreeSet<&'static str>,
        classes: Vec<&'a Value>,
    }
    let mut groups: BTreeMap<String, Group> = BTreeMap::new();
    for &class in classes {
        let (tag, v) = variant(class);
        let (gpu, custom) = split_tolerations(class);
        let key = if v.is_null() && custom.is_empty() {
            String::new()
        } else {
            json!([v, custom]).to_string()
        };
        let g = groups.entry(key).or_insert_with(|| Group {
            tag,
            custom,
            gpu: BTreeSet::new(),
            classes: vec![],
        });
        g.gpu.extend(gpu);
        g.classes.push(class);
    }
    groups
        .into_iter()
        .map(|(key, g)| {
            let mut name = vec![base.to_string()];
            name.extend(g.tag);
            if !key.is_empty() {
                let mut hash = hex::encode(Sha256::digest(&key));
                hash.truncate(10);
                name.push(hash);
            }
            let name = name.join(".");
            let mut ds = build(g.classes[0]);
            let mut served: Vec<&str> = g.classes.iter().map(|c| class_name(c)).collect();
            served.sort_unstable();
            ds["metadata"]["annotations"] = json!({CLASSES_ANNOTATION: served.join(",")});
            ds["metadata"]["name"] = json!(name);
            for p in [
                "/metadata/labels",
                "/spec/selector/matchLabels",
                "/spec/template/metadata/labels",
            ] {
                ds.pointer_mut(p).unwrap()[label] = json!(name);
            }
            let mut tolerations: Vec<Value> = g
                .gpu
                .iter()
                .map(|k| json!({"key": k, "operator": "Exists", "effect": "NoSchedule"}))
                .collect();
            tolerations.extend(g.custom);
            let pod = &mut ds["spec"]["template"]["spec"];
            if !tolerations.is_empty() {
                pod["tolerations"] = Value::Array(tolerations);
            }
            pod["nodeSelector"] = json!({label: name});
            // A stale group label on a node that left every class must not attract the pod.
            pod["affinity"] = json!({"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
                "nodeSelectorTerms": [{"matchExpressions": [
                    {"key": NODE_CLASS_LABEL, "operator": "Exists"},
                ]}],
            }}});
            ds
        })
        .collect()
}

/// Pod spec fields shared by every pod: image pull secrets.
fn pod_base(spec: &Value) -> Map<String, Value> {
    let mut m = Map::new();
    let pull = list_at(spec, "/imagePullSecrets");
    if !pull.is_empty() {
        m.insert("imagePullSecrets".into(), Value::Array(pull));
    }
    m
}

fn env_from_node(name: &str, field: &str) -> Value {
    json!({"name": name, "valueFrom": {"fieldRef": {"fieldPath": field}}})
}

/// A DaemonSet template; `group` renames it and adds its group label and scheduling.
fn daemon_set(ns: &str, name: &str, labels: Value, update: &str, pod: Value) -> Value {
    json!({
        "apiVersion": "apps/v1", "kind": "DaemonSet",
        "metadata": meta(ns, name, labels.clone()),
        "spec": {
            "selector": {"matchLabels": labels.clone()},
            "updateStrategy": {"type": update},
            "template": {"metadata": {"labels": labels}, "spec": pod},
        },
    })
}

fn node_agent(spec: &Value, class: &Value, ns: &str) -> Value {
    let store = store_path(class);
    let state = state_path(class);
    let no_gpu = str_at(class, "/gpu/access") == Some("None");
    let nvidia = !no_gpu && !is_amd(class);
    let image = str_at(spec, "/nodeAgent/image")
        .map(String::from)
        .unwrap_or_else(|| format!("ghcr.io/kindlingai/kindling-node-agent:{OWN_VERSION}"));
    let mut env = vec![
        env_from_node("NODE_NAME", "spec.nodeName"),
        json!({"name": "STATE_PATH", "value": "/var/lib/kindling"}),
        json!({"name": "STORE_PATH", "value": "/store"}),
        json!({"name": "ENGINE_CLI_JSON", "value": "/engine/cli.json"}),
    ];
    let engine = str_at(spec, "/engine/image").unwrap_or(kindling_api::DEFAULT_ENGINE_IMAGE);
    if nvidia {
        env.push(json!({"name": "NVIDIA_VISIBLE_DEVICES", "value": "all"}));
        env.push(json!({"name": "NVIDIA_DRIVER_CAPABILITIES", "value": "compute,utility"}));
    }
    let mut pod = pod_base(spec);
    pod.extend([
        ("serviceAccountName".into(), json!("kindling-node-agent")),
        ("hostNetwork".into(), json!(true)),
        ("hostPID".into(), json!(true)),
        ("dnsPolicy".into(), json!("ClusterFirstWithHostNet")),
        // The engine the models run says which routes it serves and which recipe keys a shared
        // recipe may set; the agent reports that. A new engine image rolls the DaemonSet.
        (
            "initContainers".into(),
            json!([{
                "name": "engine-surface",
                "image": engine,
                "command": ["sh", "-c", "tesserax --cli-json > /engine/cli.json || rm -f /engine/cli.json"],
                "resources": {"requests": {"cpu": "10m", "memory": "32Mi"}},
                "volumeMounts": [{"name": "engine", "mountPath": "/engine"}],
            }]),
        ),
        // No memory limit: `tesserax machine` must see host memory, not a cgroup cap.
        (
            "containers".into(),
            json!([{
                "name": "node-agent",
                "image": image,
                "securityContext": {"privileged": true},
                "env": env,
                "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}},
                "volumeMounts": [
                    {"name": "state", "mountPath": "/var/lib/kindling"},
                    {"name": "store", "mountPath": "/store", "readOnly": true},
                    {"name": "sys", "mountPath": "/sys", "readOnly": true},
                    {"name": "dev", "mountPath": "/dev"},
                    {"name": "engine", "mountPath": "/engine", "readOnly": true},
                ],
            }]),
        ),
        (
            "volumes".into(),
            json!([
                {"name": "state", "hostPath": {"path": state, "type": "DirectoryOrCreate"}},
                {"name": "store", "hostPath": {"path": store, "type": "DirectoryOrCreate"}},
                {"name": "sys", "hostPath": {"path": "/sys"}},
                {"name": "dev", "hostPath": {"path": "/dev"}},
                {"name": "engine", "emptyDir": {}},
            ]),
        ),
    ]);
    let runtime = (!no_gpu)
        .then(|| str_at(class, "/gpu/runtimeClassName"))
        .flatten();
    if let Some(rc) = runtime {
        pod.insert("runtimeClassName".into(), json!(rc));
    }
    let mut ds = daemon_set(
        ns,
        AGENT_NAME,
        json!({NAME_LABEL: AGENT_NAME}),
        "RollingUpdate",
        Value::Object(pod),
    );
    // Only the GPU Operator's NRI plugin reads this. A runtime class injects the GPU itself, so
    // never ask for both.
    if nvidia && runtime.is_none() {
        ds["spec"]["template"]["metadata"]["annotations"] =
            json!({"nvidia.cdi.k8s.io/container.node-agent": "management.nvidia.com/gpu=all"});
    }
    ds
}

fn p2p_enabled(spec: &Value) -> bool {
    spec.pointer("/modelStore/p2p/enabled")
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

fn p2p_port(spec: &Value) -> Option<u16> {
    spec.pointer("/modelStore/p2p/port")
        .and_then(Value::as_u64)
        .and_then(|p| u16::try_from(p).ok())
        .filter(|&p| p > 0)
}

fn loader_p2p_args(spec: &Value) -> Vec<String> {
    if !p2p_enabled(spec) {
        return vec!["--no-p2p".into()];
    }
    let mut a = Vec::new();
    if spec
        .pointer("/modelStore/p2p/seed")
        .and_then(Value::as_bool)
        == Some(true)
    {
        a.push("--p2p-seed".into());
    }
    if let Some(rate) = str_at(spec, "/modelStore/p2p/downloadRate") {
        a.push(format!("--p2p-rate={rate}"));
    }
    if let Some(rate) = str_at(spec, "/modelStore/p2p/seedRate") {
        a.push(format!("--p2p-seed-rate={rate}"));
    }
    if let Some(port) = p2p_port(spec) {
        a.push(format!("--p2p-port={port}"));
    }
    // Never pass `--p2p-port-map` in Kubernetes.
    a
}

/// Flags shared by node loaders and the root: catalog, discovery, and peer-to-peer settings.
fn loader_common_args(spec: &Value, ns: &str) -> Vec<String> {
    let mut a = vec!["--catalog=/etc/kindling/catalog/catalog.toml".to_string()];
    if discovery_is_mentat(spec) {
        a.push("--discovery=mentat".into());
        a.push(format!("--mentat-url=http://127.0.0.1:{MENTAT_HTTP_PORT}"));
        let tags = strings_at(spec, "/modelStore/mentatPreferTags");
        if !tags.is_empty() {
            a.push(format!("--mentat-prefer-tags={}", tags.join(",")));
        }
    } else {
        let domain = str_at(spec, "/clusterDomain").unwrap_or("cluster.local");
        a.push("--discovery=k8s".into());
        a.push(format!("--k8s-service={LOADER_NAME}.{ns}.svc.{domain}"));
    }
    a.extend(loader_p2p_args(spec));
    a
}

fn hf_token_env(spec: &Value) -> Vec<Value> {
    match (
        str_at(spec, "/modelStore/hfTokenSecretRef/name"),
        str_at(spec, "/modelStore/hfTokenSecretRef/key"),
    ) {
        (Some(name), Some(key)) => {
            vec![
                json!({"name": "HF_TOKEN", "valueFrom": {"secretKeyRef": {"name": name, "key": key}}}),
            ]
        }
        _ => vec![],
    }
}

fn official_version_at_least(image: &str, prefix: &str, min: semver::Version) -> bool {
    image
        .strip_prefix(prefix)
        .and_then(|tag| semver::Version::parse(tag).ok())
        .is_some_and(|v| v.pre.is_empty() && v.build.is_empty() && v >= min)
}

fn loader_limits(spec: &Value, class: &Value) -> Vec<String> {
    // Pass `--min-free=15%` for the bundled loader and any newer official release from channel updates.
    let reserve = class["minFree"].as_str().or_else(|| {
        let img = spec["modelStore"]["image"]
            .as_str()
            .unwrap_or(kindling_api::DEFAULT_LOADER_IMAGE);
        official_version_at_least(
            img,
            "ghcr.io/kindlingai/model-loader:",
            semver::Version::new(0, 3, 2),
        )
        .then_some("15%")
    });
    let extra = crate::array(&spec["modelStore"]["extraArgs"]);
    [
        ("--disk-budget", class["diskBudget"].as_str()),
        ("--min-free", reserve),
    ]
    .into_iter()
    .filter_map(|(flag, value)| {
        let value = value.filter(|v| !v.is_empty())?;
        (!extra
            .iter()
            .filter_map(Value::as_str)
            .any(|arg| arg.split('=').next() == Some(flag)))
        .then(|| format!("{flag}={value}"))
    })
    .collect()
}

fn loader_pod(spec: &Value, container: Value, volumes: Vec<Value>) -> Value {
    let mut pod = pod_base(spec);
    pod.insert("containers".into(), json!([container]));
    pod.insert("volumes".into(), Value::Array(volumes));
    // Resolve fully qualified peers and origins before trying the node's search domains.
    pod.insert(
        "dnsConfig".into(),
        json!({"options": [{"name": "ndots", "value": "1"}]}),
    );
    if loader_host_network(spec) {
        pod.insert("hostNetwork".into(), json!(true));
        pod.insert("dnsPolicy".into(), json!("ClusterFirstWithHostNet"));
    }
    Value::Object(pod)
}

fn loader_container(
    spec: &Value,
    args: Vec<String>,
    env: Vec<Value>,
    resources: Value,
    mounts: Vec<Value>,
) -> Value {
    let mut ports = vec![json!({"name": "http", "containerPort": LOADER_PORT})];
    if p2p_enabled(spec)
        && let Some(port) = p2p_port(spec)
    {
        ports.push(json!({"name": "p2p", "containerPort": port, "protocol": "TCP"}));
    }
    json!({
        "name": "model-loader",
        "image": str_at(spec, "/modelStore/image").unwrap_or(kindling_api::DEFAULT_LOADER_IMAGE),
        "args": args,
        "env": env,
        "securityContext": {"runAsUser": 0, "runAsGroup": 1000},
        "ports": ports,
        "readinessProbe": {"httpGet": {"path": "/status", "port": "http"}},
        "livenessProbe": {"httpGet": {"path": "/status", "port": "http"}},
        "resources": resources,
        "volumeMounts": mounts,
    })
}

fn loader_peer(spec: &Value, class: &Value, ns: &str) -> Value {
    let seed = str_at(spec, "/modelStore/seed/claimName");
    let store = store_path(class);
    let mut args = vec![
        "serve".to_string(),
        format!("--mode={}", if seed.is_some() { "peer" } else { "both" }),
        "--selection=/etc/kindling/selection/$(NODE_NAME).toml".into(),
        "--store=/store".into(),
        "--node-id=$(NODE_NAME)".into(),
    ];
    args.extend(loader_common_args(spec, ns));
    let mut mounts = vec![
        json!({"name": "store", "mountPath": "/store"}),
        json!({"name": "catalog", "mountPath": "/etc/kindling/catalog", "readOnly": true}),
        json!({"name": "selection", "mountPath": "/etc/kindling/selection", "readOnly": true}),
    ];
    let mut volumes = vec![
        json!({"name": "store", "hostPath": {"path": store, "type": "DirectoryOrCreate"}}),
        json!({"name": "catalog", "configMap": {"name": CATALOG_CONFIGMAP}}),
        json!({"name": "selection", "configMap": {"name": SELECTION_CONFIGMAP}}),
    ];
    let mut env = vec![env_from_node("NODE_NAME", "spec.nodeName")];
    if let Some(claim) = seed {
        args.push("--seed-store=/seed".into());
        let mut m = json!({"name": "seed", "mountPath": "/seed", "readOnly": true});
        if let Some(sub) = str_at(spec, "/modelStore/seed/subPath") {
            m["subPath"] = json!(sub);
        }
        mounts.push(m);
        volumes.push(json!({"name": "seed", "persistentVolumeClaim": {"claimName": claim, "readOnly": true}}));
    } else {
        env.extend(hf_token_env(spec));
    }
    args.extend(loader_limits(spec, class));
    args.extend(strings_at(spec, "/modelStore/extraArgs"));
    let container = loader_container(
        spec,
        args,
        env,
        json!({"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"memory": "512Mi"}}),
        mounts,
    );
    let pod = loader_pod(spec, container, volumes);
    daemon_set(
        ns,
        LOADER_NAME,
        json!({NAME_LABEL: LOADER_NAME, ROLE_LABEL: "peer"}),
        "RollingUpdate",
        pod,
    )
}

/// Tolerations of every class, deduplicated, so the root can land on tainted GPU nodes.
fn all_tolerations(classes: &[&Value]) -> Vec<Value> {
    let mut out: Vec<Value> = vec![];
    for t in classes.iter().flat_map(|c| list_at(c, "/tolerations")) {
        if !out.contains(&t) {
            out.push(t);
        }
    }
    out
}

fn loader_root(spec: &Value, classes: &[&Value], ns: &str) -> Option<Value> {
    let claim = str_at(spec, "/modelStore/seed/claimName")?;
    let mut args = vec![
        "serve".to_string(),
        "--mode=root".into(),
        "--selection=/etc/kindling/selection/selection.toml".to_string(),
        "--store=/store".into(),
        "--node-id=kindling-root".into(),
        // No local consumers on the seed writer; NAS mounts may not support Unix sockets.
        "--local-listen=".into(),
    ];
    args.extend(loader_common_args(spec, ns));
    args.extend(strings_at(spec, "/modelStore/seed/rootExtraArgs"));
    let mut store = json!({"name": "store", "mountPath": "/store"});
    if let Some(sub) = str_at(spec, "/modelStore/seed/subPath") {
        store["subPath"] = json!(sub);
    }
    let resources = obj_at(spec, "/modelStore/seed/rootResources")
        .cloned()
        .unwrap_or_else(
            || json!({"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"memory": "2Gi"}}),
        );
    let mut container = loader_container(
        spec,
        args,
        hf_token_env(spec),
        resources,
        vec![
            store,
            json!({"name": "catalog", "mountPath": "/etc/kindling/catalog", "readOnly": true}),
            json!({"name": "selection", "mountPath": "/etc/kindling/selection", "readOnly": true}),
        ],
    );
    // A seed writer may deliberately listen on loopback only.
    container.as_object_mut().unwrap().remove("livenessProbe");
    let mut pod = loader_pod(
        spec,
        container,
        vec![
            json!({"name": "store", "persistentVolumeClaim": {"claimName": claim}}),
            json!({"name": "catalog", "configMap": {"name": CATALOG_CONFIGMAP}}),
            json!({"name": "selection", "configMap": {"name": ROOT_SELECTION}}),
        ],
    );
    if let Some(a) = obj_at(spec, "/modelStore/seed/rootAffinity") {
        pod["affinity"] = a.clone();
    }
    let tol = all_tolerations(classes);
    if !tol.is_empty() {
        pod["tolerations"] = Value::Array(tol);
    }
    let labels = json!({NAME_LABEL: LOADER_NAME, ROLE_LABEL: "root"});
    Some(json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": meta(ns, ROOT_NAME, labels.clone()),
        "spec": {
            "replicas": 1,
            // One process per store: model-loader does not lock its state files.
            "strategy": {"type": "Recreate"},
            "selector": {"matchLabels": labels},
            "template": {"metadata": {"labels": labels}, "spec": pod},
        },
    }))
}

/// What the seed root holds: the mirror mode's `wanted`, plus the portal's pins (`partial`, for
/// the `OnDemand` mode) and the purges it asks for (`remove`).
fn root_selection(spec: &Value, ns: &str, root: &crate::downloads::Root) -> Value {
    let wanted = if str_at(spec, "/modelStore/seed/mirror") == Some("All") {
        "[\"*\"]"
    } else {
        "[]"
    };
    let mut text = format!("wanted = {wanted}\n");
    let mut extra = Map::new();
    if !root.partial.is_empty() {
        extra.insert("partial".into(), json!(root.partial));
    }
    if !root.remove.is_empty() {
        extra.insert("remove".into(), json!(root.remove));
    }
    if !extra.is_empty() {
        // Values are plain strings and lists the operator built; serialization cannot fail.
        text.push_str(&toml::to_string(&extra).expect("root selection serializes"));
    }
    json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": meta(ns, ROOT_SELECTION, json!({NAME_LABEL: LOADER_NAME})),
        "data": {"selection.toml": text},
    })
}

fn service(ns: &str, name: &str, selector: Value, local: bool) -> Value {
    let mut spec = json!({
        "selector": selector,
        "ports": [{"name": "http", "port": LOADER_PORT, "targetPort": "http"}],
    });
    if local {
        spec["internalTrafficPolicy"] = json!("Local");
    } else {
        // Headless: its DNS name lists every loader pod, which is how they find each other.
        spec["clusterIP"] = json!("None");
    }
    json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": meta(ns, name, json!({NAME_LABEL: LOADER_NAME})),
        "spec": spec,
    })
}

const MENTAT_IMAGE: &str = kindling_api::DEFAULT_MENTAT_IMAGE;
pub const MENTAT_IFACES_CONFIGMAP: &str = "kindling-mentat-interfaces";
/// Pod template annotation, deliberately outside `TEMPLATE_HASH`: JSON `{node: hash}` of each
/// node's non-empty announce tags. A pod is stale for its node when its own entry differs from the
/// DaemonSet's; joins and leaves of other nodes change the map but restart nothing.
pub const MENTAT_IFACES_HASHES: &str = "kindlingai.dev/mentat-ifaces";
// Read the node's entry as data, never eval it. A missing key fails closed; an empty one leaves
// the tags automatic.
const IFACES_SCRIPT: &str = r#"f="/run/mentat-ifaces/$KINDLING_NODE_NAME"
[ -f "$f" ] || { echo "no announce interfaces entry for node $KINDLING_NODE_NAME" >&2; exit 1; }
v=$(cat "$f") || exit 1
[ -z "$v" ] || export MENTAT_ANNOUNCE_IFACES="$v"
exec /usr/local/bin/mentatd "$@""#;

fn class_ifaces(class: &Value) -> &str {
    str_at(class, "/mentatAnnounceIfaces").unwrap_or_default()
}

/// Per-node tags go through the ConfigMap only for official bundled Mentat images (known to have
/// a shell) when some class sets them; custom images keep the tags as a direct per-class env var.
fn ifaces_by_node(spec: &Value) -> bool {
    let img = str_at(spec, "/mentat/image").unwrap_or(MENTAT_IMAGE);
    mentat_enabled(spec)
        && official_version_at_least(
            img,
            "ghcr.io/kindlingai/mentatd:",
            semver::Version::new(0, 29, 0),
        )
        && crate::array(&spec["nodeClasses"])
            .iter()
            .any(|c| !class_ifaces(c).is_empty())
}

/// The class's `MENTAT_ANNOUNCE_IFACES` when it is a direct env var of the pod template, so
/// classes with different values (custom image only) must not share a DaemonSet.
fn direct_ifaces<'a>(spec: &Value, class: &'a Value) -> Option<&'a str> {
    str_at(class, "/mentatAnnounceIfaces").filter(|_| !ifaces_by_node(spec))
}

/// ConfigMap of joined node name to its class's effective announce tags (empty: automatic), or
/// `None` when `mentat` reads no such map. Render it before the Mentat DaemonSets.
fn mentat_interfaces(spec: &Value, ns: &str, nodes: &[Value]) -> Option<Value> {
    if !ifaces_by_node(spec) {
        return None;
    }
    let data: BTreeMap<&str, &str> = nodes
        .iter()
        .map(|n| (crate::name(n), class_ifaces(crate::class(spec, n))))
        .collect();
    Some(json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": meta(ns, MENTAT_IFACES_CONFIGMAP, json!({NAME_LABEL: MENTAT_NAME})),
        "data": data,
    }))
}

/// Value of the `MENTAT_IFACES_HASHES` annotation for a `mentat_interfaces` ConfigMap.
fn mentat_iface_hashes(cm: &Value) -> String {
    let hashes: BTreeMap<&str, String> = cm["data"]
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(node, v)| {
            let v = v.as_str().filter(|v| !v.is_empty())?;
            Some((
                node.as_str(),
                hex::encode(Sha256::digest(v))[..16].to_string(),
            ))
        })
        .collect();
    json!(hashes).to_string()
}

/// The hash of a node's tags in a `MENTAT_IFACES_HASHES` value; `None` is automatic.
pub fn mentat_node_hash(annotation: &str, node: &str) -> Option<String> {
    serde_json::from_str::<Value>(annotation)
        .ok()?
        .get(node)?
        .as_str()
        .map(String::from)
}

fn mentat(spec: &Value, class: &Value, ns: &str, peers: &[String]) -> Value {
    let (secret, key) = match (
        str_at(spec, "/mentat/secretRef/name"),
        str_at(spec, "/mentat/secretRef/key"),
    ) {
        (Some(n), Some(k)) => (n, k),
        _ => (MENTAT_SECRET, "secret"),
    };
    let mut env = vec![
        env_from_node("MENTAT_NODE_IP", "status.hostIP"),
        json!({"name": "MENTAT_SECRET_FILE", "value": "/run/mentat/secret"}),
        json!({"name": "MENTAT_UNIVERSE", "value": str_at(spec, "/mentat/universe").unwrap_or("default")}),
        json!({"name": "MENTAT_ANNOUNCE_PORT",
               "value": spec.pointer("/mentat/announcePort").and_then(Value::as_u64).unwrap_or(6382).to_string()}),
    ];
    let mapped = ifaces_by_node(spec);
    let mut volumes = vec![json!({
        "name": "secret",
        "secret": {"secretName": secret, "items": [{"key": key, "path": "secret"}]},
    })];
    let mut mounts = vec![json!({"name": "secret", "mountPath": "/run/mentat", "readOnly": true})];
    let mut command = None;
    if mapped {
        // Per-node tags come from the ConfigMap, so one pod template serves every class.
        env.push(env_from_node("KINDLING_NODE_NAME", "spec.nodeName"));
        volumes.push(json!({"name": "ifaces", "configMap": {"name": MENTAT_IFACES_CONFIGMAP}}));
        mounts.push(json!({"name": "ifaces", "mountPath": "/run/mentat-ifaces", "readOnly": true}));
        command = Some(json!(["/bin/sh", "-c", IFACES_SCRIPT, "mentatd"]));
    } else if let Some(i) = direct_ifaces(spec, class) {
        env.push(json!({"name": "MENTAT_ANNOUNCE_IFACES", "value": i}));
    }
    let mut pod = pod_base(spec);
    pod.extend([
        ("hostNetwork".into(), json!(true)),
        ("dnsPolicy".into(), json!("ClusterFirstWithHostNet")),
        ("terminationGracePeriodSeconds".into(), json!(30)),
        ("volumes".into(), json!(volumes)),
    ]);
    let container = |env: &[Value]| {
        let mut c = json!({
            "name": "mentatd",
            "image": str_at(spec, "/mentat/image").unwrap_or(MENTAT_IMAGE),
            "args": ["daemon", "--port", MENTAT_CONTROL_PORT.to_string(), "--http-port", MENTAT_HTTP_PORT.to_string()],
            "env": env,
            "readinessProbe": {"httpGet": {"path": "/status", "port": MENTAT_HTTP_PORT}, "periodSeconds": 10},
            "livenessProbe": {"httpGet": {"path": "/healthz", "port": MENTAT_HTTP_PORT}, "periodSeconds": 30},
            "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"memory": "512Mi"}},
            "volumeMounts": mounts,
        });
        if let Some(command) = &command {
            c["command"] = command.clone();
        }
        json!([c])
    };
    // A peer-list change alone must not roll the DaemonSet (gossip covers it), so hash without it.
    pod.insert("containers".into(), container(&env));
    let mut digest = hex::encode(Sha256::digest(Value::Object(pod.clone()).to_string()));
    digest.truncate(16);
    if !peers.is_empty() {
        let list: Vec<String> = peers
            .iter()
            .map(|p| format!("{p}:{MENTAT_CONTROL_PORT}"))
            .collect();
        env.push(json!({"name": "MENTAT_PEERS", "value": list.join(",")}));
        pod.insert("containers".into(), container(&env));
    }
    let mut ds = daemon_set(
        ns,
        MENTAT_NAME,
        json!({NAME_LABEL: MENTAT_NAME}),
        "OnDelete",
        Value::Object(pod),
    );
    ds["spec"]["template"]["metadata"]["annotations"] = json!({TEMPLATE_HASH: digest});
    ds
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_selection_adds_pins_and_purges_to_the_mirror_mode() {
        let spec = json!({"modelStore": {"seed": {"claimName": "nas", "mirror": "OnDemand"}}});
        let root = crate::downloads::Root {
            partial: vec![
                json!({"model": "org--m", "revision": "a".repeat(40), "include": ["*.json"], "exclude": []}),
            ],
            remove: vec![
                json!({"id": "abcdefghijkl", "model": "org--n", "revision": "b".repeat(40)}),
            ],
        };
        let cm = root_selection(&spec, "ns", &root);
        let parsed: toml::Table = cm["data"]["selection.toml"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(parsed["wanted"].as_array().unwrap().len(), 0);
        assert_eq!(parsed["partial"][0]["model"].as_str(), Some("org--m"));
        assert_eq!(parsed["partial"][0]["include"][0].as_str(), Some("*.json"));
        assert_eq!(parsed["remove"][0]["id"].as_str(), Some("abcdefghijkl"));
        // Nothing asked: the file is what it always was.
        assert_eq!(
            root_selection(&spec, "ns", &Default::default())["data"]["selection.toml"],
            "wanted = []\n"
        );
    }

    fn full() -> Value {
        json!({
            "nodeClasses": [
                {"name": "spark", "selector": {"matchLabels": {"t": "dgx"}},
                 "tolerations": [{"key": "nvidia.com/gpu", "operator": "Exists"}],
                 "gpu": {"runtimeClassName": "nvidia"}, "storeHostPath": "/mnt/ml",
                 "diskBudget": "80%", "mentatAnnounceIfaces": "en*=lan"},
                {"name": "bare"},
            ],
            "modelStore": {
                "image": "ml:1", "extraArgs": ["--dedup=copy"],
                "hfTokenSecretRef": {"name": "hf", "key": "token"},
                "seed": {"claimName": "nas", "subPath": "ml", "mirror": "All",
                         "rootAffinity": {"nodeAffinity": {}}, "rootExtraArgs": ["--pull-workers=16"]},
            },
            "mentat": {"secretRef": {"name": "m", "key": "K"}},
            "imagePullSecrets": [{"name": "pull"}],
        })
    }

    fn find<'a>(objs: &'a [Value], kind: &str, name: &str) -> &'a Value {
        objs.iter()
            .find(|o| o["kind"] == kind && o["metadata"]["name"] == name)
            .unwrap_or_else(|| panic!("{kind}/{name} missing"))
    }

    fn daemon<'a>(objs: &'a [Value], app: &str, class: &str) -> &'a Value {
        let mut sets = objs.iter().filter(|o| {
            o["kind"] == "DaemonSet"
                && o["metadata"]["labels"][NAME_LABEL] == app
                && o["metadata"]["annotations"][CLASSES_ANNOTATION]
                    .as_str()
                    .unwrap()
                    .split(',')
                    .any(|c| c == class)
        });
        let ds = sets.next().unwrap();
        assert!(sets.next().is_none());
        ds
    }

    #[test]
    fn shared_workers_keep_runtime_and_interface_boundaries() {
        let worker = |name, vendor: &str, runtime, tags| {
            json!({
                "name": name, "diskBudget": "73%", "gpu":{"runtimeClassName":runtime},
                "mentatAnnounceIfaces":tags,
                "tolerations":[{"key":format!("{vendor}.com/gpu"),"effect":"NoSchedule","operator":"Exists"}]
            })
        };
        let mut spec = json!({"nodeClasses":[
            worker("spark","nvidia","nvidia","en*=rdma"),
            worker("strix","amd","",""),
            worker("rtx","nvidia","nvidia","")
        ], "mentat":{"image":MENTAT_IMAGE}});
        let nodes = [
            json!({"metadata":{"name":"s0"},"status":{"nodeClass":"spark"}}),
            json!({"metadata":{"name":"a0"},"status":{"nodeClass":"strix"}}),
        ];
        let objects = render(&spec, "ns", &[], &nodes, &Default::default());
        assert_eq!(
            objects.iter().filter(|o| o["kind"] == "DaemonSet").count(),
            4
        );
        let loader = daemon(&objects, LOADER_NAME, "rtx");
        assert_eq!(
            loader["metadata"]["annotations"][CLASSES_ANNOTATION],
            "rtx,spark,strix"
        );
        assert!(args(loader).contains(&"--disk-budget=73%"));
        assert_eq!(
            crate::array(&loader["spec"]["template"]["spec"]["tolerations"]).len(),
            2
        );
        let agent = daemon(&objects, AGENT_NAME, "spark");
        assert_eq!(agent, daemon(&objects, AGENT_NAME, "rtx"));
        assert_eq!(
            agent["spec"]["template"]["spec"]["runtimeClassName"],
            "nvidia"
        );
        assert!(
            daemon(&objects, AGENT_NAME, "strix")["spec"]["template"]["spec"]["runtimeClassName"]
                .is_null()
        );
        let cm = find(&objects, "ConfigMap", MENTAT_IFACES_CONFIGMAP);
        assert_eq!(cm["data"], json!({"s0":"en*=rdma","a0":""}));
        let mesh = daemon(&objects, MENTAT_NAME, "spark");
        assert_eq!(mesh, daemon(&objects, MENTAT_NAME, "strix"));
        let container = &mesh["spec"]["template"]["spec"]["containers"][0];
        assert_eq!(container["command"][0], "/bin/sh");
        let hashes = mesh["spec"]["template"]["metadata"]["annotations"][MENTAT_IFACES_HASHES]
            .as_str()
            .unwrap();
        assert!(mentat_node_hash(hashes, "s0").is_some());
        assert!(mentat_node_hash(hashes, "a0").is_none());

        spec["nodeClasses"].as_array_mut().unwrap().reverse();
        assert_eq!(
            render(&spec, "ns", &[], &nodes, &Default::default()),
            objects
        );
        spec["nodeClasses"][0]["diskBudget"] = json!("64G");
        let split = render(&spec, "ns", &[], &nodes, &Default::default());
        assert_ne!(
            daemon(&split, LOADER_NAME, "spark"),
            daemon(&split, LOADER_NAME, "rtx")
        );
        spec["modelStore"]["extraArgs"] = json!(["--disk-budget=10G"]);
        spec["mentat"]["image"] = json!("custom:1");
        let custom = render(&spec, "ns", &[], &nodes, &Default::default());
        assert_eq!(
            daemon(&custom, LOADER_NAME, "spark"),
            daemon(&custom, LOADER_NAME, "rtx")
        );
        let direct = daemon(&custom, MENTAT_NAME, "spark");
        assert_ne!(direct, daemon(&custom, MENTAT_NAME, "strix"));
        let container = &direct["spec"]["template"]["spec"]["containers"][0];
        assert!(container["command"].is_null());
        assert!(container["env"].to_string().contains("en*=rdma"));
    }

    fn args(o: &Value) -> Vec<&str> {
        let c = if o["kind"] == "Deployment" || o["kind"] == "DaemonSet" {
            &o["spec"]["template"]["spec"]["containers"][0]
        } else {
            panic!()
        };
        c["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a.as_str().unwrap())
            .collect()
    }

    #[test]
    fn cache_limits_apply_only_to_local_stores() {
        let mut spec = serde_json::to_value(
            serde_json::from_value::<kindling_api::ClusterSpec>(
                json!({"nodeClasses":[{"name":"gpu"}],"modelStore":{"seed":{"claimName":"nas"}}}),
            )
            .unwrap(),
        )
        .unwrap();
        let flags = |spec: &Value| {
            let objects = render(spec, "ns", &[], &[], &Default::default());
            assert!(
                !args(find(&objects, "Deployment", ROOT_NAME))
                    .iter()
                    .any(|a| a.starts_with("--min-free") || a.starts_with("--disk-budget"))
            );
            args(daemon(&objects, LOADER_NAME, "gpu"))
                .into_iter()
                .filter(|a| a.starts_with("--min-free") || a.starts_with("--disk-budget"))
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        assert_eq!(flags(&spec), ["--disk-budget=70%", "--min-free=15%"]);
        spec["modelStore"]["image"] = json!("custom");
        spec["modelStore"]["extraArgs"] = json!(["--disk-budget=1G"]);
        assert_eq!(flags(&spec), ["--disk-budget=1G"]);
        spec["modelStore"]["extraArgs"] = json!([]);
        spec["nodeClasses"][0]["diskBudget"] = json!("");
        spec["nodeClasses"][0]["minFree"] = json!("");
        assert!(flags(&spec).is_empty());
    }

    #[test]
    fn full_spec_renders_everything() {
        let objs = render(
            &full(),
            "ns",
            &["10.0.0.2".into(), "10.0.0.9".into()],
            &[],
            &Default::default(),
        );
        // A custom toleration without an effect must not leak to the bare class.
        assert_ne!(
            daemon(&objs, MENTAT_NAME, "spark"),
            daemon(&objs, MENTAT_NAME, "bare")
        );
        for o in &objs {
            assert_eq!(o["metadata"]["namespace"], "ns");
            assert_eq!(o["metadata"]["labels"][MANAGED_BY], "kindling-operator");
            assert!(o["apiVersion"].is_string());
        }

        let peer = daemon(&objs, LOADER_NAME, "spark");
        let a = args(peer);
        assert!(a.contains(&"--mode=peer") && a.contains(&"--seed-store=/seed"));
        assert!(a.contains(&"--k8s-service=kindling-model-loader.ns.svc.cluster.local"));
        assert!(a.contains(&"--disk-budget=80%") && a.contains(&"--dedup=copy"));
        let pod = &peer["spec"]["template"]["spec"];
        assert_eq!(
            pod["nodeSelector"],
            json!({LOADER_GROUP: crate::name(peer)})
        );
        assert_eq!(pod["imagePullSecrets"], json!([{"name": "pull"}]));
        assert_eq!(pod["volumes"][0]["hostPath"]["path"], "/mnt/ml");
        // Seed present: no HF token on node loaders.
        assert_eq!(pod["containers"][0]["env"].as_array().unwrap().len(), 1);
        assert_eq!(peer["spec"]["selector"]["matchLabels"][ROLE_LABEL], "peer");
        let bare = daemon(&objs, LOADER_NAME, "bare");
        assert!(
            bare["spec"]["template"]["spec"]
                .get("tolerations")
                .is_none()
        );

        let root = find(&objs, "Deployment", ROOT_NAME);
        let a = args(root);
        assert!(a.contains(&"--mode=root") && a.contains(&"--pull-workers=16"));
        assert!(a.contains(&"--local-listen="));
        assert!(
            !a.iter()
                .any(|x| x.starts_with("--seed-store") || x.starts_with("--disk-budget"))
        );
        let pod = &root["spec"]["template"]["spec"];
        assert_eq!(
            pod["tolerations"],
            json!([{"key": "nvidia.com/gpu", "operator": "Exists"}])
        );
        assert_eq!(pod["containers"][0]["volumeMounts"][0]["subPath"], "ml");
        assert_eq!(pod["containers"][0]["env"][0]["name"], "HF_TOKEN");
        assert_eq!(pod["containers"][0]["resources"]["limits"]["memory"], "2Gi");
        assert_eq!(root["spec"]["selector"]["matchLabels"][ROLE_LABEL], "root");
        assert_eq!(
            find(&objs, "ConfigMap", ROOT_SELECTION)["data"]["selection.toml"],
            "wanted = [\"*\"]\n"
        );

        let local = find(&objs, "Service", LOADER_LOCAL_NAME);
        assert_eq!(local["spec"]["internalTrafficPolicy"], "Local");
        assert_eq!(local["spec"]["selector"][ROLE_LABEL], "peer");
        assert_eq!(
            find(&objs, "Service", LOADER_NAME)["spec"]["clusterIP"],
            "None"
        );

        let agent = daemon(&objs, AGENT_NAME, "spark");
        let pod = &agent["spec"]["template"]["spec"];
        assert_eq!(pod["runtimeClassName"], "nvidia");
        assert!(pod["hostPID"] == true && pod["hostNetwork"] == true);
        assert!(
            pod["containers"][0]
                .get("resources")
                .unwrap()
                .get("limits")
                .is_none()
        );
    }

    #[test]
    fn minimal_spec_has_no_root_and_both_mode() {
        let spec = json!({"nodeClasses": [{"name": "c"}], "mentat": {"enabled": false}});
        let objs = render(&spec, "ns", &[], &[], &Default::default());
        assert_eq!(objs.len(), 2 + 2);
        let a = args(daemon(&objs, LOADER_NAME, "c"));
        assert!(a.contains(&"--mode=both"));
        assert!(!a.iter().any(|x| x.starts_with("--seed-store")));
        // Absent spec parts must not panic.
        assert_eq!(
            render(&json!({}), "ns", &[], &[], &Default::default()).len(),
            2
        );
    }

    #[test]
    fn mentat_discovery_uses_host_network() {
        let spec = json!({
            "nodeClasses": [{"name": "c"}],
            "modelStore": {"discovery": "Mentat", "mentatPreferTags": ["connectx", "lan"]},
        });
        let objs = render(&spec, "ns", &[], &[], &Default::default());
        let ds = daemon(&objs, LOADER_NAME, "c");
        let a = args(ds);
        assert!(
            a.contains(&"--discovery=mentat") && a.contains(&"--mentat-url=http://127.0.0.1:6380")
        );
        assert!(a.contains(&"--mentat-prefer-tags=connectx,lan"));
        assert!(!a.iter().any(|x| x.starts_with("--k8s-service")));
        assert_eq!(ds["spec"]["template"]["spec"]["hostNetwork"], true);
        // No HF_TOKEN ref configured, no env beyond NODE_NAME.
        assert_eq!(
            ds["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn mentat_peers_do_not_change_template_hash() {
        let spec = full();
        let hash = |peers: &[String]| {
            let objs = render(&spec, "ns", peers, &[], &Default::default());
            let ds = daemon(&objs, MENTAT_NAME, "spark").clone();
            (
                ds["spec"]["template"]["metadata"]["annotations"][TEMPLATE_HASH].clone(),
                ds,
            )
        };
        let (h0, ds0) = hash(&[]);
        let (h1, ds1) = hash(&["10.0.0.2".into(), "10.0.0.9".into()]);
        assert_eq!(h0, h1);
        let env = |ds: &Value| ds["spec"]["template"]["spec"]["containers"][0]["env"].to_string();
        assert!(!env(&ds0).contains("MENTAT_PEERS"));
        assert!(env(&ds1).contains("10.0.0.2:6379,10.0.0.9:6379"));
        assert_eq!(ds1["spec"]["updateStrategy"]["type"], "OnDelete");
        assert_eq!(
            ds1["spec"]["template"]["spec"]["volumes"][0]["secret"]["secretName"],
            "m"
        );
        assert!(!env(&ds1).contains("en*=lan"));

        // A real template change does change it.
        let mut changed = spec.clone();
        changed["mentat"]["universe"] = json!("other");
        let objs = render(&changed, "ns", &[], &[], &Default::default());
        let ds = daemon(&objs, MENTAT_NAME, "spark");
        assert_ne!(
            ds["spec"]["template"]["metadata"]["annotations"][TEMPLATE_HASH],
            h0
        );
    }

    #[test]
    fn node_agent_asks_the_cluster_engine_image_for_its_surface() {
        let spec =
            json!({"engine": {"image": "reg/tessera:9.9.9"}, "nodeClasses": [{"name": "gpu"}]});
        let objs = render(&spec, "ns", &[], &[], &Default::default());
        let pod = &daemon(&objs, AGENT_NAME, "gpu")["spec"]["template"]["spec"];
        let init = &pod["initContainers"][0];
        assert_eq!(init["image"], "reg/tessera:9.9.9");
        assert!(
            init["command"][2]
                .as_str()
                .unwrap()
                .contains("tesserax --cli-json > /engine/cli.json")
        );
        let env = pod["containers"][0]["env"].as_array().unwrap();
        assert!(
            env.iter()
                .any(|e| e["name"] == "ENGINE_CLI_JSON" && e["value"] == "/engine/cli.json")
        );

        let spec = json!({"nodeClasses": [{"name": "gpu"}]});
        let objs = render(&spec, "ns", &[], &[], &Default::default());
        let pod = &daemon(&objs, AGENT_NAME, "gpu")["spec"]["template"]["spec"];
        assert_eq!(
            pod["initContainers"][0]["image"],
            kindling_api::DEFAULT_ENGINE_IMAGE
        );
    }

    #[test]
    fn node_agent_skips_nvidia_env_and_runtime_class_for_gpu_none() {
        let spec = json!({"nodeClasses": [{
            "name": "cpu",
            "gpu": {"access": "None", "runtimeClassName": "nvidia", "resourceName": "nvidia.com/gpu"}
        }]});
        let objs = render(&spec, "ns", &[], &[], &Default::default());
        let ds = daemon(&objs, AGENT_NAME, "cpu");
        assert!(
            ds["metadata"]["name"]
                .as_str()
                .unwrap()
                .starts_with("kindling-node-agent.cpu.")
        );
        let pod_spec = &ds["spec"]["template"]["spec"];
        assert!(pod_spec.get("runtimeClassName").is_none());
        let env = pod_spec["containers"][0]["env"].as_array().unwrap();
        assert!(!env.iter().any(|e| e["name"] == "NVIDIA_VISIBLE_DEVICES"));
        assert!(
            !env.iter()
                .any(|e| e["name"] == "NVIDIA_DRIVER_CAPABILITIES")
        );
    }

    #[test]
    fn node_agent_asks_the_nri_plugin_only_without_a_runtime_class() {
        let spec = json!({"nodeClasses": [
            {"name": "nri", "gpu": {"resourceName": "nvidia.com/gpu"}},
            {"name": "runtime", "gpu": {"runtimeClassName": "nvidia"}},
            {"name": "cpu", "gpu": {"access": "None"}},
        ]});
        let objs = render(&spec, "ns", &[], &[], &Default::default());
        let template = |class| &daemon(&objs, AGENT_NAME, class)["spec"]["template"];
        let nri = template("nri");
        // The annotation key names the container; a mismatch would silently inject nothing.
        let container = nri["spec"]["containers"][0]["name"].as_str().unwrap();
        assert_eq!(
            nri["metadata"]["annotations"],
            json!({format!("nvidia.cdi.k8s.io/container.{container}"): "management.nvidia.com/gpu=all"})
        );
        for class in ["runtime", "cpu"] {
            assert!(template(class)["metadata"]["annotations"].is_null());
        }
        assert_eq!(template("runtime")["spec"]["runtimeClassName"], "nvidia");
    }

    #[test]
    fn amd_node_agents_get_no_nvidia_settings_and_never_share_with_nvidia() {
        let nvidia = json!({"name": "nvidia", "gpu": {"resourceName": "nvidia.com/gpu"}});
        let alone = render(
            &json!({"nodeClasses": [nvidia]}),
            "ns",
            &[],
            &[],
            &Default::default(),
        );
        for resource in ["squat.ai/amdgpu", "amd.com/gpu", "amd.com/cpx_nps4"] {
            let amd = json!({"name": "amd", "gpu": {"resourceName": resource}});
            for classes in [json!([amd, nvidia]), json!([nvidia, amd])] {
                let spec = json!({"nodeClasses": classes});
                let objs = render(&spec, "ns", &[], &[], &Default::default());
                let ds = daemon(&objs, AGENT_NAME, "amd");
                assert_eq!(ds["metadata"]["annotations"][CLASSES_ANNOTATION], "amd");
                let template = ds["spec"]["template"].to_string();
                assert!(!template.to_lowercase().contains("nvidia"), "{template}");
                // Adding an AMD class neither renames nor changes the NVIDIA DaemonSet.
                assert_eq!(
                    daemon(&objs, AGENT_NAME, "nvidia"),
                    daemon(&alone, AGENT_NAME, "nvidia")
                );
            }
        }
    }

    #[test]
    fn mixed_gpu_and_cpu_none_classes_keep_separate_node_agent_daemonsets() {
        // Put CPU classes before GPU classes to ensure grouping never strips NVIDIA env off GPUs.
        let spec = json!({"nodeClasses": [
            {"name": "cpu-a", "gpu": {"access": "None", "runtimeClassName": "nvidia"}},
            {"name": "cpu-b", "gpu": {"access": "None"}},
            {"name": "gpu-default", "gpu": {"access": "Resource", "resourceName": "nvidia.com/gpu"}},
            {"name": "gpu-runtime", "gpu": {"access": "Runtime", "runtimeClassName": "nvidia"}}
        ]});
        let objs = render(&spec, "ns", &[], &[], &Default::default());

        let cpu_a = daemon(&objs, AGENT_NAME, "cpu-a");
        let cpu_b = daemon(&objs, AGENT_NAME, "cpu-b");
        let gpu_def = daemon(&objs, AGENT_NAME, "gpu-default");
        let gpu_rt = daemon(&objs, AGENT_NAME, "gpu-runtime");

        // Both CPU-only classes share one `.cpu.` DaemonSet without NVIDIA env or runtimeClassName.
        assert_eq!(cpu_a["metadata"]["name"], cpu_b["metadata"]["name"]);
        assert_eq!(
            cpu_a["metadata"]["annotations"][CLASSES_ANNOTATION],
            "cpu-a,cpu-b"
        );
        assert!(
            cpu_a["spec"]["template"]["spec"]
                .get("runtimeClassName")
                .is_none()
        );
        let cpu_env = cpu_a["spec"]["template"]["spec"]["containers"][0]["env"]
            .as_array()
            .unwrap();
        assert!(
            !cpu_env
                .iter()
                .any(|e| e["name"] == "NVIDIA_VISIBLE_DEVICES")
        );

        // GPU classes remain completely separate from CPU-only classes and keep NVIDIA env.
        assert_ne!(cpu_a["metadata"]["name"], gpu_def["metadata"]["name"]);
        assert_ne!(cpu_a["metadata"]["name"], gpu_rt["metadata"]["name"]);
        assert_ne!(gpu_def["metadata"]["name"], gpu_rt["metadata"]["name"]);
        assert_eq!(
            gpu_def["metadata"]["annotations"][CLASSES_ANNOTATION],
            "gpu-default"
        );
        assert_eq!(
            gpu_rt["metadata"]["annotations"][CLASSES_ANNOTATION],
            "gpu-runtime"
        );
        assert_eq!(
            gpu_rt["spec"]["template"]["spec"]["runtimeClassName"],
            "nvidia"
        );
        for ds in [gpu_def, gpu_rt] {
            let env = ds["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap();
            assert!(
                env.iter()
                    .any(|e| e["name"] == "NVIDIA_VISIBLE_DEVICES" && e["value"] == "all")
            );
            assert!(
                env.iter()
                    .any(|e| e["name"] == "NVIDIA_DRIVER_CAPABILITIES")
            );
        }

        // Loaders with identical paths still share one DaemonSet across CPU and GPU classes.
        assert_eq!(
            daemon(&objs, LOADER_NAME, "cpu-a")["metadata"]["name"],
            daemon(&objs, LOADER_NAME, "gpu-default")["metadata"]["name"]
        );
    }

    #[test]
    fn mentat_defaults_generated_secret() {
        let objs = render(
            &json!({"nodeClasses": [{"name": "c"}]}),
            "ns",
            &[],
            &[],
            &Default::default(),
        );
        let ds = daemon(&objs, MENTAT_NAME, "c");
        assert_eq!(
            ds["spec"]["template"]["spec"]["volumes"][0]["secret"],
            json!({"secretName": "kindling-mentat", "items": [{"key": "secret", "path": "secret"}]})
        );
    }

    #[test]
    fn auto_updated_official_images_keep_bundled_features() {
        assert!(official_version_at_least(
            "ghcr.io/kindlingai/model-loader:0.3.3",
            "ghcr.io/kindlingai/model-loader:",
            semver::Version::new(0, 3, 2),
        ));
        assert!(!official_version_at_least(
            "ghcr.io/kindlingai/model-loader:0.3.1",
            "ghcr.io/kindlingai/model-loader:",
            semver::Version::new(0, 3, 2),
        ));
        assert!(!official_version_at_least(
            "ghcr.io/kindlingai/model-loader:0.3.3@sha256:abc",
            "ghcr.io/kindlingai/model-loader:",
            semver::Version::new(0, 3, 2),
        ));

        let spec = json!({
            "nodeClasses": [{"name": "gpu", "diskBudget": "70%", "mentatAnnounceIfaces": "en*=rdma"}],
            "modelStore": {"image": "ghcr.io/kindlingai/model-loader:0.3.3"},
            "mentat": {"image": "ghcr.io/kindlingai/mentatd:0.30.0"},
        });
        let nodes = [json!({"metadata": {"name": "n0"}, "status": {"nodeClass": "gpu"}})];
        let objs = render(&spec, "ns", &[], &nodes, &Default::default());
        assert!(args(daemon(&objs, LOADER_NAME, "gpu")).contains(&"--min-free=15%"));
        let cm = find(&objs, "ConfigMap", MENTAT_IFACES_CONFIGMAP);
        assert_eq!(cm["data"], json!({"n0": "en*=rdma"}));
        let mesh = daemon(&objs, MENTAT_NAME, "gpu");
        assert_eq!(
            mesh["spec"]["template"]["spec"]["containers"][0]["command"][0],
            "/bin/sh"
        );
    }

    #[test]
    fn p2p_flags_and_port_render_on_peer_and_root() {
        let base = |p2p: Value| {
            json!({
                "nodeClasses": [{"name": "gpu"}],
                "modelStore": {
                    "seed": {"claimName": "nas"},
                    "p2p": p2p,
                },
            })
        };
        let ports = |o: &Value| {
            o["spec"]["template"]["spec"]["containers"][0]["ports"]
                .as_array()
                .unwrap()
                .clone()
        };

        // Default (enabled: true, seed: false, no rates/port): no p2p flags or extra ports.
        let objs = render(&base(json!({})), "ns", &[], &[], &Default::default());
        for obj in [
            daemon(&objs, LOADER_NAME, "gpu"),
            find(&objs, "Deployment", ROOT_NAME),
        ] {
            let a = args(obj);
            assert!(!a.iter().any(|x| x.contains("p2p")), "{a:?}");
            assert_eq!(
                ports(obj),
                vec![json!({"name": "http", "containerPort": 7762})]
            );
        }

        // Disabled: --no-p2p only, no other p2p flags and no p2p container port.
        let disabled = base(json!({
            "enabled": false,
            "seed": true,
            "downloadRate": "50M",
            "seedRate": "10M",
            "port": 6881,
        }));
        let objs = render(&disabled, "ns", &[], &[], &Default::default());
        for obj in [
            daemon(&objs, LOADER_NAME, "gpu"),
            find(&objs, "Deployment", ROOT_NAME),
        ] {
            let a = args(obj);
            assert!(a.contains(&"--no-p2p"), "{a:?}");
            assert!(!a.contains(&"--p2p-seed"));
            assert!(!a.iter().any(|x| x.starts_with("--p2p-rate")));
            assert!(!a.iter().any(|x| x.starts_with("--p2p-seed-rate")));
            assert!(!a.iter().any(|x| x.starts_with("--p2p-port")));
            assert_eq!(ports(obj).len(), 1);
        }

        // Enabled with seeding, rate limits, and explicit port: passed to both peer and root,
        // never passes --p2p-port-map, and exposes container port `p2p`.
        let enabled = base(json!({
            "enabled": true,
            "seed": true,
            "downloadRate": "50M",
            "seedRate": "10M",
            "port": 6881,
        }));
        let objs = render(&enabled, "ns", &[], &[], &Default::default());
        for obj in [
            daemon(&objs, LOADER_NAME, "gpu"),
            find(&objs, "Deployment", ROOT_NAME),
        ] {
            let a = args(obj);
            assert!(!a.contains(&"--no-p2p"));
            assert!(a.contains(&"--p2p-seed"));
            assert!(a.contains(&"--p2p-rate=50M"));
            assert!(a.contains(&"--p2p-seed-rate=10M"));
            assert!(a.contains(&"--p2p-port=6881"));
            assert!(!a.contains(&"--p2p-port-map"));
            assert_eq!(
                ports(obj),
                vec![
                    json!({"name": "http", "containerPort": 7762}),
                    json!({"name": "p2p", "containerPort": 6881, "protocol": "TCP"}),
                ]
            );
        }

        // Port 0 means OS-assigned: do not pass --p2p-port or expose containerPort 0.
        let objs = render(
            &base(json!({"port": 0})),
            "ns",
            &[],
            &[],
            &Default::default(),
        );
        let peer = daemon(&objs, LOADER_NAME, "gpu");
        assert!(!args(peer).iter().any(|x| x.starts_with("--p2p-port")));
        assert_eq!(ports(peer).len(), 1);
    }
}
