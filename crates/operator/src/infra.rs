//! Pure renderers for the cluster-wide infrastructure of a `KindlingCluster`.
//!
//! `render` takes the cluster spec (camelCase JSON, as stored), the release namespace and the
//! sorted node IPs, and returns every namespaced object the operator applies: per node class a
//! node-agent, model-loader and mentat DaemonSet; the model-loader root Deployment (seed store
//! only) with its selection ConfigMap; and the two model-loader Services. Owner references,
//! pruning, the catalog, selections and the mentat Secret are the caller's job.

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

mod seed;
pub use seed::prefer_seed;

pub const NODE_CLASS_LABEL: &str = "kindlingai.dev/node-class";
pub const TEMPLATE_HASH: &str = "kindlingai.dev/template-hash";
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

pub fn render(spec: &Value, ns: &str, peers: &[String]) -> Vec<Value> {
    let classes: Vec<&Value> = spec
        .get("nodeClasses")
        .and_then(Value::as_array)
        .map(|c| c.iter().filter(|c| str_at(c, "/name").is_some()).collect())
        .unwrap_or_default();
    let mut out = vec![];
    for class in &classes {
        out.push(node_agent(spec, class, ns));
        out.push(loader_peer(spec, class, ns));
        if mentat_enabled(spec) {
            out.push(mentat(spec, class, ns, peers));
        }
    }
    if let Some(root) = loader_root(spec, &classes, ns) {
        out.push(root);
        out.push(root_selection(spec, ns));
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

fn node_selector(class: &Value) -> Value {
    let mut m = Map::new();
    if let Some(l) = class
        .pointer("/selector/matchLabels")
        .and_then(Value::as_object)
    {
        m.extend(l.clone());
    }
    m.insert(NODE_CLASS_LABEL.into(), json!(class_name(class)));
    Value::Object(m)
}

/// Pod spec fields shared by every pod: image pull secrets, plus the class tolerations when given.
fn pod_base(spec: &Value, class: Option<&Value>) -> Map<String, Value> {
    let mut m = Map::new();
    if let Some(class) = class {
        m.insert("nodeSelector".into(), node_selector(class));
        let t = list_at(class, "/tolerations");
        if !t.is_empty() {
            m.insert("tolerations".into(), Value::Array(t));
        }
    }
    let pull = list_at(spec, "/imagePullSecrets");
    if !pull.is_empty() {
        m.insert("imagePullSecrets".into(), Value::Array(pull));
    }
    m
}

fn env_from_node(name: &str, field: &str) -> Value {
    json!({"name": name, "valueFrom": {"fieldRef": {"fieldPath": field}}})
}

fn daemon_set(
    ns: &str,
    name: &str,
    class: &Value,
    labels: Value,
    update: &str,
    pod: Value,
) -> Value {
    let selector = {
        let mut s = labels.clone();
        s[NODE_CLASS_LABEL] = json!(class_name(class));
        s
    };
    json!({
        "apiVersion": "apps/v1", "kind": "DaemonSet",
        "metadata": meta(ns, name, selector.clone()),
        "spec": {
            "selector": {"matchLabels": selector},
            "updateStrategy": {"type": update},
            "template": {"metadata": {"labels": selector}, "spec": pod},
        },
    })
}

fn node_agent(spec: &Value, class: &Value, ns: &str) -> Value {
    let store = str_at(class, "/storeHostPath").unwrap_or("/var/lib/model-loader");
    let state = str_at(class, "/stateHostPath").unwrap_or("/var/lib/kindling");
    let image = str_at(spec, "/nodeAgent/image")
        .map(String::from)
        .unwrap_or_else(|| format!("ghcr.io/kindlingai/kindling-node-agent:{OWN_VERSION}"));
    let mut pod = pod_base(spec, Some(class));
    pod.extend([
        ("serviceAccountName".into(), json!("kindling-node-agent")),
        ("hostNetwork".into(), json!(true)),
        ("hostPID".into(), json!(true)),
        ("dnsPolicy".into(), json!("ClusterFirstWithHostNet")),
        // No memory limit: `tesserax machine` must see host memory, not a cgroup cap.
        (
            "containers".into(),
            json!([{
                "name": "node-agent",
                "image": image,
                "securityContext": {"privileged": true},
                "env": [
                    env_from_node("NODE_NAME", "spec.nodeName"),
                    {"name": "STATE_PATH", "value": "/var/lib/kindling"},
                    {"name": "STORE_PATH", "value": "/store"},
                    {"name": "NVIDIA_VISIBLE_DEVICES", "value": "all"},
                    {"name": "NVIDIA_DRIVER_CAPABILITIES", "value": "compute,utility"},
                ],
                "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}},
                "volumeMounts": [
                    {"name": "state", "mountPath": "/var/lib/kindling"},
                    {"name": "store", "mountPath": "/store", "readOnly": true},
                    {"name": "sys", "mountPath": "/sys", "readOnly": true},
                    {"name": "dev", "mountPath": "/dev"},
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
            ]),
        ),
    ]);
    if let Some(rc) = str_at(class, "/gpu/runtimeClassName") {
        pod.insert("runtimeClassName".into(), json!(rc));
    }
    let name = format!("kindling-node-agent-{}", class_name(class));
    daemon_set(
        ns,
        &name,
        class,
        json!({NAME_LABEL: "kindling-node-agent"}),
        "RollingUpdate",
        Value::Object(pod),
    )
}

/// Flags shared by node loaders and the root: catalog and discovery.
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

fn loader_pod(spec: &Value, class: Option<&Value>, container: Value, volumes: Vec<Value>) -> Value {
    let mut pod = pod_base(spec, class);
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
    json!({
        "name": "model-loader",
        "image": str_at(spec, "/modelStore/image").unwrap_or(kindling_api::DEFAULT_LOADER_IMAGE),
        "args": args,
        "env": env,
        "securityContext": {"runAsUser": 0, "runAsGroup": 1000},
        "ports": [{"name": "http", "containerPort": LOADER_PORT}],
        "readinessProbe": {"httpGet": {"path": "/status", "port": "http"}},
        "livenessProbe": {"httpGet": {"path": "/status", "port": "http"}},
        "resources": resources,
        "volumeMounts": mounts,
    })
}

fn loader_peer(spec: &Value, class: &Value, ns: &str) -> Value {
    let seed = str_at(spec, "/modelStore/seed/claimName");
    let store = str_at(class, "/storeHostPath").unwrap_or("/var/lib/model-loader");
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
    let extra = strings_at(spec, "/modelStore/extraArgs");
    // An upgrade may see the previous release's image until the Helm hook updates the CR.
    let reserve = class["minFree"].as_str().or_else(|| {
        (spec["modelStore"]["image"] == kindling_api::DEFAULT_LOADER_IMAGE).then_some("15%")
    });
    for (flag, value) in [
        ("--disk-budget", class["diskBudget"].as_str()),
        ("--min-free", reserve),
    ] {
        if let Some(value) = value.filter(|v| !v.is_empty())
            && !extra.iter().any(|arg| arg.split('=').next() == Some(flag))
        {
            args.push(format!("{flag}={value}"));
        }
    }
    args.extend(extra);
    let container = loader_container(
        spec,
        args,
        env,
        json!({"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"memory": "512Mi"}}),
        mounts,
    );
    let pod = loader_pod(spec, Some(class), container, volumes);
    let name = format!("{LOADER_NAME}-{}", class_name(class));
    daemon_set(
        ns,
        &name,
        class,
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
        None,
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

fn root_selection(spec: &Value, ns: &str) -> Value {
    let wanted = if str_at(spec, "/modelStore/seed/mirror") == Some("All") {
        "[\"*\"]"
    } else {
        "[]"
    };
    json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": meta(ns, ROOT_SELECTION, json!({NAME_LABEL: LOADER_NAME})),
        "data": {"selection.toml": format!("wanted = {wanted}\n")},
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
    if let Some(i) = str_at(class, "/mentatAnnounceIfaces") {
        env.push(json!({"name": "MENTAT_ANNOUNCE_IFACES", "value": i}));
    }
    let mut pod = pod_base(spec, Some(class));
    pod.extend([
        ("hostNetwork".into(), json!(true)),
        ("dnsPolicy".into(), json!("ClusterFirstWithHostNet")),
        ("terminationGracePeriodSeconds".into(), json!(30)),
        (
            "volumes".into(),
            json!([{
                "name": "secret",
                "secret": {"secretName": secret, "items": [{"key": key, "path": "secret"}]},
            }]),
        ),
    ]);
    let container = |env: &[Value]| {
        json!([{
            "name": "mentatd",
            "image": str_at(spec, "/mentat/image").unwrap_or("ghcr.io/kindlingai/mentatd:0.29.0"),
            "args": ["daemon", "--port", MENTAT_CONTROL_PORT.to_string(), "--http-port", MENTAT_HTTP_PORT.to_string()],
            "env": env,
            "readinessProbe": {"httpGet": {"path": "/status", "port": MENTAT_HTTP_PORT}, "periodSeconds": 10},
            "livenessProbe": {"httpGet": {"path": "/healthz", "port": MENTAT_HTTP_PORT}, "periodSeconds": 30},
            "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"memory": "512Mi"}},
            "volumeMounts": [{"name": "secret", "mountPath": "/run/mentat", "readOnly": true}],
        }])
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
    let name = format!("{MENTAT_NAME}-{}", class_name(class));
    let mut ds = daemon_set(
        ns,
        &name,
        class,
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
            let objects = render(spec, "ns", &[]);
            assert!(
                !args(find(&objects, "Deployment", ROOT_NAME))
                    .iter()
                    .any(|a| a.starts_with("--min-free") || a.starts_with("--disk-budget"))
            );
            args(find(&objects, "DaemonSet", "kindling-model-loader-gpu"))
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
        let objs = render(&full(), "ns", &["10.0.0.2".into(), "10.0.0.9".into()]);
        // 3 DS per class x 2, root + selection, 2 services.
        assert_eq!(objs.len(), 6 + 2 + 2);
        for o in &objs {
            assert_eq!(o["metadata"]["namespace"], "ns");
            assert_eq!(o["metadata"]["labels"][MANAGED_BY], "kindling-operator");
            assert!(o["apiVersion"].is_string());
        }

        let peer = find(&objs, "DaemonSet", "kindling-model-loader-spark");
        let a = args(peer);
        assert!(a.contains(&"--mode=peer") && a.contains(&"--seed-store=/seed"));
        assert!(a.contains(&"--k8s-service=kindling-model-loader.ns.svc.cluster.local"));
        assert!(a.contains(&"--disk-budget=80%") && a.contains(&"--dedup=copy"));
        let pod = &peer["spec"]["template"]["spec"];
        assert_eq!(
            pod["nodeSelector"],
            json!({"t": "dgx", NODE_CLASS_LABEL: "spark"})
        );
        assert_eq!(pod["imagePullSecrets"], json!([{"name": "pull"}]));
        assert_eq!(pod["volumes"][0]["hostPath"]["path"], "/mnt/ml");
        // Seed present: no HF token on node loaders.
        assert_eq!(pod["containers"][0]["env"].as_array().unwrap().len(), 1);
        assert_eq!(peer["spec"]["selector"]["matchLabels"][ROLE_LABEL], "peer");
        let bare = find(&objs, "DaemonSet", "kindling-model-loader-bare");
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

        let agent = find(&objs, "DaemonSet", "kindling-node-agent-spark");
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
        let objs = render(&spec, "ns", &[]);
        assert_eq!(objs.len(), 2 + 2);
        let a = args(find(&objs, "DaemonSet", "kindling-model-loader-c"));
        assert!(a.contains(&"--mode=both"));
        assert!(!a.iter().any(|x| x.starts_with("--seed-store")));
        // Absent spec parts must not panic.
        assert_eq!(render(&json!({}), "ns", &[]).len(), 2);
    }

    #[test]
    fn mentat_discovery_uses_host_network() {
        let spec = json!({
            "nodeClasses": [{"name": "c"}],
            "modelStore": {"discovery": "Mentat", "mentatPreferTags": ["connectx", "lan"]},
        });
        let objs = render(&spec, "ns", &[]);
        let ds = find(&objs, "DaemonSet", "kindling-model-loader-c");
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
            let objs = render(&spec, "ns", peers);
            let ds = find(&objs, "DaemonSet", "kindling-mentat-spark").clone();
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
        assert!(env(&ds1).contains("en*=lan"));

        // A real template change does change it.
        let mut changed = spec.clone();
        changed["mentat"]["universe"] = json!("other");
        let objs = render(&changed, "ns", &[]);
        let ds = find(&objs, "DaemonSet", "kindling-mentat-spark");
        assert_ne!(
            ds["spec"]["template"]["metadata"]["annotations"][TEMPLATE_HASH],
            h0
        );
    }

    #[test]
    fn mentat_defaults_generated_secret() {
        let objs = render(&json!({"nodeClasses": [{"name": "c"}]}), "ns", &[]);
        let ds = find(&objs, "DaemonSet", "kindling-mentat-c");
        assert_eq!(
            ds["spec"]["template"]["spec"]["volumes"][0]["secret"],
            json!({"secretName": "kindling-mentat", "items": [{"key": "secret", "path": "secret"}]})
        );
    }
}
