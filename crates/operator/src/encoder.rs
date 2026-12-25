//! Donate and contribution encoders (portal mode).
//!
//! One `exlr8enc site` Deployment per node that donates (`desired.donate.nodes`) or belongs to a
//! contribution (`desired.contributions`); a contribution wins over donate. Per node the operator
//! owns, all named after the node slug:
//!
//! - Secret `kindling-encoder-key-<node>`: the node's Campfire key, minted by the portal and replaced
//!   when Campfire no longer accepts it.
//! - ConfigMap `kindling-encoder-pause-<node>`: the `--pause-config` file (`pause.json`).
//! - Deployment `kindling-encoder-<node>`: one replica, `Recreate`, pinned to the node.
//!
//! Donate nodes also carry the `kindlingai.dev/donate` annotation, which the node agent's gate turns
//! into the busy file the encoder's `file` pause target watches. Exclusive contributions reserve the
//! node (`status.reservedFor`) and run without a pause config. Claims are released against Campfire
//! whenever an encoder pod disappears.

use crate::portal::Portal;
use crate::{Context, array, class, hash, infra, name, owned, ready};
use anyhow::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures::future::join_all;
use kindling_api::{ANNOTATION_DONATE, LABEL_MODEL};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};
use tracing::{info, warn};

const NAME: &str = "kindling-encoder";
const NAME_LABEL: &str = "app.kubernetes.io/name";
const LABEL_SLUG: &str = "kindlingai.dev/encoder-node";
const LABEL_KIND: &str = "kindlingai.dev/encoder-kind";
const ANN_NODE: &str = "kindlingai.dev/node";
const ANN_PAUSE_HASH: &str = "kindlingai.dev/pause-hash";
const METRICS_PORT: u16 = 9090;
const RESERVED_PREFIX: &str = "contribution/";
const DEFAULT_CAMPFIRE: &str = "https://campfire.kindlingai.dev";
/// The encoder yields while the node has less free device memory than this.
const PAUSE_FREE_GIB: u64 = 8;
/// `EXLR8ENC_VRAM_MB` of donate encoders, the same cap the desktop donation uses.
const DONATE_VRAM_MB: u64 = 4096;
const DEFAULT_CACHE_GB: u64 = 20;
const KEY_RETRY_ERROR: Duration = Duration::from_secs(30);
const KEY_RETRY_DENIED: Duration = Duration::from_secs(600);
/// How often a node's key is checked against Campfire. Keys do not expire, but can be revoked.
const KEY_CHECK: Duration = Duration::from_secs(60);
/// A sample gap longer than this (operator stall) is not counted as encoding time.
const MAX_SAMPLE_GAP: u64 = 30;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Donate,
    Contribution,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Donate => "donate",
            Kind::Contribution => "contribution",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Want {
    node: String,
    kind: Kind,
    /// Contribution id.
    id: Option<String>,
    job: Option<String>,
    exclusive: bool,
    cache_gb: u64,
    image: String,
    /// `{pct, hours}` for the node agent's gate; donate only.
    gate: Option<Value>,
}

#[derive(Debug, Default, PartialEq)]
struct Plan {
    wants: BTreeMap<String, Want>,
    /// Wanted, but the node's backend has no encoder image: reported `unsupported`.
    unsupported: BTreeMap<String, (Kind, Option<String>)>,
    /// Wanted, but not decidable yet (no inventory): existing resources are left alone.
    undecided: BTreeSet<String>,
}

/// Resource and label suffix for a node: the node name when it is a short DNS label, else a
/// truncated name plus a hash (node names may be dotted or long).
fn slug(node: &str) -> String {
    let clean: String = node
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    if clean == node && clean.len() <= 40 && !clean.starts_with('-') && !clean.ends_with('-') {
        return clean;
    }
    let digest = &hash(&json!(node))[..8];
    let head: String = clean.trim_matches('-').chars().take(31).collect();
    format!("{}-{digest}", head.trim_end_matches('-'))
}

fn deployment_name(slug: &str) -> String {
    format!("{NAME}-{slug}")
}
fn pause_name(slug: &str) -> String {
    format!("{NAME}-pause-{slug}")
}
fn key_name(slug: &str) -> String {
    format!("{NAME}-key-{slug}")
}

fn campfire_url() -> String {
    std::env::var("CAMPFIRE_URL")
        .ok()
        .filter(|u| !u.is_empty())
        .map(|u| u.trim_end_matches('/').to_owned())
        .unwrap_or_else(|| DEFAULT_CAMPFIRE.into())
}

fn nonempty(v: &Value) -> Option<&str> {
    v.as_str().filter(|s| !s.is_empty())
}

fn image(repo: &str, version: &str, backend: &str) -> String {
    let suffix = if backend == "rocm" { "-rocm" } else { "" };
    format!("{repo}:{version}{suffix}")
}

/// `nodes[].donation_policy` of the portal protocol, from operator-derived state alone:
/// `spec._donationPolicy` is rewritten on every reconcile and CR-supplied copies are dropped.
/// A node the operator did not classify is `blocked`.
pub fn donation_policy(spec: &Value, n: &Value) -> &'static str {
    let backend = n["status"]["inventory"]["backend"]
        .as_str()
        .unwrap_or_default();
    let no_gpu = class(spec, n)["gpu"]["access"].as_str() == Some("None");
    if no_gpu
        || !(backend.is_empty() || matches!(backend.to_ascii_lowercase().as_str(), "cuda" | "rocm"))
    {
        return "unsupported";
    }
    match spec["_donationPolicy"][name(n)].as_str() {
        Some("portal") => "portal",
        Some("legacy") => "legacy",
        _ => "blocked",
    }
}

/// Which nodes run an encoder, and which kind.
fn plan(spec: &Value, nodes: &[Value], desired: &Value) -> Plan {
    let repo = nonempty(&spec["encoder"]["repository"]).unwrap_or("ghcr.io/kindlingai/exlr8enc");
    let donate = &desired["donate"];
    let mut asks: BTreeMap<String, (Kind, Option<&Value>, Option<&Value>)> = BTreeMap::new();
    if let Some(map) = donate["nodes"].as_object() {
        for (node, per) in map {
            asks.insert(node.clone(), (Kind::Donate, Some(per), None));
        }
    }
    // First contribution naming a node wins, and beats donate.
    let mut seen = HashSet::new();
    for c in array(&desired["contributions"]) {
        for node in array(&c["nodes"]).iter().filter_map(Value::as_str) {
            if seen.insert(node) {
                asks.insert(node.to_owned(), (Kind::Contribution, None, Some(c)));
            }
        }
    }
    let mut plan = Plan::default();
    for (node, (kind, per, contribution)) in asks {
        let Some(n) = nodes.iter().find(|n| name(n) == node) else {
            continue;
        };
        // Donation consent is the node owner's: no portal grant overrides it.
        if matches!(donation_policy(spec, n), "blocked" | "legacy") {
            continue;
        }
        let id = contribution
            .and_then(|c| nonempty(&c["id"]))
            .map(str::to_owned);
        let version = contribution
            .and_then(|c| nonempty(&c["encoder_version"]))
            .or_else(|| nonempty(&donate["encoder_version"]));
        let backend = n["status"]["inventory"]["backend"]
            .as_str()
            .unwrap_or_default()
            .to_ascii_lowercase();
        let Some(version) = version.filter(|_| !backend.is_empty()) else {
            plan.undecided.insert(node);
            continue;
        };
        let no_gpu = class(spec, n)["gpu"]["access"].as_str() == Some("None");
        if no_gpu || !matches!(backend.as_str(), "cuda" | "rocm") {
            plan.unsupported.insert(node, (kind, id));
            continue;
        }
        let want = match kind {
            Kind::Donate => {
                let pct = per
                    .and_then(|p| p["pct"].as_u64())
                    .or_else(|| donate["pct"].as_u64())
                    .unwrap_or(100)
                    .min(100);
                Want {
                    kind,
                    id: None,
                    job: None,
                    exclusive: false,
                    cache_gb: donate["cache_gb"].as_u64().unwrap_or(DEFAULT_CACHE_GB),
                    gate: Some(json!({"pct": pct, "hours": donate["hours"].clone()})),
                    image: image(repo, version, &backend),
                    node: node.clone(),
                }
            }
            Kind::Contribution => {
                let c = contribution.expect("contribution asks carry their object");
                let Some(job) = nonempty(&c["job"]) else {
                    warn!(node, "contribution without a job ignored");
                    continue;
                };
                Want {
                    kind,
                    id,
                    job: Some(job.to_owned()),
                    exclusive: c["exclusive"].as_bool().unwrap_or(true),
                    cache_gb: c["cache_gb"].as_u64().unwrap_or(DEFAULT_CACHE_GB),
                    gate: None,
                    image: image(repo, version, &backend),
                    node: node.clone(),
                }
            }
        };
        plan.wants.insert(node, want);
    }
    plan
}

/// A model replica the encoder must yield to.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Target {
    name: String,
    url: String,
    /// Secret (name, key) with the bearer token for `/metrics`.
    secret: Option<(String, String)>,
}

/// Replicas with a serving endpoint that use this node (any rank).
fn targets(models: &[Value], node: &str) -> Vec<Target> {
    let mut out = vec![];
    for m in models {
        let secret = m["spec"]["apiKeySecretRef"].as_object().and_then(|r| {
            Some((
                r.get("name")?.as_str()?.to_owned(),
                r.get("key")?.as_str()?.to_owned(),
            ))
        });
        for r in array(&m["status"]["replicas"]) {
            let Some(endpoint) = nonempty(&r["endpoint"]) else {
                continue;
            };
            if matches!(r["state"].as_str(), Some("failed" | "stopped"))
                || !array(&r["ranks"]).iter().any(|k| k["node"] == node)
            {
                continue;
            }
            out.push(Target {
                name: format!("{}-{}", name(m), r["index"].as_u64().unwrap_or_default()),
                url: format!("http://{endpoint}/metrics"),
                secret: secret.clone(),
            });
        }
    }
    out.sort();
    out
}

fn secret_dir(secrets: &[(String, String)], t: &Target) -> Option<String> {
    let at = secrets.iter().position(|s| Some(s) == t.secret.as_ref())?;
    Some(format!("/keys/{at}/api-key"))
}

/// `--pause-config` contents, following the exlr8enc README ("Cooperative Pause on Shared GPUs"):
/// `prom` targets sum the Tessera request gauges, `gpu_mem` watches free memory and `file` is the
/// donate gate's busy sentinel. Probe errors pause (fail closed) so a model that is loading, or
/// not reachable yet, always wins the GPU.
fn pause_config(kind: Kind, targets: &[Target], secrets: &[(String, String)]) -> Value {
    let mut list: Vec<Value> = targets
        .iter()
        .map(|t| {
            let mut v = json!({
                "name": t.name, "kind": "prom", "url": t.url,
                "metrics": ["tessera:requests_running", "tessera:requests_waiting"],
                "op": "sum", "gt": 0,
            });
            if let Some(p) = secret_dir(secrets, t) {
                v["bearer_token_file"] = json!(p);
            }
            v
        })
        .collect();
    list.push(json!({"name": "gpu-mem", "kind": "gpu_mem", "min_free_gib": PAUSE_FREE_GIB}));
    if kind == Kind::Donate {
        // The gate pauses for a GPU probe every 600s. Another 600s cooldown would starve it.
        list.push(json!({
            "name": "donate-busy", "kind": "file", "path": "/state/donate/busy", "idle_secs": 0
        }));
    }
    json!({"poll_secs": 2, "idle_secs": 600, "on_error": "pause", "targets": list})
}

fn args(w: &Want, campfire: &str, with_pause: bool) -> Vec<String> {
    let mut a: Vec<String> = [
        "site",
        "--url",
        campfire,
        "--watch",
        "--key-file",
        "/key/key",
        "--hf-cache",
        "/work/hf",
        "--cache-gb",
        &w.cache_gb.to_string(),
        "--work",
        "/work/slots",
        "--batch",
        "auto",
        "--metrics",
        &format!(":{METRICS_PORT}"),
    ]
    .map(String::from)
    .into();
    if with_pause {
        a.extend(["--pause-config".into(), "/pause/pause.json".into()]);
    }
    if let Some(job) = &w.job {
        a.extend(["--job".into(), job.clone()]);
    }
    a
}

struct Render<'a> {
    cluster: &'a Value,
    class: &'a Value,
    want: &'a Want,
    ns: &'a str,
    campfire: &'a str,
    /// `None` for an exclusive contribution.
    pause: Option<&'a Value>,
    secrets: &'a [(String, String)],
    /// Exclusive contribution on a node that still hosts models: run nothing.
    blocked: bool,
}

fn pause_configmap(r: &Render, pause: &Value) -> Value {
    let slug = slug(&r.want.node);
    json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": pause_name(&slug), "namespace": r.ns,
                     "labels": {NAME_LABEL: NAME, LABEL_SLUG: slug},
                     "annotations": {ANN_NODE: r.want.node}},
        "data": {"pause.json": serde_json::to_string_pretty(pause).expect("json")},
    })
}

fn deployment(r: &Render) -> Value {
    let w = r.want;
    let slug = slug(&w.node);
    let gpu = &r.class["gpu"];
    let gpu_access = nonempty(&gpu["access"]).unwrap_or("Resource");
    let runtime = gpu_access == "Runtime";
    let no_gpu = gpu_access == "None";
    let runtime_class = (!no_gpu)
        .then(|| nonempty(&gpu["runtimeClassName"]))
        .flatten();
    let state_path = nonempty(&r.class["stateHostPath"]).unwrap_or("/var/lib/kindling");

    let mut env = vec![json!({"name": "HOME", "value": "/work"})];
    if w.kind == Kind::Donate {
        env.push(json!({"name": "EXLR8ENC_VRAM_MB", "value": DONATE_VRAM_MB.to_string()}));
    }
    if runtime {
        env.push(json!({"name": "NVIDIA_VISIBLE_DEVICES", "value": "all"}));
        env.push(json!({"name": "NVIDIA_DRIVER_CAPABILITIES", "value": "compute,utility"}));
    }
    let mut volumes = vec![
        json!({"name": "key", "secret": {"secretName": key_name(&slug), "items": [{"key": "key", "path": "key"}]}}),
        json!({"name": "work", "hostPath": {"path": format!("{state_path}/encoder"), "type": "DirectoryOrCreate"}}),
    ];
    let mut mounts = vec![
        json!({"name": "key", "mountPath": "/key", "readOnly": true}),
        json!({"name": "work", "mountPath": "/work"}),
    ];
    if r.pause.is_some() {
        volumes.push(json!({"name": "pause", "configMap": {"name": pause_name(&slug)}}));
        mounts.push(json!({"name": "pause", "mountPath": "/pause", "readOnly": true}));
        for (i, (secret, key)) in r.secrets.iter().enumerate() {
            // Optional: a missing model key then fails the probe, which pauses the encoder.
            volumes.push(
                json!({"name": format!("model-key-{i}"), "secret": {"secretName": secret,
                "optional": true, "items": [{"key": key, "path": "api-key"}]}}),
            );
            mounts.push(json!({"name": format!("model-key-{i}"), "mountPath": format!("/keys/{i}"), "readOnly": true}));
        }
    }
    if w.kind == Kind::Donate {
        // The gate's busy file lives next to the agent's state.
        volumes.push(json!({"name": "donate", "hostPath": {"path": format!("{state_path}/donate"), "type": "DirectoryOrCreate"}}));
        mounts.push(json!({"name": "donate", "mountPath": "/state/donate", "readOnly": true}));
    }

    // Same GPU access rules as model pods: privileged covers /dev when the runtime injects nothing.
    let privileged = runtime && runtime_class.is_none();
    let mut limits = Map::new();
    limits.insert("memory".into(), json!("10Gi"));
    if gpu_access == "Resource"
        && let Some(res) = nonempty(&gpu["resourceName"])
    {
        limits.insert(res.into(), json!(1));
    }
    if privileged {
        volumes.push(json!({"name": "dev", "hostPath": {"path": "/dev"}}));
        mounts.push(json!({"name": "dev", "mountPath": "/dev"}));
    }
    let mut container = json!({
        "name": "exlr8enc", "image": w.image,
        "args": args(w, r.campfire, r.pause.is_some()),
        "env": env, "volumeMounts": mounts,
        "ports": [{"name": "metrics", "containerPort": METRICS_PORT}],
        "resources": {"requests": {"memory": "1Gi"}, "limits": limits},
        "readinessProbe": {"httpGet": {"path": "/healthz", "port": "metrics"}, "periodSeconds": 10},
        "livenessProbe": {"httpGet": {"path": "/healthz", "port": "metrics"},
                          "initialDelaySeconds": 60, "periodSeconds": 30, "failureThreshold": 6},
    });
    if privileged {
        container["securityContext"] = json!({"privileged": true});
    }

    let labels = json!({NAME_LABEL: NAME, LABEL_SLUG: slug, LABEL_KIND: w.kind.as_str()});
    let mut pod = Map::new();
    pod.insert("terminationGracePeriodSeconds".into(), json!(10));
    pod.insert("automountServiceAccountToken".into(), json!(false));
    pod.insert("enableServiceLinks".into(), json!(false));
    pod.insert(
        "affinity".into(),
        json!({"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
            "nodeSelectorTerms": [{"matchExpressions": [
                {"key": "kubernetes.io/hostname", "operator": "In", "values": [w.node]}]}]}}}),
    );
    let tolerations = array(&r.class["tolerations"]);
    if !tolerations.is_empty() {
        pod.insert("tolerations".into(), json!(tolerations));
    }
    if let Some(rc) = runtime_class {
        pod.insert("runtimeClassName".into(), json!(rc));
    }
    if !no_gpu {
        let groups = array(&gpu["supplementalGroups"]);
        if !groups.is_empty() {
            pod.insert(
                "securityContext".into(),
                json!({"supplementalGroups": groups}),
            );
        }
    }
    let pull = array(&r.cluster["spec"]["imagePullSecrets"]);
    if !pull.is_empty() {
        pod.insert("imagePullSecrets".into(), json!(pull));
    }
    pod.insert("containers".into(), json!([container]));
    pod.insert("volumes".into(), Value::Array(volumes));

    let mut annotations = json!({ANN_NODE: w.node});
    if let Some(p) = r.pause {
        annotations[ANN_PAUSE_HASH] = json!(hash(p));
    }
    let mut template = json!({"metadata": {"labels": labels, "annotations": annotations},
                              "spec": Value::Object(pod)});
    // Rolls the pod when anything in it changes; mounted ConfigMaps are never hot-reloaded.
    template["metadata"]["annotations"][infra::TEMPLATE_HASH] = json!(hash(&template));
    json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": deployment_name(&slug), "namespace": r.ns,
                     "labels": {NAME_LABEL: NAME, LABEL_SLUG: slug, LABEL_KIND: w.kind.as_str()},
                     "annotations": {ANN_NODE: w.node}},
        "spec": {
            "replicas": if r.blocked { 0 } else { 1 },
            "strategy": {"type": "Recreate"},
            "selector": {"matchLabels": {NAME_LABEL: NAME, LABEL_SLUG: slug}},
            "template": template,
        },
    })
}

/// Encoder state as the portal knows it (`DonateState` strings), from the pod and the encoder's
/// own `/status`.
fn derive(pod: Option<&Value>, status: Option<&Value>) -> &'static str {
    let Some(pod) = pod else { return "waiting" };
    let container = &pod["status"]["containerStatuses"][0];
    if container["restartCount"].as_u64().unwrap_or_default() >= 3
        && container["state"]["waiting"]["reason"] == "CrashLoopBackOff"
    {
        return "error";
    }
    let Some(status) = status.filter(|_| ready(pod)) else {
        return "waiting";
    };
    if status["worker"]["paused"] == true || status["pause"]["paused"] == true {
        return "paused";
    }
    match status["worker"]["state"].as_str() {
        Some("waiting" | "done") | None => "waiting",
        Some(_) => "encoding",
    }
}

/// Donate: the agent's gate has the last word unless it allows encoding, in which case the pod
/// decides (an encoder that is not up, or is paused by a busy model, is not encoding).
fn donate_state(gate: &str, pod_state: &'static str) -> String {
    if gate == "encoding" { pod_state } else { gate }.to_owned()
}

#[derive(Default)]
struct State {
    /// Encoder pod uids of the last pass, for release-on-disappearance.
    pods: HashMap<String, String>,
    /// (contribution id, seconds) per node; the seconds seed from the saved status after a restart.
    totals: HashMap<String, (String, u64)>,
    sampled: HashMap<String, Instant>,
    /// Earliest next key request per node.
    key_retry: HashMap<String, Instant>,
    /// When Campfire last did not reject a node's key.
    key_checked: HashMap<String, Instant>,
    /// Last observed encoder state for the next portal sync.
    view: HashMap<String, Value>,
    swept: bool,
}

static STATE: LazyLock<Mutex<State>> = LazyLock::new(Default::default);

fn state() -> std::sync::MutexGuard<'static, State> {
    STATE.lock().unwrap_or_else(|e| e.into_inner())
}

/// Use the last pod observation only for reporting. Feeding it back into the agent's gate
/// would keep a starting encoder stuck at `waiting` even after its pod becomes ready.
pub fn report(n: &Value) -> Value {
    let gate = &n["status"]["encoder"];
    let st = state();
    let observed = st
        .view
        .get(name(n))
        .filter(|v| !gate.is_null() || v["activeSecondsTotal"].is_u64());
    let e = observed.unwrap_or(gate);
    let Some(state) = e["state"].as_str().filter(|s| !s.is_empty()) else {
        return Value::Null;
    };
    let contribution = n["status"]["reservedFor"]
        .as_str()
        .and_then(|r| r.strip_prefix("contribution/"));
    let kind = e["kind"].as_str().unwrap_or(if contribution.is_some() {
        "contribution"
    } else {
        "donate"
    });
    let id = (kind == "contribution")
        .then(|| e["id"].as_str().or(contribution))
        .flatten();
    // On restart the agent gate can be open before the first pod observation.
    let state = if kind == "donate" && observed.is_none() && state == "encoding" {
        "waiting"
    } else {
        state
    };
    let total = if kind == "donate" {
        observed
            .and_then(|v| v["activeSecondsTotal"].as_u64())
            .or_else(|| n["status"]["donatedSeconds"].as_u64())
    } else {
        e["activeSecondsTotal"].as_u64()
    };
    json!({"kind": kind, "id": id, "state": state, "active_s_total": total.unwrap_or_default()})
}

fn accrue(st: &mut State, node: &str, id: &str, saved: u64, active: bool, now: Instant) -> u64 {
    let entry = st
        .totals
        .entry(node.to_owned())
        .or_insert_with(|| (id.to_owned(), saved));
    if entry.0 != id {
        *entry = (id.to_owned(), 0);
    }
    if let Some(prev) = st.sampled.insert(node.to_owned(), now)
        && active
    {
        let ms = now.duration_since(prev).as_millis() as u64;
        entry.1 += ((ms + 500) / 1000).min(MAX_SAMPLE_GAP);
    }
    entry.1
}

/// Only a 401 means the key is gone. An unreachable or failing Campfire says nothing about it.
async fn key_revoked(http: &reqwest::Client, campfire: &str, key: &str) -> bool {
    http.get(format!("{campfire}/api/claims"))
        .header("X-Protocol-Version", "2")
        .bearer_auth(key)
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .is_ok_and(|r| r.status() == reqwest::StatusCode::UNAUTHORIZED)
}

async fn release(http: &reqwest::Client, campfire: &str, node: &str, key: &str) {
    let url = format!("{campfire}/api/claims");
    let res = http
        .delete(&url)
        .header("X-Protocol-Version", "1")
        .bearer_auth(key)
        .timeout(Duration::from_secs(10))
        .send()
        .await;
    match res {
        Ok(r) if r.status().is_success() => info!(node, "released Campfire claims"),
        Ok(r) => warn!(node, "claim release answered {}", r.status()),
        Err(e) => warn!(node, "claim release failed: {e}"),
    }
}

async fn probe(ctx: &Context, ip: &str) -> Option<Value> {
    let ip = ip.parse::<std::net::IpAddr>().ok()?;
    let url = format!(
        "http://{}/status",
        std::net::SocketAddr::new(ip, METRICS_PORT)
    );
    ctx.http
        .get(url)
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json()
        .await
        .ok()
}

fn is_model_pod_on(pod: &Value, node: &str) -> bool {
    pod["metadata"]["labels"][LABEL_MODEL].is_string()
        && pod["metadata"]["annotations"][ANN_NODE] == node
        && !matches!(
            pod["status"]["phase"].as_str(),
            Some("Succeeded" | "Failed")
        )
}

fn encoder_pods<'a>(pods: &'a [Value], node: &str) -> Vec<&'a Value> {
    pods.iter()
        .filter(|p| {
            p["metadata"]["labels"][NAME_LABEL] == NAME
                && p["metadata"]["annotations"][ANN_NODE] == node
        })
        .collect()
}

fn key_secret(slug: &str, node: &str, key: &str) -> Value {
    json!({"kind": "Secret",
           "metadata": {"name": key_name(slug), "labels": {NAME_LABEL: NAME, LABEL_SLUG: slug},
                        "annotations": {ANN_NODE: node}},
           "type": "Opaque", "data": {"key": STANDARD.encode(key)}})
}

fn unreserve(n: &mut Value) {
    if let Some(s) = n["status"].as_object_mut() {
        s.remove("reservedFor");
    }
}

fn annotation_of(n: &Value) -> Option<Value> {
    n["metadata"]["annotations"][ANNOTATION_DONATE]
        .as_str()
        .and_then(|s| serde_json::from_str(s).ok())
}

fn set_state(
    st: &mut State,
    n: &mut Value,
    kind: Kind,
    id: Option<&str>,
    state: &str,
    total: Option<u64>,
) {
    let node = name(n).to_owned();
    let mut view = json!({"kind": kind.as_str(), "id": id, "state": state});
    if let Some(t) = total {
        view["activeSecondsTotal"] = json!(t);
    }
    let enc = &mut n["status"]["encoder"];
    if !enc.is_object() {
        *enc = json!({});
    }
    for (k, v) in view.as_object().into_iter().flatten() {
        enc[k] = v.clone();
    }
    st.view.insert(node, view);
}

/// Reconciles every encoder object and the per-node donate/reservation markers. `portal` supplies
/// the desired donate and contribution sets and mints node keys.
pub async fn reconcile(
    ctx: &Context,
    cluster: &Value,
    nodes: &mut [Value],
    models: &[Value],
    pods: &[Value],
    portal: &Portal,
) -> Result<()> {
    let spec = &cluster["spec"];
    let campfire = campfire_url();
    let linked = spec["portal"].is_object();
    let plan = plan(
        spec,
        nodes,
        if linked {
            portal.desired()
        } else {
            &Value::Null
        },
    );

    let any_pod = pods
        .iter()
        .any(|p| p["metadata"]["labels"][NAME_LABEL] == NAME);
    let marked = nodes.iter().any(|n| {
        n["metadata"]["annotations"][ANNOTATION_DONATE].is_string()
            || n["status"]["reservedFor"]
                .as_str()
                .is_some_and(|r| r.starts_with(RESERVED_PREFIX))
            || n["status"]["encoder"]["kind"] == "contribution"
    });
    {
        let mut st = state();
        let idle = !linked && plan.wants.is_empty() && !any_pod && !marked && st.swept;
        if idle {
            return Ok(());
        }
        st.swept = true;
    }

    let (deployments, configmaps, secrets) = tokio::try_join!(
        ctx.list("Deployment"),
        ctx.list("ConfigMap"),
        ctx.list("Secret")
    )?;
    let mine = |objs: &[Value], prefix: &str| -> Vec<Value> {
        objs.iter()
            .filter(|o| name(o).starts_with(prefix) && owned(o, cluster))
            .cloned()
            .collect()
    };
    let (deployments, configmaps, secrets) = (
        mine(&deployments, &format!("{NAME}-")),
        mine(&configmaps, &format!("{NAME}-pause-")),
        mine(&secrets, &format!("{NAME}-key-")),
    );
    let node_of = |o: &Value| {
        o["metadata"]["annotations"][ANN_NODE]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    let keep = |node: &str| plan.wants.contains_key(node) || plan.undecided.contains(node);

    // Release claims of encoder pods that vanished (rolled, evicted, deleted) unless another pod is up.
    let current: HashMap<String, String> = pods
        .iter()
        .filter(|p| p["metadata"]["labels"][NAME_LABEL] == NAME)
        .filter_map(|p| Some((p["metadata"]["uid"].as_str()?.to_owned(), node_of(p))))
        .collect();
    let vanished: BTreeSet<String> = {
        let mut st = state();
        let gone = st
            .pods
            .iter()
            .filter(|(uid, _)| !current.contains_key(*uid))
            .map(|(_, node)| node.clone())
            .collect();
        st.pods = current;
        gone
    };
    for node in vanished.iter().filter(|n| keep(n)) {
        let running = encoder_pods(pods, node)
            .iter()
            .any(|p| p["status"]["phase"] == "Running");
        if let Some(s) = secrets.iter().find(|s| node_of(s) == *node)
            && !running
            && let Ok(key) = ctx.secret(name(s), "key").await
        {
            release(&ctx.http, &campfire, node, &key).await;
        }
    }

    // Nothing wanted any more: delete the workload, then (pods gone) release claims and drop the key.
    for obj in deployments
        .iter()
        .chain(&configmaps)
        .filter(|o| !keep(&node_of(o)))
    {
        ctx.delete(
            obj["kind"].as_str().unwrap_or("Deployment"),
            name(obj),
            false,
        )
        .await?;
    }
    for s in secrets.iter().filter(|s| !keep(&node_of(s))) {
        let node = node_of(s);
        if !encoder_pods(pods, &node).is_empty() {
            continue;
        }
        if let Ok(key) = ctx.secret(name(s), "key").await {
            release(&ctx.http, &campfire, &node, &key).await;
        }
        ctx.delete("Secret", name(s), false).await?;
        state().key_retry.remove(&node);
    }

    // Unwanted nodes: clear the gate annotation, reservation and any contribution status.
    for n in nodes.iter_mut().filter(|n| !keep(name(n))) {
        let node = name(n).to_owned();
        if n["metadata"]["annotations"][ANNOTATION_DONATE].is_string() {
            ctx.patch(
                "KindlingNode",
                &node,
                json!({"metadata": {"annotations": {ANNOTATION_DONATE: null}}}),
            )
            .await?;
            n["metadata"]["annotations"][ANNOTATION_DONATE] = Value::Null;
        }
        if n["status"]["reservedFor"]
            .as_str()
            .is_some_and(|r| r.starts_with(RESERVED_PREFIX))
        {
            unreserve(n);
        }
        let mut st = state();
        if n["status"]["encoder"]["kind"] == "contribution" {
            // Released from the operator's apply by `nodes::save`; the agent owns the field again.
            n["status"]["encoder"] = Value::Null;
        }
        if let Some((kind, id)) = plan.unsupported.get(&node) {
            set_state(&mut st, n, *kind, id.as_deref(), "unsupported", None);
        } else {
            st.view.remove(&node);
        }
        st.totals.remove(&node);
        st.sampled.remove(&node);
    }

    // Find revoked keys here, before an encoder runs into one.
    let revoked: HashSet<String> = join_all(secrets.iter().map(|s| (node_of(s), name(s))).map(
        |(node, secret)| {
            let campfire = &campfire;
            let due = plan.wants.contains_key(&node)
                && state()
                    .key_checked
                    .get(&node)
                    .is_none_or(|at| at.elapsed() >= KEY_CHECK);
            async move {
                if !due {
                    return None;
                }
                let key = ctx.secret(secret, "key").await.ok()?;
                if key_revoked(&ctx.http, campfire, &key).await {
                    return Some(node);
                }
                state().key_checked.insert(node, Instant::now());
                None
            }
        },
    ))
    .await
    .into_iter()
    .flatten()
    .collect();

    // Wanted nodes.
    let mut live: Vec<String> = vec![];
    let mut states: Vec<(String, Kind, Option<String>, Option<String>)> = vec![];
    for want in plan.wants.values() {
        let Some(idx) = nodes.iter().position(|n| name(n) == want.node) else {
            continue;
        };
        let slug = slug(&want.node);
        let n = &mut nodes[idx];
        let class = class(spec, n).clone();
        if class.is_null() {
            continue;
        }

        // Gate annotation and reservation.
        let annotation = want.gate.clone();
        if annotation_of(n) != annotation {
            let value = annotation
                .as_ref()
                .map_or(Value::Null, |a| json!(a.to_string()));
            ctx.patch(
                "KindlingNode",
                &want.node,
                json!({"metadata": {"annotations": {ANNOTATION_DONATE: value}}}),
            )
            .await?;
            n["metadata"]["annotations"][ANNOTATION_DONATE] =
                annotation.map_or(Value::Null, |a| json!(a.to_string()));
        }
        let reserved = want.exclusive.then(|| {
            format!(
                "{RESERVED_PREFIX}{}",
                want.id.as_deref().unwrap_or_default()
            )
        });
        match &reserved {
            Some(r) => n["status"]["reservedFor"] = json!(r),
            None => {
                if n["status"]["reservedFor"]
                    .as_str()
                    .is_some_and(|r| r.starts_with(RESERVED_PREFIX))
                {
                    unreserve(n);
                }
            }
        }

        // The node's Campfire key. A revoked one stays in place until the portal mints its replacement.
        let mut have_key = secrets.iter().any(|s| name(s) == key_name(&slug));
        let replace = revoked.contains(&want.node);
        if !have_key || replace {
            let due = state()
                .key_retry
                .get(&want.node)
                .is_none_or(|at| Instant::now() >= *at);
            if due {
                match portal.encoder_key(ctx, cluster, &want.node).await {
                    Ok(Some(key)) => {
                        ctx.apply(cluster, key_secret(&slug, &want.node, &key))
                            .await?;
                        state().key_retry.remove(&want.node);
                        have_key = true;
                        if replace {
                            info!(node = want.node, "replaced a revoked encoder key");
                            // The encoder reads its key only at startup.
                            for p in encoder_pods(pods, &want.node) {
                                ctx.delete("Pod", name(p), false).await?;
                            }
                        }
                    }
                    Ok(None) => {
                        state()
                            .key_retry
                            .insert(want.node.clone(), Instant::now() + KEY_RETRY_DENIED);
                    }
                    Err(e) => {
                        warn!(node = want.node, "encoder key: {e:#}");
                        state()
                            .key_retry
                            .insert(want.node.clone(), Instant::now() + KEY_RETRY_ERROR);
                    }
                }
            }
        }

        // The agent must have taken the gate before the encoder may start unsupervised.
        let gate_state = n["status"]["encoder"]["state"].as_str().map(str::to_owned);
        let gate_up = want.kind == Kind::Contribution
            || gate_state.is_some() && n["status"]["encoder"]["kind"] != "contribution";
        let gate_dead = matches!(gate_state.as_deref(), Some("unsupported" | "no_gpu_probe"))
            && want.kind == Kind::Donate;

        let blocked = want.exclusive
            && (pods.iter().any(|p| is_model_pod_on(p, &want.node))
                || !targets(models, &want.node).is_empty());
        if have_key && gate_up && !gate_dead {
            let t = targets(models, &want.node);
            let mut secret_refs: Vec<(String, String)> =
                t.iter().filter_map(|x| x.secret.clone()).collect();
            secret_refs.sort();
            secret_refs.dedup();
            let pause = (!want.exclusive).then(|| pause_config(want.kind, &t, &secret_refs));
            let r = Render {
                cluster,
                class: &class,
                want,
                ns: &ctx.ns,
                campfire: &campfire,
                pause: pause.as_ref(),
                secrets: &secret_refs,
                blocked,
            };
            if let Some(p) = &pause {
                ctx.apply(cluster, pause_configmap(&r, p)).await?;
            } else if configmaps.iter().any(|c| name(c) == pause_name(&slug)) {
                ctx.delete("ConfigMap", &pause_name(&slug), false).await?;
            }
            ctx.apply(cluster, deployment(&r)).await?;
        }
        live.push(want.node.clone());
        states.push((
            want.node.clone(),
            want.kind,
            want.id.clone(),
            (!have_key).then(|| "key_pending".to_owned()),
        ));
    }

    // Observe: the encoder's own status for every wanted node with a running pod.
    let probes = join_all(live.iter().map(|node| async move {
        let pod = encoder_pods(pods, node).into_iter().find(|p| {
            p["status"]["phase"] == "Running" && p["metadata"]["deletionTimestamp"].is_null()
        });
        let status = match pod.and_then(|p| p["status"]["podIP"].as_str()) {
            Some(ip) => probe(ctx, ip).await,
            None => None,
        };
        (pod, status)
    }))
    .await;
    let now = Instant::now();
    let mut st = state();
    for ((node, kind, id, forced), (pod, status)) in states.into_iter().zip(probes) {
        let Some(n) = nodes.iter_mut().find(|n| name(n) == node) else {
            continue;
        };
        let pod_state = derive(
            pod.or_else(|| encoder_pods(pods, &node).into_iter().next()),
            status.as_ref(),
        );
        match kind {
            Kind::Donate => {
                let Some(gate) = n["status"]["encoder"]["state"].as_str().map(str::to_owned) else {
                    continue;
                };
                let s = forced.unwrap_or_else(|| donate_state(&gate, pod_state));
                // The agent's gate counts time it allowed encoding, whether or not an encoder
                // ran. Only seconds in which the pod really encoded count as donated.
                let saved = n["status"]["donatedSeconds"].as_u64().unwrap_or_default();
                let key = format!("donate/{node}");
                let total = accrue(&mut st, &key, "donate", saved, s == "encoding", now);
                n["status"]["donatedSeconds"] = json!(total);
                set_state(&mut st, n, kind, None, &s, Some(total));
            }
            Kind::Contribution => {
                let s = forced.unwrap_or_else(|| pod_state.to_owned());
                let saved = (n["status"]["encoder"]["kind"] == "contribution")
                    .then(|| n["status"]["encoder"]["activeSecondsTotal"].as_u64())
                    .flatten()
                    .unwrap_or_default();
                let id = id.unwrap_or_default();
                let total = accrue(&mut st, &node, &id, saved, s == "encoding", now);
                set_state(&mut st, n, kind, Some(&id), &s, Some(total));
            }
        }
    }
    for (node, (kind, id)) in &plan.unsupported {
        if let Some(n) = nodes.iter_mut().find(|n| name(n) == node) {
            set_state(&mut st, n, *kind, id.as_deref(), "unsupported", None);
        }
    }
    let wanted: HashSet<&String> = plan
        .wants
        .keys()
        .chain(plan.unsupported.keys())
        .chain(&plan.undecided)
        .collect();
    st.view.retain(|node, _| wanted.contains(node));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, backend: &str) -> Value {
        json!({"metadata": {"name": name}, "status": {"nodeClass": "c",
            "inventory": {"backend": backend}, "address": "10.0.0.1"}})
    }

    fn cluster() -> Value {
        json!({"spec": {"encoder": {"repository": "reg/exlr8enc"},
                        "imagePullSecrets": [{"name": "pull"}],
                        "_donationPolicy": {"a": "portal", "b": "portal", "c": "portal",
                                            "m": "portal", "m2": "portal", "r": "portal"}}})
    }

    fn class(gpu: Value) -> Value {
        json!({"name": "c", "gpu": gpu, "stateHostPath": "/state",
               "tolerations": [{"key": "g", "operator": "Exists"}]})
    }

    fn desired() -> Value {
        json!({"donate": {"encoder_version": "abc123", "pct": 50, "cache_gb": 30,
                          "hours": {"start_min": 60, "end_min": 120},
                          "nodes": {"a": {"pct": 25}, "b": {}, "r": {}, "m": {}}},
               "contributions": [
                 {"id": "c1", "job": "qwen", "nodes": ["a", "x"], "exclusive": true, "cache_gb": 10,
                  "encoder_version": "def456"},
                 {"id": "c2", "job": "other", "nodes": ["a", "c"], "exclusive": false}]})
    }

    fn nodes() -> Vec<Value> {
        ["a", "b", "c", "m"]
            .into_iter()
            .map(|n| node(n, "cuda"))
            .chain([node("r", "rocm")])
            .collect()
    }

    #[test]
    fn plan_prefers_the_first_contribution_over_donate() {
        let p = plan(&cluster()["spec"], &nodes(), &desired());
        let a = &p.wants["a"];
        assert_eq!(a.kind, Kind::Contribution);
        assert_eq!(a.id.as_deref(), Some("c1"));
        assert_eq!(a.job.as_deref(), Some("qwen"));
        assert!(a.exclusive && a.gate.is_none());
        assert_eq!((a.cache_gb, a.image.as_str()), (10, "reg/exlr8enc:def456"));
        // c2 asks for shared use and has no version of its own: donate's applies.
        let c = &p.wants["c"];
        assert_eq!(
            (c.kind, c.exclusive, c.image.as_str()),
            (Kind::Contribution, false, "reg/exlr8enc:abc123")
        );
        assert!(!p.wants.contains_key("x"), "unjoined nodes are ignored");
    }

    #[test]
    fn donation_consent_overrules_every_portal_grant() {
        let mut spec = cluster()["spec"].clone();
        spec["_donationPolicy"]["a"] = json!("blocked");
        spec["_donationPolicy"]["r"] = json!("legacy");
        let mut ns = nodes();
        ns.push(node("m2", "metal"));
        let mut d = desired();
        d["donate"]["nodes"]["m2"] = json!({});
        let p = plan(&spec, &ns, &d);
        // `a` is named by contribution c1 and donate; `r` by donate; neither runs anything,
        // not even as unsupported or undecided. The contribution still reaches its other node.
        for gone in ["a", "r"] {
            assert!(!p.wants.contains_key(gone));
            assert!(!p.unsupported.contains_key(gone) && !p.undecided.contains(gone));
        }
        assert_eq!(p.wants["b"].kind, Kind::Donate);
        assert_eq!(p.wants["c"].id.as_deref(), Some("c2"));
        assert!(
            p.unsupported.contains_key("m2"),
            "unsupported hardware is reported, not hidden by policy"
        );
        // a second contribution naming the node does not take it over either
        spec["_donationPolicy"] = json!({"a": "blocked"});
        d["contributions"][0]["nodes"] = json!(["x"]);
        assert!(!plan(&spec, &ns, &d).wants.contains_key("a"));
    }

    #[test]
    fn donation_policy_is_derived_from_operator_state_only() {
        let mut spec = cluster()["spec"].clone();
        spec["_donationPolicy"] = json!({"a": "portal", "b": "blocked", "c": "legacy", "gpu0": "portal",
                                         "forged": "enabled"});
        let p = |n: &Value| donation_policy(&spec, n);
        assert_eq!(p(&node("a", "cuda")), "portal");
        assert_eq!(p(&node("b", "cuda")), "blocked");
        assert_eq!(p(&node("c", "rocm")), "legacy");
        // Unknown values and unclassified nodes fail closed.
        assert_eq!(p(&node("forged", "cuda")), "blocked");
        assert_eq!(p(&node("nobody", "cuda")), "blocked");
        // A node still inventorying keeps its policy; hardware that cannot donate says so.
        assert_eq!(p(&node("a", "")), "portal");
        assert_eq!(p(&node("a", "host")), "unsupported");
        assert_eq!(p(&node("b", "metal")), "unsupported");
        let mut cpu = node("gpu0", "cuda");
        spec["nodeClasses"] = json!([{"name": "c", "gpu": {"access": "None"}}]);
        assert_eq!(donation_policy(&spec, &cpu), "unsupported");
        // The node object cannot grant itself anything.
        cpu["status"]["donationPolicy"] = json!("portal");
        cpu["metadata"]["annotations"] = json!({"kindlingai.dev/donation-policy": "portal"});
        spec["_donationPolicy"]["gpu0"] = json!("blocked");
        spec["nodeClasses"] = json!([]);
        assert_eq!(donation_policy(&spec, &cpu), "blocked");
    }

    #[test]
    fn unclassified_nodes_never_donate() {
        let mut spec = cluster()["spec"].clone();
        spec["_donationPolicy"] = json!({});
        let p = plan(&spec, &nodes(), &desired());
        assert!(p.wants.is_empty());
        assert!(p.unsupported.is_empty() && p.undecided.is_empty());
    }

    #[test]
    fn donate_carries_the_gate_and_per_node_pct() {
        let mut d = desired();
        d["contributions"] = json!([]);
        let p = plan(&cluster()["spec"], &nodes(), &d);
        assert_eq!(
            p.wants["a"].gate,
            Some(json!({"pct": 25, "hours": {"start_min": 60, "end_min": 120}}))
        );
        assert_eq!(p.wants["b"].gate.as_ref().unwrap()["pct"], 50);
        assert_eq!(p.wants["a"].cache_gb, 30);
        assert_eq!(p.wants["r"].image, "reg/exlr8enc:abc123-rocm");
    }

    #[test]
    fn unsupported_backends_and_unknown_inventory_get_no_workload() {
        let mut d = desired();
        d["contributions"] = json!([]);
        let ns = vec![
            node("a", "metal"),
            json!({"metadata": {"name": "b"}, "status": {}}),
        ];
        let p = plan(&cluster()["spec"], &ns, &d);
        assert!(p.wants.is_empty());
        assert!(p.unsupported.contains_key("a"));
        assert!(p.undecided.contains("b"));
    }

    #[test]
    fn slugs_stay_short_dns_labels() {
        assert_eq!(slug("spark-0"), "spark-0");
        let dotted = slug("ip-10-0-0-1.ec2.internal");
        assert!(
            dotted.len() <= 40 && dotted.starts_with("ip-10-0-0-1-ec2-internal-"),
            "{dotted}"
        );
        assert_ne!(
            slug("A"),
            slug("a"),
            "case folding must not merge two nodes"
        );
        let long = slug(&"n".repeat(100));
        assert!(long.len() <= 40);
    }

    fn target(model: &str, secret: Option<(&str, &str)>) -> Target {
        Target {
            name: format!("{model}-0"),
            url: "http://10.1.1.1:8080/metrics".into(),
            secret: secret.map(|(a, b)| (a.into(), b.into())),
        }
    }

    #[test]
    fn targets_follow_replicas_with_endpoints_on_the_node() {
        let models = vec![
            json!({"metadata": {"name": "qwen"}, "spec": {"apiKeySecretRef": {"name": "k", "key": "t"}},
                   "status": {"replicas": [
                     {"index": 0, "state": "running", "endpoint": "10.1.1.1:8080",
                      "ranks": [{"rank": 0, "node": "a"}, {"rank": 1, "node": "b"}]},
                     {"index": 1, "state": "failed", "endpoint": "10.1.1.2:8080", "ranks": [{"rank": 0, "node": "a"}]},
                     {"index": 2, "state": "loading", "ranks": [{"rank": 0, "node": "a"}]}]}}),
            json!({"metadata": {"name": "emb"}, "spec": {},
                   "status": {"replicas": [{"index": 0, "state": "running", "endpoint": "10.1.1.3:8080",
                                            "ranks": [{"rank": 0, "node": "c"}]}]}}),
        ];
        let a = targets(&models, "a");
        assert_eq!(
            a,
            vec![Target {
                name: "qwen-0".into(),
                url: "http://10.1.1.1:8080/metrics".into(),
                secret: Some(("k".into(), "t".into()))
            }]
        );
        assert_eq!(
            targets(&models, "b").len(),
            1,
            "followers yield to the head's requests"
        );
        assert_eq!(targets(&models, "c")[0].name, "emb-0");
        assert!(targets(&models, "zzz").is_empty());
    }

    /// The README's grammar for `--pause-config` (exlr8enc `src/pause.rs` `parse_target_json`):
    /// unknown fields are errors, `prom` needs `metrics`, `gpu_mem` needs `min_free_gib`.
    fn check_exlr8enc_contract(cfg: &Value) {
        let top = [
            "poll_secs",
            "idle_secs",
            "timeout_secs",
            "on_error",
            "start_paused",
            "control_api",
            "targets",
        ];
        for k in cfg.as_object().unwrap().keys() {
            assert!(top.contains(&k.as_str()), "unknown top-level field {k}");
        }
        assert!(matches!(cfg["on_error"].as_str(), Some("pause" | "resume")));
        let common = [
            "name",
            "kind",
            "poll_secs",
            "idle_secs",
            "timeout_secs",
            "on_error",
        ];
        let mut names = HashSet::new();
        for t in cfg["targets"].as_array().unwrap() {
            assert!(
                names.insert(t["name"].as_str().unwrap().to_owned()),
                "duplicate target name"
            );
            let extra: &[&str] = match t["kind"].as_str().unwrap() {
                "prom" | "prometheus" => &[
                    "url",
                    "headers",
                    "bearer_token_file",
                    "metrics",
                    "labels",
                    "require_all",
                    "op",
                    "cmp",
                    "threshold",
                    "gt",
                    "gte",
                    "lt",
                    "lte",
                    "eq",
                    "ne",
                ],
                "file" => &["path", "mode"],
                "gpu_mem" | "gpu-mem" => &["min_free_gib", "ordinal", "source"],
                other => panic!("kind {other} is not in the contract"),
            };
            for k in t.as_object().unwrap().keys() {
                assert!(
                    common.contains(&k.as_str()) || extra.contains(&k.as_str()),
                    "unknown field {k}"
                );
            }
            match t["kind"].as_str().unwrap() {
                "prom" => {
                    assert!(t["url"].as_str().unwrap().starts_with("http://"));
                    assert!(!t["metrics"].as_array().unwrap().is_empty());
                    assert!(t["gt"].is_number() && !t.as_object().unwrap().contains_key("cmp"));
                    assert_eq!(t["op"], "sum");
                }
                "file" => assert!(t["path"].is_string()),
                _ => assert!(t["min_free_gib"].as_f64().unwrap() > 0.0),
            }
        }
    }

    #[test]
    fn pause_config_matches_the_exlr8enc_grammar() {
        let secrets = vec![("k".to_owned(), "t".to_owned())];
        let t = [target("a", Some(("k", "t"))), target("b", None)];
        let donate = pause_config(Kind::Donate, &t, &secrets);
        check_exlr8enc_contract(&donate);
        let names: Vec<_> = donate["targets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["a-0", "b-0", "gpu-mem", "donate-busy"]);
        let cooldowns: Vec<_> = donate["targets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| {
                t.get("idle_secs")
                    .unwrap_or(&donate["idle_secs"])
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(cooldowns, [600, 600, 600, 0]);
        assert_eq!(donate["targets"][0]["bearer_token_file"], "/keys/0/api-key");
        assert!(donate["targets"][1].get("bearer_token_file").is_none());
        let contrib = pause_config(Kind::Contribution, &t, &secrets);
        check_exlr8enc_contract(&contrib);
        assert!(
            !contrib["targets"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["kind"] == "file")
        );
        assert_eq!(
            pause_config(Kind::Donate, &t, &secrets),
            donate,
            "stable across calls"
        );
    }

    fn want(kind: Kind, exclusive: bool, image: &str) -> Want {
        Want {
            node: "spark-0".into(),
            kind,
            exclusive,
            cache_gb: 20,
            image: image.into(),
            id: (kind == Kind::Contribution).then(|| "c1".into()),
            job: (kind == Kind::Contribution).then(|| "qwen".into()),
            gate: (kind == Kind::Donate).then(|| json!({"pct": 50, "hours": null})),
        }
    }

    fn render(w: &Want, class: &Value, pause: Option<&Value>, blocked: bool) -> Value {
        let c = cluster();
        deployment(&Render {
            cluster: &c,
            class,
            want: w,
            ns: "ns",
            campfire: "https://campfire.kindlingai.dev",
            pause,
            secrets: &[],
            blocked,
        })
    }

    #[test]
    fn donate_deployment_uses_resource_access_and_the_busy_file() {
        let class = class(json!({"access": "Resource", "resourceName": "nvidia.com/gpu"}));
        let w = want(Kind::Donate, false, "reg/exlr8enc:abc");
        let pause = pause_config(Kind::Donate, &[], &[]);
        let d = render(&w, &class, Some(&pause), false);
        let pod = &d["spec"]["template"]["spec"];
        let c = &pod["containers"][0];
        let args: Vec<_> = c["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a.as_str().unwrap())
            .collect();
        assert_eq!(
            &args[..4],
            [
                "site",
                "--url",
                "https://campfire.kindlingai.dev",
                "--watch"
            ]
        );
        assert!(
            args.windows(2)
                .any(|w| w == ["--pause-config", "/pause/pause.json"])
        );
        assert!(args.windows(2).any(|w| w == ["--cache-gb", "20"]));
        assert!(!args.contains(&"--job"));
        assert_eq!(
            c["resources"]["limits"],
            json!({"memory": "10Gi", "nvidia.com/gpu": 1})
        );
        assert!(
            c["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["name"] == "EXLR8ENC_VRAM_MB" && e["value"] == "4096")
        );
        assert!(c.get("securityContext").is_none());
        let mounts: Vec<_> = c["volumeMounts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["mountPath"].as_str().unwrap())
            .collect();
        assert!(
            mounts.contains(&"/state/donate")
                && mounts.contains(&"/pause")
                && mounts.contains(&"/key")
        );
        assert_eq!(d["spec"]["strategy"]["type"], "Recreate");
        assert_eq!(d["spec"]["replicas"], 1);
        assert_eq!(pod["imagePullSecrets"][0]["name"], "pull");
        assert_eq!(pod["terminationGracePeriodSeconds"], 10);
        assert_eq!(d["spec"]["selector"]["matchLabels"][NAME_LABEL], NAME);
        assert_eq!(
            d["spec"]["template"]["metadata"]["annotations"][ANN_PAUSE_HASH],
            json!(hash(&pause))
        );
    }

    #[test]
    fn pause_config_changes_roll_the_pod() {
        let class = class(json!({"access": "Resource", "resourceName": "nvidia.com/gpu"}));
        let w = want(Kind::Donate, false, "reg/exlr8enc:abc");
        let one = render(
            &w,
            &class,
            Some(&pause_config(Kind::Donate, &[], &[])),
            false,
        );
        let two = render(
            &w,
            &class,
            Some(&pause_config(Kind::Donate, &[target("m", None)], &[])),
            false,
        );
        assert_ne!(
            one["spec"]["template"]["metadata"]["annotations"][infra::TEMPLATE_HASH],
            two["spec"]["template"]["metadata"]["annotations"][infra::TEMPLATE_HASH]
        );
    }

    #[test]
    fn exclusive_contribution_runs_the_job_without_pausing_and_yields_when_blocked() {
        let class = class(json!({"access": "Runtime", "supplementalGroups": [44]}));
        let w = want(Kind::Contribution, true, "reg/exlr8enc:abc-rocm");
        let d = render(&w, &class, None, true);
        let pod = &d["spec"]["template"]["spec"];
        let c = &pod["containers"][0];
        let args: Vec<_> = c["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a.as_str().unwrap())
            .collect();
        assert!(args.windows(2).any(|w| w == ["--job", "qwen"]));
        assert!(!args.contains(&"--pause-config"));
        assert_eq!(d["spec"]["replicas"], 0);
        assert_eq!(c["securityContext"]["privileged"], true);
        assert_eq!(pod["securityContext"]["supplementalGroups"][0], 44);
        assert!(
            pod["volumes"]
                .as_array()
                .unwrap()
                .iter()
                .all(|v| v["name"] != "pause" && v["name"] != "donate")
        );
        assert!(
            !c["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["name"] == "EXLR8ENC_VRAM_MB")
        );
        assert!(
            c["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["name"] == "NVIDIA_VISIBLE_DEVICES")
        );
        assert!(c["resources"]["limits"].get("nvidia.com/gpu").is_none());
    }

    #[test]
    fn runtime_class_replaces_privileged() {
        let class = class(json!({"access": "Runtime", "runtimeClassName": "nvidia"}));
        let d = render(
            &want(Kind::Donate, false, "i"),
            &class,
            Some(&json!({})),
            false,
        );
        let pod = &d["spec"]["template"]["spec"];
        assert_eq!(pod["runtimeClassName"], "nvidia");
        assert!(pod["containers"][0].get("securityContext").is_none());
    }

    #[test]
    fn gpu_access_none_is_unsupported_and_omits_gpu_pod_fields() {
        let mut c = cluster();
        c["spec"]["nodeClasses"] = json!([
            {"name": "cpu", "gpu": {"access": "None", "resourceName": "nvidia.com/gpu", "runtimeClassName": "nvidia", "supplementalGroups": [44]}}
        ]);
        let mut n = node("a", "cuda");
        n["status"]["nodeClass"] = json!("cpu");
        let mut d = desired();
        d["contributions"] = json!([]);
        let p = plan(&c["spec"], &[n], &d);
        assert!(p.wants.is_empty());
        assert!(p.unsupported.contains_key("a"));

        let cpu_class = &c["spec"]["nodeClasses"][0];
        let dep = render(&want(Kind::Donate, false, "i"), cpu_class, None, false);
        let pod = &dep["spec"]["template"]["spec"];
        let container = &pod["containers"][0];
        assert!(pod.get("runtimeClassName").is_none());
        assert!(pod.get("securityContext").is_none());
        assert!(container.get("securityContext").is_none());
        assert!(
            container["resources"]["limits"]
                .get("nvidia.com/gpu")
                .is_none()
        );
        assert!(
            !container["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["name"] == "NVIDIA_VISIBLE_DEVICES")
        );
        assert!(
            pod["volumes"]
                .as_array()
                .unwrap()
                .iter()
                .all(|v| v["name"] != "dev")
        );
    }

    fn pod(ready: bool, phase: &str) -> Value {
        json!({"status": {"phase": phase, "podIP": "10.0.0.5",
            "conditions": [{"type": "Ready", "status": if ready {"True"} else {"False"}}]}})
    }

    #[test]
    fn state_comes_from_the_pod_and_the_encoders_status() {
        let busy =
            json!({"worker": {"state": "encoding", "paused": false}, "pause": {"paused": false}});
        let paused =
            json!({"worker": {"state": "paused", "paused": true}, "pause": {"paused": true}});
        let idle = json!({"worker": {"state": "waiting", "paused": false}});
        assert_eq!(derive(None, None), "waiting");
        assert_eq!(derive(Some(&pod(false, "Running")), Some(&busy)), "waiting");
        assert_eq!(derive(Some(&pod(true, "Running")), None), "waiting");
        assert_eq!(derive(Some(&pod(true, "Running")), Some(&busy)), "encoding");
        assert_eq!(derive(Some(&pod(true, "Running")), Some(&paused)), "paused");
        assert_eq!(derive(Some(&pod(true, "Running")), Some(&idle)), "waiting");
        let mut crash = pod(false, "Running");
        crash["status"]["containerStatuses"] =
            json!([{"restartCount": 4, "state": {"waiting": {"reason": "CrashLoopBackOff"}}}]);
        assert_eq!(derive(Some(&crash), None), "error");
    }

    #[test]
    fn the_agent_gate_overrules_a_running_pod_except_when_it_allows_encoding() {
        assert_eq!(donate_state("resting", "encoding"), "resting");
        assert_eq!(donate_state("paused", "encoding"), "paused");
        assert_eq!(donate_state("encoding", "paused"), "paused");
        assert_eq!(donate_state("encoding", "waiting"), "waiting");
    }

    #[test]
    fn active_seconds_count_only_encoding_time_and_survive_restarts() {
        let mut st = State::default();
        let t0 = Instant::now();
        // First sight after an operator restart: seeded from the saved status, nothing added.
        assert_eq!(accrue(&mut st, "a", "c1", 100, true, t0), 100);
        assert_eq!(
            accrue(&mut st, "a", "c1", 100, true, t0 + Duration::from_secs(6)),
            106
        );
        assert_eq!(
            accrue(&mut st, "a", "c1", 100, false, t0 + Duration::from_secs(12)),
            106
        );
        assert_eq!(
            accrue(
                &mut st,
                "a",
                "c1",
                100,
                true,
                t0 + Duration::from_secs(1000)
            ),
            136,
            "gaps are capped"
        );
        assert_eq!(
            accrue(
                &mut st,
                "a",
                "c2",
                100,
                true,
                t0 + Duration::from_secs(1006)
            ),
            6
        );
    }

    #[test]
    fn reporting_a_starting_pod_does_not_latch_the_donation_gate() {
        let mut n = node("starting", "cuda");
        n["status"]["encoder"] = json!({"state":"encoding", "activeSecondsTotal":700});
        n["status"]["donatedSeconds"] = json!(7);
        assert_eq!(report(&n)["state"], "waiting");
        assert_eq!(report(&n)["active_s_total"], 7);
        state().view.insert(
            "starting".into(),
            json!({"kind":"donate", "state":"waiting"}),
        );
        assert_eq!(
            report(&n),
            json!({"kind":"donate", "id":null, "state":"waiting", "active_s_total":7})
        );
        let gate = n["status"]["encoder"]["state"].as_str().unwrap();
        let next = donate_state(gate, "encoding");
        set_state(&mut state(), &mut n, Kind::Donate, None, &next, None);
        assert_eq!(report(&n)["state"], "encoding");
        state().view.remove("starting");
    }

    #[test]
    fn report_includes_contribution_totals_without_an_agent_gate() {
        let n = node("contributor", "cuda");
        state().view.insert(
            "contributor".into(),
            json!({"kind":"contribution", "id":"c1", "state":"encoding", "activeSecondsTotal":9}),
        );
        assert_eq!(report(&n)["active_s_total"], 9);
        state().view.remove("contributor");
        assert!(report(&n).is_null());
    }

    #[tokio::test]
    async fn only_a_401_marks_a_key_revoked() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for status in ["200 OK", "401 Unauthorized", "403 Forbidden", "503 Busy"] {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).to_lowercase();
                assert!(req.starts_with("get /api/claims "), "{req}");
                assert!(req.contains("authorization: bearer sekret"), "{req}");
                let head =
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                sock.write_all(head.as_bytes()).await.unwrap();
            }
        });
        let http = reqwest::Client::new();
        for revoked in [false, true, false, false] {
            assert_eq!(key_revoked(&http, &url, "sekret").await, revoked);
        }
        server.await.unwrap();
        assert!(!key_revoked(&http, &url, "sekret").await, "unreachable");
    }

    #[tokio::test]
    async fn claims_are_released_with_the_node_key() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            sock.write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            String::from_utf8_lossy(&buf[..n]).to_lowercase()
        });
        release(
            &reqwest::Client::new(),
            &format!("http://{addr}"),
            "n",
            "sekret",
        )
        .await;
        let req = server.await.unwrap();
        assert!(req.starts_with("delete /api/claims "), "{req}");
        assert!(req.contains("authorization: bearer sekret"), "{req}");
        assert!(req.contains("x-protocol-version: 1"), "{req}");
    }
}
