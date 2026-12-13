//! Automatic placement of `placement.mode: Auto` replicas onto joined nodes (plan Phase 3.3).
//!
//! `place` is a pure, synchronous pass over one snapshot. It rewrites `status.replicas[*].ranks`
//! of Auto models (`rank`, `node`, reused `instanceId`) and `status.allocatedBytes` of nodes, and
//! touches no other lifecycle state of replicas that stay where they are. Pod creation and
//! deletion, instance ids of new ranks and conditions are the model reconciler's job. The caller
//! passes only models that may be placed (authorized, valid).

use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{DateTime, SecondsFormat};
use serde_json::{Map, Value, json};

use crate::{array, class, name, ready};

const MATCH: &str = "kindlingai.dev/match";
const MIN_TESSERAX: &str = "kindlingai.dev/min-tesserax";
const REQUIRES_RDMA: &str = "kindlingai.dev/requires-rdma";
const MODEL_LABEL: &str = "kindlingai.dev/model";
const DEFAULT_FAILOVER_SECS: i64 = 120;

struct Node {
    name: String,
    class: String,
    address: String,
    /// Ready, schedulable and not reserved.
    usable: bool,
    total: Option<u64>,
    /// Total host memory from the node's inventory; zero counts as unknown.
    host: Option<u64>,
    headroom: u64,
    free: Option<u64>,
    device: String,
    backend: String,
    arch: String,
    host_arch: String,
    /// `Some(network)` when the node has an RDMA interface; the network of its first address.
    rdma_net: Option<String>,
    /// Extended resource whose slots limit pods on this node (`Resource` GPU access only).
    resource: String,
    slots: i64,
    /// Slots held by pods that are not model pods.
    base_used: i64,
    /// Model pods that exist or are assigned, as `<ns>/<pod name>`; one slot each.
    pods: HashSet<String>,
    alloc: u64,
    /// Budget placed during this pass; live free memory does not reflect it yet.
    fresh: u64,
}

impl Node {
    fn new(spec: &Value, node: &Value, kube_nodes: &[Value]) -> Self {
        let status = &node["status"];
        let inv = &status["inventory"];
        let cls = class(spec, node);
        let backend = inv["backend"].as_str().unwrap_or_default().to_lowercase();
        let is_host = backend == "host";
        let shares = inv["sharesHostMemory"].as_bool().unwrap_or(false) || is_host;
        let host = inv["hostMemoryBytes"].as_u64().filter(|h| *h > 0);
        let total = inv["deviceMemoryBytes"]
            .as_u64()
            .filter(|b| *b > 0 || !is_host)
            .or(if is_host { host } else { None });
        let live = &status["live"];
        let free = match (
            live["deviceFreeBytes"].as_u64(),
            live["hostAvailableBytes"].as_u64(),
        ) {
            (Some(d), Some(h)) if shares => Some(d.min(h)),
            (None, Some(h)) if is_host => Some(h),
            (Some(d), _) if !shares => Some(d),
            _ => None,
        };
        let resource = if cls["gpu"]["access"].as_str().unwrap_or("Resource") == "Resource" {
            cls["gpu"]["resourceName"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        } else {
            String::new()
        };
        let slots = kube_nodes
            .iter()
            .find(|k| name(k) == name(node))
            .map_or(0, |k| {
                quantity(&k["status"]["allocatable"][resource.as_str()])
            });
        // An auto-discovered class (`_nodes`) without an RDMA resource gets no `/dev/infiniband`
        // fallback, so its ranks cannot use the fabric whatever the hardware reports.
        let no_rdma = cls["_nodes"].is_array()
            && cls["rdma"]["resourceName"]
                .as_str()
                .is_none_or(str::is_empty);
        let rdma_net = status["net"]["interfaces"]
            .as_array()
            .filter(|_| !no_rdma)
            .and_then(|ifs| ifs.iter().find(|i| !array(&i["rdma"]).is_empty()))
            .map(|i| {
                i["addrs"]
                    .get(0)
                    .and_then(Value::as_str)
                    .and_then(ipv4_network)
                    .unwrap_or_default()
            });
        Self {
            name: name(node).to_string(),
            class: cls["name"].as_str().unwrap_or_default().to_string(),
            address: status["address"].as_str().unwrap_or_default().to_string(),
            usable: ready(node)
                && node["spec"]["schedulable"].as_bool().unwrap_or(true)
                && status["reservedFor"]
                    .as_str()
                    .unwrap_or_default()
                    .is_empty(),
            total,
            host,
            headroom: cls["headroomBytes"].as_u64().unwrap_or_else(|| {
                kindling::proto::default_headroom_bytes(total.unwrap_or(0), shares)
            }),
            free,
            device: inv["device"].as_str().unwrap_or_default().to_lowercase(),
            backend,
            arch: inv["deviceArch"].as_str().unwrap_or_default().to_string(),
            host_arch: inv["arch"].as_str().unwrap_or_default().to_string(),
            rdma_net,
            resource,
            slots,
            base_used: 0,
            pods: HashSet::new(),
            alloc: 0,
            fresh: 0,
        }
    }

    fn free_now(&self) -> Option<u64> {
        self.free.map(|f| f.saturating_sub(self.fresh))
    }
}

fn canonical_cpu_arch(arch: &str) -> &str {
    if arch.eq_ignore_ascii_case("arm64") {
        "aarch64"
    } else if arch.eq_ignore_ascii_case("x86-64") || arch.eq_ignore_ascii_case("amd64") {
        "x86_64"
    } else {
        arch
    }
}

/// What one model asks of a node, per rank.
struct Req {
    model: String,
    ns: String,
    budget: u64,
    ranks: usize,
    rdma: bool,
    /// Exact `KindlingNode` class; `None` accepts every class.
    node_class: Option<String>,
    matcher: Value,
    min_tesserax: Option<semver::Version>,
    engine: Option<semver::Version>,
}

impl Req {
    fn new(spec: &Value, model: &Value) -> Option<Self> {
        let budget = model["spec"]["memoryBytes"].as_u64().filter(|b| *b > 0)?;
        let ann = |k: &str| model["metadata"]["annotations"][k].as_str();
        let image = Some(model["spec"]["image"].as_str().unwrap_or_default())
            .filter(|i| !i.is_empty())
            .or(spec["engine"]["image"].as_str())
            .unwrap_or_default();
        Some(Self {
            model: name(model).to_string(),
            ns: model["metadata"]["namespace"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            budget,
            ranks: model["spec"]["ranks"].as_u64().unwrap_or(1).max(1) as usize,
            rdma: ann(REQUIRES_RDMA) == Some("true"),
            node_class: model["spec"]["placement"]["nodeClass"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(String::from),
            matcher: ann(MATCH)
                .and_then(|m| serde_json::from_str(m).ok())
                .unwrap_or(Value::Null),
            min_tesserax: ann(MIN_TESSERAX).and_then(version),
            engine: image
                .rsplit_once(':')
                .filter(|(_, tag)| !tag.contains('/'))
                .and_then(|(_, tag)| version(tag)),
        })
    }

    fn pod_key(&self, replica: usize, rank: usize) -> String {
        format!("{}/{}-{replica}-{rank}", self.ns, self.model)
    }

    /// Whether the node's class is the one the model asks for.
    fn class_ok(&self, class: &str) -> bool {
        self.node_class.as_deref().is_none_or(|c| c == class)
    }

    /// Whether the node's hardware satisfies the portal's `match`, ignoring memory in use.
    fn hardware_ok(&self, n: &Node) -> bool {
        let m = &self.matcher;
        let text = |k: &str| m[k].as_str().unwrap_or_default();
        if !text("backend").is_empty() && !text("backend").eq_ignore_ascii_case(&n.backend) {
            return false;
        }
        if !n.device.contains(&text("device_match").to_lowercase()) {
            return false;
        }
        if !text("arch_match").is_empty() {
            let opts = glob::MatchOptions {
                case_sensitive: false,
                ..Default::default()
            };
            let want = text("arch_match");
            let matches_device =
                glob::Pattern::new(want).is_ok_and(|p| p.matches_with(&n.arch, opts));
            let matches_host = n.backend == "host"
                && !n.host_arch.is_empty()
                && glob::Pattern::new(canonical_cpu_arch(want))
                    .is_ok_and(|p| p.matches_with(canonical_cpu_arch(&n.host_arch), opts));
            if !matches_device && !matches_host {
                return false;
            }
        }
        let Some(total) = n.total else { return false };
        if m["min_memory_bytes"]
            .as_u64()
            .is_some_and(|min| total < min)
            || m["max_memory_bytes"]
                .as_u64()
                .is_some_and(|max| total > max)
        {
            return false;
        }
        // A positive minimum is not met by a node that reports no host memory.
        if m["min_host_memory_bytes"]
            .as_u64()
            .is_some_and(|min| min > 0 && n.host.is_none_or(|host| host < min))
        {
            return false;
        }
        if let (Some(min), Some(have)) = (&self.min_tesserax, &self.engine)
            && have < min
        {
            return false;
        }
        !self.rdma || n.rdma_net.is_some()
    }
}

/// A replica that needs nodes. `prev_ids` are the instance ids it had, by rank.
struct Todo {
    model: usize,
    pos: usize,
    index: usize,
    prev_ids: Vec<Option<String>>,
}

/// Places every unplaced Auto replica, moves replicas off lost nodes and records the budgets
/// placed on each node in `status.allocatedBytes`. `now` is epoch seconds.
pub fn place(
    cluster: &Value,
    nodes: &mut [Value],
    models: &mut [Value],
    kube_nodes: &[Value],
    pods: &[Value],
    now: i64,
) {
    let spec = &cluster["spec"];
    let failover = spec["failoverAfterSeconds"]
        .as_i64()
        .unwrap_or(DEFAULT_FAILOVER_SECS);
    let mut infos: Vec<Node> = nodes
        .iter()
        .map(|n| Node::new(spec, n, kube_nodes))
        .collect();
    let idx: HashMap<String, usize> = infos
        .iter()
        .enumerate()
        .map(|(i, n)| (n.name.clone(), i))
        .collect();
    let lost: Vec<bool> = nodes
        .iter()
        .map(|n| {
            !n["spec"]["schedulable"].as_bool().unwrap_or(true)
                || (!ready(n) && not_ready_for(n, now) >= failover)
        })
        .collect();
    let node_lost = |n: &str| idx.get(n).is_none_or(|&i| lost[i]);

    for pod in pods {
        let phase = pod["status"]["phase"].as_str().unwrap_or_default();
        let Some(&i) = pod["spec"]["nodeName"].as_str().and_then(|n| idx.get(n)) else {
            continue;
        };
        if phase == "Succeeded" || phase == "Failed" || infos[i].resource.is_empty() {
            continue;
        }
        if pod["metadata"]["labels"][MODEL_LABEL].is_string() {
            infos[i].pods.insert(format!(
                "{}/{}",
                pod["metadata"]["namespace"].as_str().unwrap_or_default(),
                name(pod)
            ));
        } else if requested(pod, &infos[i].resource) > 0 {
            infos[i].base_used += 1;
        }
    }

    // Fix up Auto replicas: add, drop, and unplace the ones that must move.
    let mut todo = vec![];
    let mut reqs: HashMap<usize, Req> = HashMap::new();
    for (mi, model) in models.iter_mut().enumerate() {
        if model["spec"]["placement"]["mode"].as_str() != Some("Auto") {
            continue;
        }
        let Some(req) = Req::new(spec, model) else {
            continue;
        };
        // A replica on a node of another class moves, as one on a lost node does.
        let misplaced =
            |n: &str| node_lost(n) || idx.get(n).is_some_and(|&i| !req.class_ok(&infos[i].class));
        todo.extend(sync_replicas(model, mi, req.ranks, &misplaced));
        reqs.insert(mi, req);
    }

    // Charge every assigned rank, Auto and Manual, to its node.
    let mut hosts: HashSet<(usize, usize)> = HashSet::new();
    for (mi, model) in models.iter().enumerate() {
        let (model_name, ns) = (
            name(model),
            model["metadata"]["namespace"].as_str().unwrap_or_default(),
        );
        for (replica, rank, node, resident) in assignments(model) {
            let Some(&i) = idx.get(&node) else { continue };
            infos[i].alloc += model["spec"]["memoryBytes"]
                .as_u64()
                .filter(|b| *b > 0)
                .unwrap_or(resident);
            infos[i]
                .pods
                .insert(format!("{ns}/{model_name}-{replica}-{rank}"));
            hosts.insert((mi, i));
        }
    }

    todo.sort_by(|a, b| {
        let (ra, rb) = (&reqs[&a.model], &reqs[&b.model]);
        rb.budget
            .cmp(&ra.budget)
            .then_with(|| ra.model.cmp(&rb.model))
            .then(a.index.cmp(&b.index))
    });
    for t in todo {
        let req = &reqs[&t.model];
        let entry = &mut models[t.model]["status"]["replicas"][t.pos];
        let failed: Vec<String> = array(&entry["failedNodes"])
            .iter()
            .filter_map(|n| n.as_str().map(String::from))
            .collect();
        let eligible: Vec<usize> = (0..infos.len())
            .filter(|&i| {
                !failed.contains(&infos[i].name)
                    && !hosts.contains(&(t.model, i))
                    && fits(req, &infos[i], t.index)
            })
            .collect();
        match choose(req, &infos, eligible) {
            Some(chosen) => {
                let mut ranks = vec![];
                for (rank, &i) in chosen.iter().enumerate() {
                    infos[i].alloc += req.budget;
                    infos[i].fresh += req.budget;
                    infos[i].pods.insert(req.pod_key(t.index, rank));
                    hosts.insert((t.model, i));
                    let mut r = json!({"rank": rank, "node": infos[i].name});
                    if let Some(id) = t.prev_ids.get(rank).cloned().flatten() {
                        r["instanceId"] = id.into();
                    }
                    ranks.push(r);
                }
                let o = object(entry);
                for k in [
                    "reason",
                    "message",
                    "endpoint",
                    "peerPort",
                    "retryAt",
                    "healthySince",
                ] {
                    o.remove(k);
                }
                o.insert("attempts".into(), 0.into());
                o.insert("state".into(), "pending".into());
                o.insert("placedAt".into(), rfc3339(now).into());
                o.insert("ranks".into(), Value::Array(ranks));
            }
            None => unplaced(entry),
        }
    }

    for (n, info) in nodes.iter_mut().zip(&infos) {
        n["status"]["allocatedBytes"] = info.alloc.into();
    }
}

/// Reconciles `status.replicas` of an Auto model with `spec.replicas`: creates missing entries,
/// drops surplus ones and unplaces replicas that lost a node (`node_lost`, which also covers a
/// node of the wrong class), changed `ranks` or crashed on their node. Returns the replicas that
/// need nodes.
fn sync_replicas(
    model: &mut Value,
    mi: usize,
    want_ranks: usize,
    node_lost: &dyn Fn(&str) -> bool,
) -> Vec<Todo> {
    let replicas = model["spec"]["replicas"].as_u64().unwrap_or(1) as usize;
    let start_seq = model["spec"]["startSeq"].as_u64().unwrap_or(1);
    let old = array(&model["status"]["replicas"]).to_vec();
    let mut todo = vec![];
    let mut out = vec![];
    for index in 0..replicas {
        let mut e = old
            .iter()
            .find(|e| e["index"].as_u64() == Some(index as u64))
            .cloned()
            .unwrap_or_else(|| json!({"index": index, "startSeq": start_seq, "ranks": []}));
        let ranks = array(&e["ranks"]).to_vec();
        let crashed = want_ranks == 1
            && e["state"] == "failed"
            && e["reason"] == "crashed"
            && e["startSeq"].as_u64() == Some(start_seq)
            && ranks
                .first()
                .is_some_and(|r| array(&e["failedNodes"]).iter().any(|f| *f == r["node"]));
        let moves = !ranks.is_empty()
            && (ranks.len() != want_ranks
                || crashed
                || ranks
                    .iter()
                    .any(|r| r["node"].as_str().is_none_or(node_lost)));
        if moves {
            e["ranks"] = json!([]);
        }
        if moves || ranks.is_empty() {
            todo.push(Todo {
                model: mi,
                pos: out.len(),
                index,
                prev_ids: ranks
                    .iter()
                    .map(|r| r["instanceId"].as_str().map(String::from))
                    .collect(),
            });
            unplaced(&mut e);
        }
        out.push(e);
    }
    model["status"]["replicas"] = Value::Array(out);
    todo
}

/// Marks a replica that has no node: `pending/no_fit`, except a replica that failed stays failed.
fn unplaced(e: &mut Value) {
    let o = object(e);
    if o.get("state").and_then(Value::as_str) != Some("failed") {
        o.insert("state".into(), "pending".into());
        o.insert("reason".into(), "no_fit".into());
    }
    for k in [
        "message",
        "endpoint",
        "peerPort",
        "retryAt",
        "healthySince",
        "placedAt",
    ] {
        o.remove(k);
    }
    o.insert("ranks".into(), json!([]));
}

/// `(replica, rank, node, residentBytes)` for every rank of a not failed or stopped replica.
/// Without a status entry (or ranks), `Manual` replicas count their `spec.placement.nodes`.
fn assignments(model: &Value) -> Vec<(usize, usize, String, u64)> {
    let replicas = model["spec"]["replicas"].as_u64().unwrap_or(1) as usize;
    let auto = model["spec"]["placement"]["mode"].as_str() == Some("Auto");
    let mut out = vec![];
    for replica in 0..replicas {
        let entry = array(&model["status"]["replicas"])
            .iter()
            .find(|e| e["index"].as_u64() == Some(replica as u64));
        if entry.is_some_and(|e| matches!(e["state"].as_str(), Some("failed" | "stopped"))) {
            continue;
        }
        let ranks = entry.map_or(&[][..], |e| array(&e["ranks"]));
        if ranks.iter().any(|r| r["node"].is_string()) || auto {
            for r in ranks {
                if let Some(node) = r["node"].as_str() {
                    out.push((
                        replica,
                        r["rank"].as_u64().unwrap_or(0) as usize,
                        node.to_string(),
                        r["residentBytes"].as_u64().unwrap_or(0),
                    ));
                }
            }
        } else {
            for (rank, node) in array(&model["spec"]["placement"]["nodes"][replica])
                .iter()
                .enumerate()
            {
                if let Some(node) = node.as_str() {
                    out.push((replica, rank, node.to_string(), 0));
                }
            }
        }
    }
    out
}

/// Whether the node can take one rank of `req` right now (not counting hardware already known).
fn fits(req: &Req, n: &Node, replica: usize) -> bool {
    let (Some(total), Some(free)) = (n.total, n.free_now()) else {
        return false;
    };
    let need = req.budget.saturating_add(n.headroom);
    if !n.usable
        || !req.class_ok(&n.class)
        || !req.hardware_ok(n)
        || n.alloc.saturating_add(need) > total
        || need > free
    {
        return false;
    }
    if n.resource.is_empty() {
        return true;
    }
    let held = (0..req.ranks).any(|r| n.pods.contains(&req.pod_key(replica, r)));
    n.base_used + n.pods.len() as i64 + i64::from(!held) <= n.slots
}

/// Picks the nodes of one replica from the eligible ones: the freest node for a single box,
/// otherwise the first (class, RDMA network) group that has enough nodes, head first by address.
fn choose(req: &Req, infos: &[Node], mut eligible: Vec<usize>) -> Option<Vec<usize>> {
    eligible.sort_by(|&a, &b| {
        infos[b]
            .free_now()
            .cmp(&infos[a].free_now())
            .then_with(|| infos[a].name.cmp(&infos[b].name))
    });
    if req.ranks == 1 {
        return eligible.first().map(|&i| vec![i]);
    }
    let mut groups: BTreeMap<(&str, &str), Vec<usize>> = BTreeMap::new();
    for i in eligible {
        let net = infos[i]
            .rdma_net
            .as_deref()
            .filter(|_| req.rdma)
            .unwrap_or_default();
        groups.entry((&infos[i].class, net)).or_default().push(i);
    }
    let mut picked: Vec<usize> = groups.into_values().find(|g| g.len() >= req.ranks)?;
    picked.truncate(req.ranks);
    picked.sort_by_key(|&i| {
        let a = &infos[i].address;
        (
            a.parse::<std::net::Ipv4Addr>()
                .map_or(u64::MAX, |ip| u64::from(u32::from(ip))),
            a.clone(),
        )
    });
    Some(picked)
}

fn object(v: &mut Value) -> &mut Map<String, Value> {
    v.as_object_mut().expect("replica status is an object")
}

fn rfc3339(secs: i64) -> String {
    DateTime::from_timestamp(secs, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// Seconds since the node's Ready condition last changed; 0 when unknown.
fn not_ready_for(node: &Value, now: i64) -> i64 {
    array(&node["status"]["conditions"])
        .iter()
        .find(|c| c["type"] == "Ready")
        .and_then(|c| c["lastTransitionTime"].as_str())
        .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
        .map_or(0, |t| now - t.timestamp())
}

/// `10.0.0.5/24` -> `10.0.0.0/24`.
fn ipv4_network(cidr: &str) -> Option<String> {
    let (ip, prefix) = cidr.split_once('/')?;
    let (ip, prefix): (std::net::Ipv4Addr, u32) = (ip.parse().ok()?, prefix.parse().ok()?);
    let mask = u32::MAX
        .checked_shl(32u32.checked_sub(prefix)?)
        .unwrap_or(0);
    Some(format!(
        "{}/{prefix}",
        std::net::Ipv4Addr::from(u32::from(ip) & mask)
    ))
}

fn quantity(v: &Value) -> i64 {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .unwrap_or(0)
}

/// Extended-resource request of a pod: the larger of the containers' sum and any init container.
fn requested(pod: &Value, resource: &str) -> i64 {
    let one = |c: &Value| {
        let r = &c["resources"];
        quantity(if r["limits"][resource].is_null() {
            &r["requests"][resource]
        } else {
            &r["limits"][resource]
        })
    };
    let sum: i64 = array(&pod["spec"]["containers"]).iter().map(one).sum();
    let init = array(&pod["spec"]["initContainers"])
        .iter()
        .map(one)
        .max()
        .unwrap_or(0);
    sum.max(init)
}

/// Lenient semver: optional `v`, missing minor or patch, pre-release or build suffix ignored.
fn version(s: &str) -> Option<semver::Version> {
    let core = s.trim().trim_start_matches('v').split(['-', '+']).next()?;
    let mut parts: Vec<&str> = core.split('.').collect();
    if parts.len() > 3 {
        return None;
    }
    parts.resize(3, "0");
    semver::Version::parse(&parts.join(".")).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;
    const NOW: i64 = 1_800_000_000;

    fn cluster() -> Value {
        json!({"spec": {
            "failoverAfterSeconds": 120,
            "engine": {"image": "ghcr.io/kindlingai/tessera:0.7.2"},
            "nodeClasses": [{"name": "c", "gpu": {"access": "Runtime"}, "headroomBytes": 0}],
        }})
    }

    fn node(n: &str, free_gib: u64, addr: &str) -> Value {
        json!({
            "metadata": {"name": n},
            "spec": {"schedulable": true},
            "status": {
                "nodeClass": "c", "address": addr,
                "inventory": {"deviceMemoryBytes": 128 * GIB, "sharesHostMemory": false,
                              "backend": "cuda", "device": "NVIDIA GB10", "deviceArch": "sm_121"},
                "live": {"deviceFreeBytes": free_gib * GIB, "hostAvailableBytes": 1000 * GIB},
                "conditions": [{"type": "Ready", "status": "True",
                                "lastTransitionTime": rfc3339(NOW - 10_000)}],
            }
        })
    }

    fn not_ready(n: &mut Value, secs_ago: i64) {
        n["status"]["conditions"] = json!([{"type": "Ready", "status": "False",
                                            "lastTransitionTime": rfc3339(NOW - secs_ago)}]);
    }

    fn model(n: &str, gib: u64, replicas: u64) -> Value {
        json!({
            "metadata": {"name": n, "namespace": "ns"},
            "spec": {"memoryBytes": gib * GIB, "replicas": replicas, "ranks": 1, "startSeq": 1,
                     "placement": {"mode": "Auto"}},
        })
    }

    fn node_of(m: &Value, replica: usize, rank: usize) -> Option<String> {
        m["status"]["replicas"][replica]["ranks"][rank]["node"]
            .as_str()
            .map(String::from)
    }

    fn run(nodes: &mut [Value], models: &mut [Value], kube_nodes: &[Value], pods: &[Value]) {
        place(&cluster(), nodes, models, kube_nodes, pods, NOW);
    }

    #[test]
    fn largest_free_node_wins() {
        let mut nodes = vec![node("a", 64, "10.0.0.1"), node("b", 128, "10.0.0.2")];
        let mut models = vec![model("m", 40, 1)];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 40 * GIB);
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);
    }

    #[test]
    fn replicas_of_one_model_use_different_nodes() {
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];
        let mut models = vec![model("m", 40, 2)];
        run(&mut nodes, &mut models, &[], &[]);
        let placed: HashSet<_> = (0..2).filter_map(|i| node_of(&models[0], i, 0)).collect();
        assert_eq!(placed.len(), 2);
    }

    #[test]
    fn no_fit_when_budget_exceeds_free_everywhere() {
        let mut nodes = vec![node("a", 30, "10.0.0.1"), node("b", 20, "10.0.0.2")];
        let mut models = vec![model("m", 40, 1)];
        run(&mut nodes, &mut models, &[], &[]);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["state"], "pending");
        assert_eq!(r["reason"], "no_fit");
        assert_eq!(r["ranks"], json!([]));
        // a node that appears later picks the waiting replica up
        let mut nodes = vec![node("a", 30, "10.0.0.1"), node("c", 80, "10.0.0.3")];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("c"));
        assert_eq!(models[0]["status"]["replicas"][0]["state"], "pending");
        assert!(models[0]["status"]["replicas"][0]["reason"].is_null());
    }

    #[test]
    fn replica_moves_after_node_is_not_ready_for_failover_period() {
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];
        let mut models = vec![model("m", 40, 1)];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
        models[0]["status"]["replicas"][0]["ranks"][0]["instanceId"] = "abc123def456".into();
        models[0]["status"]["replicas"][0]["state"] = "running".into();
        models[0]["status"]["replicas"][0]["endpoint"] = "10.1.1.1:8080".into();

        not_ready(&mut nodes[0], 60);
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(
            node_of(&models[0], 0, 0).as_deref(),
            Some("a"),
            "still within the grace period"
        );

        not_ready(&mut nodes[0], 120);
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["state"], "pending");
        assert!(r["endpoint"].is_null());
        assert_eq!(r["ranks"][0]["instanceId"], "abc123def456");
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 40 * GIB);
    }

    #[test]
    fn replica_on_vanished_or_unschedulable_node_moves() {
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];
        let mut models = vec![model("m", 40, 2)];
        run(&mut nodes, &mut models, &[], &[]);
        nodes[0]["spec"]["schedulable"] = false.into();
        run(&mut nodes, &mut models, &[], &[]);
        // replica on a is unplaced; b already hosts the other replica of the same model
        assert_eq!(node_of(&models[0], 0, 0), None);
        let b = nodes.pop().unwrap();
        run(&mut [b], &mut models, &[], &[]);
        assert_eq!(models[0]["status"]["replicas"][0]["reason"], "no_fit");
    }

    #[test]
    fn same_pass_placements_consume_gpu_slots() {
        let mut cluster = cluster();
        cluster["spec"]["nodeClasses"][0]["gpu"] =
            json!({"access": "Resource", "resourceName": "nvidia.com/gpu"});
        let kube = vec![
            json!({"metadata": {"name": "a"}, "status": {"allocatable": {"nvidia.com/gpu": "2"}}}),
        ];
        let other = json!({
            "metadata": {"name": "other", "namespace": "x"},
            "spec": {"nodeName": "a", "containers": [{"resources": {"limits": {"nvidia.com/gpu": "1"}}}]},
            "status": {"phase": "Running"}
        });
        let done = json!({
            "metadata": {"name": "done", "namespace": "x"},
            "spec": {"nodeName": "a", "containers": [{"resources": {"limits": {"nvidia.com/gpu": "1"}}}]},
            "status": {"phase": "Succeeded"}
        });
        let mut nodes = vec![node("a", 100, "10.0.0.1")];
        // two models of one replica each: only one slot is left after the running pod
        let mut models = vec![model("m1", 10, 1), model("m2", 10, 1)];
        place(
            &cluster,
            &mut nodes,
            &mut models,
            &kube,
            &[other.clone(), done.clone()],
            NOW,
        );
        let placed = models.iter().filter(|m| node_of(m, 0, 0).is_some()).count();
        assert_eq!(placed, 1);
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 10 * GIB);
        // next pass: the placed replica's pod now exists and must not be counted twice
        let pod = json!({
            "metadata": {"name": "m1-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "m1"}},
            "spec": {"nodeName": "a", "containers": [{"resources": {"limits": {"nvidia.com/gpu": "1"}}}]},
            "status": {"phase": "Running"}
        });
        let kube3 = vec![
            json!({"metadata": {"name": "a"}, "status": {"allocatable": {"nvidia.com/gpu": "3"}}}),
        ];
        place(
            &cluster,
            &mut nodes,
            &mut models,
            &kube3,
            &[other, pod],
            NOW,
        );
        assert_eq!(
            models.iter().filter(|m| node_of(m, 0, 0).is_some()).count(),
            2
        );
    }

    #[test]
    fn same_pass_placements_consume_live_free_memory() {
        let mut nodes = vec![node("a", 50, "10.0.0.1")];
        let mut models = vec![model("m1", 30, 1), model("m2", 30, 1)];
        // total is 128 GiB so the allocated check passes; only live free memory stops the second
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(
            models.iter().filter(|m| node_of(m, 0, 0).is_some()).count(),
            1
        );
    }

    #[test]
    fn manual_models_and_failed_replicas_are_accounted_by_state() {
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];
        let mut manual = model("pinned", 70, 1);
        manual["spec"]["placement"] = json!({"mode": "Manual", "nodes": [["a"]]});
        let mut models = vec![manual, model("m", 80, 1)];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 70 * GIB);
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("b"));
        assert!(models[0]["status"].is_null(), "manual status untouched");
        models[0]["status"] = json!({"replicas": [{"index": 0, "state": "failed", "ranks": [{"rank": 0, "node": "a"}]}]});
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);
    }

    #[test]
    fn crashed_single_box_replica_moves_off_failed_node() {
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];
        let mut models = vec![model("m", 40, 1)];
        run(&mut nodes, &mut models, &[], &[]);
        let r = &mut models[0]["status"]["replicas"][0];
        r["state"] = "failed".into();
        r["reason"] = "crashed".into();
        r["failedNodes"] = json!(["a"]);
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
        assert_eq!(models[0]["status"]["replicas"][0]["state"], "pending");
        assert_eq!(
            models[0]["status"]["replicas"][0]["failedNodes"],
            json!(["a"])
        );

        // with nowhere else to go the replica stays failed and keeps being retried
        let r = &mut models[0]["status"]["replicas"][0];
        r["state"] = "failed".into();
        r["reason"] = "crashed".into();
        r["failedNodes"] = json!(["a", "b"]);
        run(&mut nodes, &mut models, &[], &[]);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(
            (r["state"].as_str(), r["reason"].as_str()),
            (Some("failed"), Some("crashed"))
        );
        assert_eq!(r["ranks"], json!([]));
    }

    #[test]
    fn healthy_replicas_stay_put_and_surplus_entries_are_dropped() {
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];
        let mut models = vec![model("m", 40, 2)];
        run(&mut nodes, &mut models, &[], &[]);
        models[0]["status"]["replicas"][0]["state"] = "running".into();
        let before = models[0]["status"].clone();
        nodes[1]["status"]["live"]["deviceFreeBytes"] = (200 * GIB).into();
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(models[0]["status"], before);
        models[0]["spec"]["replicas"] = 1.into();
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(models[0]["status"]["replicas"].as_array().unwrap().len(), 1);
        assert_eq!(
            nodes
                .iter()
                .map(|n| n["status"]["allocatedBytes"].as_u64().unwrap())
                .sum::<u64>(),
            40 * GIB
        );
    }

    #[test]
    fn multi_box_replica_takes_one_rdma_network_head_first() {
        let mut nodes = vec![
            node("a", 100, "10.0.0.9"),
            node("b", 100, "10.0.0.2"),
            node("c", 100, "10.0.0.3"),
            node("d", 100, "10.0.0.4"),
        ];
        let net = |cidr: &str| json!({"interfaces": [{"name": "e", "addrs": [cidr], "rdma": ["mlx5_0"]}]});
        nodes[0]["status"]["net"] = net("192.168.1.9/24");
        nodes[1]["status"]["net"] = net("192.168.2.2/24");
        nodes[2]["status"]["net"] = net("192.168.2.3/24");
        nodes[3]["status"]["net"] = json!({"interfaces": []});
        let mut m = model("m", 40, 1);
        m["spec"]["ranks"] = 2.into();
        m["metadata"]["annotations"] = json!({REQUIRES_RDMA: "true"});
        let mut models = vec![m];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
        assert_eq!(node_of(&models[0], 0, 1).as_deref(), Some("c"));
    }

    fn rdma_pair() -> (Vec<Value>, Vec<Value>) {
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 100, "10.0.0.2")];
        for n in &mut nodes {
            n["status"]["net"] = json!({"interfaces": [{"name": "e", "addrs": ["192.168.1.1/24"], "rdma": ["mlx5_0"]}]});
        }
        let mut m = model("m", 40, 1);
        m["spec"]["ranks"] = 2.into();
        m["metadata"]["annotations"] = json!({REQUIRES_RDMA: "true"});
        (nodes, vec![m])
    }

    #[test]
    fn auto_class_without_an_rdma_resource_never_offers_rdma() {
        let placed = |class: Value| {
            let mut cluster = cluster();
            cluster["spec"]["nodeClasses"] = json!([class]);
            let (mut nodes, mut models) = rdma_pair();
            place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
            node_of(&models[0], 0, 1)
        };
        let base = json!({"name": "c", "gpu": {"access": "Runtime"}, "headroomBytes": 0});
        let with = |extra: Value| {
            let mut c = base.clone();
            c.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            c
        };
        assert_eq!(placed(with(json!({"_nodes": ["a", "b"]}))), None);
        assert_eq!(
            placed(with(
                json!({"_nodes": ["a", "b"], "rdma": {"resourceName": ""}})
            )),
            None
        );
        assert!(
            placed(with(
                json!({"_nodes": ["a", "b"], "rdma": {"resourceName": "rdma/x"}})
            ))
            .is_some()
        );
        // manual classes keep the privileged `/dev/infiniband` path
        assert!(placed(base.clone()).is_some());
    }

    #[test]
    fn multi_rank_replica_moves_as_a_unit_when_one_node_is_revoked() {
        let all = |names: &[&str]| -> Vec<Value> {
            names
                .iter()
                .zip(["10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"])
                .map(|(n, ip)| node(n, 100, ip))
                .collect()
        };
        let mut m = model("m", 40, 1);
        m["spec"]["ranks"] = 2.into();
        let mut models = vec![m];
        let mut nodes = all(&["a", "b", "c"]);
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
        assert_eq!(node_of(&models[0], 0, 1).as_deref(), Some("b"));
        let r = &mut models[0]["status"]["replicas"][0];
        r["state"] = "running".into();
        r["endpoint"] = "10.1.1.1:8080".into();
        r["ranks"][0]["instanceId"] = "id0".into();
        r["ranks"][1]["instanceId"] = "id1".into();

        // b is revoked (no longer joined): both ranks move, instance ids follow their rank
        let mut nodes = all(&["a", "c"]);
        run(&mut nodes, &mut models, &[], &[]);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["state"], "pending");
        assert!(r["endpoint"].is_null());
        assert_eq!(r["ranks"].as_array().unwrap().len(), 2);
        assert_eq!(
            (
                r["ranks"][0]["instanceId"].as_str(),
                r["ranks"][1]["instanceId"].as_str()
            ),
            (Some("id0"), Some("id1"))
        );
        let placed: HashSet<_> = (0..2).filter_map(|k| node_of(&models[0], 0, k)).collect();
        assert_eq!(placed, HashSet::from(["a".to_string(), "c".to_string()]));

        // too few nodes left: the replica waits with no ranks and nothing stays allocated
        let mut nodes = all(&["a"]);
        run(&mut nodes, &mut models, &[], &[]);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(
            (r["state"].as_str(), r["reason"].as_str()),
            (Some("pending"), Some("no_fit"))
        );
        assert_eq!(r["ranks"], json!([]));
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);

        // consent comes back: the replica is placed again
        let mut nodes = all(&["a", "b"]);
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 1).as_deref(), Some("b"));
    }

    #[test]
    fn cordoned_nodes_take_no_new_replicas() {
        let mut nodes = vec![node("a", 120, "10.0.0.1"), node("b", 60, "10.0.0.2")];
        nodes[0]["spec"]["schedulable"] = false.into();
        let mut models = vec![model("m", 40, 2)];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
        assert_eq!(models[0]["status"]["replicas"][1]["reason"], "no_fit");
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);
    }

    #[test]
    fn match_annotations_filter_nodes() {
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];
        nodes[0]["status"]["inventory"]["backend"] = "rocm".into();
        let mut m = model("m", 40, 1);
        m["metadata"]["annotations"] = json!({
            MATCH: r#"{"backend":"cuda","device_match":"gb10","arch_match":"SM_12*","min_memory_bytes":null,"max_memory_bytes":null}"#,
            MIN_TESSERAX: "0.7.0",
        });
        let mut models = vec![m];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
        models[0]["metadata"]["annotations"][MIN_TESSERAX] = "0.8".into();
        models[0]["status"] = Value::Null;
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0), None);
    }

    #[test]
    fn node_class_limits_new_and_existing_assignments() {
        let mut cluster = cluster();
        cluster["spec"]["nodeClasses"] = json!([
            {"name": "c", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
            {"name": "d", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
        ]);
        let mut nodes = vec![node("a", 120, "10.0.0.1"), node("b", 60, "10.0.0.2")];
        nodes[1]["status"]["nodeClass"] = json!("d");
        let mut m = model("m", 40, 1);
        m["spec"]["placement"]["nodeClass"] = json!("d");
        let mut models = vec![m];
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(
            node_of(&models[0], 0, 0).as_deref(),
            Some("b"),
            "a is freer but class c"
        );

        // The class changes on a running deployment: the replica leaves its node of the old class.
        models[0]["status"]["replicas"][0]["ranks"][0]["instanceId"] = "abc123def456".into();
        models[0]["status"]["replicas"][0]["state"] = "running".into();
        models[0]["spec"]["placement"]["nodeClass"] = json!("c");
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 0);

        // Nothing else of that class: pending without a fit, not placed on the other class.
        models[0]["spec"]["placement"]["nodeClass"] = json!("e");
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0), None);
        assert_eq!(models[0]["status"]["replicas"][0]["reason"], "no_fit");

        // No class asked: replicas stay where they are, whatever the node's class.
        models[0]["spec"]["placement"] = json!({"mode": "Auto"});
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        let first = node_of(&models[0], 0, 0);
        assert!(first.is_some());
        models[0]["spec"]["placement"]["nodeClass"] = json!("");
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0), first);
    }

    #[test]
    fn min_host_memory_needs_a_reported_host_total() {
        let mut nodes = vec![
            node("zero", 100, "10.0.0.1"),
            node("absent", 100, "10.0.0.2"),
            node("small", 100, "10.0.0.3"),
            node("big", 90, "10.0.0.4"),
        ];
        nodes[0]["status"]["inventory"]["hostMemoryBytes"] = json!(0);
        nodes[2]["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        nodes[3]["status"]["inventory"]["hostMemoryBytes"] = json!(128 * GIB);
        let placed = |min: Value, nodes: &mut Vec<Value>| {
            let mut m = model("m", 40, 1);
            m["metadata"]["annotations"] =
                json!({MATCH: json!({"min_host_memory_bytes": min}).to_string()});
            let mut models = vec![m];
            run(nodes, &mut models, &[], &[]);
            node_of(&models[0], 0, 0)
        };
        assert_eq!(placed(json!(100 * GIB), &mut nodes).as_deref(), Some("big"));
        assert_eq!(placed(json!(128 * GIB + 1), &mut nodes), None);
        // Null and zero add no constraint: nodes without a host total stay eligible.
        for min in [json!(null), json!(0)] {
            let mut bare = vec![nodes[0].clone(), nodes[1].clone()];
            assert!(placed(min, &mut bare).is_some());
        }
    }

    #[test]
    fn cpu_host_node_places_detect_using_host_memory_when_device_free_absent() {
        let cluster = json!({"spec": {
            "engine": {"image": "ghcr.io/kindlingai/tessera:0.7.4"},
            "nodeClasses": [
                {"name": "gpu", "gpu": {"access": "Resource", "resourceName": "nvidia.com/gpu"}},
                {"name": "cpu", "gpu": {"access": "None", "resourceName": "nvidia.com/gpu"}}
            ]
        }});
        // CPU node without deviceMemoryBytes/deviceFreeBytes falls back to host RAM.
        let mut cpu_fallback = json!({
            "metadata": {"name": "cpu-a"},
            "spec": {"schedulable": true},
            "status": {
                "nodeClass": "cpu",
                "address": "10.0.0.10",
                "conditions": [{"type": "Ready", "status": "True"}],
                "inventory": {
                    "backend": "host",
                    "device": "CPU",
                    "deviceArch": "cpu",
                    "sharesHostMemory": false,
                    "deviceMemoryBytes": 0,
                    "hostMemoryBytes": 32 * GIB,
                },
                "live": {
                    "hostAvailableBytes": 16 * GIB,
                },
            }
        });
        // CPU node with canonical Tessera host telemetry.
        let cpu_canonical = json!({
            "metadata": {"name": "cpu-b"},
            "spec": {"schedulable": true},
            "status": {
                "nodeClass": "cpu",
                "address": "10.0.0.11",
                "conditions": [{"type": "Ready", "status": "True"}],
                "inventory": {
                    "backend": "host",
                    "device": "CPU",
                    "deviceArch": "cpu",
                    "sharesHostMemory": true,
                    "deviceMemoryBytes": 64 * GIB,
                    "hostMemoryBytes": 64 * GIB,
                },
                "live": {
                    "deviceFreeBytes": 40 * GIB,
                    "hostAvailableBytes": 40 * GIB,
                },
            }
        });
        let gpu_node = node("gpu-a", 100, "10.0.0.1");

        let mut m = model("yolo26m", 2, 2);
        m["spec"]["workload"] = json!("detect");
        m["metadata"]["annotations"] = json!({
            MATCH: r#"{"backend":"host","device_match":"","arch_match":"cpu"}"#,
            MIN_TESSERAX: "0.7.4",
        });

        let mut nodes = vec![gpu_node, cpu_fallback.clone(), cpu_canonical];
        let mut models = vec![m];
        place(&cluster, &mut nodes, &mut models, &[], &[], 1_000);
        // Both replicas land on the two CPU nodes (freest first: cpu-b, then cpu-a), never gpu-a.
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("cpu-b"));
        assert_eq!(node_of(&models[0], 1, 0).as_deref(), Some("cpu-a"));

        // Verify headroom (2 GiB default for host) prevents over-commit on cpu-a.
        cpu_fallback["status"]["live"]["hostAvailableBytes"] = json!(3 * GIB);
        let mut tight = model("yolo-big", 2, 1);
        tight["metadata"]["annotations"] = json!({MATCH: r#"{"backend":"host"}"#});
        let mut single = vec![cpu_fallback];
        let mut ms = vec![tight];
        place(&cluster, &mut single, &mut ms, &[], &[], 1_000);
        assert_eq!(node_of(&ms[0], 0, 0), None);
    }

    #[test]
    fn cpu_host_arch_match_scopes_x86_64_and_arm64_without_matching_gpu() {
        let cluster = json!({"spec": {
            "engine": {"image": "ghcr.io/kindlingai/tessera:0.8.0"},
            "nodeClasses": [
                {"name": "cpu", "gpu": {"access": "None"}},
                {"name": "spark", "gpu": {"access": "Runtime"}}
            ],
        }});
        let cpu_node = |n: &str, arch: &str, addr: &str| {
            json!({
                "metadata": {"name": n},
                "spec": {"schedulable": true},
                "status": {
                    "nodeClass": "cpu",
                    "address": addr,
                    "conditions": [{"type": "Ready", "status": "True"}],
                    "inventory": {
                        "backend": "host",
                        "arch": arch,
                        "device": "CPU",
                        "deviceArch": "cpu",
                        "sharesHostMemory": true,
                        "deviceMemoryBytes": 32 * GIB,
                        "hostMemoryBytes": 32 * GIB,
                    },
                    "live": {
                        "deviceFreeBytes": 24 * GIB,
                        "hostAvailableBytes": 24 * GIB,
                    },
                }
            })
        };
        let mut gpu = node("gpu-arm", 100, "10.0.0.1");
        gpu["status"]["inventory"]["arch"] = json!("aarch64");
        let x86 = cpu_node("cpu-x86", "x86_64", "10.0.0.2");
        let arm = cpu_node("cpu-arm", "aarch64", "10.0.0.3");

        let mut m_x86 = model("yolo-x86", 2, 1);
        m_x86["metadata"]["annotations"] =
            json!({MATCH: r#"{"backend":"host","arch_match":"x86_64"}"#});
        let mut m_arm = model("yolo-arm", 2, 1);
        m_arm["metadata"]["annotations"] =
            json!({MATCH: r#"{"backend":"host","arch_match":"arm64"}"#});
        let mut m_arm_canon = model("yolo-aarch64", 2, 1);
        m_arm_canon["metadata"]["annotations"] =
            json!({MATCH: r#"{"backend":"host","arch_match":"aarch64"}"#});
        let mut m_gpu_wrong_arch = model("gpu-bad-arch", 2, 1);
        m_gpu_wrong_arch["metadata"]["annotations"] =
            json!({MATCH: r#"{"backend":"cuda","arch_match":"aarch64"}"#});

        let mut nodes = vec![gpu, x86, arm];
        let mut models = vec![m_x86, m_arm, m_arm_canon, m_gpu_wrong_arch];
        place(&cluster, &mut nodes, &mut models, &[], &[], 1_000);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("cpu-x86"));
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("cpu-arm"));
        assert_eq!(node_of(&models[2], 0, 0).as_deref(), Some("cpu-arm"));
        assert_eq!(
            node_of(&models[3], 0, 0),
            None,
            "GPU nodes must not fall back to host ISA arch"
        );
    }
}
