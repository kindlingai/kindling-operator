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
/// Minimum age of a replica's placement before rebalancing may relocate it.
const REBALANCE_COOLDOWN_SECS: i64 = 60;

#[derive(Clone)]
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
        self.hardware_mismatch(n).is_none()
    }

    fn hardware_mismatch(&self, n: &Node) -> Option<String> {
        let m = &self.matcher;
        let text = |k: &str| m[k].as_str().unwrap_or_default();
        if !text("backend").is_empty() && !text("backend").eq_ignore_ascii_case(&n.backend) {
            return Some(format!("backend {} (need {})", n.backend, text("backend")));
        }
        if !n.device.contains(&text("device_match").to_lowercase()) {
            return Some(format!("device mismatch (need {})", text("device_match")));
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
                return Some(format!("arch mismatch (need {want})"));
            }
        }
        let Some(total) = n.total else {
            return Some("memory unknown".into());
        };
        if let Some(min) = m["min_memory_bytes"].as_u64()
            && total < min
        {
            return Some(format!("{} total < {} min", fmt_gib(total), fmt_gib(min)));
        }
        if let Some(max) = m["max_memory_bytes"].as_u64()
            && total > max
        {
            return Some(format!("{} total > {} max", fmt_gib(total), fmt_gib(max)));
        }
        // A positive minimum is not met by a node that reports no host memory.
        if let Some(min) = m["min_host_memory_bytes"].as_u64()
            && min > 0
            && n.host.is_none_or(|host| host < min)
        {
            return Some(format!("host memory < {}", fmt_gib(min)));
        }
        if let (Some(min), Some(have)) = (&self.min_tesserax, &self.engine)
            && have < min
        {
            return Some(format!("engine {have} < required {min}"));
        }
        if self.rdma && n.rdma_net.is_none() {
            return Some("no RDMA".into());
        }
        None
    }
}

/// `(model_idx, node_idx) -> replica indices` currently assigned to that node (serving or successor).
type Hosts = HashMap<(usize, usize), HashSet<usize>>;

fn add_host(hosts: &mut Hosts, model: usize, node: usize, replica: usize) {
    hosts.entry((model, node)).or_default().insert(replica);
}

fn remove_host(hosts: &mut Hosts, model: usize, node: usize, replica: usize) {
    if let Some(set) = hosts.get_mut(&(model, node)) {
        set.remove(&replica);
        if set.is_empty() {
            hosts.remove(&(model, node));
        }
    }
}

fn hosts_other(hosts: &Hosts, model: usize, node: usize, own_replica: Option<usize>) -> bool {
    hosts
        .get(&(model, node))
        .is_some_and(|set| match own_replica {
            Some(r) => set.iter().any(|&x| x != r),
            None => !set.is_empty(),
        })
}

/// A replica that needs nodes. `prev_ids` are the instance ids it had, by rank.
struct Todo {
    model: usize,
    pos: usize,
    index: usize,
    prev_ids: Vec<Option<String>>,
    /// `true` when placing `status.replicas[pos].next.ranks` instead of `ranks`.
    successor: bool,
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
    let dead: Vec<bool> = nodes
        .iter()
        .map(|n| !ready(n) && not_ready_for(n, now) >= failover)
        .collect();
    let unschedulable: Vec<bool> = nodes
        .iter()
        .map(|n| !n["spec"]["schedulable"].as_bool().unwrap_or(true))
        .collect();
    let hard_lost = |n: &str| idx.get(n).is_none_or(|&i| dead[i]);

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

    // Fix up Auto replicas: add, drop, and unplace (or open HA successors for) the ones that must move.
    let mut todo = vec![];
    let mut reqs: HashMap<usize, Req> = HashMap::new();
    for (mi, model) in models.iter_mut().enumerate() {
        if model["spec"]["placement"]["mode"].as_str() != Some("Auto") {
            continue;
        }
        let Some(req) = Req::new(spec, model) else {
            continue;
        };
        let ha = crate::maintenance::ha_eligible(cluster, model);
        // Cordoned or wrong-class nodes move; with HA, open `next` until the node is hard lost.
        let soft_move = |n: &str| {
            idx.get(n)
                .is_some_and(|&i| unschedulable[i] || !req.class_ok(&infos[i].class))
        };
        todo.extend(sync_replicas(
            model, mi, req.ranks, ha, &hard_lost, &soft_move, now,
        ));
        reqs.insert(mi, req);
    }

    // Charge every assigned rank (including in-flight HA successors), Auto and Manual, to its node.
    let mut hosts: Hosts = HashMap::new();
    for (mi, model) in models.iter().enumerate() {
        let ns = model["metadata"]["namespace"].as_str().unwrap_or_default();
        for (replica, _rank, node, resident, pod_name) in assignments(model) {
            let Some(&i) = idx.get(&node) else { continue };
            infos[i].alloc += model["spec"]["memoryBytes"]
                .as_u64()
                .filter(|b| *b > 0)
                .unwrap_or(resident);
            infos[i].pods.insert(format!("{ns}/{pod_name}"));
            add_host(&mut hosts, mi, i, replica);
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
        if t.successor {
            let cur_node = entry["ranks"][0]["node"]
                .as_str()
                .and_then(|n| idx.get(n).copied());
            let allow_current = !matches!(
                entry["next"]["reason"].as_str(),
                Some("move" | "rebalancing")
            );
            let own = allow_current.then_some(t.index);
            let eligible: Vec<usize> = (0..infos.len())
                .filter(|&i| {
                    !failed.contains(&infos[i].name)
                        && !hosts_other(&hosts, t.model, i, own)
                        && (allow_current || cur_node != Some(i))
                        && fits(req, &infos[i], t.index, true)
                })
                .collect();
            let chosen = if allow_current && cur_node.is_some_and(|c| eligible.contains(&c)) {
                cur_node.map(|c| vec![c])
            } else {
                choose(req, &infos, eligible.clone())
            };
            match chosen {
                Some(chosen) => {
                    assign_successor(entry, req, &t, chosen[0], &mut infos, &mut hosts);
                }
                None => {
                    // No rebalancing on behalf of a successor: keep serving the old pod.
                    let msg = explain_no_fit(
                        req, t.model, t.index, true, own, &failed, &eligible, &infos, &hosts,
                    );
                    let next = object(&mut entry["next"]);
                    next.insert("state".into(), "pending".into());
                    next.insert("ranks".into(), json!([]));
                    next.insert("message".into(), msg.into());
                }
            }
            continue;
        }
        let eligible: Vec<usize> = (0..infos.len())
            .filter(|&i| {
                !failed.contains(&infos[i].name)
                    && !hosts_other(&hosts, t.model, i, None)
                    && fits(req, &infos[i], t.index, false)
            })
            .collect();
        match choose(req, &infos, eligible.clone()) {
            Some(chosen) => {
                assign_replica(entry, req, &t, &chosen, &mut infos, &mut hosts, now);
            }
            None => {
                if let Some(outcome) = try_rebalance(
                    cluster, &t, req, &failed, &eligible, &reqs, models, &mut infos, &mut hosts,
                    now,
                ) {
                    let entry = &mut models[t.model]["status"]["replicas"][t.pos];
                    match outcome {
                        RebalanceOutcome::Placed(chosen) => {
                            assign_replica(entry, req, &t, &chosen, &mut infos, &mut hosts, now);
                        }
                        RebalanceOutcome::Waiting(msg) => {
                            unplaced_with(entry, "rebalancing", Some(msg));
                        }
                    }
                } else {
                    let msg = explain_no_fit(
                        req, t.model, t.index, false, None, &failed, &eligible, &infos, &hosts,
                    );
                    let entry = &mut models[t.model]["status"]["replicas"][t.pos];
                    unplaced_with(entry, "no_fit", Some(msg));
                }
            }
        }
    }

    for (n, info) in nodes.iter_mut().zip(&infos) {
        n["status"]["allocatedBytes"] = info.alloc.into();
    }
}

fn assign_replica(
    entry: &mut Value,
    req: &Req,
    t: &Todo,
    chosen: &[usize],
    infos: &mut [Node],
    hosts: &mut Hosts,
    now: i64,
) {
    let mut ranks = vec![];
    for (rank, &i) in chosen.iter().enumerate() {
        infos[i].alloc += req.budget;
        infos[i].fresh += req.budget;
        infos[i].pods.insert(req.pod_key(t.index, rank));
        add_host(hosts, t.model, i, t.index);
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
        "next",
    ] {
        o.remove(k);
    }
    o.insert("attempts".into(), 0.into());
    o.insert("state".into(), "pending".into());
    o.insert("placedAt".into(), rfc3339(now).into());
    o.insert("ranks".into(), Value::Array(ranks));
}

fn assign_successor(
    entry: &mut Value,
    req: &Req,
    t: &Todo,
    node_i: usize,
    infos: &mut [Node],
    hosts: &mut Hosts,
) {
    let cur_pod = entry["ranks"][0]["pod"].as_str();
    let succ_pod = crate::model_pod::alternate_pod_name(&req.model, t.index as u32, 0, cur_pod);
    infos[node_i].alloc += req.budget;
    infos[node_i].fresh += req.budget;
    infos[node_i]
        .pods
        .insert(format!("{}/{}", req.ns, succ_pod));
    add_host(hosts, t.model, node_i, t.index);
    let next = object(&mut entry["next"]);
    next.remove("message");
    next.insert("state".into(), "pending".into());
    next.insert(
        "ranks".into(),
        json!([{"rank": 0, "node": infos[node_i].name, "pod": succ_pod}]),
    );
}

/// Reconciles `status.replicas` of an Auto model with `spec.replicas`: creates missing entries,
/// drops surplus ones and unplaces replicas that lost a node (`hard_lost`), changed `ranks` or
/// crashed on their node. For a cordoned or wrong-class node that is not hard lost (`soft_move`),
/// opens `next` on an HA-eligible running replica instead of unplacing it. Returns the replicas
/// (and unplaced successors) that need nodes.
#[allow(clippy::too_many_arguments)]
fn sync_replicas(
    model: &mut Value,
    mi: usize,
    want_ranks: usize,
    ha: bool,
    hard_lost: &dyn Fn(&str) -> bool,
    soft_move: &dyn Fn(&str) -> bool,
    now: i64,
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
        if !ha {
            object(&mut e).remove("next");
        }
        let ranks = array(&e["ranks"]).to_vec();
        let crashed = want_ranks == 1
            && e["state"] == "failed"
            && e["reason"] == "crashed"
            && e["startSeq"].as_u64() == Some(start_seq)
            && ranks
                .first()
                .is_some_and(|r| array(&e["failedNodes"]).iter().any(|f| *f == r["node"]));
        let rank_count_changed = !ranks.is_empty() && ranks.len() != want_ranks;
        let any_hard_lost = !ranks.is_empty()
            && ranks
                .iter()
                .any(|r| r["node"].as_str().is_none_or(hard_lost));
        let any_soft_move = !ranks.is_empty()
            && ranks
                .iter()
                .any(|r| r["node"].as_str().is_some_and(soft_move));
        let ha_serving = ha && want_ranks == 1 && e["state"] == "running" && ranks.len() == 1;

        // If the old node died past failover while a healthy successor is already placed, adopt it.
        if ha
            && want_ranks == 1
            && !rank_count_changed
            && !crashed
            && any_hard_lost
            && e["next"].is_object()
            && e["next"]["ranks"][0]["node"]
                .as_str()
                .is_some_and(|n| !hard_lost(n) && !soft_move(n))
        {
            let prev_id = ranks[0]["instanceId"].as_str().map(String::from);
            let mut promoted = e["next"]["ranks"][0].clone();
            if let Some(id) = prev_id {
                promoted["instanceId"] = id.into();
            }
            let next_seq = e["next"]["startSeq"].as_u64().unwrap_or(start_seq);
            let next_state = e["next"]["state"].as_str().unwrap_or("pending").to_string();
            let o = object(&mut e);
            for k in [
                "reason",
                "message",
                "endpoint",
                "peerPort",
                "retryAt",
                "healthySince",
                "next",
            ] {
                o.remove(k);
            }
            o.insert("startSeq".into(), next_seq.into());
            o.insert("state".into(), next_state.into());
            o.insert("placedAt".into(), rfc3339(now).into());
            o.insert("ranks".into(), json!([promoted]));
            out.push(e);
            continue;
        }

        let ha_move =
            any_soft_move && !rank_count_changed && !crashed && !any_hard_lost && ha_serving;

        if ha_move {
            if !e["next"].is_object() {
                if e["startSeq"].as_u64() != Some(start_seq) {
                    object(&mut e).remove("failedNodes");
                }
                e["next"] = json!({
                    "reason": "move",
                    "startSeq": start_seq,
                    "ranks": [],
                    "state": "pending",
                });
            }
        } else {
            let moves = rank_count_changed || crashed || any_hard_lost || any_soft_move;
            if moves {
                e["ranks"] = json!([]);
                object(&mut e).remove("next");
            }
            if moves || ranks.is_empty() {
                object(&mut e).remove("next");
                todo.push(Todo {
                    model: mi,
                    pos: out.len(),
                    index,
                    prev_ids: ranks
                        .iter()
                        .map(|r| r["instanceId"].as_str().map(String::from))
                        .collect(),
                    successor: false,
                });
                unplaced(&mut e);
                out.push(e);
                continue;
            }
        }

        // Cancel a `move` rollout once the node is schedulable and of the right class again.
        if ha && !any_soft_move && e["next"].is_object() && e["next"]["reason"] == "move" {
            let o = object(&mut e);
            o.remove("next");
            o.remove("updating");
        }

        if ha && e["next"].is_object() {
            let next_ranks = array(&e["next"]["ranks"]).to_vec();
            if !next_ranks.is_empty()
                && e["next"]["state"] != "running"
                && next_ranks[0]["node"]
                    .as_str()
                    .is_none_or(|n| hard_lost(n) || soft_move(n))
            {
                if let Some(node) = next_ranks[0]["node"].as_str().filter(|s| !s.is_empty()) {
                    let mut failed: Vec<String> = array(&e["failedNodes"])
                        .iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect();
                    if !failed.iter().any(|f| f == node) {
                        failed.push(node.to_string());
                    }
                    e["failedNodes"] = json!(failed);
                }
                let next = object(&mut e["next"]);
                next.insert("ranks".into(), json!([]));
                next.insert("state".into(), "pending".into());
                next.remove("message");
            }
            if array(&e["next"]["ranks"]).is_empty() {
                todo.push(Todo {
                    model: mi,
                    pos: out.len(),
                    index,
                    prev_ids: vec![],
                    successor: true,
                });
            }
        }
        out.push(e);
    }
    model["status"]["replicas"] = Value::Array(out);
    todo
}

/// Marks a replica that has no node: `pending/no_fit`, except a replica that failed stays failed.
fn unplaced(e: &mut Value) {
    unplaced_with(e, "no_fit", None);
}

fn unplaced_with(e: &mut Value, reason: &str, message: Option<String>) {
    let o = object(e);
    if o.get("state").and_then(Value::as_str) != Some("failed") {
        o.insert("state".into(), "pending".into());
        o.insert("reason".into(), reason.into());
        match message {
            Some(m) if !m.is_empty() => {
                o.insert("message".into(), m.into());
            }
            _ => {
                o.remove("message");
            }
        }
    } else {
        o.remove("message");
    }
    for k in [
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

/// `(replica, rank, node, residentBytes, podName)` for every rank of a not failed or stopped
/// replica, including in-flight HA successors. Without a status entry (or ranks), `Manual`
/// replicas count their `spec.placement.nodes`.
fn assignments(model: &Value) -> Vec<(usize, usize, String, u64, String)> {
    let model_name = name(model);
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
                    let rank = r["rank"].as_u64().unwrap_or(0) as usize;
                    let pod = r["pod"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                        .unwrap_or_else(|| {
                            crate::model_pod::pod_name(model_name, replica as u32, rank as u32)
                        });
                    out.push((
                        replica,
                        rank,
                        node.to_string(),
                        r["residentBytes"].as_u64().unwrap_or(0),
                        pod,
                    ));
                }
            }
            if let Some(e) = entry
                && e["next"].is_object()
            {
                let cur_pod = ranks.first().and_then(|r| r["pod"].as_str());
                for r in array(&e["next"]["ranks"]) {
                    if let Some(node) = r["node"].as_str() {
                        let rank = r["rank"].as_u64().unwrap_or(0) as usize;
                        let pod = r["pod"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .map(String::from)
                            .unwrap_or_else(|| {
                                crate::model_pod::alternate_pod_name(
                                    model_name,
                                    replica as u32,
                                    rank as u32,
                                    cur_pod,
                                )
                            });
                        out.push((
                            replica,
                            rank,
                            node.to_string(),
                            r["residentBytes"].as_u64().unwrap_or(0),
                            pod,
                        ));
                    }
                }
            }
            if let Some(e) = entry
                && e["retiring"].is_object()
                && e["retiring"]["goneAt"].is_null()
                && let Some(node) = e["retiring"]["node"].as_str()
                && let Some(pod) = e["retiring"]["pod"].as_str().filter(|s| !s.is_empty())
            {
                out.push((replica, 0, node.to_string(), 0, pod.to_string()));
            }
        } else {
            for (rank, node) in array(&model["spec"]["placement"]["nodes"][replica])
                .iter()
                .enumerate()
            {
                if let Some(node) = node.as_str() {
                    out.push((
                        replica,
                        rank,
                        node.to_string(),
                        0,
                        crate::model_pod::pod_name(model_name, replica as u32, rank as u32),
                    ));
                }
            }
        }
    }
    out
}

/// Whether the node can take one rank of `req` right now (not counting hardware already known).
/// For an HA successor (`successor == true`), its slot is never treated as already held.
fn fits(req: &Req, n: &Node, replica: usize, successor: bool) -> bool {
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
    let held = !successor && (0..req.ranks).any(|r| n.pods.contains(&req.pod_key(replica, r)));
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

fn fmt_gib(bytes: u64) -> String {
    let gib = bytes as f64 / (1024.0 * 1024.0 * 1024.0);
    if gib >= 10.0 {
        format!("{gib:.1} GiB")
    } else {
        format!("{gib:.2} GiB")
    }
}

fn parse_rfc3339(s: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(s).ok().map(|t| t.timestamp())
}

struct Victim {
    model: usize,
    pos: usize,
    index: usize,
    node: usize,
    budget: u64,
    failed: Vec<String>,
    ha: bool,
    pod_key: String,
}

enum RebalanceOutcome {
    Placed(Vec<usize>),
    Waiting(String),
}

fn collect_victims(
    cluster: &Value,
    target_model: usize,
    target_budget: u64,
    reqs: &HashMap<usize, Req>,
    models: &[Value],
    idx: &HashMap<String, usize>,
    now: i64,
) -> Vec<Victim> {
    let mut victims = vec![];
    for (&mi, vreq) in reqs {
        // Strictly smaller single-rank Auto models only: guarantees rebalancing can never cycle.
        if mi == target_model || vreq.ranks != 1 || vreq.budget >= target_budget {
            continue;
        }
        let ha_model = crate::maintenance::ha_eligible(cluster, &models[mi]);
        for (pos, r) in array(&models[mi]["status"]["replicas"]).iter().enumerate() {
            if r["state"].as_str() == Some("failed")
                || r["next"].is_object()
                || r["retiring"].is_object()
            {
                continue;
            }
            if let Some(placed) = r["placedAt"].as_str().and_then(parse_rfc3339)
                && now - placed < REBALANCE_COOLDOWN_SECS
            {
                continue;
            }
            let ranks = array(&r["ranks"]);
            if ranks.len() != 1 {
                continue;
            }
            let Some(node_name) = ranks[0]["node"].as_str() else {
                continue;
            };
            let Some(&node_i) = idx.get(node_name) else {
                continue;
            };
            let index = r["index"].as_u64().unwrap_or(pos as u64) as usize;
            let failed = array(&r["failedNodes"])
                .iter()
                .filter_map(|n| n.as_str().map(String::from))
                .collect();
            let pod_key = ranks[0]["pod"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(|p| format!("{}/{p}", vreq.ns))
                .unwrap_or_else(|| vreq.pod_key(index, 0));
            victims.push(Victim {
                model: mi,
                pos,
                index,
                node: node_i,
                budget: vreq.budget,
                failed,
                ha: ha_model && r["state"] == "running",
                pod_key,
            });
        }
    }
    victims.sort_by(|a, b| {
        a.budget
            .cmp(&b.budget)
            .then_with(|| reqs[&a.model].model.cmp(&reqs[&b.model].model))
            .then(a.index.cmp(&b.index))
    });
    victims
}

fn fits_projected(req: &Req, n: &Node, replica: usize, freed_bytes: u64, freed_slots: i64) -> bool {
    let (Some(total), Some(free)) = (n.total, n.free_now()) else {
        return false;
    };
    let need = req.budget.saturating_add(n.headroom);
    let alloc_after = n.alloc.saturating_sub(freed_bytes);
    let free_after = free.saturating_add(freed_bytes).min(total);
    if !n.usable
        || !req.class_ok(&n.class)
        || !req.hardware_ok(n)
        || alloc_after.saturating_add(need) > total
        || need > free_after
    {
        return false;
    }
    if n.resource.is_empty() {
        return true;
    }
    let held = (0..req.ranks).any(|r| n.pods.contains(&req.pod_key(replica, r)));
    let used = (n.base_used + n.pods.len() as i64 - freed_slots).max(0);
    used + i64::from(!held) <= n.slots
}

#[allow(clippy::too_many_arguments)]
fn try_rebalance(
    cluster: &Value,
    t: &Todo,
    req: &Req,
    failed: &[String],
    eligible: &[usize],
    reqs: &HashMap<usize, Req>,
    models: &mut [Value],
    infos: &mut [Node],
    hosts: &mut Hosts,
    now: i64,
) -> Option<RebalanceOutcome> {
    // Group candidate nodes (already eligible OR physically capable of hosting `req`) by
    // `(class, rdma_net)` for multi-rank models, or individually for single-rank models.
    let mut candidates: Vec<usize> = (0..infos.len())
        .filter(|&i| {
            let n = &infos[i];
            n.usable
                && !failed.contains(&n.name)
                && !hosts_other(hosts, t.model, i, None)
                && req.class_ok(&n.class)
                && req.hardware_ok(n)
                && n.total
                    .is_some_and(|tot| req.budget.saturating_add(n.headroom) <= tot)
                && n.free_now().is_some()
        })
        .collect();
    if candidates.len() < req.ranks {
        return None;
    }

    // While any HA victim is still moving or retiring its source pod for rebalancing,
    // wait without planning another move.
    let mut in_flight: Vec<String> = vec![];
    for m in models.iter() {
        for r in array(&m["status"]["replicas"]) {
            if r["next"]["reason"] == "rebalancing" || r["retiring"].is_object() {
                let n = name(m).to_string();
                if !in_flight.contains(&n) {
                    in_flight.push(n);
                }
            }
        }
    }
    if !in_flight.is_empty() {
        let entry = &models[t.model]["status"]["replicas"][t.pos];
        let msg = if entry["reason"] == "rebalancing" {
            entry["message"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(String::from)
        } else {
            None
        }
        .unwrap_or_else(|| {
            format!(
                "Rebalancing: waiting for {} to finish moving",
                in_flight.join(", ")
            )
        });
        return Some(RebalanceOutcome::Waiting(msg));
    }

    let idx: HashMap<String, usize> = infos
        .iter()
        .enumerate()
        .map(|(i, n)| (n.name.clone(), i))
        .collect();
    let victims = collect_victims(cluster, t.model, req.budget, reqs, models, &idx, now);
    if victims.is_empty() {
        return None;
    }

    // For each candidate node, determine the minimal victim indices on that node needed for `req`
    // to fit once those victims leave.
    let eligible_set: HashSet<usize> = eligible.iter().copied().collect();
    let mut needed_on: HashMap<usize, Vec<usize>> = HashMap::new();
    for &i in &candidates {
        if eligible_set.contains(&i) {
            needed_on.insert(i, vec![]);
            continue;
        }
        let mut picked = vec![];
        let mut freed_bytes = 0u64;
        let mut freed_slots = 0i64;
        for (vi, v) in victims.iter().enumerate() {
            if v.node != i {
                continue;
            }
            picked.push(vi);
            freed_bytes = freed_bytes.saturating_add(v.budget);
            freed_slots += 1;
            if fits_projected(req, &infos[i], t.index, freed_bytes, freed_slots) {
                needed_on.insert(i, picked);
                break;
            }
        }
    }
    candidates.retain(|i| needed_on.contains_key(i));
    if candidates.len() < req.ranks {
        return None;
    }

    // Build candidate target sets: each single node for ranks==1, or the best `req.ranks` nodes
    // (fewest moves first, then freest) within each `(class, rdma_net)` group for ranks>1.
    let mut target_sets: Vec<(usize, Vec<usize>)> = vec![];
    if req.ranks == 1 {
        for i in candidates {
            target_sets.push((needed_on[&i].len(), vec![i]));
        }
    } else {
        let mut groups: BTreeMap<(&str, &str), Vec<usize>> = BTreeMap::new();
        for i in candidates {
            let net = infos[i]
                .rdma_net
                .as_deref()
                .filter(|_| req.rdma)
                .unwrap_or_default();
            groups.entry((&infos[i].class, net)).or_default().push(i);
        }
        for mut group in groups.into_values() {
            if group.len() < req.ranks {
                continue;
            }
            group.sort_by(|&a, &b| {
                needed_on[&a]
                    .len()
                    .cmp(&needed_on[&b].len())
                    .then_with(|| infos[b].free_now().cmp(&infos[a].free_now()))
                    .then_with(|| infos[a].name.cmp(&infos[b].name))
            });
            group.truncate(req.ranks);
            let moves: usize = group.iter().map(|i| needed_on[i].len()).sum();
            target_sets.push((moves, group));
        }
    }
    target_sets.sort_by(|a, b| {
        a.0.cmp(&b.0).then_with(|| {
            let fa: u64 = a.1.iter().filter_map(|&i| infos[i].free_now()).sum();
            let fb: u64 = b.1.iter().filter_map(|&i| infos[i].free_now()).sum();
            fb.cmp(&fa)
        })
    });

    struct RebalancePlan {
        targets: Vec<usize>,
        relocations: Vec<(usize, usize)>,
    }

    // Try each candidate target set and verify every evicted victim can be re-homed right now
    // onto a node outside the target set.
    let mut plan: Option<RebalancePlan> = None;
    for (moves, targets) in target_sets {
        if moves == 0 {
            continue;
        }
        let target_set: HashSet<usize> = targets.iter().copied().collect();
        let mut sim_infos = infos.to_vec();
        let mut sim_hosts = hosts.clone();
        let mut relocations: Vec<(usize, usize)> = vec![];
        let mut ok = true;
        for &src in &targets {
            for &vi in &needed_on[&src] {
                let v = &victims[vi];
                let vreq = &reqs[&v.model];
                let mut dests: Vec<usize> = (0..sim_infos.len())
                    .filter(|&j| {
                        !target_set.contains(&j)
                            && j != src
                            && !v.failed.contains(&sim_infos[j].name)
                            && !hosts_other(&sim_hosts, v.model, j, None)
                            && fits(vreq, &sim_infos[j], v.index, v.ha)
                    })
                    .collect();
                // Prefer smaller-total fitting nodes first (packs small models onto smaller GPUs),
                // then most free memory.
                dests.sort_by(|&a, &b| {
                    sim_infos[a]
                        .total
                        .cmp(&sim_infos[b].total)
                        .then_with(|| sim_infos[b].free_now().cmp(&sim_infos[a].free_now()))
                        .then_with(|| sim_infos[a].name.cmp(&sim_infos[b].name))
                });
                let Some(&dest) = dests.first() else {
                    ok = false;
                    break;
                };
                if !v.ha {
                    sim_infos[src].alloc = sim_infos[src].alloc.saturating_sub(v.budget);
                    sim_infos[src].pods.remove(&v.pod_key);
                    remove_host(&mut sim_hosts, v.model, src, v.index);
                }

                let dest_pod_key = if v.ha {
                    let cur_pod =
                        models[v.model]["status"]["replicas"][v.pos]["ranks"][0]["pod"].as_str();
                    format!(
                        "{}/{}",
                        vreq.ns,
                        crate::model_pod::alternate_pod_name(
                            &vreq.model,
                            v.index as u32,
                            0,
                            cur_pod,
                        )
                    )
                } else {
                    vreq.pod_key(v.index, 0)
                };
                sim_infos[dest].alloc += v.budget;
                sim_infos[dest].fresh += v.budget;
                sim_infos[dest].pods.insert(dest_pod_key);
                add_host(&mut sim_hosts, v.model, dest, v.index);
                relocations.push((vi, dest));
            }
            if !ok {
                break;
            }
        }
        if ok && !relocations.is_empty() {
            plan = Some(RebalancePlan {
                targets,
                relocations,
            });
            break;
        }
    }

    let RebalancePlan {
        mut targets,
        relocations,
    } = plan?;
    // Apply victim relocations to models, infos, and hosts.
    let mut notes = vec![];
    let mut any_ha_victim = false;
    for (vi, dest) in relocations {
        let v = &victims[vi];
        let vreq = &reqs[&v.model];
        let src = v.node;
        let src_name = infos[src].name.clone();
        let dest_name = infos[dest].name.clone();
        let model_start_seq = models[v.model]["spec"]["startSeq"].as_u64().unwrap_or(1);
        let entry = &mut models[v.model]["status"]["replicas"][v.pos];
        if v.ha {
            any_ha_victim = true;
            let cur_pod = entry["ranks"][0]["pod"].as_str();
            let succ_pod =
                crate::model_pod::alternate_pod_name(&vreq.model, v.index as u32, 0, cur_pod);
            let v_start_seq = entry["startSeq"].as_u64().unwrap_or(model_start_seq);
            entry["next"] = json!({
                "reason": "rebalancing",
                "startSeq": v_start_seq,
                "state": "pending",
                "ranks": [{"rank": 0, "node": dest_name, "pod": succ_pod}],
            });
            // Keep the source node charged until the successor swaps in.
            infos[dest].alloc += v.budget;
            infos[dest].fresh += v.budget;
            infos[dest].pods.insert(format!("{}/{}", vreq.ns, succ_pod));
            add_host(hosts, v.model, dest, v.index);
        } else {
            let prev_id = entry["ranks"][0]["instanceId"].as_str().map(String::from);
            let mut r = json!({"rank": 0, "node": dest_name});
            if let Some(id) = prev_id {
                r["instanceId"] = id.into();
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
            o.insert("ranks".into(), json!([r]));

            infos[src].alloc = infos[src].alloc.saturating_sub(v.budget);
            infos[src].pods.remove(&v.pod_key);
            remove_host(hosts, v.model, src, v.index);

            infos[dest].alloc += v.budget;
            infos[dest].fresh += v.budget;
            infos[dest].pods.insert(vreq.pod_key(v.index, 0));
            add_host(hosts, v.model, dest, v.index);
        }

        notes.push(format!("{} ({src_name} -> {dest_name})", vreq.model));
    }

    // Order multi-rank targets consistently (head first by IP address, same as `choose`).
    if targets.len() > 1 {
        targets.sort_by_key(|&i| {
            let a = &infos[i].address;
            (
                a.parse::<std::net::Ipv4Addr>()
                    .map_or(u64::MAX, |ip| u64::from(u32::from(ip))),
                a.clone(),
            )
        });
    }

    // If live free memory already suffices on every target node (e.g. blocked only by alloc/slot)
    // and no victim is moving via HA, place the replica now; otherwise wait for evicted pods to
    // exit (or swap) and release the source node.
    if !any_ha_victim
        && targets
            .iter()
            .all(|&i| fits(req, &infos[i], t.index, false))
    {
        Some(RebalanceOutcome::Placed(targets))
    } else {
        let mut msg = format!("Rebalancing: moving {} to free space", notes.join(", "));
        if msg.len() > 260 {
            msg.truncate(257);
            msg.push_str("...");
        }
        Some(RebalanceOutcome::Waiting(msg))
    }
}

#[allow(clippy::too_many_arguments)]
fn explain_no_fit(
    req: &Req,
    model_idx: usize,
    replica: usize,
    successor: bool,
    allow_own_replica: Option<usize>,
    failed: &[String],
    eligible: &[usize],
    infos: &[Node],
    hosts: &Hosts,
) -> String {
    if infos.is_empty() {
        return "No joined nodes in cluster".into();
    }
    if let Some(cls) = req.node_class.as_deref()
        && !infos.iter().any(|n| n.class == cls)
    {
        return format!("No joined nodes in class `{cls}`");
    }

    let mut matched: Vec<(u64, String)> = vec![];
    let mut hw_reasons: Vec<String> = vec![];
    for (i, n) in infos.iter().enumerate() {
        if !req.class_ok(&n.class) {
            continue;
        }
        if let Some(hw) = req.hardware_mismatch(n) {
            hw_reasons.push(format!("{}: {hw}", n.name));
            continue;
        }
        if eligible.contains(&i) {
            continue;
        }
        if !n.usable {
            matched.push((0, format!("{}: not ready/reserved", n.name)));
            continue;
        }
        if failed.contains(&n.name) {
            matched.push((0, format!("{}: previous start failed", n.name)));
            continue;
        }
        if hosts_other(hosts, model_idx, i, allow_own_replica) {
            matched.push((0, format!("{}: already hosts a replica", n.name)));
            continue;
        }
        let (Some(total), Some(free)) = (n.total, n.free_now()) else {
            matched.push((0, format!("{}: waiting for memory report", n.name)));
            continue;
        };
        let need = req.budget.saturating_add(n.headroom);
        let unalloc = total.saturating_sub(n.alloc);
        let avail = free.min(unalloc);
        if avail < need {
            matched.push((
                avail,
                format!(
                    "{}: {} free (need {})",
                    n.name,
                    fmt_gib(avail),
                    fmt_gib(need)
                ),
            ));
            continue;
        }
        if !n.resource.is_empty() {
            let held =
                !successor && (0..req.ranks).any(|r| n.pods.contains(&req.pod_key(replica, r)));
            let used = n.base_used + n.pods.len() as i64;
            if used + i64::from(!held) > n.slots {
                matched.push((
                    avail,
                    format!("{}: GPU slots full ({used}/{})", n.name, n.slots),
                ));
                continue;
            }
        }
        matched.push((avail, format!("{}: ineligible", n.name)));
    }

    let mut msg = if req.ranks > 1 && !eligible.is_empty() {
        let ready_names: Vec<&str> = eligible.iter().map(|&i| infos[i].name.as_str()).collect();
        let group_label = if req.rdma { "RDMA group" } else { "node class" };
        matched.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let rest: Vec<&str> = matched.iter().take(2).map(|(_, s)| s.as_str()).collect();
        if rest.is_empty() {
            format!(
                "Need {} nodes in one {group_label} (only {} fit: {})",
                req.ranks,
                ready_names.len(),
                ready_names.join(", ")
            )
        } else {
            format!(
                "Need {} nodes in one {group_label} ({} fit; {})",
                req.ranks,
                ready_names.len(),
                rest.join("; ")
            )
        }
    } else if !matched.is_empty() {
        matched.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let top: Vec<&str> = matched.iter().take(3).map(|(_, s)| s.as_str()).collect();
        let more = matched.len().saturating_sub(top.len());
        if more > 0 {
            format!("{} (+{more} more)", top.join("; "))
        } else {
            top.join("; ")
        }
    } else if !hw_reasons.is_empty() {
        let top: Vec<&str> = hw_reasons.iter().take(2).map(String::as_str).collect();
        let more = hw_reasons.len().saturating_sub(top.len());
        if more > 0 {
            format!("No matching nodes: {} (+{more} more)", top.join("; "))
        } else {
            format!("No matching nodes: {}", top.join("; "))
        }
    } else {
        "No eligible nodes fit this replica".into()
    };

    if msg.len() > 260 {
        msg.truncate(257);
        msg.push_str("...");
    }
    msg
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
        assert!(
            models[3]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("arch mismatch"),
            "expected hardware mismatch detail, got {:?}",
            models[3]["status"]["replicas"][0]["message"]
        );
    }

    #[test]
    fn rebalance_moves_smaller_model_to_free_space_for_larger_model() {
        let cluster = cluster();
        // Two 100 GiB nodes (default headroom 10 GiB):
        // - a has small (20 GiB) running with 75 GiB live free
        // - b has small2 (30 GiB) running with 65 GiB live free
        // Now big (80 GiB, needs 90 GiB) arrives: neither a nor b has 90 GiB free,
        // but moving small (20 GiB) from a -> b (b has 65 >= 30) frees a for big!
        let mut a = node("a", 100, "10.0.0.1");
        a["status"]["live"]["deviceFreeBytes"] = json!(75 * GIB);
        let mut b = node("b", 100, "10.0.0.2");
        b["status"]["live"]["deviceFreeBytes"] = json!(65 * GIB);
        let mut nodes = vec![a, b];

        let mut small = model("small", 20, 1);
        small["status"]["replicas"] = json!([{
            "index": 0, "state": "running", "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "a", "instanceId": "small0000001"}]
        }]);
        let mut small2 = model("small2", 30, 1);
        small2["status"]["replicas"] = json!([{
            "index": 0, "state": "running", "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "b", "instanceId": "small0000002"}]
        }]);
        let big = model("big", 80, 1);
        let mut models = vec![small, small2, big];

        // Pass 1: small relocates a -> b (preserving instanceId), big waits in `rebalancing`
        // until a's live VRAM actually frees up.
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["ranks"][0]["instanceId"],
            "small0000001"
        );
        assert_eq!(models[2]["status"]["replicas"][0]["state"], "pending");
        assert_eq!(models[2]["status"]["replicas"][0]["reason"], "rebalancing");
        assert!(
            models[2]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap()
                .contains("small (a -> b)")
        );

        // Pass 2: small's old pod exits on a, freeing 95 GiB live VRAM -> big lands on a!
        nodes[0]["status"]["live"]["deviceFreeBytes"] = json!(95 * GIB);
        nodes[1]["status"]["live"]["deviceFreeBytes"] = json!(45 * GIB);
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW + 10);
        assert_eq!(node_of(&models[2], 0, 0).as_deref(), Some("a"));
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
    }

    #[test]
    fn rebalance_respects_cooldown_and_never_cycles_same_size() {
        let cluster = cluster();
        let mut a = node("a", 100, "10.0.0.1");
        a["status"]["live"]["deviceFreeBytes"] = json!(75 * GIB);
        let mut b = node("b", 100, "10.0.0.2");
        b["status"]["live"]["deviceFreeBytes"] = json!(65 * GIB);
        let mut nodes = vec![a, b];

        // Placed only 10s ago -> inside cooldown, must NOT move yet.
        let mut fresh_small = model("small", 20, 1);
        fresh_small["status"]["replicas"] = json!([{
            "index": 0, "state": "running", "placedAt": rfc3339(NOW - 10),
            "ranks": [{"rank": 0, "node": "a", "instanceId": "small0000001"}]
        }]);
        let big = model("big", 80, 1);
        let mut models = vec![fresh_small, big];

        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
        assert_eq!(node_of(&models[1], 0, 0), None);
        assert_eq!(models[1]["status"]["replicas"][0]["reason"], "no_fit");
        assert!(
            models[1]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap()
                .contains("free (need")
        );
    }

    #[test]
    fn node_class_reassignment_moves_to_new_class_and_explains_shortfall() {
        let cluster = json!({"spec": {
            "nodeClasses": [
                {"name": "spark", "gpu": {"access": "Runtime"}},
                {"name": "rtx2080", "gpu": {"access": "Runtime"}}
            ]
        }});
        let mut spark = node("spark-0", 120, "10.0.0.1");
        spark["status"]["nodeClass"] = json!("spark");
        let mut rtx = node("rtx-0", 7, "10.0.0.2");
        rtx["status"]["nodeClass"] = json!("rtx2080");
        rtx["status"]["inventory"]["deviceMemoryBytes"] = json!(8 * GIB);
        let mut nodes = vec![spark, rtx];

        // Small model reassigned to rtx2080 moves off spark-0 onto rtx-0.
        let mut yolo = model("yolo26", 1, 1);
        yolo["spec"]["placement"]["nodeClass"] = json!("rtx2080");
        yolo["status"]["replicas"] = json!([{
            "index": 0, "state": "running", "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "spark-0", "instanceId": "yolo00000001"}]
        }]);
        // Larger model reassigned to rtx2080 unplaces from spark-0 and explains memory shortfall.
        let mut tts = model("qwen3-tts", 8, 1);
        tts["spec"]["placement"]["nodeClass"] = json!("rtx2080");
        tts["status"]["replicas"] = json!([{
            "index": 0, "state": "running", "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "spark-0", "instanceId": "qwen00000001"}]
        }]);
        let mut models = vec![yolo, tts];

        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("rtx-0"));
        assert_eq!(node_of(&models[1], 0, 0), None);
        assert_eq!(models[1]["status"]["replicas"][0]["reason"], "no_fit");
        assert!(
            models[1]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap()
                .contains("rtx-0:")
        );
    }

    #[test]
    fn ha_successor_prefers_current_node_else_other_and_charges_both_pods() {
        let mut nodes = vec![node("a", 80, "10.0.0.1"), node("b", 120, "10.0.0.2")];
        let mut m = model("m", 40, 1);
        m["spec"]["rollout"] = json!({"highAvailability": true});
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "m-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 1, "state": "pending", "ranks": []}
        }]});
        let mut models = vec![m];

        // Even though b has more free memory (120 > 80), the successor prefers its current node a.
        run(&mut nodes, &mut models, &[], &[]);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "a");
        assert_eq!(r["next"]["ranks"][0]["node"], "a");
        assert_eq!(r["next"]["ranks"][0]["pod"], "m-0-0-b");
        assert!(r["next"].get("message").is_none());
        // Both old and successor pods are charged to node a (40 + 40 = 80 GiB).
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 80 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 0);

        // Next pass with both placed keeps both charged in assignments.
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 80 * GIB);

        // When the current node lacks free memory for a second copy, the successor goes to b.
        nodes[0]["status"]["live"]["deviceFreeBytes"] = json!(20 * GIB);
        models[0]["status"]["replicas"][0]["next"]["ranks"] = json!([]);
        run(&mut nodes, &mut models, &[], &[]);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "a");
        assert_eq!(r["next"]["ranks"][0]["node"], "b");
        assert_eq!(r["next"]["ranks"][0]["pod"], "m-0-0-b");
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 40 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 40 * GIB);

        // GPU Resource mode: successor never treats its slot as already held.
        let mut c = cluster();
        c["spec"]["nodeClasses"][0]["gpu"] =
            json!({"access": "Resource", "resourceName": "nvidia.com/gpu"});
        let kube1 = vec![
            json!({"metadata": {"name": "a"}, "status": {"allocatable": {"nvidia.com/gpu": "1"}}}),
        ];
        let mut one = vec![node("a", 80, "10.0.0.1")];
        models[0]["status"]["replicas"][0]["next"]["ranks"] = json!([]);
        place(&c, &mut one, &mut models, &kube1, &[], NOW);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["next"]["ranks"], json!([]));
        assert!(
            r["next"]["message"]
                .as_str()
                .unwrap()
                .contains("GPU slots full")
        );

        let kube2 = vec![
            json!({"metadata": {"name": "a"}, "status": {"allocatable": {"nvidia.com/gpu": "2"}}}),
        ];
        place(&c, &mut one, &mut models, &kube2, &[], NOW);
        assert_eq!(
            models[0]["status"]["replicas"][0]["next"]["ranks"][0]["node"],
            "a"
        );
    }

    #[test]
    fn ha_successor_never_rebalances_and_respects_other_replicas_and_failed_nodes() {
        // Node a has big (running, 60 GiB, HA on) and small (running, 20 GiB).
        // Node b has 50 GiB free (fits small, not big).
        // A normal unplaced big would rebalance small off a -> b, but a successor must NOT rebalance.
        let mut a = node("a", 45, "10.0.0.1");
        a["status"]["inventory"]["deviceMemoryBytes"] = json!(128 * GIB);
        let mut b = node("b", 50, "10.0.0.2");
        b["status"]["inventory"]["deviceMemoryBytes"] = json!(128 * GIB);
        let mut nodes = vec![a, b];

        let mut small = model("small", 20, 1);
        small["status"]["replicas"] = json!([{
            "index": 0, "state": "running", "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "a", "pod": "small-0-0", "instanceId": "s0"}]
        }]);
        let mut big = model("big", 60, 1);
        big["spec"]["rollout"] = json!({"highAvailability": true});
        big["status"]["replicas"] = json!([{
            "index": 0, "state": "running", "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "a", "pod": "big-0-0", "instanceId": "b0"}],
            "next": {"reason": "update", "startSeq": 1, "state": "pending", "ranks": []}
        }]);
        let mut models = vec![small, big];

        run(&mut nodes, &mut models, &[], &[]);
        // small was NOT evicted for big's successor; big keeps serving with no-fit on next.
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
        assert!(models[0]["status"]["replicas"][0].get("next").is_none());
        let r = &models[1]["status"]["replicas"][0];
        assert_eq!(r["state"], "running");
        assert_eq!(r["ranks"][0]["node"], "a");
        assert_eq!(r["next"]["ranks"], json!([]));
        assert_eq!(r["next"]["state"], "pending");
        assert!(
            r["next"]["message"]
                .as_str()
                .unwrap()
                .contains("free (need")
        );

        // Nodes hosting another replica of the same model, or in failedNodes, stay excluded.
        let mut nodes = vec![
            node("a", 10, "10.0.0.1"),
            node("b", 100, "10.0.0.2"),
            node("c", 100, "10.0.0.3"),
        ];
        let mut two = model("two", 40, 2);
        two["spec"]["rollout"] = json!({"highAvailability": true});
        two["status"]["replicas"] = json!([
            {
                "index": 0, "state": "running", "failedNodes": ["c"],
                "ranks": [{"rank": 0, "node": "a", "pod": "two-0-0", "instanceId": "i0"}],
                "next": {"reason": "update", "startSeq": 1, "state": "pending", "ranks": []}
            },
            {
                "index": 1, "state": "running",
                "ranks": [{"rank": 0, "node": "b", "pod": "two-1-0", "instanceId": "i1"}]
            }
        ]);
        let mut models = vec![two];
        run(&mut nodes, &mut models, &[], &[]);
        let r0 = &models[0]["status"]["replicas"][0];
        assert_eq!(r0["next"]["ranks"], json!([]));
        let msg = r0["next"]["message"].as_str().unwrap();
        assert!(msg.contains("b: already hosts a replica"), "{msg}");
        assert!(msg.contains("c: previous start failed"), "{msg}");
    }

    #[test]
    fn ha_cordoned_or_wrong_class_opens_next_and_keeps_ranks() {
        let mut c = cluster();
        c["spec"]["nodeClasses"] = json!([
            {"name": "c", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
            {"name": "d", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
        ]);
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 100, "10.0.0.2")];
        let mut m = model("m", 40, 1);
        m["spec"]["rollout"] = json!({"highAvailability": true});
        m["status"]["replicas"] = json!([{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "m-0-0", "instanceId": "id0"}]
        }]);
        let mut models = vec![m];

        // Cordoning a (still Ready) opens next on b and leaves ranks on a intact.
        nodes[0]["spec"]["schedulable"] = json!(false);
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["state"], "running");
        assert_eq!(r["endpoint"], "10.1.1.1:8080");
        assert_eq!(r["ranks"][0]["node"], "a");
        assert_eq!(r["next"]["reason"], "move");
        assert_eq!(r["next"]["ranks"][0]["node"], "b");
        assert_eq!(r["next"]["ranks"][0]["pod"], "m-0-0-b");
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 40 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 40 * GIB);

        // Wrong nodeClass on a Ready node also opens next and keeps ranks.
        nodes[0]["spec"]["schedulable"] = json!(true);
        nodes[1]["status"]["nodeClass"] = json!("d");
        models[0]["spec"]["placement"]["nodeClass"] = json!("d");
        models[0]["status"]["replicas"][0]
            .as_object_mut()
            .unwrap()
            .remove("next");
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "a");
        assert_eq!(r["next"]["reason"], "move");
        assert_eq!(r["next"]["ranks"][0]["node"], "b");

        // Node not Ready past failover still unplaces immediately (nothing is serving).
        models[0]["spec"]["placement"] = json!({"mode": "Auto"});
        models[0]["status"]["replicas"][0]
            .as_object_mut()
            .unwrap()
            .remove("next");
        not_ready(&mut nodes[0], 120);
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "b");
        assert_eq!(r["state"], "pending");
        assert!(r.get("next").is_none());
    }

    #[test]
    fn ha_rebalancing_victim_gets_next_and_waiting_replica_places_after_swap() {
        let cluster = cluster();
        let mut a = node("a", 75, "10.0.0.1");
        a["status"]["inventory"]["deviceMemoryBytes"] = json!(100 * GIB);
        let mut b = node("b", 65, "10.0.0.2");
        b["status"]["inventory"]["deviceMemoryBytes"] = json!(100 * GIB);
        let mut nodes = vec![a, b];

        let mut small = model("small", 20, 1);
        small["spec"]["rollout"] = json!({"highAvailability": true});
        small["status"]["replicas"] = json!([{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "a", "pod": "small-0-0", "instanceId": "small0000001"}]
        }]);
        let mut small2 = model("small2", 30, 1);
        small2["status"]["replicas"] = json!([{
            "index": 0, "startSeq": 1, "state": "running", "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "b", "pod": "small2-0-0", "instanceId": "small0000002"}]
        }]);
        let big = model("big", 80, 1);
        let mut models = vec![small, small2, big];

        // Pass 1: small gets next on b (ranks stays on a!), both a and b are charged, big waits.
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        let sr = &models[0]["status"]["replicas"][0];
        assert_eq!(sr["state"], "running");
        assert_eq!(sr["ranks"][0]["node"], "a");
        assert_eq!(sr["next"]["reason"], "rebalancing");
        assert_eq!(sr["next"]["ranks"][0]["node"], "b");
        assert_eq!(sr["next"]["ranks"][0]["pod"], "small-0-0-b");
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 20 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 50 * GIB);
        assert_eq!(models[2]["status"]["replicas"][0]["reason"], "rebalancing");
        assert_eq!(node_of(&models[2], 0, 0), None);

        // Pass 2: while small still has next.reason == rebalancing, big keeps Waiting without
        // planning another move (small2 stays untouched on b).
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW + 5);
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("b"));
        assert!(models[1]["status"]["replicas"][0].get("next").is_none());
        assert_eq!(models[2]["status"]["replicas"][0]["reason"], "rebalancing");
        assert_eq!(node_of(&models[2], 0, 0), None);

        // Pass 3: small swapped to b (clearing next), but its old pod small-0-0 is still retiring
        // on a and live free memory on a/b has not updated yet. Big must keep waiting without
        // evicting small2 from b to a.
        models[0]["status"]["replicas"][0] = json!({
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.2:8080",
            "placedAt": rfc3339(NOW + 20),
            "ranks": [{"rank": 0, "node": "b", "pod": "small-0-0-b", "instanceId": "small0000001"}],
            "retiring": {"node": "a", "pod": "small-0-0"}
        });
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW + 22);
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("b"));
        assert!(models[1]["status"]["replicas"][0].get("next").is_none());
        assert_eq!(models[2]["status"]["replicas"][0]["reason"], "rebalancing");
        assert_eq!(node_of(&models[2], 0, 0), None);
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 20 * GIB);

        // Pass 4: small-0-0 exits and node telemetry updates -> retiring clears and big fits on a!
        models[0]["status"]["replicas"][0]
            .as_object_mut()
            .unwrap()
            .remove("retiring");
        nodes[0]["status"]["live"]["deviceFreeBytes"] = json!(95 * GIB);
        nodes[1]["status"]["live"]["deviceFreeBytes"] = json!(45 * GIB);
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW + 25);
        assert_eq!(node_of(&models[2], 0, 0).as_deref(), Some("a"));
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 80 * GIB);
    }

    #[test]
    fn ha_gpu_resource_slot_accounting_after_swap_with_b_pod() {
        let mut c = cluster();
        c["spec"]["nodeClasses"][0]["gpu"] =
            json!({"access": "Resource", "resourceName": "nvidia.com/gpu"});
        let kube2 = vec![
            json!({"metadata": {"name": "a"}, "status": {"allocatable": {"nvidia.com/gpu": "2"}}}),
        ];
        let kube1 = vec![
            json!({"metadata": {"name": "a"}, "status": {"allocatable": {"nvidia.com/gpu": "1"}}}),
        ];

        // After an HA swap, `m` survives on node `a` under the `-b` pod name (`m-0-0-b`), and the
        // live pod list contains that `-b` pod (the old `m-0-0` is already retired).
        let live_b = json!({
            "metadata": {"name": "m-0-0-b", "namespace": "ns", "labels": {MODEL_LABEL: "m"}},
            "spec": {"nodeName": "a"},
            "status": {"phase": "Running"}
        });
        let mut m = model("m", 40, 1);
        m["spec"]["rollout"] = json!({"highAvailability": true});
        m["status"]["replicas"] = json!([{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.2:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "m-0-0-b", "instanceId": "id0"}]
        }]);

        // 1. On a 2-slot node, `m-0-0-b` must consume 1 slot (not 2 via double-counting `m-0-0`
        // and `m-0-0-b`), so a second model fits while a third is blocked by GPU slots.
        let mut nodes = vec![node("a", 100, "10.0.0.1")];
        let mut models = vec![m.clone(), model("other", 20, 1), model("third", 20, 1)];
        place(
            &c,
            &mut nodes,
            &mut models,
            &kube2,
            std::slice::from_ref(&live_b),
            NOW,
        );
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("a"));
        assert_eq!(node_of(&models[2], 0, 0), None);
        assert!(
            models[2]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("GPU slots full (2/2)"),
            "{:?}",
            models[2]["status"]["replicas"][0]["message"]
        );

        // 2. Starting a second HA rollout of `m` (successor `m-0-0`) fits into slot 2 of 2, and
        // charges both `m-0-0-b` and `m-0-0` so another model cannot also squeeze in.
        let mut m_roll = m.clone();
        m_roll["status"]["replicas"][0]["next"] =
            json!({"reason": "update", "startSeq": 1, "state": "pending", "ranks": []});
        let mut nodes = vec![node("a", 100, "10.0.0.1")];
        let mut models = vec![m_roll.clone(), model("other", 20, 1)];
        place(
            &c,
            &mut nodes,
            &mut models,
            &kube2,
            std::slice::from_ref(&live_b),
            NOW,
        );
        assert_eq!(
            models[0]["status"]["replicas"][0]["next"]["ranks"][0]["node"],
            "a"
        );
        assert_eq!(
            models[0]["status"]["replicas"][0]["next"]["ranks"][0]["pod"],
            "m-0-0"
        );
        assert_eq!(node_of(&models[1], 0, 0), None);
        assert!(
            models[1]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("GPU slots full (2/2)"),
            "{:?}",
            models[1]["status"]["replicas"][0]["message"]
        );

        // 3. On a 1-slot node, `m`'s successor (`m-0-0`) is never treated as holding `m-0-0-b`'s
        // slot, so it stays pending with GPU slots full (1/1).
        let mut nodes = vec![node("a", 100, "10.0.0.1")];
        let mut models = vec![m_roll];
        place(&c, &mut nodes, &mut models, &kube1, &[live_b], NOW);
        assert_eq!(
            models[0]["status"]["replicas"][0]["next"]["ranks"],
            json!([])
        );
        assert!(
            models[0]["status"]["replicas"][0]["next"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("GPU slots full (1/1)"),
            "{:?}",
            models[0]["status"]["replicas"][0]["next"]["message"]
        );
    }
}
