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
    /// Live available host memory (`status.live.hostAvailableBytes`).
    host_free: Option<u64>,
    /// Whether device memory and host memory share the same physical pool.
    shares_host: bool,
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
    /// Discrete-GPU host RAM budget allocated to assigned pods on this node.
    host_alloc: u64,
    /// Discrete-GPU host RAM budget not yet reflected in live `hostAvailableBytes`
    /// (pods placed in this pass or assigned pods not yet running).
    host_fresh: u64,
}

impl Node {
    fn new(spec: &Value, node: &Value, kube_nodes: &[Value]) -> Self {
        let status = &node["status"];
        let inv = &status["inventory"];
        let cls = class(spec, node);
        let backend = inv["backend"].as_str().unwrap_or_default().to_lowercase();
        let is_host = backend == "host";
        let shares = crate::shares_host_memory(inv);
        let host = inv["hostMemoryBytes"].as_u64().filter(|h| *h > 0);
        let total = inv["deviceMemoryBytes"]
            .as_u64()
            .filter(|b| *b > 0 || !is_host)
            .or(if is_host { host } else { None });
        let live = &status["live"];
        let host_free = live["hostAvailableBytes"].as_u64();
        let free = match (live["deviceFreeBytes"].as_u64(), host_free) {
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
            host_free,
            shares_host: shares,
            headroom: cls["headroomBytes"].as_u64().unwrap_or_else(|| {
                kindling_core::proto::default_headroom_bytes(total.unwrap_or(0), shares)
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
            host_alloc: 0,
            host_fresh: 0,
        }
    }

    fn free_now(&self) -> Option<u64> {
        self.free.map(|f| f.saturating_sub(self.fresh))
    }

    fn host_free_now(&self) -> Option<u64> {
        self.host_free.map(|f| f.saturating_sub(self.host_fresh))
    }

    fn host_fits(&self, host_budget: u64) -> bool {
        self.host_fits_projected(host_budget, 0, 0)
    }

    fn host_fits_projected(&self, host_budget: u64, freed_alloc: u64, freed_fresh: u64) -> bool {
        if self.shares_host || host_budget == 0 {
            return true;
        }
        let Some(host_free) = self.host_free else {
            return false;
        };
        let fresh_after = self.host_fresh.saturating_sub(freed_fresh);
        let free_live_after = host_free
            .saturating_add(freed_alloc.saturating_sub(freed_fresh))
            .saturating_sub(fresh_after);
        let free_after = match self.host {
            Some(total) => free_live_after.min(total),
            None => free_live_after,
        };
        if host_budget > free_after {
            return false;
        }
        if let Some(total) = self.host {
            let alloc_after = self.host_alloc.saturating_sub(freed_alloc);
            if alloc_after.saturating_add(host_budget) > total {
                return false;
            }
        }
        true
    }

    /// Charges discrete-GPU host RAM budget for an assigned pod on this node.
    /// When `fresh` is true (newly placed or not yet running), also reserves against live free RAM.
    fn charge_host(&mut self, host_budget: u64, fresh: bool) {
        if !self.shares_host {
            self.host_alloc = self.host_alloc.saturating_add(host_budget);
            if fresh {
                self.host_fresh = self.host_fresh.saturating_add(host_budget);
            }
        }
    }

    /// Releases discrete-GPU host RAM budget for a pod leaving this node.
    /// When `fresh` is true (pod was not yet running), also releases its reservation against live free RAM.
    fn release_host(&mut self, host_budget: u64, fresh: bool) {
        if !self.shares_host {
            self.host_alloc = self.host_alloc.saturating_sub(host_budget);
            if fresh {
                self.host_fresh = self.host_fresh.saturating_sub(host_budget);
            }
        }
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

/// Parsed `min_tesserax` gate. Malformed non-empty values fail closed.
#[derive(Clone, Debug, PartialEq, Eq)]
enum MinTesserax {
    None,
    Required(semver::Version),
    Invalid(String),
}

fn parse_min_tesserax(raw: Option<&str>) -> MinTesserax {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return MinTesserax::None;
    };
    let ver = s.strip_prefix(">=").map_or(s, str::trim_start);
    match min_tesserax_version(ver) {
        Some(v) => MinTesserax::Required(v),
        None => MinTesserax::Invalid(s.to_string()),
    }
}

fn min_tesserax_mismatch(
    min_tesserax: &MinTesserax,
    engine: Option<&semver::Version>,
) -> Option<String> {
    match min_tesserax {
        MinTesserax::None => None,
        MinTesserax::Invalid(raw) => Some(format!("invalid min_tesserax `{raw}`")),
        MinTesserax::Required(min) => match engine {
            Some(have) if have < min => Some(format!("engine {have} < required {min}")),
            _ => None,
        },
    }
}

/// Extracts the semver tag from an engine image reference, stripping any `@sha256:...` digest first.
fn image_engine_version(image: &str) -> Option<semver::Version> {
    let without_digest = image.split('@').next().unwrap_or(image);
    without_digest
        .rsplit_once(':')
        .filter(|(_, tag)| !tag.contains('/'))
        .and_then(|(_, tag)| version(tag))
}

/// One hardware variant of a model.
struct Variant {
    /// `Some(name)` from `spec.variants`, `None` for the single-variant fallback.
    name: Option<String>,
    budget: u64,
    host_budget: u64,
    matcher: Value,
    min_tesserax: MinTesserax,
    /// True when the variant's recipe requires any P2P-only weight (magnet without HF fallback).
    requires_p2p: bool,
}

/// What one model asks of a node, per rank.
struct Req {
    model: String,
    ns: String,
    ranks: usize,
    rdma: bool,
    p2p_enabled: bool,
    /// Exact `KindlingNode` class; `None` accepts every class.
    node_class: Option<String>,
    engine: Option<semver::Version>,
    /// Ordered variants; a model without `spec.variants` becomes a list of one unnamed variant.
    variants: Vec<Variant>,
}

/// Matches a node's reported device name against `device_match`:
/// - Empty pattern matches every device.
/// - Glob patterns (`*`, `?`, `[`) match case-insensitively against the full device string.
/// - Plain text matches case-insensitively on alphanumeric word boundaries so `"A10"` matches
///   `"NVIDIA A10"` and `"NVIDIA A10-24Q"`, but NOT `"NVIDIA A100"` or `"NVIDIA A10G"`.
fn device_matches(device: &str, pattern: &str) -> bool {
    let want = pattern.trim();
    if want.is_empty() {
        return true;
    }
    if want.contains(['*', '?', '[']) {
        let opts = glob::MatchOptions {
            case_sensitive: false,
            ..Default::default()
        };
        return glob::Pattern::new(want).is_ok_and(|p| p.matches_with(device, opts));
    }
    let hay = device.to_lowercase();
    let needle = want.to_lowercase();
    let want_starts_alnum = needle.chars().next().is_some_and(char::is_alphanumeric);
    let want_ends_alnum = needle
        .chars()
        .next_back()
        .is_some_and(char::is_alphanumeric);
    let mut offset = 0;
    while let Some(rel) = hay[offset..].find(&needle) {
        let start = offset + rel;
        let end = start + needle.len();
        let left_ok = !want_starts_alnum
            || hay[..start]
                .chars()
                .next_back()
                .is_none_or(|c| !c.is_alphanumeric());
        let right_ok = !want_ends_alnum
            || hay[end..]
                .chars()
                .next()
                .is_none_or(|c| !c.is_alphanumeric());
        if left_ok && right_ok {
            return true;
        }
        let step = hay[start..].chars().next().map_or(1, char::len_utf8);
        offset = start + step;
    }
    false
}

fn hardware_mismatch(
    matcher: &Value,
    min_tesserax: &MinTesserax,
    engine: Option<&semver::Version>,
    rdma: bool,
    n: &Node,
) -> Option<String> {
    let m = matcher;
    let text = |k: &str| m[k].as_str().unwrap_or_default();
    if !text("backend").is_empty() && !text("backend").eq_ignore_ascii_case(&n.backend) {
        return Some(format!("backend {} (need {})", n.backend, text("backend")));
    }
    if !device_matches(&n.device, text("device_match")) {
        return Some(format!("device mismatch (need {})", text("device_match")));
    }
    if !text("arch_match").is_empty() {
        let opts = glob::MatchOptions {
            case_sensitive: false,
            ..Default::default()
        };
        let want = text("arch_match");
        let matches_device = glob::Pattern::new(want).is_ok_and(|p| p.matches_with(&n.arch, opts));
        let matches_host = n.backend == "host"
            && !n.host_arch.is_empty()
            && glob::Pattern::new(canonical_cpu_arch(want))
                .is_ok_and(|p| p.matches_with(canonical_cpu_arch(&n.host_arch), opts));
        if !matches_device && !matches_host {
            return Some(format!("arch mismatch (need {want})"));
        }
    }
    let mut want_shares: Option<bool> = None;
    for k in ["sharesHostMemory", "shares_host_memory", "integrated"] {
        let Some(v) = m.get(k).filter(|v| !v.is_null()) else {
            continue;
        };
        let Some(b) = v.as_bool() else {
            return Some("invalid sharesHostMemory matcher".into());
        };
        if let Some(prev) = want_shares
            && prev != b
        {
            return Some("conflicting sharesHostMemory matcher".into());
        }
        want_shares = Some(b);
    }
    if let Some(want_shares) = want_shares
        && n.shares_host != want_shares
    {
        return Some(if want_shares {
            "requires unified memory".into()
        } else {
            "requires discrete memory".into()
        });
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
    if let Some(reason) = min_tesserax_mismatch(min_tesserax, engine) {
        return Some(reason);
    }
    if rdma && n.rdma_net.is_none() {
        return Some("no RDMA".into());
    }
    None
}

/// Whether `node`'s hardware satisfies a variant's `match` and `min_tesserax` (used by prewarm).
pub fn variant_matches_node(
    cluster: &Value,
    node: &Value,
    matcher: &Value,
    min_tesserax: Option<&str>,
) -> bool {
    let spec = &cluster["spec"];
    let info = Node::new(spec, node, &[]);
    let image = spec["engine"]["image"].as_str().unwrap_or_default();
    let engine = image_engine_version(image);
    let min = parse_min_tesserax(min_tesserax);
    hardware_mismatch(matcher, &min, engine.as_ref(), false, &info).is_none()
}

/// Whether `replica`'s recorded variant is still valid for `model` on `node`.
pub fn replica_variant_ok(cluster: &Value, model: &Value, node: &Value, replica: &Value) -> bool {
    let Some(req) = Req::new(cluster, model) else {
        return true;
    };
    let info = Node::new(&cluster["spec"], node, &[]);
    req.variant_ok(replica, &info)
}

/// Whether `replica`'s entire rank group (`nodes`, in rank order) is valid together for `model`:
/// every rank matches the same selected variant, satisfies `nodeClass`, and (when `ranks > 1`)
/// belongs to the same `(class, rdma_net)` homogeneity group as `choose`.
pub fn replica_group_ok(cluster: &Value, model: &Value, nodes: &[&Value], replica: &Value) -> bool {
    let Some(req) = Req::new(cluster, model) else {
        return true;
    };
    let spec = &cluster["spec"];
    let infos: Vec<Node> = nodes.iter().map(|n| Node::new(spec, n, &[])).collect();
    let refs: Vec<&Node> = infos.iter().collect();
    req.rank_group_ok(replica, &refs)
}

fn normalized_knobs(v: &Value) -> BTreeMap<&str, &Value> {
    v.as_object()
        .into_iter()
        .flatten()
        .filter(|(_, val)| !val.is_null() && val.as_str() != Some(""))
        .map(|(k, val)| (k.as_str(), val))
        .collect()
}

/// Whether `spec.variants` entry `v` equals the top-level recipe, profile, knobs and budget.
fn variant_matches_top_level(model: &Value, v: &Value) -> bool {
    let top_toml = model["spec"]["recipe"]["toml"].as_str().unwrap_or_default();
    let v_toml = v["recipe"]["toml"].as_str().unwrap_or_default();
    let top_profile = model["spec"]["profile"].as_str().filter(|p| !p.is_empty());
    let v_profile = v["profile"].as_str().filter(|p| !p.is_empty());
    v_toml == top_toml
        && v_profile == top_profile
        && v["memoryBytes"].as_u64() == model["spec"]["memoryBytes"].as_u64()
        && crate::model_pod::discrete_host_memory_bytes(v["hostMemoryBytes"].as_u64())
            == crate::model_pod::discrete_host_memory_bytes(
                model["spec"]["hostMemoryBytes"].as_u64(),
            )
        && normalized_knobs(&v["knobs"]) == normalized_knobs(&model["spec"]["knobs"])
}

impl Req {
    fn new(cluster: &Value, model: &Value) -> Option<Self> {
        let spec = &cluster["spec"];
        let ann = |k: &str| model["metadata"]["annotations"][k].as_str();
        let image = Some(model["spec"]["image"].as_str().unwrap_or_default())
            .filter(|i| !i.is_empty())
            .or(spec["engine"]["image"].as_str())
            .unwrap_or_default();
        let model_name = name(model);
        let raw_variants = array(&model["spec"]["variants"]);
        let variants = if raw_variants.is_empty() {
            let budget = model["spec"]["memoryBytes"].as_u64().filter(|b| *b > 0)?;
            let toml = model["spec"]["recipe"]["toml"].as_str().unwrap_or_default();
            let profile = model["spec"]["profile"].as_str().filter(|p| !p.is_empty());
            vec![Variant {
                name: None,
                budget,
                host_budget: crate::model_pod::discrete_host_memory_bytes(
                    model["spec"]["hostMemoryBytes"].as_u64(),
                )
                .unwrap_or(0),
                matcher: ann(MATCH)
                    .and_then(|m| serde_json::from_str(m).ok())
                    .unwrap_or(Value::Null),
                min_tesserax: parse_min_tesserax(ann(MIN_TESSERAX)),
                requires_p2p: crate::catalog::recipe_requires_p2p(toml, profile, model_name),
            }]
        } else {
            let mut list = Vec::with_capacity(raw_variants.len());
            for v in raw_variants {
                let vname = v["name"].as_str().filter(|s| !s.is_empty())?;
                let budget = v["memoryBytes"].as_u64().filter(|b| *b > 0)?;
                let toml = v["recipe"]["toml"].as_str().unwrap_or_default();
                let profile = v["profile"].as_str().filter(|p| !p.is_empty());
                list.push(Variant {
                    name: Some(vname.to_string()),
                    budget,
                    host_budget: crate::model_pod::discrete_host_memory_bytes(
                        v["hostMemoryBytes"].as_u64(),
                    )
                    .unwrap_or(0),
                    matcher: v["match"].clone(),
                    min_tesserax: parse_min_tesserax(v["minTesserax"].as_str()),
                    requires_p2p: crate::catalog::recipe_requires_p2p(toml, profile, model_name),
                });
            }
            list
        };
        Some(Self {
            model: model_name.to_string(),
            ns: model["metadata"]["namespace"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            ranks: model["spec"]["ranks"].as_u64().unwrap_or(1).max(1) as usize,
            rdma: ann(REQUIRES_RDMA) == Some("true"),
            p2p_enabled: crate::catalog::p2p_enabled(cluster),
            node_class: model["spec"]["placement"]["nodeClass"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(String::from),
            engine: image_engine_version(image),
            variants,
        })
    }

    fn has_variants(&self) -> bool {
        self.variants.first().is_some_and(|v| v.name.is_some())
    }

    fn sort_budget(&self) -> u64 {
        self.variants.iter().map(|v| v.budget).max().unwrap_or(0)
    }

    fn pod_key(&self, replica: usize, rank: usize) -> String {
        format!("{}/{}-{replica}-{rank}", self.ns, self.model)
    }

    /// Whether the node's class is the one the model asks for.
    fn class_ok(&self, class: &str) -> bool {
        self.node_class.as_deref().is_none_or(|c| c == class)
    }

    /// Homogeneity grouping key matching `choose`: all ranks of a multi-rank replica must share
    /// the same `(class, rdma_net)` group (with `rdma_net` required when `self.rdma` is set).
    fn group_key<'a>(&self, n: &'a Node) -> Option<(&'a str, &'a str)> {
        if self.rdma {
            let net = n.rdma_net.as_deref()?;
            Some((&n.class, net))
        } else {
            Some((&n.class, ""))
        }
    }

    fn group_homogeneous(&self, rank_nodes: &[&Node]) -> bool {
        if self.ranks <= 1 {
            return true;
        }
        let Some(first) = rank_nodes.first().and_then(|n| self.group_key(n)) else {
            return false;
        };
        rank_nodes[1..]
            .iter()
            .all(|n| self.group_key(n) == Some(first))
    }

    fn variant_hardware_mismatch(&self, v: &Variant, n: &Node) -> Option<String> {
        if !self.p2p_enabled && v.requires_p2p {
            return Some(crate::catalog::P2P_DISABLED_MSG.into());
        }
        hardware_mismatch(
            &v.matcher,
            &v.min_tesserax,
            self.engine.as_ref(),
            self.rdma,
            n,
        )
    }

    /// Whether `holder` (a replica or `next` status) has a variant that is still valid on `n`.
    fn variant_ok(&self, holder: &Value, n: &Node) -> bool {
        let recorded = holder["variant"].as_str().filter(|v| !v.is_empty());
        if !self.has_variants() {
            return recorded.is_none()
                && self.variants.first().is_some_and(|v| {
                    (self.p2p_enabled || !v.requires_p2p)
                        && min_tesserax_mismatch(&v.min_tesserax, self.engine.as_ref()).is_none()
                });
        }
        let Some(vname) = recorded else {
            return false;
        };
        self.variants
            .iter()
            .find(|v| v.name.as_deref() == Some(vname))
            .is_some_and(|v| self.variant_hardware_mismatch(v, n).is_none())
    }

    /// Validates an entire rank group together: every rank satisfies `nodeClass` and the same
    /// selected variant, and multi-rank assignments stay on one homogeneous `(class, rdma_net)`
    /// group.
    fn rank_group_ok(&self, holder: &Value, rank_nodes: &[&Node]) -> bool {
        if rank_nodes.len() != self.ranks {
            return false;
        }
        if !rank_nodes
            .iter()
            .all(|n| self.class_ok(&n.class) && self.variant_ok(holder, n))
        {
            return false;
        }
        self.group_homogeneous(rank_nodes)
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

    let mut live_pods: HashSet<(usize, String)> = HashSet::new();
    let mut pod_host_mem: HashMap<(usize, String), u64> = HashMap::new();
    for pod in pods {
        let phase = pod["status"]["phase"].as_str().unwrap_or_default();
        let Some(&i) = pod["spec"]["nodeName"].as_str().and_then(|n| idx.get(n)) else {
            continue;
        };
        if phase == "Succeeded" || phase == "Failed" {
            continue;
        }
        if pod["metadata"]["labels"][MODEL_LABEL].is_string() {
            let key = format!(
                "{}/{}",
                pod["metadata"]["namespace"].as_str().unwrap_or_default(),
                name(pod)
            );
            live_pods.insert((i, key.clone()));
            if !infos[i].shares_host {
                pod_host_mem.insert((i, key.clone()), pod_host_memory_bytes(pod));
            }
            if !infos[i].resource.is_empty() {
                infos[i].pods.insert(key);
            }
        } else if !infos[i].resource.is_empty() && requested(pod, &infos[i].resource) > 0 {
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
        let Some(req) = Req::new(cluster, model) else {
            continue;
        };
        let ha = crate::maintenance::ha_eligible(cluster, model);
        // Cordoned or wrong-class nodes move; with HA, open `next` until the node is hard lost.
        let soft_move = |n: &str| {
            idx.get(n)
                .is_some_and(|&i| unschedulable[i] || !req.class_ok(&infos[i].class))
        };
        todo.extend(sync_replicas(
            model,
            mi,
            &req,
            &infos,
            &idx,
            &pod_host_mem,
            ha,
            &hard_lost,
            &soft_move,
            now,
        ));
        reqs.insert(mi, req);
    }

    // Charge every assigned rank atomically per replica:
    // - Pass 1: Manual models, live/complete Auto replicas, and legacy (zero-host, no-live-successor) Auto replicas.
    // - Sub-pass 2a: Missing Auto primaries that have an eligible LIVE HA successor (promoted before any missing primary reserves capacity).
    // - Sub-pass 2b: Remaining missing Auto primaries with discrete host budgets (revalidated atomically across all ranks).
    // - Pass 3: Remaining in-flight HA successors.
    let mut hosts: Hosts = HashMap::new();
    let mut auto_groups: std::collections::BTreeMap<(usize, usize), Vec<Assignment>> =
        std::collections::BTreeMap::new();
    let mut pending_successors: Vec<(usize, Assignment)> = vec![];
    for (mi, model) in models.iter().enumerate() {
        let ns = model["metadata"]["namespace"].as_str().unwrap_or_default();
        for a in assignments(model) {
            if a.successor && reqs.contains_key(&mi) {
                pending_successors.push((mi, a));
                continue;
            }
            if !a.successor && reqs.contains_key(&mi) {
                auto_groups.entry((mi, a.replica)).or_default().push(a);
                continue;
            }
            let Some(&i) = idx.get(&a.node) else { continue };
            let pod_key = format!("{ns}/{}", a.pod);
            let pod_present = live_pods.contains(&(i, pod_key.clone()));
            let live_pod = pod_host_mem.get(&(i, pod_key.clone())).copied();
            let host_budget = live_pod.unwrap_or(a.host_budget);
            infos[i].alloc += a.budget.unwrap_or(a.resident);
            infos[i].charge_host(host_budget, !a.running || !pod_present);
            infos[i].pods.insert(pod_key);
            add_host(&mut hosts, mi, i, a.replica);
        }
    }
    type PrechargedRank = (usize, u64, u64, bool, String);
    type PendingAutoGroup = ((usize, usize), Vec<PrechargedRank>, Vec<Assignment>);
    let mut pending_auto: Vec<PendingAutoGroup> = Vec::new();
    for ((mi, rep_idx), group) in auto_groups {
        let ns = models[mi]["metadata"]["namespace"]
            .as_str()
            .unwrap_or_default();
        let has_missing_rank = group.iter().any(|a| {
            idx.get(&a.node)
                .is_some_and(|&i| !live_pods.contains(&(i, format!("{ns}/{}", a.pod))))
        });
        let needs_host_check = group.iter().any(|a| {
            idx.get(&a.node).is_some_and(|&i| {
                !live_pods.contains(&(i, format!("{ns}/{}", a.pod)))
                    && !infos[i].shares_host
                    && a.host_budget > 0
            })
        });
        let has_live_succ = has_missing_rank
            && pending_successors
                .iter()
                .find(|(pm, pa)| *pm == mi && pa.replica == rep_idx)
                .is_some_and(|(_, sa)| {
                    idx.get(&sa.node)
                        .is_some_and(|&ni| live_pods.contains(&(ni, format!("{ns}/{}", sa.pod))))
                });
        if needs_host_check || has_live_succ {
            // Preserve LIVE rank reservations immediately so no earlier missing primary can
            // oversubscribe a node holding a live rank of a partial replica; if validation fails
            // or a successor replaces this replica, roll these pre-charges back atomically.
            let mut precharged = Vec::new();
            let mut missing = Vec::new();
            for a in group {
                let Some(&i) = idx.get(&a.node) else { continue };
                let pod_key = format!("{ns}/{}", a.pod);
                if live_pods.contains(&(i, pod_key.clone())) {
                    let live_pod = pod_host_mem.get(&(i, pod_key.clone())).copied();
                    let host_budget = live_pod.unwrap_or(a.host_budget);
                    let mem = a.budget.unwrap_or(a.resident);
                    let fresh_host = !a.running;
                    infos[i].alloc += mem;
                    infos[i].charge_host(host_budget, fresh_host);
                    infos[i].pods.insert(pod_key.clone());
                    add_host(&mut hosts, mi, i, a.replica);
                    precharged.push((i, mem, host_budget, fresh_host, pod_key));
                } else {
                    missing.push(a);
                }
            }
            pending_auto.push(((mi, rep_idx), precharged, missing));
            continue;
        }
        for a in group {
            let Some(&i) = idx.get(&a.node) else { continue };
            let pod_key = format!("{ns}/{}", a.pod);
            let pod_present = live_pods.contains(&(i, pod_key.clone()));
            let live_pod = pod_host_mem.get(&(i, pod_key.clone())).copied();
            // Prefer the live Pod's explicit host-budget annotation when present (0 for legacy pods)
            // so in-flight HA serving pods retain their real reservation until replaced.
            let host_budget = live_pod.unwrap_or(a.host_budget);
            infos[i].alloc += a.budget.unwrap_or(a.resident);
            infos[i].charge_host(host_budget, !a.running || !pod_present);
            infos[i].pods.insert(pod_key);
            add_host(&mut hosts, mi, i, a.replica);
        }
    }
    let rollback_precharged = |mi: usize,
                               rep_idx: usize,
                               precharged: &[PrechargedRank],
                               infos: &mut [Node],
                               hosts: &mut Hosts| {
        for (i, mem, host_budget, fresh_host, pod_key) in precharged {
            infos[*i].alloc = infos[*i].alloc.saturating_sub(*mem);
            infos[*i].release_host(*host_budget, *fresh_host);
            infos[*i].pods.remove(pod_key);
            remove_host(hosts, mi, *i, rep_idx);
        }
    };
    // Check if an in-flight HA successor for `(mi, rep_idx)` is eligible to replace a missing primary.
    let eval_succ = |mi: usize,
                     rep_idx: usize,
                     require_live: bool,
                     models: &[Value],
                     infos: &[Node],
                     pending_successors: &[(usize, Assignment)]| {
        let pos = array(&models[mi]["status"]["replicas"])
            .iter()
            .position(|r| r["index"].as_u64() == Some(rep_idx as u64))?;
        let si = pending_successors
            .iter()
            .position(|(pm, pa)| *pm == mi && pa.replica == rep_idx)?;
        let sa = &pending_successors[si].1;
        let ni = *idx.get(&sa.node)?;
        let req = &reqs[&mi];
        let ha = crate::maintenance::ha_eligible(cluster, &models[mi]);
        let entry = &models[mi]["status"]["replicas"][pos];
        if !ha || req.ranks != 1 || !entry["next"].is_object() {
            return None;
        }
        if hard_lost(&sa.node)
            || unschedulable[ni]
            || !req.class_ok(&infos[ni].class)
            || !req.variant_ok(&entry["next"], &infos[ni])
        {
            return None;
        }
        let ns = models[mi]["metadata"]["namespace"]
            .as_str()
            .unwrap_or_default();
        let next_pod_key = format!("{ns}/{}", sa.pod);
        let is_live = live_pods.contains(&(ni, next_pod_key.clone()));
        if require_live && !is_live {
            return None;
        }
        let next_live = pod_host_mem.get(&(ni, next_pod_key.clone())).copied();
        let fits = if is_live {
            match next_live {
                Some(live) => {
                    sa.host_budget <= live
                        && (infos[ni].shares_host
                            || live == 0
                            || infos[ni]
                                .host
                                .is_none_or(|t| infos[ni].host_alloc.saturating_add(live) <= t))
                }
                None => infos[ni].shares_host || infos[ni].host_fits(sa.host_budget),
            }
        } else {
            infos[ni].host_fits(sa.host_budget)
        };
        fits.then_some((
            si,
            pos,
            ni,
            next_pod_key,
            next_live.unwrap_or(sa.host_budget),
        ))
    };

    let charge_or_requeue_successor = |mi: usize,
                                       a: Assignment,
                                       models: &mut [Value],
                                       infos: &mut [Node],
                                       hosts: &mut Hosts,
                                       todo: &mut Vec<Todo>| {
        let Some(&i) = idx.get(&a.node) else { return };
        let ns = models[mi]["metadata"]["namespace"]
            .as_str()
            .unwrap_or_default();
        let pod_key = format!("{ns}/{}", a.pod);
        let pod_present = live_pods.contains(&(i, pod_key.clone()));
        let live_pod = pod_host_mem.get(&(i, pod_key.clone())).copied();
        let host_budget = live_pod.unwrap_or(a.host_budget).max(a.host_budget);
        let host_over = !a.running
            && match live_pod {
                Some(live) if a.host_budget <= live => {
                    !infos[i].shares_host
                        && host_budget > 0
                        && infos[i].host.is_some_and(|total| {
                            infos[i].host_alloc.saturating_add(host_budget) > total
                        })
                }
                _ => !infos[i].host_fits(host_budget),
            };
        if host_over {
            if let Some(pos) = array(&models[mi]["status"]["replicas"])
                .iter()
                .position(|r| r["index"].as_u64() == Some(a.replica as u64))
            {
                let next = object(&mut models[mi]["status"]["replicas"][pos]["next"]);
                next.insert("ranks".into(), json!([]));
                next.insert("state".into(), "pending".into());
                next.remove("message");
                next.remove("variant");
                todo.push(Todo {
                    model: mi,
                    pos,
                    index: a.replica,
                    prev_ids: vec![],
                    successor: true,
                });
            }
            return;
        }
        infos[i].alloc += a.budget.unwrap_or(a.resident);
        infos[i].charge_host(host_budget, !a.running || !pod_present);
        infos[i].pods.insert(pod_key);
        add_host(hosts, mi, i, a.replica);
    };

    // Sub-pass 2a: promote and charge eligible LIVE successors of missing primaries, then
    // pre-charge retained LIVE successors whose primaries are serving, BEFORE Sub-pass 2b
    // reserves capacity for any missing primary (order-independent across models).
    let mut remaining_auto = Vec::new();
    for ((mi, rep_idx), precharged, missing) in pending_auto {
        if let Some((si, pos, ni, next_pod_key, eff_host)) =
            eval_succ(mi, rep_idx, true, models, &infos, &pending_successors)
        {
            rollback_precharged(mi, rep_idx, &precharged, &mut infos, &mut hosts);
            let sa = pending_successors.remove(si).1;
            let req = &reqs[&mi];
            let start_seq = models[mi]["spec"]["startSeq"].as_u64().unwrap_or(0);
            let entry = &mut models[mi]["status"]["replicas"][pos];
            promote_next(entry, start_seq, req.has_variants(), now);
            todo.retain(|t| !(t.model == mi && t.index == rep_idx && t.successor));
            infos[ni].alloc += sa.budget.unwrap_or(sa.resident);
            infos[ni].charge_host(eff_host, !sa.running);
            infos[ni].pods.insert(next_pod_key);
            add_host(&mut hosts, mi, ni, rep_idx);
        } else {
            remaining_auto.push(((mi, rep_idx), precharged, missing));
        }
    }
    let deferred_primaries: HashSet<(usize, usize)> =
        remaining_auto.iter().map(|(k, _, _)| *k).collect();
    let mut remaining_successors = Vec::new();
    for (mi, a) in pending_successors {
        let ns = models[mi]["metadata"]["namespace"]
            .as_str()
            .unwrap_or_default();
        let is_live = idx
            .get(&a.node)
            .is_some_and(|&i| live_pods.contains(&(i, format!("{ns}/{}", a.pod))));
        if is_live && !deferred_primaries.contains(&(mi, a.replica)) {
            charge_or_requeue_successor(mi, a, models, &mut infos, &mut hosts, &mut todo);
        } else {
            remaining_successors.push((mi, a));
        }
    }
    let mut pending_successors = remaining_successors;

    // Sub-pass 2b: validate remaining missing primaries atomically across all missing ranks,
    // rolling back any pre-charged live ranks if the replica fails host fit or promotes a successor.
    for ((mi, rep_idx), precharged, missing) in remaining_auto {
        let ns = models[mi]["metadata"]["namespace"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let mut needed: HashMap<usize, u64> = HashMap::new();
        for a in &missing {
            if let Some(&i) = idx.get(&a.node)
                && !infos[i].shares_host
                && a.host_budget > 0
            {
                *needed.entry(i).or_default() = needed
                    .get(&i)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(a.host_budget);
            }
        }
        let host_over = needed.iter().any(|(&i, &bytes)| !infos[i].host_fits(bytes));
        if host_over {
            rollback_precharged(mi, rep_idx, &precharged, &mut infos, &mut hosts);
            if let Some((si, pos, ni, next_pod_key, eff_host)) =
                eval_succ(mi, rep_idx, false, models, &infos, &pending_successors)
            {
                let sa = pending_successors.remove(si).1;
                let req = &reqs[&mi];
                let start_seq = models[mi]["spec"]["startSeq"].as_u64().unwrap_or(0);
                let entry = &mut models[mi]["status"]["replicas"][pos];
                promote_next(entry, start_seq, req.has_variants(), now);
                todo.retain(|t| !(t.model == mi && t.index == rep_idx && t.successor));
                let succ_present = live_pods.contains(&(ni, next_pod_key.clone()));
                infos[ni].alloc += sa.budget.unwrap_or(sa.resident);
                infos[ni].charge_host(eff_host, !sa.running || !succ_present);
                infos[ni].pods.insert(next_pod_key);
                add_host(&mut hosts, mi, ni, rep_idx);
                continue;
            }
            if let Some(si) = pending_successors
                .iter()
                .position(|(pm, pa)| *pm == mi && pa.replica == rep_idx)
            {
                pending_successors.remove(si);
            }
            todo.retain(|t| !(t.model == mi && t.index == rep_idx && t.successor));
            if let Some(pos) = array(&models[mi]["status"]["replicas"])
                .iter()
                .position(|r| r["index"].as_u64() == Some(rep_idx as u64))
            {
                let entry = &mut models[mi]["status"]["replicas"][pos];
                let prev_ids = array(&entry["ranks"])
                    .iter()
                    .map(|r| r["instanceId"].as_str().map(String::from))
                    .collect();
                entry["ranks"] = json!([]);
                object(entry).remove("next");
                unplaced(entry);
                todo.push(Todo {
                    model: mi,
                    pos,
                    index: rep_idx,
                    prev_ids,
                    successor: false,
                });
            }
            continue;
        }
        for a in missing {
            let Some(&i) = idx.get(&a.node) else { continue };
            let pod_key = format!("{ns}/{}", a.pod);
            infos[i].alloc += a.budget.unwrap_or(a.resident);
            infos[i].charge_host(a.host_budget, true);
            infos[i].pods.insert(pod_key);
            add_host(&mut hosts, mi, i, a.replica);
        }
    }
    for (mi, a) in pending_successors {
        charge_or_requeue_successor(mi, a, models, &mut infos, &mut hosts, &mut todo);
    }

    todo.sort_by(|a, b| {
        let (ra, rb) = (&reqs[&a.model], &reqs[&b.model]);
        rb.sort_budget()
            .cmp(&ra.sort_budget())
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
            if !entry["next"].is_object() {
                continue;
            }
            let cur_node = entry["ranks"][0]["node"]
                .as_str()
                .and_then(|n| idx.get(n).copied());
            let allow_current = entry["next"]["reason"].as_str() != Some("move");
            let own = allow_current.then_some(t.index);
            let eligible_map: HashMap<usize, usize> = (0..infos.len())
                .filter_map(|i| {
                    if failed.contains(&infos[i].name)
                        || hosts_other(&hosts, t.model, i, own)
                        || (!allow_current && cur_node == Some(i))
                    {
                        return None;
                    }
                    fits(req, &infos[i], t.index, true).map(|vi| (i, vi))
                })
                .collect();
            let eligible: Vec<usize> = (0..infos.len())
                .filter(|i| eligible_map.contains_key(i))
                .collect();
            let chosen = if allow_current && cur_node.is_some_and(|c| eligible_map.contains_key(&c))
            {
                cur_node.map(|c| vec![c])
            } else {
                choose(req, &infos, eligible.clone())
            };
            match chosen {
                Some(chosen) => {
                    let variant = &req.variants[eligible_map[&chosen[0]]];
                    assign_successor(entry, req, variant, &t, chosen[0], &mut infos, &mut hosts);
                }
                None => {
                    // No rebalancing on behalf of a successor: keep serving the old pod.
                    let msg = explain_no_fit(
                        req, t.model, t.index, true, own, &failed, &eligible, &infos, &hosts,
                    );
                    let next = object(&mut entry["next"]);
                    next.remove("variant");
                    next.insert("state".into(), "pending".into());
                    next.insert("ranks".into(), json!([]));
                    next.insert("message".into(), msg.into());
                }
            }
            continue;
        }
        let eligible_map: HashMap<usize, usize> = (0..infos.len())
            .filter_map(|i| {
                if failed.contains(&infos[i].name) || hosts_other(&hosts, t.model, i, None) {
                    return None;
                }
                fits(req, &infos[i], t.index, false).map(|vi| (i, vi))
            })
            .collect();
        let eligible: Vec<usize> = (0..infos.len())
            .filter(|i| eligible_map.contains_key(i))
            .collect();
        let picked = if req.ranks == 1 {
            choose(req, &infos, eligible.clone())
                .map(|chosen| (chosen.clone(), eligible_map[&chosen[0]]))
        } else {
            // Every rank of a multi-rank replica must share the same matching variant on one
            // homogeneous `(class, rdma_net)` group.
            req.variants.iter().enumerate().find_map(|(vi, v)| {
                let var_eligible: Vec<usize> = (0..infos.len())
                    .filter(|&i| {
                        !failed.contains(&infos[i].name)
                            && !hosts_other(&hosts, t.model, i, None)
                            && variant_fits(req, v, &infos[i], t.index, false)
                    })
                    .collect();
                choose(req, &infos, var_eligible).map(|chosen| (chosen, vi))
            })
        };
        match picked {
            Some((chosen, vi)) => {
                let variant = &req.variants[vi];
                assign_replica(
                    entry, req, variant, &t, &chosen, &mut infos, &mut hosts, now,
                );
            }
            None => {
                if let Some(outcome) = try_rebalance(
                    cluster,
                    &t,
                    req,
                    &failed,
                    &reqs,
                    &pod_host_mem,
                    &live_pods,
                    models,
                    &mut infos,
                    &mut hosts,
                    now,
                ) {
                    let entry = &mut models[t.model]["status"]["replicas"][t.pos];
                    match outcome {
                        RebalanceOutcome::Placed(chosen, vi) => {
                            assign_replica(
                                entry,
                                req,
                                &req.variants[vi],
                                &t,
                                &chosen,
                                &mut infos,
                                &mut hosts,
                                now,
                            );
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

#[allow(clippy::too_many_arguments)]
fn assign_replica(
    entry: &mut Value,
    req: &Req,
    variant: &Variant,
    t: &Todo,
    chosen: &[usize],
    infos: &mut [Node],
    hosts: &mut Hosts,
    now: i64,
) {
    let mut ranks = vec![];
    for (rank, &i) in chosen.iter().enumerate() {
        infos[i].alloc += variant.budget;
        infos[i].fresh += variant.budget;
        infos[i].charge_host(variant.host_budget, true);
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
    match &variant.name {
        Some(v) => {
            o.insert("variant".into(), v.clone().into());
        }
        None => {
            o.remove("variant");
        }
    }
    o.insert("attempts".into(), 0.into());
    o.insert("state".into(), "pending".into());
    o.insert("placedAt".into(), rfc3339(now).into());
    o.insert("ranks".into(), Value::Array(ranks));
}

fn assign_successor(
    entry: &mut Value,
    req: &Req,
    variant: &Variant,
    t: &Todo,
    node_i: usize,
    infos: &mut [Node],
    hosts: &mut Hosts,
) {
    let cur_pod = entry["ranks"][0]["pod"].as_str();
    let succ_pod = crate::model_pod::alternate_pod_name(&req.model, t.index as u32, 0, cur_pod);
    infos[node_i].alloc += variant.budget;
    infos[node_i].fresh += variant.budget;
    infos[node_i].charge_host(variant.host_budget, true);
    infos[node_i]
        .pods
        .insert(format!("{}/{}", req.ns, succ_pod));
    add_host(hosts, t.model, node_i, t.index);
    let next = object(&mut entry["next"]);
    next.remove("message");
    match &variant.name {
        Some(v) => {
            next.insert("variant".into(), v.clone().into());
        }
        None => {
            next.remove("variant");
        }
    }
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
    req: &Req,
    infos: &[Node],
    idx: &HashMap<String, usize>,
    pod_host_mem: &HashMap<(usize, String), u64>,
    ha: bool,
    hard_lost: &dyn Fn(&str) -> bool,
    soft_move: &dyn Fn(&str) -> bool,
    now: i64,
) -> Vec<Todo> {
    let want_ranks = req.ranks;
    let has_variants = req.has_variants();
    let variant_ok = |holder: &Value, n: &str| {
        idx.get(n)
            .is_some_and(|&i| req.variant_ok(holder, &infos[i]))
    };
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
        if e["state"].as_str() != Some("running")
            && e["startSeq"].as_u64().is_some_and(|q| q != start_seq)
        {
            object(&mut e).remove("failedNodes");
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
        let rank_nodes: Option<Vec<&Node>> = ranks
            .iter()
            .map(|r| {
                r["node"]
                    .as_str()
                    .and_then(|n| idx.get(n))
                    .map(|&i| &infos[i])
            })
            .collect();
        // A pinned replica whose model just gained `variants` adopts the first matching variant in
        // place only when every rank matches it, shares one homogeneous `(class, rdma_net)` group,
        // and its recipe, profile and knobs equal top-level.
        if has_variants
            && !ranks.is_empty()
            && !rank_count_changed
            && !crashed
            && !any_hard_lost
            && e["variant"].as_str().is_none_or(str::is_empty)
            && let Some(ref rnodes) = rank_nodes
            && req.group_homogeneous(rnodes)
            && let Some((vi, v)) = req.variants.iter().enumerate().find(|(_, v)| {
                rnodes.iter().all(|n| {
                    req.class_ok(&n.class) && req.variant_hardware_mismatch(v, n).is_none()
                })
            })
            && variant_matches_top_level(model, &array(&model["spec"]["variants"])[vi])
            && let Some(vname) = &v.name
        {
            object(&mut e).insert("variant".into(), vname.clone().into());
        }
        let ns = model["metadata"]["namespace"].as_str().unwrap_or_default();
        let next_pod_name = |next_val: &Value, cur_ranks: &[Value]| -> String {
            let cur_pod = cur_ranks.first().and_then(|r| r["pod"].as_str());
            array(&next_val["ranks"])
                .first()
                .and_then(|r| r["pod"].as_str())
                .filter(|s| !s.is_empty())
                .map(String::from)
                .unwrap_or_else(|| {
                    crate::model_pod::alternate_pod_name(name(model), index as u32, 0, cur_pod)
                })
        };
        let host_want = |replica_val: &Value| -> u64 {
            crate::model_pod::discrete_host_memory_bytes(
                crate::model_pod::variant_of(model, Some(replica_val)).host_memory_bytes,
            )
            .unwrap_or(0)
        };
        let group_ok = rank_nodes
            .as_deref()
            .is_some_and(|rnodes| req.rank_group_ok(&e, rnodes));
        let any_soft_move = !ranks.is_empty()
            && (ranks
                .iter()
                .any(|r| r["node"].as_str().is_some_and(soft_move))
                || !group_ok);
        let any_host_grew = !ranks.is_empty()
            && ranks.iter().enumerate().any(|(rk, r)| {
                r["node"]
                    .as_str()
                    .and_then(|n| idx.get(n).copied())
                    .is_some_and(|ni| {
                        let pod = r["pod"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .map(String::from)
                            .unwrap_or_else(|| {
                                crate::model_pod::pod_name(name(model), index as u32, rk as u32)
                            });
                        let want = host_want(&e);
                        pod_host_mem
                            .get(&(ni, format!("{ns}/{pod}")))
                            .is_some_and(|&live| want > live)
                    })
            });
        let ha_serving = ha && want_ranks == 1 && e["state"] == "running" && ranks.len() == 1;

        // If the old node died past failover while a healthy successor is already placed, adopt it.
        if ha
            && want_ranks == 1
            && !rank_count_changed
            && !crashed
            && any_hard_lost
            && e["next"].is_object()
            && e["next"]["ranks"][0]["node"].as_str().is_some_and(|n| {
                !hard_lost(n)
                    && !soft_move(n)
                    && variant_ok(&e["next"], n)
                    && idx.get(n).copied().is_some_and(|ni| {
                        let want = host_want(&e["next"]);
                        let pod = next_pod_name(&e["next"], &ranks);
                        match pod_host_mem.get(&(ni, format!("{ns}/{pod}"))) {
                            Some(&live) => want <= live,
                            None => infos[ni].host_fits(want),
                        }
                    })
            })
        {
            promote_next(&mut e, start_seq, has_variants, now);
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
            let moves = rank_count_changed
                || crashed
                || any_hard_lost
                || any_soft_move
                || (any_host_grew && e["state"] != "running");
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

        // A cordoned successor node is left to `advance_next`, which knows whether its pod is Ready.
        if ha && e["next"].is_object() {
            let next_ranks = array(&e["next"]["ranks"]).to_vec();
            let next_node = next_ranks.first().and_then(|r| r["node"].as_str());
            let node_bad = next_node.is_none_or(hard_lost);
            let variant_bad = next_node.is_some_and(|n| !variant_ok(&e["next"], n));
            let host_grew = next_node
                .and_then(|n| idx.get(n).copied())
                .is_some_and(|ni| {
                    let next_pod = next_pod_name(&e["next"], &ranks);
                    let want = host_want(&e["next"]);
                    pod_host_mem
                        .get(&(ni, format!("{ns}/{next_pod}")))
                        .is_some_and(|&live| want > live)
                });
            if !next_ranks.is_empty()
                && e["next"]["state"] != "running"
                && (node_bad || variant_bad || host_grew)
            {
                if node_bad && let Some(node) = next_node.filter(|s| !s.is_empty()) {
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
                next.remove("variant");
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

/// Promotes a placed HA `next` successor into the primary replica slot, preserving `instanceId`.
fn promote_next(e: &mut Value, start_seq: u64, has_variants: bool, now: i64) {
    let prev_id = e["ranks"][0]["instanceId"].as_str().map(String::from);
    let mut promoted = e["next"]["ranks"][0].clone();
    if let Some(id) = prev_id {
        promoted["instanceId"] = id.into();
    }
    let next_seq = e["next"]["startSeq"].as_u64().unwrap_or(start_seq);
    let next_state = e["next"]["state"].as_str().unwrap_or("pending").to_string();
    let next_variant = e["next"]["variant"].as_str().map(String::from);
    let o = object(e);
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
    match next_variant {
        Some(v) if has_variants => {
            o.insert("variant".into(), v.into());
        }
        _ => {
            o.remove("variant");
        }
    }
    o.insert("startSeq".into(), next_seq.into());
    o.insert("state".into(), next_state.into());
    o.insert("placedAt".into(), rfc3339(now).into());
    o.insert("ranks".into(), json!([promoted]));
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
        "variant",
    ] {
        o.remove(k);
    }
    o.insert("ranks".into(), json!([]));
}

struct Assignment {
    replica: usize,
    node: String,
    resident: u64,
    pod: String,
    budget: Option<u64>,
    host_budget: u64,
    running: bool,
    successor: bool,
}

/// Every assigned rank of a not failed or stopped replica, including in-flight HA successors.
/// Without a status entry (or ranks), `Manual` replicas count their `spec.placement.nodes`.
fn assignments(model: &Value) -> Vec<Assignment> {
    let model_name = name(model);
    let replicas = model["spec"]["replicas"].as_u64().unwrap_or(1) as usize;
    let start_seq = model["spec"]["startSeq"].as_u64().unwrap_or(1);
    let auto = model["spec"]["placement"]["mode"].as_str() == Some("Auto");
    let mut out = vec![];
    for replica in 0..replicas {
        let entry = array(&model["status"]["replicas"])
            .iter()
            .find(|e| e["index"].as_u64() == Some(replica as u64));
        let ranks = entry.map_or(&[][..], |e| array(&e["ranks"]));
        let manual_spec_nodes: Vec<&str> = if !auto {
            array(&model["spec"]["placement"]["nodes"][replica])
                .iter()
                .filter_map(Value::as_str)
                .collect()
        } else {
            vec![]
        };
        let manual_repinned = !auto
            && !manual_spec_nodes.is_empty()
            && manual_spec_nodes
                != ranks
                    .iter()
                    .filter_map(|r| r["node"].as_str())
                    .collect::<Vec<_>>();
        let manual_repin_restarts = manual_repinned
            && entry.is_some_and(|e| {
                e["state"].as_str() == Some("failed")
                    && !manual_spec_nodes.iter().all(|n| {
                        array(&e["failedNodes"])
                            .iter()
                            .filter_map(Value::as_str)
                            .any(|f| f == *n)
                    })
            });
        let restarting = entry.is_some_and(|e| {
            e["state"].as_str() != Some("running")
                && e["startSeq"].as_u64().is_some_and(|q| q != start_seq)
        });
        let recoverable_fail = entry.is_some_and(|e| {
            e["state"].as_str() == Some("failed") && e["reason"].as_str() == Some("no_free_port")
        });
        if entry.is_some_and(|e| {
            matches!(e["state"].as_str(), Some("failed" | "stopped"))
                && !restarting
                && !recoverable_fail
                && !manual_repin_restarts
        }) {
            continue;
        }
        if (ranks.iter().any(|r| r["node"].is_string()) && !manual_repinned) || auto {
            let eff = crate::model_pod::variant_of(model, entry);
            let running = entry.is_some_and(|e| e["state"].as_str() == Some("running"));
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
                    out.push(Assignment {
                        replica,
                        node: node.to_string(),
                        resident: r["residentBytes"].as_u64().unwrap_or(0),
                        pod,
                        budget: eff.memory_bytes,
                        host_budget: crate::model_pod::discrete_host_memory_bytes(
                            eff.host_memory_bytes,
                        )
                        .unwrap_or(0),
                        running,
                        successor: false,
                    });
                }
            }
            if let Some(e) = entry
                && !restarting
                && e["next"].is_object()
            {
                let next_eff = crate::model_pod::variant_of(model, Some(&e["next"]));
                let next_running = e["next"]["state"].as_str() == Some("running");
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
                        out.push(Assignment {
                            replica,
                            node: node.to_string(),
                            resident: r["residentBytes"].as_u64().unwrap_or(0),
                            pod,
                            budget: next_eff.memory_bytes,
                            host_budget: crate::model_pod::discrete_host_memory_bytes(
                                next_eff.host_memory_bytes,
                            )
                            .unwrap_or(0),
                            running: next_running,
                            successor: true,
                        });
                    }
                }
            }
        } else {
            let eff = crate::model_pod::variant_of(model, entry);
            for (rank, node) in array(&model["spec"]["placement"]["nodes"][replica])
                .iter()
                .enumerate()
            {
                if let Some(node) = node.as_str() {
                    out.push(Assignment {
                        replica,
                        node: node.to_string(),
                        resident: 0,
                        pod: crate::model_pod::pod_name(model_name, replica as u32, rank as u32),
                        budget: eff.memory_bytes,
                        host_budget: crate::model_pod::discrete_host_memory_bytes(
                            eff.host_memory_bytes,
                        )
                        .unwrap_or(0),
                        running: false,
                        successor: false,
                    });
                }
            }
        }
    }
    out
}

/// Whether one specific variant of `req` fits on `n` right now.
fn variant_fits(req: &Req, v: &Variant, n: &Node, replica: usize, successor: bool) -> bool {
    let (Some(total), Some(free)) = (n.total, n.free_now()) else {
        return false;
    };
    if !n.usable || !req.class_ok(&n.class) {
        return false;
    }
    if !n.resource.is_empty() {
        let held = !successor && (0..req.ranks).any(|r| n.pods.contains(&req.pod_key(replica, r)));
        if n.base_used + n.pods.len() as i64 + i64::from(!held) > n.slots {
            return false;
        }
    }
    let need = v.budget.saturating_add(n.headroom);
    req.variant_hardware_mismatch(v, n).is_none()
        && n.alloc.saturating_add(need) <= total
        && need <= free
        && n.host_fits(v.host_budget)
}

/// Returns the index of the first variant of `req` that fits on `n` right now, or `None`.
/// For an HA successor (`successor == true`), its slot is never treated as already held.
fn fits(req: &Req, n: &Node, replica: usize, successor: bool) -> Option<usize> {
    req.variants
        .iter()
        .position(|v| variant_fits(req, v, n, replica, successor))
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
    host_budget: u64,
    fresh_host: bool,
    failed: Vec<String>,
    pod_key: String,
}

enum RebalanceOutcome {
    Placed(Vec<usize>, usize),
    Waiting(String),
}

#[allow(clippy::too_many_arguments)]
fn collect_victims(
    cluster: &Value,
    target_model: usize,
    reqs: &HashMap<usize, Req>,
    pod_host_mem: &HashMap<(usize, String), u64>,
    live_pods: &HashSet<(usize, String)>,
    models: &[Value],
    idx: &HashMap<String, usize>,
    now: i64,
) -> Vec<Victim> {
    let mut victims = vec![];
    for (&mi, vreq) in reqs {
        // Single-rank Auto models only (strictly smaller than the target on the contested node is
        // enforced per candidate node): guarantees rebalancing can never cycle.
        // HA-eligible models are never evicted by rebalancing.
        if mi == target_model
            || vreq.ranks != 1
            || crate::maintenance::ha_eligible(cluster, &models[mi])
        {
            continue;
        }
        for (pos, r) in array(&models[mi]["status"]["replicas"]).iter().enumerate() {
            if r["state"].as_str() == Some("failed") {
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
            let eff = crate::model_pod::variant_of(&models[mi], Some(r));
            let budget = eff.memory_bytes.unwrap_or(vreq.variants[0].budget);
            let host_budget = pod_host_mem
                .get(&(node_i, pod_key.clone()))
                .copied()
                .unwrap_or_else(|| {
                    crate::model_pod::discrete_host_memory_bytes(eff.host_memory_bytes).unwrap_or(0)
                });
            let running = r["state"].as_str() == Some("running");
            let fresh_host = !running || !live_pods.contains(&(node_i, pod_key.clone()));
            victims.push(Victim {
                model: mi,
                pos,
                index,
                node: node_i,
                budget,
                host_budget,
                fresh_host,
                failed,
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

fn vram_and_slots_fit_projected(
    req: &Req,
    v: &Variant,
    n: &Node,
    replica: usize,
    freed_bytes: u64,
    freed_slots: i64,
) -> bool {
    let (Some(total), Some(free)) = (n.total, n.free_now()) else {
        return false;
    };
    let need = v.budget.saturating_add(n.headroom);
    let alloc_after = n.alloc.saturating_sub(freed_bytes);
    let free_after = free.saturating_add(freed_bytes).min(total);
    if alloc_after.saturating_add(need) > total || need > free_after {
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
fn variant_fits_projected(
    req: &Req,
    v: &Variant,
    n: &Node,
    replica: usize,
    freed_bytes: u64,
    freed_host_bytes: u64,
    freed_host_fresh: u64,
    freed_slots: i64,
) -> bool {
    n.usable
        && req.class_ok(&n.class)
        && req.variant_hardware_mismatch(v, n).is_none()
        && vram_and_slots_fit_projected(req, v, n, replica, freed_bytes, freed_slots)
        && n.host_fits_projected(v.host_budget, freed_host_bytes, freed_host_fresh)
}

#[allow(clippy::too_many_arguments)]
fn try_rebalance(
    cluster: &Value,
    t: &Todo,
    req: &Req,
    failed: &[String],
    reqs: &HashMap<usize, Req>,
    pod_host_mem: &HashMap<(usize, String), u64>,
    live_pods: &HashSet<(usize, String)>,
    models: &mut [Value],
    infos: &mut [Node],
    hosts: &mut Hosts,
    now: i64,
) -> Option<RebalanceOutcome> {
    let idx: HashMap<String, usize> = infos
        .iter()
        .enumerate()
        .map(|(i, n)| (n.name.clone(), i))
        .collect();
    let victims = collect_victims(
        cluster,
        t.model,
        reqs,
        pod_host_mem,
        live_pods,
        models,
        &idx,
        now,
    );
    if victims.is_empty() {
        return None;
    }

    // For a given `(node, variant)`, find the minimal victim indices on that node needed for
    // `tv` to fit once those victims leave (`Some(vec![])` if it already fits).
    let needed_for = |i: usize, tv: &Variant| -> Option<Vec<usize>> {
        let n = &infos[i];
        if !(n.usable
            && !failed.contains(&n.name)
            && !hosts_other(hosts, t.model, i, None)
            && req.class_ok(&n.class)
            && n.free_now().is_some())
        {
            return None;
        }
        if variant_fits(req, tv, n, t.index, false) {
            return Some(vec![]);
        }
        if !(req.variant_hardware_mismatch(tv, n).is_none()
            && n.total
                .is_some_and(|tot| tv.budget.saturating_add(n.headroom) <= tot)
            && (n.shares_host
                || tv.host_budget == 0
                || (n.host_free.is_some() && n.host.is_none_or(|tot| tv.host_budget <= tot))))
        {
            return None;
        }
        let mut picked = vec![];
        let mut freed_bytes = 0u64;
        let mut freed_host_bytes = 0u64;
        let mut freed_host_fresh = 0u64;
        let mut freed_slots = 0i64;
        for (vi, v) in victims.iter().enumerate() {
            if v.node != i || v.budget >= tv.budget {
                continue;
            }
            // When VRAM and GPU slots already fit, only discrete host RAM is short;
            // evicting a zero-host-budget victim cannot help and could break relocation.
            if v.host_budget == 0
                && vram_and_slots_fit_projected(req, tv, n, t.index, freed_bytes, freed_slots)
            {
                continue;
            }
            picked.push(vi);
            freed_bytes = freed_bytes.saturating_add(v.budget);
            freed_host_bytes = freed_host_bytes.saturating_add(v.host_budget);
            if v.fresh_host {
                freed_host_fresh = freed_host_fresh.saturating_add(v.host_budget);
            }
            freed_slots += 1;
            if variant_fits_projected(
                req,
                tv,
                n,
                t.index,
                freed_bytes,
                freed_host_bytes,
                freed_host_fresh,
                freed_slots,
            ) {
                return Some(picked);
            }
        }
        None
    };

    // Build candidate target sets: each single node for ranks==1, or the best `req.ranks` nodes
    // (fewest moves first, then freest) within each `(class, rdma_net)` group sharing one variant
    // for ranks>1.
    struct TargetSet {
        moves: usize,
        variant_idx: usize,
        targets: Vec<usize>,
        needed: HashMap<usize, Vec<usize>>,
    }
    let mut target_sets: Vec<TargetSet> = vec![];
    if req.ranks == 1 {
        for i in 0..infos.len() {
            if let Some((variant_idx, picked)) = req
                .variants
                .iter()
                .enumerate()
                .find_map(|(vi, tv)| needed_for(i, tv).map(|p| (vi, p)))
            {
                let moves = picked.len();
                let mut needed = HashMap::new();
                needed.insert(i, picked);
                target_sets.push(TargetSet {
                    moves,
                    variant_idx,
                    targets: vec![i],
                    needed,
                });
            }
        }
    } else {
        for (variant_idx, tv) in req.variants.iter().enumerate() {
            let mut needed_on: HashMap<usize, Vec<usize>> = HashMap::new();
            let mut candidates = vec![];
            for i in 0..infos.len() {
                if let Some(picked) = needed_for(i, tv) {
                    needed_on.insert(i, picked);
                    candidates.push(i);
                }
            }
            if candidates.len() < req.ranks {
                continue;
            }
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
                let needed = group.iter().map(|&i| (i, needed_on[&i].clone())).collect();
                target_sets.push(TargetSet {
                    moves,
                    variant_idx,
                    targets: group,
                    needed,
                });
            }
        }
    }
    if target_sets.is_empty() {
        return None;
    }
    target_sets.sort_by(|a, b| {
        a.moves
            .cmp(&b.moves)
            .then_with(|| a.variant_idx.cmp(&b.variant_idx))
            .then_with(|| {
                let fa: u64 = a.targets.iter().filter_map(|&i| infos[i].free_now()).sum();
                let fb: u64 = b.targets.iter().filter_map(|&i| infos[i].free_now()).sum();
                fb.cmp(&fa)
            })
    });

    struct RebalancePlan {
        variant_idx: usize,
        targets: Vec<usize>,
        /// `(victim_idx, dest_node_idx, dest_variant_idx)`
        relocations: Vec<(usize, usize, usize)>,
    }

    // Try each candidate target set and verify every evicted victim can be re-homed right now
    // onto a node outside the target set.
    let mut plan: Option<RebalancePlan> = None;
    for ts in target_sets {
        if ts.moves == 0 {
            continue;
        }
        let target_set: HashSet<usize> = ts.targets.iter().copied().collect();
        let mut sim_infos = infos.to_vec();
        let mut sim_hosts = hosts.clone();
        let mut relocations: Vec<(usize, usize, usize)> = vec![];
        let mut ok = true;
        for &src in &ts.targets {
            for &vi in &ts.needed[&src] {
                let v = &victims[vi];
                let vreq = &reqs[&v.model];
                let mut dests: Vec<(usize, usize)> = (0..sim_infos.len())
                    .filter_map(|j| {
                        if target_set.contains(&j)
                            || j == src
                            || v.failed.contains(&sim_infos[j].name)
                            || hosts_other(&sim_hosts, v.model, j, None)
                        {
                            return None;
                        }
                        fits(vreq, &sim_infos[j], v.index, false).map(|dvi| (j, dvi))
                    })
                    .collect();
                // Prefer smaller-total fitting nodes first (packs small models onto smaller GPUs),
                // then most free memory.
                dests.sort_by(|&(a, _), &(b, _)| {
                    sim_infos[a]
                        .total
                        .cmp(&sim_infos[b].total)
                        .then_with(|| sim_infos[b].free_now().cmp(&sim_infos[a].free_now()))
                        .then_with(|| sim_infos[a].name.cmp(&sim_infos[b].name))
                });
                let Some(&(dest, dest_vi)) = dests.first() else {
                    ok = false;
                    break;
                };
                let dest_var = &vreq.variants[dest_vi];
                sim_infos[src].alloc = sim_infos[src].alloc.saturating_sub(v.budget);
                sim_infos[src].release_host(v.host_budget, v.fresh_host);
                sim_infos[src].pods.remove(&v.pod_key);
                remove_host(&mut sim_hosts, v.model, src, v.index);

                sim_infos[dest].alloc += dest_var.budget;
                sim_infos[dest].fresh += dest_var.budget;
                sim_infos[dest].charge_host(dest_var.host_budget, true);
                sim_infos[dest].pods.insert(vreq.pod_key(v.index, 0));
                add_host(&mut sim_hosts, v.model, dest, v.index);
                relocations.push((vi, dest, dest_vi));
            }
            if !ok {
                break;
            }
        }
        if ok && !relocations.is_empty() {
            plan = Some(RebalancePlan {
                variant_idx: ts.variant_idx,
                targets: ts.targets,
                relocations,
            });
            break;
        }
    }

    let RebalancePlan {
        variant_idx,
        mut targets,
        relocations,
    } = plan?;
    // Apply victim relocations to models, infos, and hosts.
    let mut notes = vec![];
    for (vi, dest, dest_vi) in relocations {
        let v = &victims[vi];
        let vreq = &reqs[&v.model];
        let dest_var = &vreq.variants[dest_vi];
        let src = v.node;
        let src_name = infos[src].name.clone();
        let dest_name = infos[dest].name.clone();
        let entry = &mut models[v.model]["status"]["replicas"][v.pos];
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
        match &dest_var.name {
            Some(vname) => {
                o.insert("variant".into(), vname.clone().into());
            }
            None => {
                o.remove("variant");
            }
        }
        o.insert("attempts".into(), 0.into());
        o.insert("state".into(), "pending".into());
        o.insert("placedAt".into(), rfc3339(now).into());
        o.insert("ranks".into(), json!([r]));

        infos[src].alloc = infos[src].alloc.saturating_sub(v.budget);
        infos[src].release_host(v.host_budget, v.fresh_host);
        infos[src].pods.remove(&v.pod_key);
        remove_host(hosts, v.model, src, v.index);

        infos[dest].alloc += dest_var.budget;
        infos[dest].fresh += dest_var.budget;
        infos[dest].charge_host(dest_var.host_budget, true);
        infos[dest].pods.insert(vreq.pod_key(v.index, 0));
        add_host(hosts, v.model, dest, v.index);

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

    // If live free memory already suffices on every target node (e.g. blocked only by alloc/slot),
    // place the replica now; otherwise wait for evicted pods to exit and release live VRAM.
    if targets
        .iter()
        .all(|&i| variant_fits(req, &req.variants[variant_idx], &infos[i], t.index, false))
    {
        Some(RebalanceOutcome::Placed(targets, variant_idx))
    } else {
        Some(RebalanceOutcome::Waiting(truncate_message(format!(
            "Rebalancing: moving {} to free space",
            notes.join(", ")
        ))))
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
        let matching_variant = req
            .variants
            .iter()
            .filter(|v| req.variant_hardware_mismatch(v, n).is_none())
            .min_by_key(|v| v.budget);
        let Some(v) = matching_variant else {
            if let Some(hw) = req
                .variants
                .first()
                .and_then(|v| req.variant_hardware_mismatch(v, n))
            {
                hw_reasons.push(format!("{}: {hw}", n.name));
            }
            continue;
        };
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
        let need = v.budget.saturating_add(n.headroom);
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
        if !n.shares_host && v.host_budget > 0 {
            let Some(host_free) = n.host_free_now() else {
                matched.push((0, format!("{}: waiting for host memory report", n.name)));
                continue;
            };
            let host_avail = match n.host {
                Some(host_total) => host_free.min(host_total.saturating_sub(n.host_alloc)),
                None => host_free,
            };
            if host_avail < v.host_budget {
                matched.push((
                    host_avail,
                    format!(
                        "{}: {} host free (need {})",
                        n.name,
                        fmt_gib(host_avail),
                        fmt_gib(v.host_budget)
                    ),
                ));
                continue;
            }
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

    let msg = if req.ranks > 1 && !eligible.is_empty() {
        let ready_names: Vec<&str> = eligible.iter().map(|&i| infos[i].name.as_str()).collect();
        let group_label = if req.rdma { "RDMA group" } else { "node class" };
        matched.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let rest: Vec<&str> = matched.iter().take(2).map(|(_, s)| s.as_str()).collect();
        let same_variant = if req.has_variants() && ready_names.len() >= req.ranks {
            " matching the same variant"
        } else {
            ""
        };
        if rest.is_empty() {
            format!(
                "Need {} nodes in one {group_label}{same_variant} (only {} fit: {})",
                req.ranks,
                ready_names.len(),
                ready_names.join(", ")
            )
        } else {
            format!(
                "Need {} nodes in one {group_label}{same_variant} ({} fit; {})",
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

    truncate_message(msg)
}

fn truncate_message(mut msg: String) -> String {
    const MAX_LEN: usize = 260;
    const PREFIX_LEN: usize = MAX_LEN - 3;
    if msg.len() > MAX_LEN {
        let mut end = PREFIX_LEN;
        while end > 0 && !msg.is_char_boundary(end) {
            end -= 1;
        }
        msg.truncate(end);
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
pub(crate) fn requested(pod: &Value, resource: &str) -> i64 {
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

/// Explicit discrete-GPU host memory reservation stamped on a live model Pod.
/// Returns `0` for legacy pods created without an explicit `hostMemoryBytes` budget.
fn pod_host_memory_bytes(pod: &Value) -> u64 {
    pod["metadata"]["annotations"][crate::model_pod::ANN_HOST_MEMORY_BYTES]
        .as_str()
        .and_then(|s| s.parse::<u64>().ok())
        .and_then(|b| crate::model_pod::discrete_host_memory_bytes(Some(b)))
        .unwrap_or(0)
}

/// Lenient semver for engine image tags: optional leading `v`, missing minor or patch,
/// ignoring `-` or `+` suffixes (e.g. `0.8.2-cuda_12` -> `0.8.2`).
fn version(s: &str) -> Option<semver::Version> {
    let core = s.trim().strip_prefix('v').unwrap_or(s.trim());
    let core = core.split(['-', '+']).next().unwrap_or("");
    let mut parts: Vec<&str> = core.split('.').collect();
    if parts.is_empty() || parts.len() > 3 {
        return None;
    }
    parts.resize(3, "0");
    semver::Version::parse(&parts.join(".")).ok()
}

/// Strict semver for `min_tesserax` gates: optional leading `v`, missing minor or patch,
/// validating any `-pre`/`+build` suffix via `semver::Version::parse` before normalizing to core.
fn min_tesserax_version(s: &str) -> Option<semver::Version> {
    let trimmed = s.trim();
    let trimmed = trimmed.strip_prefix('v').unwrap_or(trimmed);
    let (core, suffix) = match trimmed.find(['-', '+']) {
        Some(i) => (&trimmed[..i], &trimmed[i..]),
        None => (trimmed, ""),
    };
    let mut parts: Vec<&str> = core.split('.').collect();
    if parts.is_empty() || parts.len() > 3 {
        return None;
    }
    parts.resize(3, "0");
    let parsed = semver::Version::parse(&format!("{}{suffix}", parts.join("."))).ok()?;
    Some(semver::Version::new(
        parsed.major,
        parsed.minor,
        parsed.patch,
    ))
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
    fn ha_replica_is_not_rebalanced_while_non_ha_still_is() {
        let cluster = cluster();
        let sized = |n: &str, free: u64, total: u64, addr: &str| {
            let mut x = node(n, free, addr);
            x["status"]["inventory"]["deviceMemoryBytes"] = json!(total * GIB);
            x
        };
        let running = |n: &str, gib: u64, on: &str, ha: bool| {
            let mut m = model(n, gib, 1);
            m["spec"]["rollout"] = json!({"highAvailability": ha});
            m["status"]["replicas"] = json!([{
                "index": 0, "startSeq": 1, "state": "running", "placedAt": rfc3339(NOW - 300),
                "ranks": [{"rank": 0, "node": on, "pod": format!("{n}-0-0"), "instanceId": format!("{n}0")}]
            }]);
            m
        };

        // Pass 1: small (HA) is skipped by collect_victims; big stays no_fit.
        let mut nodes = vec![
            sized("a", 75, 100, "10.0.0.1"),
            sized("b", 45, 50, "10.0.0.2"),
        ];
        let mut models = vec![running("small", 20, "a", true), model("big", 80, 1)];
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
        assert!(models[0]["status"]["replicas"][0].get("next").is_none());
        assert_eq!(models[1]["status"]["replicas"][0]["reason"], "no_fit");

        // Pass 2: turning HA off lets rebalancing evict small a -> b, then big lands on a.
        models[0]["spec"]["rollout"]["highAvailability"] = json!(false);
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW + 10);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("b"));
        assert_eq!(models[1]["status"]["replicas"][0]["reason"], "rebalancing");
        nodes[0]["status"]["live"]["deviceFreeBytes"] = json!(95 * GIB);
        nodes[1]["status"]["live"]["deviceFreeBytes"] = json!(25 * GIB);
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW + 20);
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("a"));

        // With both an HA replica (20 GiB on a) and a non-HA replica (30 GiB on b),
        // rebalancing skips the smaller HA replica and evicts the non-HA one instead.
        let mut nodes = vec![
            sized("a", 75, 100, "10.0.0.1"),
            sized("b", 65, 100, "10.0.0.2"),
        ];
        let mut models = vec![
            running("small", 20, "a", true),
            running("small2", 30, "b", false),
            model("big", 80, 1),
        ];
        place(&cluster, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("a"));
        assert_eq!(models[2]["status"]["replicas"][0]["reason"], "rebalancing");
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

    fn spark_node(n: &str, free_gib: u64, addr: &str) -> Value {
        json!({
            "metadata": {"name": n},
            "spec": {"schedulable": true},
            "status": {
                "nodeClass": "c", "address": addr,
                "inventory": {"deviceMemoryBytes": 128 * GIB, "sharesHostMemory": true,
                              "backend": "cuda", "device": "NVIDIA GB10", "deviceArch": "sm_121"},
                "live": {"deviceFreeBytes": free_gib * GIB, "hostAvailableBytes": free_gib * GIB},
                "conditions": [{"type": "Ready", "status": "True",
                                "lastTransitionTime": rfc3339(NOW - 10_000)}],
            }
        })
    }

    fn strix_node(n: &str, free_gib: u64, addr: &str) -> Value {
        json!({
            "metadata": {"name": n},
            "spec": {"schedulable": true},
            "status": {
                "nodeClass": "c", "address": addr,
                "inventory": {"deviceMemoryBytes": 128 * GIB, "sharesHostMemory": true,
                              "backend": "rocm", "device": "AMD Radeon 8060S", "deviceArch": "gfx1151"},
                "live": {"deviceFreeBytes": free_gib * GIB, "hostAvailableBytes": free_gib * GIB},
                "conditions": [{"type": "Ready", "status": "True",
                                "lastTransitionTime": rfc3339(NOW - 10_000)}],
            }
        })
    }

    fn float_model(n: &str, replicas: u64, variants: Value) -> Value {
        let primary_budget = variants[0]["memoryBytes"].as_u64().unwrap();
        json!({
            "metadata": {"name": n, "namespace": "ns"},
            "spec": {
                "memoryBytes": primary_budget,
                "replicas": replicas,
                "ranks": 1,
                "startSeq": 1,
                "placement": {"mode": "Auto"},
                "variants": variants,
            },
        })
    }

    fn clef_variants() -> Value {
        json!([
            {
                "name": "clef-2-spark",
                "recipe": {"toml": "name = \"clef-2\"\n"},
                "memoryBytes": 23 * GIB,
                "match": {"backend": "cuda", "device_match": "GB10"},
                "minTesserax": "0.7.0",
            },
            {
                "name": "clef-2-strix",
                "recipe": {"toml": "name = \"clef-2\"\n"},
                "memoryBytes": 26 * GIB,
                "match": {"backend": "rocm", "arch_match": "gfx1151"},
                "minTesserax": "0.7.0",
            }
        ])
    }

    #[test]
    fn float_first_matching_variant_wins_and_charges_per_variant_budget() {
        // Two CUDA variants where both match GB10: the first in list order wins when it fits,
        // and the second wins when the first exceeds available memory.
        let variants = json!([
            {
                "name": "clef-2-spark-big",
                "recipe": {"toml": "x"},
                "memoryBytes": 50 * GIB,
                "match": {"backend": "cuda", "device_match": "GB10"},
            },
            {
                "name": "clef-2-cuda-small",
                "recipe": {"toml": "x"},
                "memoryBytes": 20 * GIB,
                "match": {"backend": "cuda"},
            },
            {
                "name": "clef-2-strix",
                "recipe": {"toml": "x"},
                "memoryBytes": 26 * GIB,
                "match": {"backend": "rocm", "arch_match": "gfx1151"},
            }
        ]);
        let mut nodes = vec![
            spark_node("spark-1", 100, "10.0.0.1"),
            spark_node("spark-2", 30, "10.0.0.2"),
            strix_node("strix-1", 90, "10.0.0.3"),
        ];
        let mut models = vec![float_model("clef", 3, variants)];
        run(&mut nodes, &mut models, &[], &[]);

        // Freest is spark-1 (100 GiB) -> first matching variant (50 GiB).
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("spark-1"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["variant"],
            "clef-2-spark-big"
        );
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 50 * GIB);

        // Next freest is strix-1 (90 GiB) -> ROCm variant (26 GiB).
        assert_eq!(node_of(&models[0], 1, 0).as_deref(), Some("strix-1"));
        assert_eq!(
            models[0]["status"]["replicas"][1]["variant"],
            "clef-2-strix"
        );
        assert_eq!(nodes[2]["status"]["allocatedBytes"], 26 * GIB);

        // Last is spark-2 (30 GiB) -> 50 GiB variant does not fit, so second CUDA variant (20 GiB) wins.
        assert_eq!(node_of(&models[0], 2, 0).as_deref(), Some("spark-2"));
        assert_eq!(
            models[0]["status"]["replicas"][2]["variant"],
            "clef-2-cuda-small"
        );
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 20 * GIB);

        // A second pass charges each replica's chosen variant budget, not top-level memoryBytes.
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 50 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 20 * GIB);
        assert_eq!(nodes[2]["status"]["allocatedBytes"], 26 * GIB);
    }

    #[test]
    fn float_cordon_moves_replica_from_cuda_to_rocm_and_updates_variant_and_budget() {
        let mut nodes = vec![
            spark_node("spark-1", 100, "10.0.0.1"),
            strix_node("strix-1", 80, "10.0.0.2"),
        ];
        let mut models = vec![float_model("clef", 1, clef_variants())];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("spark-1"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["variant"],
            "clef-2-spark"
        );
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 23 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 0);

        // Cordon spark-1 -> replica moves to strix-1 with the ROCm variant and 26 GiB budget.
        nodes[0]["spec"]["schedulable"] = json!(false);
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("strix-1"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["variant"],
            "clef-2-strix"
        );
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 26 * GIB);

        // Uncordoning spark-1 never moves the healthy Strix replica back.
        nodes[0]["spec"]["schedulable"] = json!(true);
        models[0]["status"]["replicas"][0]["state"] = json!("running");
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("strix-1"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["variant"],
            "clef-2-strix"
        );
    }

    #[test]
    fn float_ha_cordon_opens_cross_arch_successor_and_charges_both_budgets() {
        let mut c = cluster();
        c["spec"]["rollout"] = json!({"highAvailability": true});
        let mut nodes = vec![
            spark_node("spark-1", 100, "10.0.0.1"),
            strix_node("strix-1", 80, "10.0.0.2"),
        ];
        let mut m = float_model("clef", 1, clef_variants());
        m["haEligible"] = json!(true);
        let mut models = vec![m];
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        models[0]["status"]["replicas"][0]["state"] = json!("running");
        models[0]["status"]["replicas"][0]["ranks"][0]["pod"] = json!("clef-0-0");
        models[0]["status"]["replicas"][0]["ranks"][0]["instanceId"] = json!("inst00000001");

        // Cordon spark-1 -> HA opens next on strix-1 with ROCm variant; both nodes are charged.
        nodes[0]["spec"]["schedulable"] = json!(false);
        place(&c, &mut nodes, &mut models, &[], &[], NOW + 10);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["variant"], "clef-2-spark");
        assert_eq!(r["ranks"][0]["node"], "spark-1");
        assert_eq!(r["next"]["variant"], "clef-2-strix");
        assert_eq!(r["next"]["ranks"][0]["node"], "strix-1");
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 23 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 26 * GIB);

        // If spark-1 then dies past failover, sync_replicas promotes next along with its variant.
        not_ready(&mut nodes[0], 200);
        place(&c, &mut nodes, &mut models, &[], &[], NOW + 20);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "strix-1");
        assert_eq!(r["variant"], "clef-2-strix");
        assert!(r["next"].is_null());
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 26 * GIB);
    }

    #[test]
    fn pinned_model_displaces_float_model_from_spark_to_strix_via_rebalancing() {
        let mut nodes = vec![
            spark_node("spark-1", 100, "10.0.0.1"),
            strix_node("strix-1", 80, "10.0.0.2"),
        ];
        // Float model starts on spark-1 (freest node) with 23 GiB Spark variant, past cooldown.
        let mut float_m = float_model("clef", 1, clef_variants());
        float_m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "variant": "clef-2-spark",
            "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "spark-1", "instanceId": "inst00000001"}]
        }]});
        // Live free on spark-1 reflects clef already using 23 GiB (so 105 GiB free, 23 alloc).
        nodes[0]["status"]["live"]["deviceFreeBytes"] = json!(105 * GIB);
        nodes[0]["status"]["live"]["hostAvailableBytes"] = json!(105 * GIB);

        // Pinned CUDA-only model needs 110 GiB on spark-1: does not fit while clef (23 GiB) is there,
        // so rebalancing displaces clef to strix-1 (ROCm variant, 26 GiB).
        let mut pinned = model("qwen-spark", 110, 1);
        pinned["metadata"]["annotations"] =
            json!({MATCH: r#"{"backend":"cuda","device_match":"GB10"}"#});

        let mut models = vec![float_m, pinned];
        run(&mut nodes, &mut models, &[], &[]);

        // Float replica moved to strix-1 with the ROCm variant and instanceId preserved.
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("strix-1"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["variant"],
            "clef-2-strix"
        );
        assert_eq!(
            models[0]["status"]["replicas"][0]["ranks"][0]["instanceId"],
            "inst00000001"
        );
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 26 * GIB);
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);
        assert_eq!(models[1]["status"]["replicas"][0]["reason"], "rebalancing");

        // Once clef's old pod exits on spark-1 and live free returns to 128 GiB, pinned places there.
        nodes[0]["status"]["live"]["deviceFreeBytes"] = json!(128 * GIB);
        nodes[0]["status"]["live"]["hostAvailableBytes"] = json!(128 * GIB);
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("spark-1"));
        assert!(models[1]["status"]["replicas"][0].get("variant").is_none());
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 110 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 26 * GIB);
    }

    #[test]
    fn model_without_variants_places_identically_and_omits_variant_field() {
        let mut nodes = vec![
            spark_node("spark-1", 100, "10.0.0.1"),
            strix_node("strix-1", 120, "10.0.0.2"),
        ];
        let mut pinned = model("qwen", 40, 1);
        pinned["metadata"]["annotations"] =
            json!({MATCH: r#"{"backend":"cuda","device_match":"GB10"}"#});
        let mut models = vec![pinned];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("spark-1"));
        assert!(models[0]["status"]["replicas"][0].get("variant").is_none());
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 40 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 0);
    }

    #[test]
    fn float_invalidated_variant_moves_or_opens_ha_successor() {
        // Non-HA: replica placed on strix-1 (freest) with clef-2-strix.
        let mut nodes = vec![
            spark_node("spark-1", 80, "10.0.0.1"),
            strix_node("strix-1", 100, "10.0.0.2"),
        ];
        let mut m = float_model("clef", 1, clef_variants());
        m["metadata"]["annotations"] =
            json!({MATCH: r#"{"backend":"cuda","device_match":"GB10"}"#});
        let mut models = vec![m];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("strix-1"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["variant"],
            "clef-2-strix"
        );

        // Removing clef-2-strix from spec.variants re-places the replica onto spark-1.
        models[0]["spec"]["variants"] = json!([clef_variants()[0].clone()]);
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("spark-1"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["variant"],
            "clef-2-spark"
        );
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 23 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 0);

        // Tightening the recorded variant's hardware match so spark-1 fails moves it to strix-1.
        let mut tighter = clef_variants();
        tighter[0]["match"]["device_match"] = json!("H100");
        models[0]["spec"]["variants"] = tighter;
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("strix-1"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["variant"],
            "clef-2-strix"
        );
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 26 * GIB);

        // Clearing spec.variants entirely while the replica still records a variant moves it off
        // strix-1 onto spark-1 (top-level CUDA match) and clears variant.
        models[0]["spec"]
            .as_object_mut()
            .unwrap()
            .remove("variants");
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("spark-1"));
        assert!(models[0]["status"]["replicas"][0].get("variant").is_none());
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 23 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 0);

        // HA: removing the serving replica's variant opens a move successor without dropping
        // the serving replica.
        let mut c = cluster();
        c["spec"]["rollout"] = json!({"highAvailability": true});
        let mut nodes = vec![
            spark_node("spark-1", 80, "10.0.0.1"),
            strix_node("strix-1", 100, "10.0.0.2"),
        ];
        let mut hm = float_model("clef", 1, clef_variants());
        hm["metadata"]["annotations"] =
            json!({MATCH: r#"{"backend":"cuda","device_match":"GB10"}"#});
        hm["haEligible"] = json!(true);
        let mut models = vec![hm];
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        models[0]["status"]["replicas"][0]["state"] = json!("running");
        models[0]["status"]["replicas"][0]["ranks"][0]["pod"] = json!("clef-0-0");

        models[0]["spec"]["variants"] = json!([clef_variants()[0].clone()]);
        place(&c, &mut nodes, &mut models, &[], &[], NOW + 10);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "strix-1");
        assert_eq!(r["variant"], "clef-2-strix");
        assert_eq!(r["next"]["reason"], "move");
        assert_eq!(r["next"]["ranks"][0]["node"], "spark-1");
        assert_eq!(r["next"]["variant"], "clef-2-spark");

        // Clearing spec.variants entirely on a serving HA replica with a recorded variant also
        // opens a move successor (with no variant) and keeps it across subsequent passes.
        models[0]["status"]["replicas"][0]
            .as_object_mut()
            .unwrap()
            .remove("next");
        models[0]["spec"]
            .as_object_mut()
            .unwrap()
            .remove("variants");
        place(&c, &mut nodes, &mut models, &[], &[], NOW + 20);
        place(&c, &mut nodes, &mut models, &[], &[], NOW + 30);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "strix-1");
        assert_eq!(r["variant"], "clef-2-strix");
        assert_eq!(r["next"]["reason"], "move");
        assert_eq!(r["next"]["ranks"][0]["node"], "spark-1");
        assert!(r["next"].get("variant").is_none());
    }

    #[test]
    fn pinned_replica_gaining_variants_adopts_matching_primary_or_moves() {
        let mut nodes = vec![
            spark_node("spark-1", 100, "10.0.0.1"),
            strix_node("strix-1", 80, "10.0.0.2"),
        ];
        let mut pinned = model("clef", 23, 1);
        pinned["metadata"]["annotations"] =
            json!({MATCH: r#"{"backend":"cuda","device_match":"GB10"}"#});
        pinned["spec"]["recipe"] = json!({"toml": "name = \"clef-2\"\n"});
        pinned["spec"]["profile"] = json!("fast");
        pinned["spec"]["knobs"] = json!({"slots": 4});
        let placed_at = rfc3339(NOW - 300);
        pinned["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "placedAt": placed_at,
            "ranks": [{"rank": 0, "node": "spark-1", "pod": "clef-0-0", "instanceId": "id0"}]
        }]});

        // Case b1: first matching variant equals top-level recipe/profile/knobs -> adopts in place.
        let mut vars = clef_variants();
        vars[0]["profile"] = json!("fast");
        vars[0]["knobs"] = json!({"slots": 4});
        let mut models = vec![pinned.clone()];
        models[0]["spec"]["variants"] = vars.clone();
        run(&mut nodes, &mut models, &[], &[]);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "spark-1");
        assert_eq!(r["state"], "running");
        assert_eq!(r["variant"], "clef-2-spark");
        assert_eq!(r["placedAt"], placed_at);
        assert!(r.get("next").is_none());

        // Case b2: first matching variant has different recipe/profile/knobs -> treated as a move
        // (HA opens a move successor, non-HA re-places).
        let mut diff_vars = vars.clone();
        diff_vars[0]["knobs"] = json!({"slots": 8});
        let mut non_ha = pinned.clone();
        non_ha["spec"]["variants"] = diff_vars.clone();
        let mut models = vec![non_ha];
        run(&mut nodes, &mut models, &[], &[]);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["state"], "pending");
        assert_eq!(r["variant"], "clef-2-spark");
        assert_eq!(r["placedAt"], rfc3339(NOW));

        let mut c = cluster();
        c["spec"]["rollout"] = json!({"highAvailability": true});
        let mut ha_m = pinned.clone();
        ha_m["haEligible"] = json!(true);
        ha_m["spec"]["variants"] = diff_vars;
        let mut models = vec![ha_m];
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "spark-1");
        assert!(r.get("variant").is_none());
        assert_eq!(r["next"]["reason"], "move");
        assert_eq!(r["next"]["ranks"][0]["node"], "strix-1");
        assert_eq!(r["next"]["variant"], "clef-2-strix");

        // Case b3: no variant matches the current node -> moves off strix-1 to spark-1.
        let mut on_strix = pinned;
        on_strix["status"]["replicas"][0]["ranks"][0]["node"] = json!("strix-1");
        on_strix["spec"]["variants"] = json!([vars[0].clone()]);
        let mut models = vec![on_strix];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("spark-1"));
        assert_eq!(
            models[0]["status"]["replicas"][0]["variant"],
            "clef-2-spark"
        );
    }

    #[test]
    fn ha_successor_whose_variant_disappears_is_dropped_and_replaced() {
        let mut c = cluster();
        c["spec"]["rollout"] = json!({"highAvailability": true});
        let mut nodes = vec![
            spark_node("spark-1", 100, "10.0.0.1"),
            strix_node("strix-1", 90, "10.0.0.2"),
            spark_node("spark-2", 80, "10.0.0.3"),
        ];
        nodes[0]["spec"]["schedulable"] = json!(false);
        let mut m = float_model("clef", 1, clef_variants());
        m["haEligible"] = json!(true);
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "variant": "clef-2-spark",
            "ranks": [{"rank": 0, "node": "spark-1", "pod": "clef-0-0", "instanceId": "id0"}],
            "next": {
                "reason": "move", "startSeq": 1, "state": "loading", "variant": "clef-2-strix",
                "ranks": [{"rank": 0, "node": "strix-1", "pod": "clef-0-0-b"}]
            }
        }]});

        // Removing clef-2-strix drops next off strix-1 and re-places it onto spark-2.
        let mut models = vec![m.clone()];
        models[0]["spec"]["variants"] = json!([clef_variants()[0].clone()]);
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "spark-1");
        assert_eq!(r["variant"], "clef-2-spark");
        assert_eq!(r["next"]["ranks"][0]["node"], "spark-2");
        assert_eq!(r["next"]["variant"], "clef-2-spark");
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 23 * GIB);
        assert_eq!(nodes[1]["status"]["allocatedBytes"], 0);
        assert_eq!(nodes[2]["status"]["allocatedBytes"], 23 * GIB);

        // When no other node fits, next stays pending with empty ranks and no variant.
        let mut two_nodes = vec![nodes[0].clone(), nodes[1].clone()];
        let mut models = vec![m.clone()];
        models[0]["spec"]["variants"] = json!([clef_variants()[0].clone()]);
        place(&c, &mut two_nodes, &mut models, &[], &[], NOW);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["next"]["ranks"], json!([]));
        assert_eq!(r["next"]["state"], "pending");
        assert!(r["next"].get("variant").is_none());
        assert!(r["next"]["message"].as_str().is_some());
        assert_eq!(two_nodes[1]["status"]["allocatedBytes"], 0);

        // If spark-1 is hard-lost while next holds a removed variant, next is not promoted.
        not_ready(&mut nodes[0], 200);
        let mut models = vec![m];
        models[0]["spec"]["variants"] = json!([clef_variants()[0].clone()]);
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "spark-2");
        assert_eq!(r["variant"], "clef-2-spark");
        assert!(r.get("next").is_none());
    }

    #[test]
    fn min_tesserax_gte_prefix_gates_nodes_and_variants() {
        let mut c_old = cluster();
        c_old["spec"]["engine"]["image"] = json!("ghcr.io/kindlingai/tessera:0.8.2");
        let mut c_new = cluster();
        c_new["spec"]["engine"]["image"] = json!("ghcr.io/kindlingai/tessera:0.8.5");

        for gate in [">=0.8.5", ">= 0.8.5", ">=v0.8.5", ">= v0.8.5"] {
            // Top-level annotation gate
            let mut m = model("m", 40, 1);
            m["metadata"]["annotations"] = json!({MIN_TESSERAX: gate});
            let mut nodes = vec![node("a", 100, "10.0.0.1")];
            let mut models_old = vec![m.clone()];
            place(&c_old, &mut nodes, &mut models_old, &[], &[], NOW);
            assert_eq!(
                node_of(&models_old[0], 0, 0),
                None,
                "gate {gate} must reject 0.8.2"
            );
            assert!(
                models_old[0]["status"]["replicas"][0]["message"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("engine 0.8.2 < required 0.8.5"),
                "got {:?}",
                models_old[0]["status"]["replicas"][0]["message"]
            );

            let mut models_new = vec![m];
            place(&c_new, &mut nodes, &mut models_new, &[], &[], NOW);
            assert_eq!(
                node_of(&models_new[0], 0, 0).as_deref(),
                Some("a"),
                "gate {gate} must accept 0.8.5"
            );

            // Variant-level gate and prewarm helper (`variant_matches_node`)
            let mv = float_model(
                "mv",
                1,
                json!([{
                    "name": "v1",
                    "recipe": {"toml": "x"},
                    "memoryBytes": 40 * GIB,
                    "match": {"backend": "cuda"},
                    "minTesserax": gate,
                }]),
            );
            let mut models_v_old = vec![mv.clone()];
            place(&c_old, &mut nodes, &mut models_v_old, &[], &[], NOW);
            assert_eq!(node_of(&models_v_old[0], 0, 0), None);
            assert!(!variant_matches_node(
                &c_old,
                &nodes[0],
                &json!({"backend": "cuda"}),
                Some(gate),
            ));

            let mut models_v_new = vec![mv];
            place(&c_new, &mut nodes, &mut models_v_new, &[], &[], NOW);
            assert_eq!(node_of(&models_v_new[0], 0, 0).as_deref(), Some("a"));
            assert!(variant_matches_node(
                &c_new,
                &nodes[0],
                &json!({"backend": "cuda"}),
                Some(gate),
            ));
        }
    }

    #[test]
    fn malformed_min_tesserax_fails_closed() {
        let mut c = cluster();
        c["spec"]["engine"]["image"] = json!("ghcr.io/kindlingai/tessera:0.9.0");
        let mut nodes = vec![node("a", 100, "10.0.0.1")];

        for bad in [
            "not-a-version",
            ">=not-a-version",
            ">0.8.0",
            "==0.9.0",
            ">=",
        ] {
            let mut m = model("m", 40, 1);
            m["metadata"]["annotations"] = json!({MIN_TESSERAX: bad});
            let mut models = vec![m];
            place(&c, &mut nodes, &mut models, &[], &[], NOW);
            assert_eq!(
                node_of(&models[0], 0, 0),
                None,
                "malformed min_tesserax `{bad}` must fail closed"
            );
            assert!(
                models[0]["status"]["replicas"][0]["message"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("invalid min_tesserax"),
                "got {:?}",
                models[0]["status"]["replicas"][0]["message"]
            );

            // Variant-level and prewarm helper also fail closed.
            let mv = float_model(
                "mv",
                1,
                json!([{
                    "name": "v1",
                    "recipe": {"toml": "x"},
                    "memoryBytes": 40 * GIB,
                    "match": {"backend": "cuda"},
                    "minTesserax": bad,
                }]),
            );
            let mut models_v = vec![mv];
            place(&c, &mut nodes, &mut models_v, &[], &[], NOW);
            assert_eq!(node_of(&models_v[0], 0, 0), None);
            assert!(!variant_matches_node(
                &c,
                &nodes[0],
                &json!({"backend": "cuda"}),
                Some(bad),
            ));
        }

        // Empty/whitespace min_tesserax imposes no minimum.
        for empty in ["", "   "] {
            let mut m = model("m", 40, 1);
            m["metadata"]["annotations"] = json!({MIN_TESSERAX: empty});
            let mut models = vec![m];
            place(&c, &mut nodes, &mut models, &[], &[], NOW);
            assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
            assert!(variant_matches_node(
                &c,
                &nodes[0],
                &json!({"backend": "cuda"}),
                Some(empty),
            ));
        }
    }

    #[test]
    fn discrete_gpu_host_memory_bytes_enforced_and_subtracted_across_colocated_pods() {
        let mut n = node("gpu-1", 120, "10.0.0.1");
        n["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        n["status"]["live"]["hostAvailableBytes"] = json!(30 * GIB);

        // 1. Live hostAvailableBytes (30 GiB) rejects a 40 GiB PLE model even with 120 GiB VRAM free.
        let mut m1 = model("ple-a", 20, 1);
        m1["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        let mut nodes = vec![n.clone()];
        let mut models = vec![m1.clone()];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0), None);
        assert!(
            models[0]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("host free"),
            "got {:?}",
            models[0]["status"]["replicas"][0]["message"]
        );

        // 2. With 60 GiB hostAvailableBytes, two co-located 40 GiB PLE models cannot both fit
        //    in the same pass because host_alloc / host_fresh subtracts the first pod's 40 GiB.
        n["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);
        let mut m2 = model("ple-b", 20, 1);
        m2["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        let mut nodes = vec![n.clone()];
        let mut models = vec![m1.clone(), m2.clone()];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("gpu-1"));
        assert_eq!(node_of(&models[1], 0, 0), None);

        // 3. On the next pass while ple-a is still pending (hostAvailableBytes still 60 GiB),
        //    ple-b is still rejected because ple-a's host_alloc is subtracted.
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("gpu-1"));
        assert_eq!(node_of(&models[1], 0, 0), None);

        // 4. Once ple-a is running (hostAvailableBytes drops to 20 GiB), a 20 GiB PLE pod fits
        //    (40 + 20 <= 64 total, 20 <= 20 live), while a 25 GiB pod does not.
        models[0]["status"]["replicas"][0]["state"] = json!("running");
        nodes[0]["status"]["live"]["hostAvailableBytes"] = json!(20 * GIB);
        let ple_a_pod = json!({
            "metadata": {
                "name": "ple-a-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "ple-a"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (40 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-1", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (40 * GIB).to_string()}}}]},
            "status": {"phase": "Running"}
        });
        let mut m_small = model("ple-small", 10, 1);
        m_small["spec"]["hostMemoryBytes"] = json!(20 * GIB);
        let mut m_too_big = model("ple-medium", 10, 1);
        m_too_big["spec"]["hostMemoryBytes"] = json!(25 * GIB);
        let mut models_next = vec![models[0].clone(), m_too_big, m_small];
        run(
            &mut nodes,
            &mut models_next,
            &[],
            std::slice::from_ref(&ple_a_pod),
        );
        assert_eq!(node_of(&models_next[1], 0, 0), None);
        assert_eq!(node_of(&models_next[2], 0, 0).as_deref(), Some("gpu-1"));

        // 5. Even if live hostAvailableBytes is high while ple-a is running, host_alloc vs
        //    hostMemoryBytes (64 GiB) still prevents oversubscribing host RAM with another 40 GiB pod.
        let mut nodes_total = vec![n.clone()];
        nodes_total[0]["status"]["live"]["hostAvailableBytes"] = json!(55 * GIB);
        let mut models_total = vec![models[0].clone(), m2.clone()];
        run(&mut nodes_total, &mut models_total, &[], &[ple_a_pod]);
        assert_eq!(node_of(&models_total[1], 0, 0), None);

        // 6. Variant-level hostMemoryBytes is respected on discrete GPUs too.
        let mv = float_model(
            "ple-var",
            1,
            json!([
                {
                    "name": "ple-huge",
                    "recipe": {"toml": "x"},
                    "memoryBytes": 20 * GIB,
                    "hostMemoryBytes": 50 * GIB,
                    "match": {"backend": "cuda"},
                },
                {
                    "name": "ple-fit",
                    "recipe": {"toml": "x"},
                    "memoryBytes": 20 * GIB,
                    "hostMemoryBytes": 16 * GIB,
                    "match": {"backend": "cuda"},
                }
            ]),
        );
        let mut nodes_var = vec![n];
        nodes_var[0]["status"]["live"]["hostAvailableBytes"] = json!(30 * GIB);
        let mut models_var = vec![mv];
        run(&mut nodes_var, &mut models_var, &[], &[]);
        assert_eq!(node_of(&models_var[0], 0, 0).as_deref(), Some("gpu-1"));
        assert_eq!(models_var[0]["status"]["replicas"][0]["variant"], "ple-fit");
    }

    #[test]
    fn existing_non_variant_assignments_and_ha_successors_revalidate_min_tesserax() {
        let mut c = cluster();
        c["spec"]["engine"]["image"] = json!("ghcr.io/kindlingai/tessera:0.8.2");
        let mut nodes = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];

        // 1. Place a non-variant model with a compatible top-level min_tesserax.
        let mut m = model("m", 40, 1);
        m["metadata"]["annotations"] = json!({MIN_TESSERAX: ">=0.8.0"});
        let mut models = vec![m];
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 40 * GIB);
        models[0]["status"]["replicas"][0]["state"] = json!("running");

        // 2. Raise min_tesserax WITHOUT clearing status: existing assignment must be unplaced.
        models[0]["metadata"]["annotations"][MIN_TESSERAX] = json!(">=0.8.5");
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0), None);
        assert_eq!(models[0]["status"]["replicas"][0]["reason"], "no_fit");
        assert!(
            models[0]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("engine 0.8.2 < required 0.8.5"),
            "got {:?}",
            models[0]["status"]["replicas"][0]["message"]
        );
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);
        assert!(!replica_variant_ok(
            &c,
            &models[0],
            &nodes[0],
            &models[0]["status"]["replicas"][0],
        ));

        // 3. Re-place with compatible min_tesserax, then change to malformed without clearing status.
        models[0]["metadata"]["annotations"][MIN_TESSERAX] = json!(">=0.8.2");
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("a"));
        models[0]["metadata"]["annotations"][MIN_TESSERAX] = json!("not-a-version");
        place(&c, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0), None);
        assert!(
            models[0]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("invalid min_tesserax"),
            "got {:?}",
            models[0]["status"]["replicas"][0]["message"]
        );
        assert_eq!(nodes[0]["status"]["allocatedBytes"], 0);

        // 4. HA model without variants:
        //    (a) a running replica without `next` opens a `move` successor when min_tesserax
        //        becomes incompatible, keeping the serving pod until compatible.
        let mut c_ha = c.clone();
        c_ha["spec"]["rollout"] = json!({"highAvailability": true});
        let mut ha_no_next = model("ha-m", 40, 1);
        ha_no_next["haEligible"] = json!(true);
        ha_no_next["metadata"]["annotations"] = json!({MIN_TESSERAX: ">=0.8.5"});
        ha_no_next["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "ranks": [{"rank": 0, "node": "a", "pod": "ha-m-0-0", "instanceId": "id0"}]
        }]});
        let mut ha_nodes_open = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];
        let mut ha_models_open = vec![ha_no_next];
        place(
            &c_ha,
            &mut ha_nodes_open,
            &mut ha_models_open,
            &[],
            &[],
            NOW,
        );
        let r = &ha_models_open[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "a");
        assert_eq!(r["next"]["reason"], "move");
        assert_eq!(r["next"]["ranks"], json!([]));
        assert!(
            r["next"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("engine 0.8.2 < required 0.8.5"),
            "got {:?}",
            r["next"]["message"]
        );

        //    (b) an in-flight successor is dropped when min_tesserax becomes incompatible,
        //        and is not promoted even if the old node is hard-lost.
        let mut ha_m = model("ha-m", 40, 1);
        ha_m["haEligible"] = json!(true);
        ha_m["metadata"]["annotations"] = json!({MIN_TESSERAX: ">=0.8.5"});
        ha_m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "ranks": [{"rank": 0, "node": "a", "pod": "ha-m-0-0", "instanceId": "id0"}],
            "next": {
                "reason": "update", "startSeq": 2, "state": "loading",
                "ranks": [{"rank": 0, "node": "b", "pod": "ha-m-0-0-b"}]
            }
        }]});
        let mut ha_nodes = vec![node("a", 100, "10.0.0.1"), node("b", 90, "10.0.0.2")];
        let mut ha_models = vec![ha_m.clone()];
        place(&c_ha, &mut ha_nodes, &mut ha_models, &[], &[], NOW);
        let r = &ha_models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "a");
        assert_eq!(r["next"]["ranks"], json!([]));
        assert_eq!(r["next"]["state"], "pending");
        assert!(
            r["next"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("engine 0.8.2 < required 0.8.5"),
            "got {:?}",
            r["next"]["message"]
        );
        assert_eq!(ha_nodes[1]["status"]["allocatedBytes"], 0);

        // Hard-lost node `a` must not promote the incompatible successor on `b`.
        not_ready(&mut ha_nodes[0], 200);
        let mut ha_models_lost = vec![ha_m];
        place(&c_ha, &mut ha_nodes, &mut ha_models_lost, &[], &[], NOW);
        assert_eq!(node_of(&ha_models_lost[0], 0, 0), None);
        assert_eq!(ha_nodes[1]["status"]["allocatedBytes"], 0);
    }

    #[test]
    fn ha_rollout_preserves_serving_pod_host_budget_on_increase_and_decrease() {
        let pod_with_mem = |pod_name: &str, model_name: &str, node_name: &str, mem_bytes: u64| {
            json!({
                "metadata": {
                    "name": pod_name,
                    "namespace": "ns",
                    "labels": {MODEL_LABEL: model_name},
                    "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: mem_bytes.to_string()}
                },
                "spec": {
                    "nodeName": node_name,
                    "containers": [{
                        "name": "tessera",
                        "resources": {"requests": {"memory": mem_bytes.to_string()}}
                    }]
                },
                "status": {"phase": "Running"}
            })
        };

        let make_node = |n: &str, ip: &str, host_avail_gib: u64| {
            let mut nd = node(n, 100, ip);
            nd["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
            nd["status"]["live"]["hostAvailableBytes"] = json!(host_avail_gib * GIB);
            nd
        };

        // 1. Increasing host budget (10 GiB -> 40 GiB on a 64 GiB host):
        //    Serving pod actually holds 10 GiB (from live Pod request), so 10 + 40 = 50 GiB <= 64 GiB
        //    fits on the same node instead of wrongly charging 40 + 40 = 80 GiB.
        let mut m_inc = model("ple", 20, 1);
        m_inc["spec"]["rollout"] = json!({"highAvailability": true});
        m_inc["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        m_inc["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-1", "pod": "ple-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 2, "state": "pending", "ranks": []}
        }]});
        let serving_10g = pod_with_mem("ple-0-0", "ple", "gpu-1", 10 * GIB);
        let mut nodes = vec![make_node("gpu-1", "10.0.0.1", 50)];
        let mut models = vec![m_inc];
        run(
            &mut nodes,
            &mut models,
            &[],
            std::slice::from_ref(&serving_10g),
        );
        let r = &models[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "gpu-1");
        assert_eq!(r["next"]["ranks"][0]["node"], "gpu-1");
        assert_eq!(r["next"]["ranks"][0]["pod"], "ple-0-0-b");
        assert!(r["next"].get("message").is_none());

        // On the next pass with both placed (10 GiB serving + 40 GiB pending successor = 50 GiB),
        // an additional 20 GiB model cannot squeeze into the 64 GiB host.
        let mut extra = model("other", 10, 1);
        extra["spec"]["hostMemoryBytes"] = json!(20 * GIB);
        models.push(extra.clone());
        run(&mut nodes, &mut models, &[], &[serving_10g]);
        assert_eq!(node_of(&models[1], 0, 0), None);

        // 2. Decreasing host budget (50 GiB -> 20 GiB on a 64 GiB host):
        //    Serving pod still holds 50 GiB until replacement, so 50 + 20 = 70 GiB > 64 GiB
        //    must NOT co-locate the successor on gpu-1 even if live hostAvailableBytes is 30 GiB.
        let mut m_dec_block = model("ple", 20, 1);
        m_dec_block["spec"]["rollout"] = json!({"highAvailability": true});
        m_dec_block["spec"]["hostMemoryBytes"] = json!(20 * GIB);
        m_dec_block["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-1", "pod": "ple-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 2, "state": "pending", "ranks": []}
        }]});
        let serving_50g = pod_with_mem("ple-0-0", "ple", "gpu-1", 50 * GIB);
        let mut nodes_dec = vec![make_node("gpu-1", "10.0.0.1", 30)];
        let mut models_dec = vec![m_dec_block];
        run(
            &mut nodes_dec,
            &mut models_dec,
            &[],
            std::slice::from_ref(&serving_50g),
        );
        let r = &models_dec[0]["status"]["replicas"][0];
        assert_eq!(r["next"]["ranks"], json!([]));
        assert!(
            r["next"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("host free"),
            "got {:?}",
            r["next"]["message"]
        );

        // 3. Decreasing host budget (40 GiB -> 10 GiB on a 64 GiB host):
        //    Successor (10 GiB) fits alongside the 40 GiB serving pod (50 <= 64), but a third
        //    20 GiB model stays blocked (50 + 20 = 70 > 64) until the 40 GiB serving pod is swapped.
        let mut m_dec = model("ple", 20, 1);
        m_dec["spec"]["rollout"] = json!({"highAvailability": true});
        m_dec["spec"]["hostMemoryBytes"] = json!(10 * GIB);
        m_dec["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-1", "pod": "ple-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 2, "state": "pending", "ranks": []}
        }]});
        let serving_40g = pod_with_mem("ple-0-0", "ple", "gpu-1", 40 * GIB);
        let mut nodes_dec2 = vec![make_node("gpu-1", "10.0.0.1", 40)];
        let mut models_dec2 = vec![m_dec, extra.clone()];
        run(&mut nodes_dec2, &mut models_dec2, &[], &[serving_40g]);
        assert_eq!(
            models_dec2[0]["status"]["replicas"][0]["next"]["ranks"][0]["node"],
            "gpu-1"
        );
        assert_eq!(node_of(&models_dec2[1], 0, 0), None);

        // Once the 10 GiB successor swaps in and replaces the 40 GiB serving pod, `other` fits.
        let swapped_10g = pod_with_mem("ple-0-0-b", "ple", "gpu-1", 10 * GIB);
        models_dec2[0]["status"]["replicas"][0] = json!({
            "index": 0, "startSeq": 2, "state": "running", "endpoint": "10.1.1.2:8080",
            "ranks": [{"rank": 0, "node": "gpu-1", "pod": "ple-0-0-b", "instanceId": "id0"}]
        });
        nodes_dec2[0]["status"]["live"]["hostAvailableBytes"] = json!(50 * GIB);
        run(&mut nodes_dec2, &mut models_dec2, &[], &[swapped_10g]);
        assert_eq!(node_of(&models_dec2[1], 0, 0).as_deref(), Some("gpu-1"));
    }

    #[test]
    fn discrete_gpu_host_memory_below_one_gib_clamps_to_one_gib() {
        const MIB: u64 = 1 << 20;
        assert_eq!(crate::model_pod::discrete_host_memory_bytes(None), None);
        assert_eq!(crate::model_pod::discrete_host_memory_bytes(Some(0)), None);
        assert_eq!(
            crate::model_pod::discrete_host_memory_bytes(Some(512 * MIB)),
            Some(GIB)
        );
        assert_eq!(
            crate::model_pod::discrete_host_memory_bytes(Some(2 * GIB)),
            Some(2 * GIB)
        );

        let mut n = node("gpu-1", 100, "10.0.0.1");
        n["status"]["inventory"]["hostMemoryBytes"] = json!(GIB);
        n["status"]["live"]["hostAvailableBytes"] = json!(GIB);

        // Two 512 MiB discrete-GPU models each normalize to 1 GiB (matching pod requests.memory),
        // so only one fits on a 1 GiB host.
        let mut a = model("ple-a", 10, 1);
        a["spec"]["hostMemoryBytes"] = json!(512 * MIB);
        let mut b = model("ple-b", 10, 1);
        b["spec"]["hostMemoryBytes"] = json!(512 * MIB);
        let mut nodes = vec![n.clone()];
        let mut models = vec![a, b];
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("gpu-1"));
        assert_eq!(node_of(&models[1], 0, 0), None);
        assert!(
            models[1]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("need 1.00 GiB"),
            "got {:?}",
            models[1]["status"]["replicas"][0]["message"]
        );

        // Even once ple-a is running and hostAvailableBytes is 512 MiB, ple-b still does not fit.
        models[0]["status"]["replicas"][0]["state"] = json!("running");
        nodes[0]["status"]["live"]["hostAvailableBytes"] = json!(512 * MIB);
        run(&mut nodes, &mut models, &[], &[]);
        assert_eq!(node_of(&models[1], 0, 0), None);

        // Omitted and Some(0) hostMemoryBytes preserve legacy zero-tracking compatibility.
        let legacy_a = model("legacy-a", 10, 1);
        let mut legacy_b = model("legacy-b", 10, 1);
        legacy_b["spec"]["hostMemoryBytes"] = json!(0);
        let mut nodes_legacy = vec![n];
        let mut models_legacy = vec![legacy_a, legacy_b];
        run(&mut nodes_legacy, &mut models_legacy, &[], &[]);
        assert_eq!(node_of(&models_legacy[0], 0, 0).as_deref(), Some("gpu-1"));
        assert_eq!(node_of(&models_legacy[1], 0, 0).as_deref(), Some("gpu-1"));
    }

    #[test]
    fn malformed_unicode_min_tesserax_truncates_without_panic() {
        let mut c = cluster();
        c["spec"]["engine"]["image"] = json!("ghcr.io/kindlingai/tessera:0.9.0");
        let mut nodes = vec![node("a", 100, "10.0.0.1")];

        for bad in ["é".repeat(200), "🚀".repeat(100)] {
            let mut m = model("m", 40, 1);
            m["metadata"]["annotations"] = json!({MIN_TESSERAX: bad});
            let mut models = vec![m];
            place(&c, &mut nodes, &mut models, &[], &[], NOW);
            assert_eq!(node_of(&models[0], 0, 0), None);
            let msg = models[0]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default();
            assert!(msg.contains("invalid min_tesserax"), "got {msg:?}");
            assert!(msg.len() <= 260, "len {} > 260", msg.len());
            assert!(msg.ends_with("..."), "got {msg:?}");
        }
    }

    #[test]
    fn digest_pinned_image_preserves_version_tag_for_min_tesserax() {
        assert_eq!(
            image_engine_version("tessera:0.8.2@sha256:abcdef"),
            Some(semver::Version::new(0, 8, 2))
        );
        assert_eq!(
            image_engine_version(
                "registry.example.com:5000/kindlingai/tessera:0.8.2@sha256:abcdef"
            ),
            Some(semver::Version::new(0, 8, 2))
        );
        assert_eq!(
            image_engine_version("registry.example.com:5000/kindlingai/tessera@sha256:abcdef"),
            None
        );

        let mut c = cluster();
        c["spec"]["engine"]["image"] = json!("tessera:0.8.2@sha256:abcdef");
        let mut nodes = vec![node("a", 100, "10.0.0.1")];

        // >=0.8.5 rejects tessera:0.8.2@sha256:abcdef in both place() and variant_matches_node().
        let mut m_reject = model("m", 40, 1);
        m_reject["metadata"]["annotations"] = json!({MIN_TESSERAX: ">=0.8.5"});
        let mut models_reject = vec![m_reject];
        place(&c, &mut nodes, &mut models_reject, &[], &[], NOW);
        assert_eq!(node_of(&models_reject[0], 0, 0), None);
        assert!(
            models_reject[0]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("engine 0.8.2 < required 0.8.5"),
            "got {:?}",
            models_reject[0]["status"]["replicas"][0]["message"]
        );
        assert!(!variant_matches_node(
            &c,
            &nodes[0],
            &json!({"backend": "cuda"}),
            Some(">=0.8.5"),
        ));

        // >=0.8.2 accepts tessera:0.8.2@sha256:abcdef.
        let mut m_ok = model("m", 40, 1);
        m_ok["metadata"]["annotations"] = json!({MIN_TESSERAX: ">=0.8.2"});
        let mut models_ok = vec![m_ok];
        place(&c, &mut nodes, &mut models_ok, &[], &[], NOW);
        assert_eq!(node_of(&models_ok[0], 0, 0).as_deref(), Some("a"));
        assert!(variant_matches_node(
            &c,
            &nodes[0],
            &json!({"backend": "cuda"}),
            Some(">=0.8.2"),
        ));
    }

    #[test]
    fn rebalance_skips_zero_host_budget_victims_when_only_host_ram_is_short() {
        let mut gpu_a = node("gpu-a", 90, "10.0.0.1");
        gpu_a["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        gpu_a["status"]["live"]["hostAvailableBytes"] = json!(34 * GIB);

        let mut gpu_b = node("gpu-b", 25, "10.0.0.2");
        gpu_b["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        gpu_b["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);

        // `zero-host` has smaller VRAM (10 GiB) than `ple-small` (20 GiB) so it sorts first,
        // has zero host budget, and cannot relocate to gpu-b (`failedNodes: ["gpu-b"]`).
        let mut zero_host = model("zero-host", 10, 1);
        zero_host["status"]["replicas"] = json!([{
            "index": 0, "state": "running", "placedAt": rfc3339(NOW - 300),
            "failedNodes": ["gpu-b"],
            "ranks": [{"rank": 0, "node": "gpu-a", "pod": "zero-host-0-0", "instanceId": "z0"}]
        }]);

        // `ple-small` holds 30 GiB host RAM on gpu-a and CAN relocate to gpu-b.
        let mut ple_small = model("ple-small", 20, 1);
        ple_small["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        ple_small["status"]["replicas"] = json!([{
            "index": 0, "state": "running", "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "gpu-a", "pod": "ple-small-0-0", "instanceId": "s0"}]
        }]);

        // `ple-big` needs 30 GiB VRAM (already fits on gpu-a, too big for gpu-b) and 40 GiB host RAM.
        let mut ple_big = model("ple-big", 30, 1);
        ple_big["spec"]["hostMemoryBytes"] = json!(40 * GIB);

        // Legacy live pods (`requests.memory: "1Gi"`, no host-memory annotation) must stay
        // zero-host-budget so `zero-host` is never selected as a victim.
        let legacy_pod = json!({
            "metadata": {"name": "zero-host-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "zero-host"}},
            "spec": {
                "nodeName": "gpu-a",
                "containers": [{"name": "tessera", "resources": {"requests": {"memory": "1Gi"}}}]
            },
            "status": {"phase": "Running"}
        });
        let ple_small_pod = json!({
            "metadata": {
                "name": "ple-small-0-0",
                "namespace": "ns",
                "labels": {MODEL_LABEL: "ple-small"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (30 * GIB).to_string()}
            },
            "spec": {
                "nodeName": "gpu-a",
                "containers": [{"name": "tessera", "resources": {"requests": {"memory": (30 * GIB).to_string()}}}]
            },
            "status": {"phase": "Running"}
        });

        let mut nodes = vec![gpu_a, gpu_b];
        let mut models = vec![zero_host, ple_small, ple_big];
        run(
            &mut nodes,
            &mut models,
            &[],
            &[legacy_pod.clone(), ple_small_pod],
        );

        // `zero-host` must NOT be evicted; only `ple-small` moves to gpu-b.
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("gpu-a"));
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("gpu-b"));
        assert_eq!(models[2]["status"]["replicas"][0]["reason"], "rebalancing");

        // Once `ple-small` exits gpu-a and live hostAvailableBytes recovers, `ple-big` places on gpu-a.
        nodes[0]["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);
        run(&mut nodes, &mut models, &[], &[legacy_pod]);
        assert_eq!(node_of(&models[0], 0, 0).as_deref(), Some("gpu-a"));
        assert_eq!(node_of(&models[1], 0, 0).as_deref(), Some("gpu-b"));
        assert_eq!(node_of(&models[2], 0, 0).as_deref(), Some("gpu-a"));
    }

    #[test]
    fn placed_ha_successor_requeues_when_host_budget_increases() {
        let mut gpu = node("gpu-1", 100, "10.0.0.1");
        gpu["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        gpu["status"]["live"]["hostAvailableBytes"] = json!(24 * GIB);

        // 40 GiB serving pod + placed 10 GiB successor pod; spec then increases to 30 GiB (40 + 30 > 64).
        let serving_40g = json!({
            "metadata": {
                "name": "ple-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "ple"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (40 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-1", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (40 * GIB).to_string()}}}]},
            "status": {"phase": "Running"}
        });
        let succ_10g = json!({
            "metadata": {
                "name": "ple-0-0-b", "namespace": "ns", "labels": {MODEL_LABEL: "ple"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (10 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-1", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (10 * GIB).to_string()}}}]},
            "status": {"phase": "Pending"}
        });

        let make_model = || {
            let mut m = model("ple", 20, 1);
            m["spec"]["rollout"] = json!({"highAvailability": true});
            m["spec"]["hostMemoryBytes"] = json!(30 * GIB);
            m["status"] = json!({"replicas": [{
                "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
                "ranks": [{"rank": 0, "node": "gpu-1", "pod": "ple-0-0", "instanceId": "id0"}],
                "next": {
                    "reason": "update", "startSeq": 2, "state": "pending",
                    "ranks": [{"rank": 0, "node": "gpu-1", "pod": "ple-0-0-b", "instanceId": "id1"}]
                }
            }]});
            m
        };

        // Case A: live 10 GiB successor pod exists when spec rises to 30 GiB -> unplaced for recreation.
        let mut nodes_live = vec![gpu.clone()];
        let mut models_live = vec![make_model()];
        run(
            &mut nodes_live,
            &mut models_live,
            &[],
            &[serving_40g.clone(), succ_10g],
        );
        assert_eq!(
            models_live[0]["status"]["replicas"][0]["next"]["ranks"],
            json!([])
        );

        // Case B: pre-pod placed successor when spec rises to 30 GiB -> also unplaced.
        let mut nodes_pre = vec![gpu];
        let mut models_pre = vec![make_model()];
        run(&mut nodes_pre, &mut models_pre, &[], &[serving_40g]);
        assert_eq!(
            models_pre[0]["status"]["replicas"][0]["next"]["ranks"],
            json!([])
        );
    }

    #[test]
    fn malformed_min_tesserax_suffixes_fail_closed() {
        assert_eq!(
            parse_min_tesserax(Some(">=0.8.2-rc.1")),
            MinTesserax::Required(semver::Version::new(0, 8, 2))
        );
        assert_eq!(
            parse_min_tesserax(Some(">=0.8.2+build.7")),
            MinTesserax::Required(semver::Version::new(0, 8, 2))
        );
        for bad in [">=0.8.2-", ">=0.8.2+???", ">=0.8.2-rc..1", ">=0.8.2+"] {
            assert!(
                matches!(parse_min_tesserax(Some(bad)), MinTesserax::Invalid(_)),
                "expected invalid for {bad}"
            );
        }
        // Engine image tags with non-semver distro/CUDA suffixes (e.g. `-cuda_12`) still parse and enforce gates.
        assert_eq!(
            image_engine_version("ghcr.io/kindlingai/tessera:0.8.2-cuda_12"),
            Some(semver::Version::new(0, 8, 2))
        );
        let mut c_old = cluster();
        c_old["spec"]["engine"]["image"] = json!("ghcr.io/kindlingai/tessera:0.8.2-cuda_12");
        let old_cuda_node = node("gpu-old", 100, "10.0.0.1");
        let mut m = model("gated", 20, 1);
        m["metadata"]["annotations"] = json!({MIN_TESSERAX: ">=0.8.5"});
        let mut nodes = vec![old_cuda_node];
        let mut models = vec![m];
        place(&c_old, &mut nodes, &mut models, &[], &[], NOW);
        assert_eq!(node_of(&models[0], 0, 0), None);
    }

    #[test]
    fn hard_failover_revalidates_successor_host_capacity_for_live_and_pre_pod() {
        let mut dead = node("gpu-dead", 100, "10.0.0.1");
        dead["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        dead["status"]["conditions"] = json!([{
            "type": "Ready",
            "status": "False",
            "lastTransitionTime": "2026-01-01T00:00:00Z"
        }]);
        let mut small = node("gpu-small", 100, "10.0.0.2");
        small["status"]["inventory"]["hostMemoryBytes"] = json!(20 * GIB);
        small["status"]["live"]["hostAvailableBytes"] = json!(15 * GIB);
        let mut big = node("gpu-big", 100, "10.0.0.3");
        big["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        big["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);

        let succ_10g = json!({
            "metadata": {
                "name": "ple-0-0-b", "namespace": "ns", "labels": {MODEL_LABEL: "ple"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (10 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-small", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (10 * GIB).to_string()}}}]},
            "status": {"phase": "Pending"}
        });

        let make_model = || {
            let mut m = model("ple", 20, 1);
            m["spec"]["rollout"] = json!({"highAvailability": true});
            m["spec"]["hostMemoryBytes"] = json!(30 * GIB);
            m["status"] = json!({"replicas": [{
                "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
                "ranks": [{"rank": 0, "node": "gpu-dead", "pod": "ple-0-0", "instanceId": "id0"}],
                "next": {
                    "reason": "update", "startSeq": 2, "state": "pending",
                    "ranks": [{"rank": 0, "node": "gpu-small", "pod": "ple-0-0-b", "instanceId": "id1"}]
                }
            }]});
            m
        };

        // Live 10 GiB successor on 20 GiB node must not be promoted when spec grew to 30 GiB.
        let mut nodes_live = vec![dead.clone(), small.clone(), big.clone()];
        let mut models_live = vec![make_model()];
        run(&mut nodes_live, &mut models_live, &[], &[succ_10g]);
        assert_eq!(node_of(&models_live[0], 0, 0).as_deref(), Some("gpu-big"));
        assert!(
            models_live[0]["status"]["replicas"][0]
                .get("next")
                .is_none()
        );

        // Pre-pod successor on 20 GiB node must also not be promoted when spec grew to 30 GiB.
        let mut nodes_pre = vec![dead, small, big];
        let mut models_pre = vec![make_model()];
        run(&mut nodes_pre, &mut models_pre, &[], &[]);
        assert_eq!(node_of(&models_pre[0], 0, 0).as_deref(), Some("gpu-big"));
        assert!(models_pre[0]["status"]["replicas"][0].get("next").is_none());
    }

    #[test]
    fn non_ha_auto_revalidates_on_host_budget_growth_live_and_post_delete() {
        let mut small = node("gpu-small", 100, "10.0.0.1");
        small["status"]["inventory"]["hostMemoryBytes"] = json!(20 * GIB);
        small["status"]["live"]["hostAvailableBytes"] = json!(18 * GIB);
        let mut big = node("gpu-big", 100, "10.0.0.2");
        big["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        big["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);

        // Case A: healthy running pod stays assigned while live so models.rs enforces maintenance
        // windows and rolling-restart limits before deleting it.
        let legacy_pod = json!({
            "metadata": {"name": "ple-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "ple"}},
            "spec": {"nodeName": "gpu-small", "containers": [{"name": "tessera", "resources": {"requests": {"memory": "1Gi"}}}]},
            "status": {"phase": "Running"}
        });
        let mut m_live = model("ple", 20, 1);
        m_live["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_live["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-small", "pod": "ple-0-0", "instanceId": "id0"}]
        }]});
        let mut nodes_a = vec![small.clone(), big.clone()];
        let mut models_a = vec![m_live];
        run(
            &mut nodes_a,
            &mut models_a,
            &[],
            std::slice::from_ref(&legacy_pod),
        );
        assert_eq!(node_of(&models_a[0], 0, 0).as_deref(), Some("gpu-small"));

        // Case B: once deleted (pending, no live pod), host budget is revalidated and moves to gpu-big.
        let mut m_deleted = model("ple", 20, 1);
        m_deleted["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_deleted["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "pending",
            "ranks": [{"rank": 0, "node": "gpu-small", "pod": "ple-0-0", "instanceId": "id0"}]
        }]});
        let mut nodes_b = vec![small.clone(), big.clone()];
        let mut models_b = vec![m_deleted];
        run(&mut nodes_b, &mut models_b, &[], &[]);
        assert_eq!(node_of(&models_b[0], 0, 0).as_deref(), Some("gpu-big"));

        // Case C: missing pod with stale `running` status also revalidates before recreation.
        let mut m_stale_running = model("ple", 20, 1);
        m_stale_running["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_stale_running["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-small", "pod": "ple-0-0", "instanceId": "id0"}]
        }]});
        let mut nodes_c = vec![small.clone(), big.clone()];
        let mut models_c = vec![m_stale_running];
        run(&mut nodes_c, &mut models_c, &[], &[]);
        assert_eq!(node_of(&models_c[0], 0, 0).as_deref(), Some("gpu-big"));

        // Case D: non-running pod whose host budget grew revalidates immediately.
        let mut m_pending_live = model("ple", 20, 1);
        m_pending_live["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_pending_live["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "fetching",
            "ranks": [{"rank": 0, "node": "gpu-small", "pod": "ple-0-0", "instanceId": "id0"}]
        }]});
        let mut nodes_d = vec![small.clone(), big];
        let mut models_d = vec![m_pending_live];
        run(&mut nodes_d, &mut models_d, &[], &[legacy_pod]);
        assert_eq!(node_of(&models_d[0], 0, 0).as_deref(), Some("gpu-big"));

        // Case E: genuinely legacy model (no hostMemoryBytes) with unannotated pod stays put with zero host cost.
        let legacy_stay_pod = json!({
            "metadata": {"name": "leg-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "leg"}},
            "spec": {"nodeName": "gpu-small", "containers": [{"name": "tessera", "resources": {"requests": {"memory": "1Gi"}}}]},
            "status": {"phase": "Running"}
        });
        let mut m_leg = model("leg", 20, 1);
        m_leg["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-small", "pod": "leg-0-0", "instanceId": "id0"}]
        }]});
        let mut nodes_e = vec![small];
        let mut models_e = vec![m_leg];
        run(&mut nodes_e, &mut models_e, &[], &[legacy_stay_pod]);
        assert_eq!(node_of(&models_e[0], 0, 0).as_deref(), Some("gpu-small"));
    }

    #[test]
    fn missing_primary_promotes_healthy_ha_successor_instead_of_discarding() {
        let mut small = node("gpu-small", 100, "10.0.0.1");
        small["status"]["inventory"]["hostMemoryBytes"] = json!(20 * GIB);
        small["status"]["live"]["hostAvailableBytes"] = json!(18 * GIB);
        let mut big = node("gpu-big", 100, "10.0.0.2");
        big["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        big["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);

        // 1. Missing primary on undersized gpu-small + live 30 GiB HA successor on gpu-big:
        //    successor is promoted cleanly and charged EXACTLY ONCE (a 30 GiB neighbor fits:
        //    30 + 30 = 60 <= 64, while a 35 GiB neighbor does not: 30 + 35 = 65 > 64).
        let succ_30g = json!({
            "metadata": {
                "name": "ple-0-0-b", "namespace": "ns", "labels": {MODEL_LABEL: "ple"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (30 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-big", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (30 * GIB).to_string()}}}]},
            "status": {"phase": "Running"}
        });
        let mut m = model("ple", 20, 1);
        m["spec"]["rollout"] = json!({"highAvailability": true});
        m["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-small", "pod": "ple-0-0", "instanceId": "id0"}],
            "next": {
                "reason": "update", "startSeq": 2, "state": "starting",
                "ranks": [{"rank": 0, "node": "gpu-big", "pod": "ple-0-0-b", "instanceId": "id1"}]
            }
        }]});
        let mut fit_30g = model("fit30", 20, 1);
        fit_30g["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        let mut over_35g = model("over35", 20, 1);
        over_35g["spec"]["hostMemoryBytes"] = json!(35 * GIB);

        let mut nodes_a = vec![small.clone(), big.clone()];
        let mut models_a = vec![m.clone(), over_35g];
        run(
            &mut nodes_a,
            &mut models_a,
            &[],
            std::slice::from_ref(&succ_30g),
        );
        let r = &models_a[0]["status"]["replicas"][0];
        assert_eq!(r["ranks"][0]["node"], "gpu-big");
        assert_eq!(r["ranks"][0]["pod"], "ple-0-0-b");
        assert_eq!(r["ranks"][0]["instanceId"], "id0");
        assert!(r.get("next").is_none());
        assert_eq!(node_of(&models_a[1], 0, 0), None);

        let mut nodes_b = vec![small.clone(), big.clone()];
        let mut models_b = vec![m, fit_30g];
        run(&mut nodes_b, &mut models_b, &[], &[succ_30g]);
        assert_eq!(node_of(&models_b[0], 0, 0).as_deref(), Some("gpu-big"));
        assert_eq!(node_of(&models_b[1], 0, 0).as_deref(), Some("gpu-big"));

        // 2. Missing primary on undersized gpu-small with an UNPLACED `next` (ranks: []):
        //    discarding `next` must also drop its queued successor task so the primary gets gpu-big.
        let mut m_unplaced_next = model("ple-u", 20, 1);
        m_unplaced_next["spec"]["rollout"] = json!({"highAvailability": true});
        m_unplaced_next["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_unplaced_next["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-small", "pod": "ple-u-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 2, "state": "pending", "ranks": []}
        }]});
        let mut nodes_c = vec![small, big];
        let mut models_c = vec![m_unplaced_next];
        run(&mut nodes_c, &mut models_c, &[], &[]);
        assert_eq!(node_of(&models_c[0], 0, 0).as_deref(), Some("gpu-big"));
        assert!(models_c[0]["status"]["replicas"][0].get("next").is_none());

        // 3. Missing primary + live colocated 40 GiB successor on a 64 GiB host (50 GiB available):
        //    live successor is promoted BEFORE reserving capacity for the missing primary (no displacement).
        let mut shared = node("gpu-shared", 100, "10.0.0.3");
        shared["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        shared["status"]["live"]["hostAvailableBytes"] = json!(50 * GIB);
        let succ_40g = json!({
            "metadata": {
                "name": "ple-c-0-0-b", "namespace": "ns", "labels": {MODEL_LABEL: "ple-c"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (40 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-shared", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (40 * GIB).to_string()}}}]},
            "status": {"phase": "Running"}
        });
        let mut m_coloc = model("ple-c", 20, 1);
        m_coloc["spec"]["rollout"] = json!({"highAvailability": true});
        m_coloc["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        m_coloc["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-shared", "pod": "ple-c-0-0", "instanceId": "id0"}],
            "next": {
                "reason": "update", "startSeq": 2, "state": "starting",
                "ranks": [{"rank": 0, "node": "gpu-shared", "pod": "ple-c-0-0-b", "instanceId": "id1"}]
            }
        }]});
        let mut nodes_d = vec![shared.clone()];
        let mut models_d = vec![m_coloc];
        run(
            &mut nodes_d,
            &mut models_d,
            &[],
            std::slice::from_ref(&succ_40g),
        );
        let r_d = &models_d[0]["status"]["replicas"][0];
        assert_eq!(r_d["ranks"][0]["node"], "gpu-shared");
        assert_eq!(r_d["ranks"][0]["pod"], "ple-c-0-0-b");
        assert!(r_d.get("next").is_none());

        // 4. Healthy unified-memory primary moving to a discrete GPU must NOT be retired early
        //    just because `sharesHostMemory: true` omits it from `pod_host_mem`.
        let mut unified = node("spark-1", 100, "10.0.0.4");
        unified["status"]["inventory"]["sharesHostMemory"] = json!(true);
        unified["spec"] = json!({"schedulable": false});
        let primary_unified_pod = json!({
            "metadata": {"name": "ple-u-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "ple-u"}},
            "spec": {"nodeName": "spark-1", "containers": [{"name": "tessera", "resources": {"requests": {"memory": "20Gi"}}}]},
            "status": {"phase": "Running"}
        });
        let succ_discrete_pod = json!({
            "metadata": {
                "name": "ple-u-0-0-b", "namespace": "ns", "labels": {MODEL_LABEL: "ple-u"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (30 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-shared", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (30 * GIB).to_string()}}}]},
            "status": {"phase": "Pending"}
        });
        let mut m_unified = model("ple-u", 20, 1);
        m_unified["spec"]["rollout"] = json!({"highAvailability": true});
        m_unified["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_unified["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "spark-1", "pod": "ple-u-0-0", "instanceId": "id0"}],
            "next": {
                "reason": "move", "startSeq": 1, "state": "starting",
                "ranks": [{"rank": 0, "node": "gpu-shared", "pod": "ple-u-0-0-b", "instanceId": "id1"}]
            }
        }]});
        let mut nodes_e = vec![unified, shared.clone()];
        let mut models_e = vec![m_unified];
        run(
            &mut nodes_e,
            &mut models_e,
            &[],
            &[primary_unified_pod, succ_discrete_pod],
        );
        // Primary stays on spark-1 while discrete successor finishes starting.
        let r_e = &models_e[0]["status"]["replicas"][0];
        assert_eq!(r_e["ranks"][0]["node"], "spark-1");
        assert_eq!(r_e["next"]["ranks"][0]["node"], "gpu-shared");

        // 5. Order-independence: an earlier missing primary (30 GiB) must NOT displace another
        //    model's live 40 GiB successor on a 64 GiB host (50 GiB available) in EITHER model order.
        let mut m_early = model("early", 20, 1);
        m_early["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_early["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.2:8080",
            "ranks": [{"rank": 0, "node": "gpu-shared", "pod": "early-0-0", "instanceId": "e0"}]
        }]});
        let mut m_late = model("ple-c", 20, 1);
        m_late["spec"]["rollout"] = json!({"highAvailability": true});
        m_late["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        m_late["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "gpu-shared", "pod": "ple-c-0-0", "instanceId": "id0"}],
            "next": {
                "reason": "update", "startSeq": 2, "state": "starting",
                "ranks": [{"rank": 0, "node": "gpu-shared", "pod": "ple-c-0-0-b", "instanceId": "id1"}]
            }
        }]});
        for order in [vec![m_early.clone(), m_late.clone()], vec![m_late, m_early]] {
            let mut ns = vec![shared.clone()];
            let mut ms = order;
            run(&mut ns, &mut ms, &[], std::slice::from_ref(&succ_40g));
            let late = ms.iter().find(|m| name(m) == "ple-c").unwrap();
            assert_eq!(
                late["status"]["replicas"][0]["ranks"][0]["node"],
                "gpu-shared"
            );
            assert_eq!(
                late["status"]["replicas"][0]["ranks"][0]["pod"],
                "ple-c-0-0-b"
            );
            assert!(late["status"]["replicas"][0].get("next").is_none());
            let early = ms.iter().find(|m| name(m) == "early").unwrap();
            assert_eq!(node_of(early, 0, 0), None);
        }

        // 6. Missing unified-memory primary + live 40 GiB discrete successor + competing 30 GiB
        //    missing primary on the 64 GiB host: unified missing primary promotes its live successor first.
        //    spark-2 has 10 GiB free so early2 (20 GiB) cannot spill onto it once displaced from gpu-shared.
        let mut unified_missing = node("spark-2", 10, "10.0.0.5");
        unified_missing["status"]["inventory"]["sharesHostMemory"] = json!(true);
        let mut m_uni_miss = model("ple-c", 20, 1);
        m_uni_miss["spec"]["rollout"] = json!({"highAvailability": true});
        m_uni_miss["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        m_uni_miss["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "spark-2", "pod": "ple-c-0-0", "instanceId": "id0"}],
            "next": {
                "reason": "update", "startSeq": 2, "state": "starting",
                "ranks": [{"rank": 0, "node": "gpu-shared", "pod": "ple-c-0-0-b", "instanceId": "id1"}]
            }
        }]});
        let mut m_early2 = model("early2", 20, 1);
        m_early2["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_early2["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.2:8080",
            "ranks": [{"rank": 0, "node": "gpu-shared", "pod": "early2-0-0", "instanceId": "e0"}]
        }]});
        let mut ns_u = vec![unified_missing, shared.clone()];
        let mut ms_u = vec![m_early2, m_uni_miss];
        run(&mut ns_u, &mut ms_u, &[], std::slice::from_ref(&succ_40g));
        assert_eq!(node_of(&ms_u[1], 0, 0).as_deref(), Some("gpu-shared"));
        assert_eq!(
            ms_u[1]["status"]["replicas"][0]["ranks"][0]["pod"],
            "ple-c-0-0-b"
        );
        assert!(ms_u[1]["status"]["replicas"][0].get("next").is_none());
        assert_eq!(node_of(&ms_u[0], 0, 0), None);

        // 7. Partial multi-rank revalidation is atomic: when rank 0 has a live pod on gpu-r0 and
        //    missing rank 1 fails host fit on undersized gpu-r1, gpu-r0's reservation is NOT leaked
        //    so gpu-r0 remains reusable for replacement placement (with exact allocatedBytes).
        let mut r0 = node("gpu-r0", 100, "10.0.1.1");
        r0["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        r0["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);
        let mut r1_bad = node("gpu-r1", 100, "10.0.1.2");
        r1_bad["status"]["inventory"]["hostMemoryBytes"] = json!(20 * GIB);
        r1_bad["status"]["live"]["hostAvailableBytes"] = json!(18 * GIB);
        let mut r2_good = node("gpu-r2", 100, "10.0.1.3");
        r2_good["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        r2_good["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);
        let rank0_pod = json!({
            "metadata": {
                "name": "mr-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "mr"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (30 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-r0", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (30 * GIB).to_string()}}}]},
            "status": {"phase": "Running"}
        });
        let mut mr = model("mr", 20, 1);
        mr["spec"]["ranks"] = json!(2);
        mr["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        mr["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "ranks": [
                {"rank": 0, "node": "gpu-r0", "pod": "mr-0-0", "instanceId": "i0"},
                {"rank": 1, "node": "gpu-r1", "pod": "mr-0-1", "instanceId": "i1"}
            ]
        }]});
        let mut ns_mr = vec![r0, r1_bad, r2_good];
        let mut ms_mr = vec![mr];
        run(&mut ns_mr, &mut ms_mr, &[], &[rank0_pod]);
        let placed_nodes: HashSet<_> = [
            node_of(&ms_mr[0], 0, 0).unwrap(),
            node_of(&ms_mr[0], 0, 1).unwrap(),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            placed_nodes,
            HashSet::from(["gpu-r0".to_string(), "gpu-r2".to_string()])
        );
        // Exact allocatedBytes on gpu-r0 (20 GiB, NOT double-counted as 40 GiB!).
        assert_eq!(ns_mr[0]["status"]["allocatedBytes"], json!(20 * GIB));

        // 8. Partial multi-rank replica live rank prevents oversubscription by an earlier missing
        //    primary on the same 64 GiB host (40 GiB missing + 30 GiB live rank 0 = 70 > 64 GiB).
        let mut ga = node("gpu-a", 100, "10.0.2.1");
        ga["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        ga["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);
        let mut gb = node("gpu-b", 100, "10.0.2.2");
        gb["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        gb["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);
        let partial_r0_pod = json!({
            "metadata": {
                "name": "partial-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "partial"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (30 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-a", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (30 * GIB).to_string()}}}]},
            "status": {"phase": "Running"}
        });
        let mut early_miss = model("early-miss", 20, 1);
        early_miss["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        early_miss["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "ranks": [{"rank": 0, "node": "gpu-a", "pod": "early-miss-0-0", "instanceId": "em0"}]
        }]});
        let mut partial = model("partial", 20, 1);
        partial["spec"]["ranks"] = json!(2);
        partial["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        partial["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "ranks": [
                {"rank": 0, "node": "gpu-a", "pod": "partial-0-0", "instanceId": "p0"},
                {"rank": 1, "node": "gpu-b", "pod": "partial-0-1", "instanceId": "p1"}
            ]
        }]});
        let mut ns_ov = vec![ga, gb];
        let mut ms_ov = vec![early_miss, partial];
        run(&mut ns_ov, &mut ms_ov, &[], &[partial_r0_pod]);
        // `partial` keeps both ranks; `early-miss` cannot stay on gpu-a (40+30 > 64) or gpu-b (40+30 > 64).
        assert_eq!(node_of(&ms_ov[1], 0, 0).as_deref(), Some("gpu-a"));
        assert_eq!(node_of(&ms_ov[1], 0, 1).as_deref(), Some("gpu-b"));
        assert_eq!(node_of(&ms_ov[0], 0, 0), None);

        // 9. Rebalancing a missing victim with stale `running` status releases its `host_fresh`
        //    reservation so the incoming target fits on the freed host in the same pass.
        let mut ra = node("reb-a", 100, "10.0.3.1");
        ra["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        ra["status"]["live"]["hostAvailableBytes"] = json!(35 * GIB);
        let mut rb = node("reb-b", 25, "10.0.3.2");
        rb["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        rb["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);
        let mut vic = model("vic", 20, 1);
        vic["spec"]["hostMemoryBytes"] = json!(20 * GIB);
        vic["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "placedAt": rfc3339(NOW - 10_000),
            "ranks": [{"rank": 0, "node": "reb-a", "pod": "vic-0-0", "instanceId": "v0"}]
        }]});
        let mut big = model("big", 30, 1);
        big["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        let mut ns_reb = vec![ra, rb];
        let mut ms_reb = vec![vic, big];
        // No live pod for `vic`: Pass 2b charges 20 GiB as `host_fresh` on reb-a.
        // Rebalance must release that `host_fresh` when relocating `vic` to reb-b so `big` (30 GiB <= 35 GiB) fits!
        run(&mut ns_reb, &mut ms_reb, &[], &[]);
        assert_eq!(node_of(&ms_reb[0], 0, 0).as_deref(), Some("reb-b"));
        assert_eq!(node_of(&ms_reb[1], 0, 0).as_deref(), Some("reb-a"));

        // 10. A live, loading HA successor whose primary is still serving is pre-charged BEFORE
        //     Sub-pass 2b validates competing missing primaries, preventing oversubscription of
        //     hostAvailableBytes (30 GiB loading successor + 30 GiB missing primary > 50 GiB avail)
        //     in BOTH model orders.
        let mut spark_srv = node("spark-srv", 10, "10.0.4.1");
        spark_srv["status"]["inventory"]["sharesHostMemory"] = json!(true);
        let mut gpu_tight = node("gpu-tight", 100, "10.0.4.2");
        gpu_tight["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        gpu_tight["status"]["live"]["hostAvailableBytes"] = json!(50 * GIB);
        let srv_pod = json!({
            "metadata": {"name": "live-ha-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "live-ha"}},
            "spec": {"nodeName": "spark-srv", "containers": [{"name": "tessera", "resources": {"requests": {"memory": "1Gi"}}}]},
            "status": {"phase": "Running"}
        });
        let loading_succ_pod = json!({
            "metadata": {
                "name": "live-ha-0-0-b", "namespace": "ns", "labels": {MODEL_LABEL: "live-ha"},
                "annotations": {crate::model_pod::ANN_HOST_MEMORY_BYTES: (30 * GIB).to_string()}
            },
            "spec": {"nodeName": "gpu-tight", "containers": [{"name": "tessera", "resources": {"requests": {"memory": (30 * GIB).to_string()}}}]},
            "status": {"phase": "Running"}
        });
        let mut m_live_ha = model("live-ha", 20, 1);
        m_live_ha["spec"]["rollout"] = json!({"highAvailability": true});
        m_live_ha["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_live_ha["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.4.1:8080",
            "ranks": [{"rank": 0, "node": "spark-srv", "pod": "live-ha-0-0", "instanceId": "lh0"}],
            "next": {
                "reason": "update", "startSeq": 2, "state": "starting",
                "ranks": [{"rank": 0, "node": "gpu-tight", "pod": "live-ha-0-0-b", "instanceId": "lh1"}]
            }
        }]});
        let mut m_comp_miss = model("comp-miss", 20, 1);
        m_comp_miss["spec"]["hostMemoryBytes"] = json!(30 * GIB);
        m_comp_miss["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.4.2:8080",
            "ranks": [{"rank": 0, "node": "gpu-tight", "pod": "comp-miss-0-0", "instanceId": "cm0"}]
        }]});
        for order in [
            vec![m_comp_miss.clone(), m_live_ha.clone()],
            vec![m_live_ha, m_comp_miss],
        ] {
            let mut ns_10 = vec![spark_srv.clone(), gpu_tight.clone()];
            let mut ms_10 = order;
            run(
                &mut ns_10,
                &mut ms_10,
                &[],
                &[srv_pod.clone(), loading_succ_pod.clone()],
            );
            let lh = ms_10.iter().find(|m| name(m) == "live-ha").unwrap();
            assert_eq!(lh["status"]["replicas"][0]["ranks"][0]["node"], "spark-srv");
            assert_eq!(
                lh["status"]["replicas"][0]["next"]["ranks"][0]["node"],
                "gpu-tight"
            );
            let cm = ms_10.iter().find(|m| name(m) == "comp-miss").unwrap();
            assert_eq!(node_of(cm, 0, 0), None);
        }

        // 11. Restarting failed multi-rank replica (`startSeq` bump after `rank_exit`) is
        //     included in placement accounting and host-memory validation:
        //     (a) reserves capacity so a competing model cannot consume its nodes in the same pass;
        //     (b) re-places off an undersized node instead of recreating on it.
        let mut f0 = node("gpu-f0", 100, "10.0.5.1");
        f0["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        f0["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);
        let mut f1 = node("gpu-f1", 100, "10.0.5.2");
        f1["status"]["inventory"]["hostMemoryBytes"] = json!(64 * GIB);
        f1["status"]["live"]["hostAvailableBytes"] = json!(60 * GIB);
        let mut mr_fail = model("mr-fail", 20, 1);
        mr_fail["spec"]["ranks"] = json!(2);
        mr_fail["spec"]["startSeq"] = json!(2);
        mr_fail["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        mr_fail["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "failed", "reason": "rank_exit",
            "failedNodes": ["gpu-f0", "gpu-f1"],
            "ranks": [
                {"rank": 0, "node": "gpu-f0", "pod": "mr-fail-0-0", "instanceId": "f0"},
                {"rank": 1, "node": "gpu-f1", "pod": "mr-fail-0-1", "instanceId": "f1"}
            ]
        }]});
        let mut comp = model("comp", 20, 1);
        comp["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        let mut ns_11a = vec![f0.clone(), f1.clone()];
        let mut ms_11a = vec![mr_fail, comp];
        run(&mut ns_11a, &mut ms_11a, &[], &[]);
        assert_eq!(node_of(&ms_11a[0], 0, 0).as_deref(), Some("gpu-f0"));
        assert_eq!(node_of(&ms_11a[0], 0, 1).as_deref(), Some("gpu-f1"));
        assert_eq!(node_of(&ms_11a[1], 0, 0), None);

        let mut f_small = node("gpu-small", 100, "10.0.5.3");
        f_small["status"]["inventory"]["hostMemoryBytes"] = json!(20 * GIB);
        f_small["status"]["live"]["hostAvailableBytes"] = json!(18 * GIB);
        let mut mr_grow = model("mr-grow", 20, 1);
        mr_grow["spec"]["ranks"] = json!(2);
        mr_grow["spec"]["startSeq"] = json!(2);
        mr_grow["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        mr_grow["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "failed", "reason": "rank_exit",
            "failedNodes": ["gpu-f0", "gpu-small"],
            "ranks": [
                {"rank": 0, "node": "gpu-f0", "pod": "mr-grow-0-0", "instanceId": "g0"},
                {"rank": 1, "node": "gpu-small", "pod": "mr-grow-0-1", "instanceId": "g1"}
            ]
        }]});
        let mut ns_11b = vec![f0.clone(), f_small.clone(), f1.clone()];
        let mut ms_11b = vec![mr_grow];
        run(&mut ns_11b, &mut ms_11b, &[], &[]);
        let moved: HashSet<_> = [
            node_of(&ms_11b[0], 0, 0).unwrap(),
            node_of(&ms_11b[0], 0, 1).unwrap(),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            moved,
            HashSet::from(["gpu-f0".to_string(), "gpu-f1".to_string()])
        );

        // (c) Recoverable non-sticky failure (`no_free_port` with unchanged `startSeq` and empty
        //     `failedNodes`) still reserves and validates host memory in the same pass.
        let mut mr_port = model("mr-port", 20, 1);
        mr_port["spec"]["ranks"] = json!(2);
        mr_port["spec"]["startSeq"] = json!(1);
        mr_port["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        mr_port["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "failed", "reason": "no_free_port",
            "ranks": [
                {"rank": 0, "node": "gpu-f0", "pod": "mr-port-0-0", "instanceId": "p0"},
                {"rank": 1, "node": "gpu-f1", "pod": "mr-port-0-1", "instanceId": "p1"}
            ]
        }]});
        let mut comp_c = model("comp-c", 20, 1);
        comp_c["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        let mut ns_11c = vec![f0.clone(), f1.clone()];
        let mut ms_11c = vec![mr_port, comp_c];
        run(&mut ns_11c, &mut ms_11c, &[], &[]);
        assert_eq!(node_of(&ms_11c[0], 0, 0).as_deref(), Some("gpu-f0"));
        assert_eq!(node_of(&ms_11c[0], 0, 1).as_deref(), Some("gpu-f1"));
        assert_eq!(node_of(&ms_11c[1], 0, 0), None);

        // (d) Repinned failed Manual replica with bumped `startSeq` reserves capacity on its
        //     current `spec.placement.nodes` (`gpu-f1`, which has MORE free VRAM than `gpu-f0` so
        //     the competing Auto model would otherwise prefer `gpu-f1`), NOT its stale status node.
        let mut f1_freer = f1.clone();
        f1_freer["status"]["live"]["deviceFreeBytes"] = json!(110 * GIB);
        let mut man_repin = model("man-repin", 20, 1);
        man_repin["spec"]["startSeq"] = json!(2);
        man_repin["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        man_repin["spec"]["placement"] = json!({"mode": "Manual", "nodes": [["gpu-f1"]]});
        man_repin["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "failed", "reason": "crashed",
            "failedNodes": ["gpu-f0"],
            "ranks": [{"rank": 0, "node": "gpu-f0", "pod": "man-repin-0-0", "instanceId": "m0"}]
        }]});
        let mut comp_d = model("comp-d", 20, 1);
        comp_d["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        let mut ns_11d = vec![f0.clone(), f1_freer.clone()];
        let mut ms_11d = vec![man_repin, comp_d];
        run(&mut ns_11d, &mut ms_11d, &[], &[]);
        assert_eq!(node_of(&ms_11d[1], 0, 0).as_deref(), Some("gpu-f0"));
        assert_eq!(ns_11d[1]["status"]["allocatedBytes"], json!(20 * GIB));

        // (e) Former Auto replica repinned to Manual preserves its variant-specific host budget
        //     even when top-level `spec.hostMemoryBytes` is absent.
        let mut man_var = model("man-var", 20, 1);
        man_var["spec"]["startSeq"] = json!(2);
        man_var["spec"]["placement"] = json!({"mode": "Manual", "nodes": [["gpu-f1"]]});
        man_var["spec"]["variants"] = json!([{
            "name": "k4",
            "memoryBytes": 20 * GIB,
            "hostMemoryBytes": 40 * GIB,
            "recipe": {"toml": "name = \"man-var\"\n[weights]\nhf = \"a/b@0123456789abcdef0123456789abcdef01234567\"\n"}
        }]);
        man_var["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "failed", "reason": "crashed", "variant": "k4",
            "failedNodes": ["gpu-f0"],
            "ranks": [{"rank": 0, "node": "gpu-f0", "pod": "man-var-0-0", "instanceId": "mv0"}]
        }]});
        let mut comp_e = model("comp-e", 20, 1);
        comp_e["spec"]["hostMemoryBytes"] = json!(40 * GIB);
        let mut ns_11e = vec![f0, f1_freer];
        let mut ms_11e = vec![man_var, comp_e];
        run(&mut ns_11e, &mut ms_11e, &[], &[]);
        assert_eq!(node_of(&ms_11e[1], 0, 0).as_deref(), Some("gpu-f0"));
        assert_eq!(ns_11e[1]["status"]["allocatedBytes"], json!(20 * GIB));
    }

    #[test]
    fn device_match_uses_word_boundaries_and_globs_without_substring_collisions() {
        assert!(device_matches("NVIDIA GB10", "GB10"));
        assert!(device_matches("NVIDIA GB10", "gb10"));
        assert!(device_matches("NVIDIA A10", "A10"));
        assert!(device_matches("NVIDIA A10-24Q", "A10"));
        assert!(device_matches("NVIDIA GeForce RTX 5090", "RTX 5090"));
        assert!(device_matches("NVIDIA H100 80GB HBM3", "H100"));
        assert!(device_matches("NVIDIA A100-SXM4-80GB", "A100"));
        assert!(device_matches("anything", ""));

        // Must NOT suffer accidental substring collisions.
        assert!(!device_matches("NVIDIA A100-SXM4-80GB", "A10"));
        assert!(!device_matches("NVIDIA A10G", "A10"));
        assert!(!device_matches("NVIDIA GeForce RTX 5090D", "RTX 5090"));
        assert!(!device_matches("NVIDIA H1000", "H100"));

        // Explicit glob patterns match case-insensitively across the full device name.
        assert!(device_matches("NVIDIA A100-SXM4-80GB", "*A10*"));
        assert!(device_matches("NVIDIA A100-SXM4-80GB", "nvidia a10*"));
        assert!(!device_matches("NVIDIA H100", "nvidia a10*"));
    }

    #[test]
    fn variant_match_enforces_shares_host_memory_and_device_word_boundary() {
        let cluster = cluster();
        let mut unified = node("spark-1", 100, "10.0.0.1");
        unified["status"]["inventory"]["sharesHostMemory"] = json!(true);
        unified["status"]["inventory"]["device"] = json!("NVIDIA GB10");
        unified["status"]["inventory"]["backend"] = json!("cuda");

        let mut discrete_a100 = node("a100-1", 100, "10.0.0.2");
        discrete_a100["status"]["inventory"]["sharesHostMemory"] = json!(false);
        discrete_a100["status"]["inventory"]["device"] = json!("NVIDIA A100-SXM4-80GB");
        discrete_a100["status"]["inventory"]["backend"] = json!("cuda");

        let mut discrete_a10 = node("a10-1", 100, "10.0.0.3");
        discrete_a10["status"]["inventory"]["sharesHostMemory"] = json!(false);
        discrete_a10["status"]["inventory"]["device"] = json!("NVIDIA A10");
        discrete_a10["status"]["inventory"]["backend"] = json!("cuda");

        // sharesHostMemory / shares_host_memory / integrated distinguish unified vs discrete.
        assert!(variant_matches_node(
            &cluster,
            &unified,
            &json!({"backend": "cuda", "sharesHostMemory": true}),
            None
        ));
        assert!(!variant_matches_node(
            &cluster,
            &discrete_a100,
            &json!({"backend": "cuda", "sharesHostMemory": true}),
            None
        ));
        assert!(variant_matches_node(
            &cluster,
            &discrete_a100,
            &json!({"backend": "cuda", "integrated": false}),
            None
        ));
        assert!(!variant_matches_node(
            &cluster,
            &unified,
            &json!({"backend": "cuda", "shares_host_memory": false}),
            None
        ));
        // Invalid non-boolean matcher fails closed.
        assert!(!variant_matches_node(
            &cluster,
            &unified,
            &json!({"backend": "cuda", "sharesHostMemory": "yes"}),
            None
        ));

        // Word-boundary device_match: "A10" matches A10, NOT A100!
        let mut m = model("a10-model", 20, 1);
        m["spec"]["variants"] = json!([
            {
                "name": "cuda.a10/k4:fp8",
                "recipe": {"toml": "name = \"m\"\n"},
                "memoryBytes": 20 * GIB,
                "match": {"backend": "cuda", "device_match": "A10", "sharesHostMemory": false}
            },
            {
                "name": "cuda.unified/k4:bf16",
                "recipe": {"toml": "name = \"m\"\n"},
                "memoryBytes": 20 * GIB,
                "match": {"backend": "cuda", "sharesHostMemory": true}
            }
        ]);
        // Only discrete A100 + unified spark: A100 must NOT match "A10", so unified spark wins!
        let mut ns = vec![discrete_a100.clone(), unified.clone()];
        let mut ms = vec![m.clone()];
        run(&mut ns, &mut ms, &[], &[]);
        assert_eq!(node_of(&ms[0], 0, 0).as_deref(), Some("spark-1"));
        assert_eq!(
            ms[0]["status"]["replicas"][0]["variant"],
            "cuda.unified/k4:bf16"
        );

        // With an actual A10 node (and higher free VRAM), it matches the A10 discrete variant.
        discrete_a10["status"]["live"]["deviceFreeBytes"] = json!(115 * GIB);
        let mut ns2 = vec![discrete_a100, discrete_a10];
        let mut ms2 = vec![m];
        run(&mut ns2, &mut ms2, &[], &[]);
        assert_eq!(node_of(&ms2[0], 0, 0).as_deref(), Some("a10-1"));
        assert_eq!(
            ms2[0]["status"]["replicas"][0]["variant"],
            "cuda.a10/k4:fp8"
        );
    }

    #[test]
    fn floating_multi_rank_picks_homogeneous_variant_group_and_rebalances_cleanly() {
        let with_rdma = |mut n: Value, ip: &str| {
            n["status"]["net"] = json!({"interfaces": [{"name": "ib0", "addrs": [format!("{ip}/24")], "rdma": ["mlx5_0"]}]});
            n
        };
        let mut spark1 = with_rdma(node("spark-1", 100, "10.0.0.1"), "10.1.0.1");
        spark1["status"]["inventory"]["sharesHostMemory"] = json!(true);
        spark1["status"]["inventory"]["device"] = json!("NVIDIA GB10");
        spark1["status"]["inventory"]["backend"] = json!("cuda");

        let mut a100_1 = with_rdma(node("a100-1", 100, "10.0.0.2"), "10.1.0.2");
        a100_1["status"]["inventory"]["sharesHostMemory"] = json!(false);
        a100_1["status"]["inventory"]["device"] = json!("NVIDIA A100");
        a100_1["status"]["inventory"]["backend"] = json!("cuda");

        let mut a100_2 = with_rdma(node("a100-2", 100, "10.0.0.3"), "10.1.0.3");
        a100_2["status"]["inventory"]["sharesHostMemory"] = json!(false);
        a100_2["status"]["inventory"]["device"] = json!("NVIDIA A100");
        a100_2["status"]["inventory"]["backend"] = json!("cuda");

        let mut m = model("big-float", 60, 1);
        m["spec"]["ranks"] = json!(2);
        m["metadata"]["annotations"] = json!({REQUIRES_RDMA: "true"});
        m["spec"]["variants"] = json!([
            {
                "name": "cuda.gb10.2x/k4:bf16",
                "recipe": {"toml": "name = \"big\"\n"},
                "memoryBytes": 60 * GIB,
                "match": {"backend": "cuda", "device_match": "GB10", "sharesHostMemory": true}
            },
            {
                "name": "cuda.a100.2x/k4:fp8",
                "recipe": {"toml": "name = \"big\"\n"},
                "memoryBytes": 50 * GIB,
                "match": {"backend": "cuda", "device_match": "A100", "sharesHostMemory": false}
            }
        ]);

        // Only 1 GB10 + 1 A100 in the same class/RDMA group: must NOT mix variants across ranks!
        let mut ns_mixed = vec![spark1.clone(), a100_1.clone()];
        let mut ms_mixed = vec![m.clone()];
        run(&mut ns_mixed, &mut ms_mixed, &[], &[]);
        assert_eq!(node_of(&ms_mixed[0], 0, 0), None);
        assert_eq!(ms_mixed[0]["status"]["replicas"][0]["reason"], "no_fit");
        assert!(
            ms_mixed[0]["status"]["replicas"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("matching the same variant")
        );

        // With 1 GB10 + 2 A100s in the same class/RDMA group: skips GB10 variant (only 1 node)
        // and places both ranks on [a100-1, a100-2] using the A100 variant!
        let mut ns_ok = vec![spark1.clone(), a100_1.clone(), a100_2.clone()];
        let mut ms_ok = vec![m.clone()];
        run(&mut ns_ok, &mut ms_ok, &[], &[]);
        assert_eq!(node_of(&ms_ok[0], 0, 0).as_deref(), Some("a100-1"));
        assert_eq!(node_of(&ms_ok[0], 0, 1).as_deref(), Some("a100-2"));
        assert_eq!(
            ms_ok[0]["status"]["replicas"][0]["variant"],
            "cuda.a100.2x/k4:fp8"
        );
        assert_eq!(ns_ok[1]["status"]["allocatedBytes"], json!(50 * GIB));
        assert_eq!(ns_ok[2]["status"]["allocatedBytes"], json!(50 * GIB));

        // Rebalance for multi-rank floating: a small model sits on a100-1 blocking the 2-rank
        // A100 variant (40 GiB free < 50 GiB needed), while spark-1 can absorb the small model.
        let mut a100_busy = a100_1.clone();
        a100_busy["status"]["live"]["deviceFreeBytes"] = json!(40 * GIB);
        let mut small = model("small", 30, 1);
        small["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "placedAt": rfc3339(NOW - 300),
            "ranks": [{"rank": 0, "node": "a100-1", "instanceId": "sm0", "pod": "small-0-0"}]
        }]});
        let small_pod = json!({
            "metadata": {"name": "small-0-0", "namespace": "ns", "labels": {MODEL_LABEL: "small"}},
            "spec": {"nodeName": "a100-1"},
            "status": {"phase": "Running"}
        });
        let mut ns_reb = vec![spark1, a100_busy, a100_2];
        let mut ms_reb = vec![small, m];
        run(&mut ns_reb, &mut ms_reb, &[], &[small_pod]);
        // Small model relocated to spark-1 to make room for the 2-rank A100 variant.
        assert_eq!(node_of(&ms_reb[0], 0, 0).as_deref(), Some("spark-1"));
        assert!(
            ms_reb[1]["status"]["replicas"][0]["reason"] == "rebalancing"
                || ms_reb[1]["status"]["replicas"][0]["variant"] == "cuda.a100.2x/k4:fp8"
        );
    }

    #[test]
    fn multi_rank_adoption_and_revalidation_enforce_group_homogeneity() {
        let with_rdma = |mut n: Value, cls: &str, ip: &str| {
            n["status"]["nodeClass"] = json!(cls);
            n["status"]["net"] = json!({"interfaces": [{"name": "ib0", "addrs": [format!("{ip}/24")], "rdma": ["mlx5_0"]}]});
            n
        };
        let mut c = cluster();
        c["spec"]["nodeClasses"] = json!([
            {"name": "c1", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
            {"name": "c2", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
        ]);

        let n1 = with_rdma(node("n1", 100, "10.0.0.1"), "c1", "10.1.0.1");
        let n2_diff_cls = with_rdma(node("n2", 100, "10.0.0.2"), "c2", "10.1.0.2");
        let n3_c1 = with_rdma(node("n3", 100, "10.0.0.3"), "c1", "10.1.0.3");
        let n4_c1_other_rdma = with_rdma(node("n4", 100, "10.0.0.4"), "c1", "10.2.0.4");

        let recipe = "name = \"big\"\n[weights]\nhf = \"org/big@0123456789abcdef0123456789abcdef01234567\"\n";
        let mut m = model("big", 40, 1);
        m["spec"]["ranks"] = json!(2);
        m["spec"]["recipe"] = json!({"toml": recipe});
        m["metadata"]["annotations"] = json!({REQUIRES_RDMA: "true"});
        m["spec"]["variants"] = json!([
            {
                "name": "cuda.gb10.2x/k4:bf16",
                "recipe": {"toml": recipe},
                "memoryBytes": 40 * GIB,
                "match": {"backend": "cuda"}
            }
        ]);

        // 1. Adoption: a pinned 2-rank replica spanning two different classes (c1 + c2) must NOT
        //    adopt the variant in place; it must be re-placed onto homogeneous (c1, 10.1.0.0/24).
        let mut adopt_m = m.clone();
        adopt_m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "ranks": [
                {"rank": 0, "node": "n1", "instanceId": "r0"},
                {"rank": 1, "node": "n2", "instanceId": "r1"},
            ]
        }]});
        let mut ns = vec![n1.clone(), n2_diff_cls.clone(), n3_c1.clone()];
        let mut ms = vec![adopt_m];
        place(&c, &mut ns, &mut ms, &[], &[], NOW);
        assert_eq!(node_of(&ms[0], 0, 0).as_deref(), Some("n1"));
        assert_eq!(node_of(&ms[0], 0, 1).as_deref(), Some("n3"));
        assert_eq!(
            ms[0]["status"]["replicas"][0]["variant"],
            "cuda.gb10.2x/k4:bf16"
        );

        // 2. Revalidation: an existing 2-rank replica whose rank 1 drifted to a different RDMA
        //    network (`10.2.0.0/24`) must be re-placed onto a homogeneous RDMA group.
        let mut diverged = m.clone();
        diverged["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "variant": "cuda.gb10.2x/k4:bf16",
            "ranks": [
                {"rank": 0, "node": "n1", "instanceId": "r0"},
                {"rank": 1, "node": "n4", "instanceId": "r1"},
            ]
        }]});
        assert!(!replica_group_ok(
            &c,
            &diverged,
            &[&n1, &n4_c1_other_rdma],
            &diverged["status"]["replicas"][0]
        ));
        assert!(replica_group_ok(
            &c,
            &diverged,
            &[&n1, &n3_c1],
            &diverged["status"]["replicas"][0]
        ));
        let mut ns2 = vec![n1, n4_c1_other_rdma, n3_c1];
        let mut ms2 = vec![diverged];
        place(&c, &mut ns2, &mut ms2, &[], &[], NOW);
        assert_eq!(node_of(&ms2[0], 0, 0).as_deref(), Some("n1"));
        assert_eq!(node_of(&ms2[0], 0, 1).as_deref(), Some("n3"));
    }

    #[test]
    fn p2p_disabled_cluster_never_schedules_or_retains_p2p_only_variants() {
        let mag = format!("magnet:?xt=urn:btmh:1220{}", "1".repeat(64));
        let p2p_only = format!("name = \"m\"\n[weights]\nmagnet = \"{mag}\"\n");
        let dual = format!(
            "name = \"m\"\n[weights]\nhf = \"org/m@{}\"\nmagnet = \"{mag}\"\n",
            "a".repeat(40)
        );
        let mut c_off = cluster();
        c_off["spec"]["modelStore"] = json!({"p2p": {"enabled": false}});

        let mut m = model("m", 40, 1);
        m["spec"]["variants"] = json!([
            {
                "name": "cuda/p2p-only:k4",
                "recipe": {"toml": p2p_only},
                "memoryBytes": 40 * GIB,
                "match": {"backend": "cuda"}
            },
            {
                "name": "cuda/dual:k4",
                "recipe": {"toml": dual},
                "memoryBytes": 40 * GIB,
                "match": {"backend": "cuda"}
            }
        ]);

        // Skips P2P-only first variant and schedules the dual-source variant on P2P-disabled cluster.
        let mut ns = vec![node("n1", 100, "10.0.0.1")];
        let mut ms = vec![m.clone()];
        place(&c_off, &mut ns, &mut ms, &[], &[], NOW);
        assert_eq!(node_of(&ms[0], 0, 0).as_deref(), Some("n1"));
        assert_eq!(ms[0]["status"]["replicas"][0]["variant"], "cuda/dual:k4");

        // An existing replica pinned to a P2P-only variant gets moved off it when P2P is disabled.
        let mut existing = m;
        existing["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running",
            "variant": "cuda/p2p-only:k4",
            "ranks": [{"rank": 0, "node": "n1", "instanceId": "r0"}]
        }]});
        let mut ns2 = vec![node("n1", 100, "10.0.0.1")];
        let mut ms2 = vec![existing];
        place(&c_off, &mut ns2, &mut ms2, &[], &[], NOW);
        assert_eq!(ms2[0]["status"]["replicas"][0]["variant"], "cuda/dual:k4");

        // Metal node with sharesHostMemory: false still satisfies sharesHostMemory: true matcher.
        let mut mac = node("mac-1", 100, "10.0.0.2");
        mac["status"]["inventory"]["backend"] = json!("metal");
        mac["status"]["inventory"]["sharesHostMemory"] = json!(false);
        assert!(variant_matches_node(
            &cluster(),
            &mac,
            &json!({"backend": "metal", "sharesHostMemory": true}),
            None,
        ));
    }
}
