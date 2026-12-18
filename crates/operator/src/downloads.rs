//! Portal download pins.
//!
//! `desired.downloads` (see [portal-protocol.md](../../../docs/portal-protocol.md)) becomes
//! `KindlingWeights` objects that carry the portal labels, so the existing model-loader catalog
//! and selection code does the work. Nothing here downloads, and nothing here ever changes or
//! deletes an object the portal link did not create.
//!
//! `inventory` is the `download_inventory` of the sync request: every weights revision the
//! operator knows by name (manual objects, recipes, pins), with the actual state each loader
//! reports, and the removal acknowledgements of `remove: true` pins.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use kindling_api::{LABEL_OWNER, OWNER_PORTAL};
use serde_json::{Value, json};

use crate::catalog::{self, Key};
use crate::{array, name, owned};

pub const LABEL_PIN: &str = "kindlingai.dev/download-pin";
/// ConfigMap that remembers which repo a loader model name came from, for as long as a loader
/// still holds the revision: the loader reports names only, and the catalog forgets an unpinned
/// object.
pub const INDEX_CONFIGMAP: &str = "kindling-download-index";
const NAME_PREFIX: &str = "kindling-dl-";
const MAX_ENTRIES: usize = 512;
const MAX_LOCATIONS: usize = 128;
const MAX_PATTERNS: usize = 128;
const MAX_PATTERN_LEN: usize = 256;
const MAX_INDEX: usize = 2048;
pub const SEED: &str = "@seed";

#[derive(Clone, Debug, PartialEq)]
pub struct Pin {
    pub id: String,
    pub repo: String,
    pub revision: String,
    pub nodes: Vec<String>,
    pub include: Vec<String>,
    pub remove: bool,
}

#[derive(Debug, Default)]
pub struct Pins {
    pub pins: Vec<Pin>,
    /// Ids of entries that were well-formed enough to name an object but are otherwise invalid:
    /// their object is left as it is.
    pub invalid: HashSet<String>,
    pub notes: Vec<String>,
}

/// What the root loader (the seed store) must select and purge, besides what its mirror mode
/// says.
#[derive(Debug, Default, PartialEq)]
pub struct Root {
    pub partial: Vec<Value>,
    pub remove: Vec<Value>,
}

fn valid_id(s: &str) -> bool {
    s.len() == 12
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

fn valid_repo(r: &str) -> bool {
    let Some((owner, repo)) = r.split_once('/') else {
        return false;
    };
    [owner, repo].iter().all(|p| {
        !p.is_empty()
            && p.len() <= 96
            && p.as_bytes()[0].is_ascii_alphanumeric()
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    })
}

fn valid_revision(r: &str) -> bool {
    r.len() == 40 && r.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn valid_node(n: &str) -> bool {
    let edge = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    !n.is_empty()
        && n.len() <= 253
        && edge(n.as_bytes()[0])
        && edge(n.as_bytes()[n.len() - 1])
        && n.bytes().all(|b| edge(b) || matches!(b, b'-' | b'.'))
}

fn valid_pattern(p: &str) -> bool {
    !p.is_empty()
        && p.len() <= MAX_PATTERN_LEN
        && !p.starts_with('/')
        && !p.contains('\\')
        && !p.chars().any(char::is_control)
        && p.split('/').all(|s| s != "..")
}

fn strings(v: &Value, what: &str, max: usize, ok: fn(&str) -> bool) -> Result<Vec<String>, String> {
    if v.is_null() {
        return Ok(vec![]);
    }
    let list = v
        .as_array()
        .ok_or_else(|| format!("{what} must be a list"))?;
    if list.len() > max {
        return Err(format!("{what} has more than {max} items"));
    }
    let mut out = BTreeSet::new();
    for s in list {
        match s.as_str().filter(|s| ok(s)) {
            Some(s) => out.insert(s.to_owned()),
            None => return Err(format!("{what} has an invalid item")),
        };
    }
    Ok(out.into_iter().collect())
}

fn parse_pin(id: &str, v: &Value) -> Result<Pin, String> {
    let repo = v["repo"].as_str().filter(|r| valid_repo(r));
    let revision = v["revision"].as_str().filter(|r| valid_revision(r));
    let (Some(repo), Some(revision)) = (repo, revision) else {
        return Err("repo or revision is invalid".into());
    };
    let remove = match &v["remove"] {
        Value::Null => false,
        Value::Bool(b) => *b,
        _ => return Err("remove must be a boolean".into()),
    };
    let (nodes, include) = if remove {
        (vec![], vec![])
    } else {
        (
            strings(&v["nodes"], "nodes", 128, valid_node)?,
            strings(&v["include"], "include", MAX_PATTERNS, valid_pattern)?,
        )
    };
    Ok(Pin {
        id: id.to_owned(),
        repo: repo.to_owned(),
        revision: revision.to_owned(),
        nodes,
        include,
        remove,
    })
}

/// The pins of `desired`; `None` when it has no `downloads` list, which leaves the managed
/// pins as they are. An empty list means none.
pub fn parse(desired: &Value) -> Option<Pins> {
    let list = desired["downloads"].as_array()?;
    let mut out = Pins::default();
    let mut seen = HashSet::new();
    for v in list {
        let Some(id) = v["id"].as_str().filter(|i| valid_id(i)) else {
            out.notes.push("download pin has an invalid id".into());
            continue;
        };
        if !seen.insert(id.to_owned()) {
            out.notes
                .push(format!("download pin `{id}` is listed twice"));
            continue;
        }
        match parse_pin(id, v) {
            Ok(p) => out.pins.push(p),
            Err(e) => {
                out.invalid.insert(id.to_owned());
                out.notes.push(format!("download pin `{id}`: {e}"));
            }
        }
    }
    Some(out)
}

pub fn seed_configured(cluster: &Value) -> bool {
    cluster["spec"]["modelStore"]["seed"]["claimName"]
        .as_str()
        .is_some_and(|c| !c.is_empty())
}

fn mirror_all(cluster: &Value) -> bool {
    cluster["spec"]["modelStore"]["seed"]["mirror"] == "All"
}

/// Whether the root selection needs an explicit entry for a pin: not when it mirrors everything.
pub fn root_selects(cluster: &Value) -> bool {
    seed_configured(cluster) && !mirror_all(cluster)
}

fn label<'a>(obj: &'a Value, key: &str) -> Option<&'a str> {
    obj["metadata"]["labels"][key].as_str()
}

/// A weights object this link created: labelled, and owned by this cluster.
pub fn mine(w: &Value, cluster: &Value) -> bool {
    label(w, LABEL_OWNER) == Some(OWNER_PORTAL)
        && label(w, LABEL_PIN).is_some()
        && owned(w, cluster)
}

fn object_name(id: &str) -> String {
    format!("{NAME_PREFIX}{id}")
}

/// The loader name of a repo's default object.
pub fn model_name(repo: &str) -> String {
    repo.replace('/', "--")
}

fn render(p: &Pin) -> Value {
    json!({
        "kind": "KindlingWeights",
        "metadata": {
            "name": object_name(&p.id),
            "labels": {LABEL_OWNER: OWNER_PORTAL, LABEL_PIN: p.id},
        },
        "spec": {
            "source": {"huggingFace": {"repo": p.repo}},
            "revision": p.revision,
            "include": p.include,
            "nodes": {"names": p.nodes},
        },
    })
}

fn sorted(v: &Value) -> Vec<&str> {
    let mut l: Vec<_> = array(v).iter().filter_map(Value::as_str).collect();
    l.sort_unstable();
    l
}

/// Whether `live` is exactly what `want` renders, defaults filled in.
fn current(live: &Value, want: &Value) -> bool {
    let (l, w) = (&live["spec"], &want["spec"]);
    l["source"]["huggingFace"]["repo"] == w["source"]["huggingFace"]["repo"]
        && l["source"]["http"].is_null()
        && l["source"]["p2p"].is_null()
        && l["revision"] == w["revision"]
        && l["name"].as_str().is_none_or(str::is_empty)
        && sorted(&l["include"]) == sorted(&w["include"])
        && array(&l["exclude"]).is_empty()
        && array(&l["segmentSizes"]).is_empty()
        && l["nodes"]["selector"].is_null()
        && sorted(&l["nodes"]["names"]) == sorted(&w["nodes"]["names"])
        && label(live, LABEL_OWNER) == Some(OWNER_PORTAL)
        && label(live, LABEL_PIN) == label(want, LABEL_PIN)
}

#[derive(Debug, Default)]
pub struct Plan {
    pub apply: Vec<Value>,
    pub delete: Vec<String>,
    pub notes: Vec<String>,
}

/// What to change so the portal's weights objects match `desired.downloads`. A pin that is
/// dropped, or marked `remove`, loses its object only: files stay on disk until a removal is
/// acknowledged by the loaders. Empty while the list is absent.
pub fn plan(cluster: &Value, weights: &[Value], desired: &Value) -> Plan {
    let mut plan = Plan::default();
    let Some(pins) = parse(desired) else {
        return plan;
    };
    plan.notes = pins.notes;
    let mut keep: HashSet<&str> = pins.invalid.iter().map(String::as_str).collect();
    for p in pins.pins.iter().filter(|p| !p.remove) {
        keep.insert(&p.id);
        let want = render(p);
        match weights.iter().find(|w| name(w) == name(&want)) {
            Some(w) if !mine(w, cluster) => plan.notes.push(format!(
                "download pin `{}`: a KindlingWeights with this name exists and is not managed by the portal",
                p.id
            )),
            Some(w) if current(w, &want) => {}
            _ => plan.apply.push(want),
        }
    }
    plan.delete = weights
        .iter()
        .filter(|w| mine(w, cluster) && label(w, LABEL_PIN).is_some_and(|id| !keep.contains(id)))
        .map(|w| name(w).to_owned())
        .collect();
    plan
}

/// Ids of the pins applied locally: the object exists with exactly the pin's spec, or, for a
/// removal, the pin's object is gone.
pub fn applied_ids(cluster: &Value, weights: &[Value], pins: &Pins) -> Vec<String> {
    let mut ids: Vec<_> = pins
        .pins
        .iter()
        .filter(|p| {
            let live = weights.iter().find(|w| name(w) == object_name(&p.id));
            if p.remove {
                !live.is_some_and(|w| mine(w, cluster))
            } else {
                live.is_some_and(|w| mine(w, cluster) && !conflicted(w) && current(w, &render(p)))
            }
        })
        .map(|p| p.id.clone())
        .collect();
    ids.sort_unstable();
    ids.truncate(MAX_ENTRIES);
    ids
}

#[derive(Debug, PartialEq)]
pub struct Removal {
    pub id: String,
    pub repo: String,
    pub model: String,
    pub revision: String,
    /// Something else selects or runs this revision: it is reported, never purged.
    pub blocked: bool,
}

pub fn removals(pins: &Pins, needed: &HashSet<Key>) -> Vec<Removal> {
    pins.pins
        .iter()
        .filter(|p| p.remove)
        .map(|p| {
            let model = model_name(&p.repo);
            Removal {
                id: p.id.clone(),
                repo: p.repo.clone(),
                blocked: needed.contains(&(model.clone(), p.revision.clone())),
                model,
                revision: p.revision.clone(),
            }
        })
        .collect()
}

pub fn removing_ids(pins: &Pins) -> HashSet<String> {
    pins.pins
        .iter()
        .filter(|p| p.remove)
        .map(|p| p.id.clone())
        .collect()
}

/// Keys that weights objects name (all of them but those of pins being removed).
pub fn weight_keys(weights: &[Value], removing: &HashSet<String>) -> HashSet<Key> {
    weights
        .iter()
        .filter(|w| !label(w, LABEL_PIN).is_some_and(|id| removing.contains(id)))
        .filter_map(|w| catalog::entry(&w["spec"], name(w)).map(|(k, _)| k))
        .collect()
}

/// The `[[remove]]` entries one loader may be sent: none unless purging is allowed (the desired
/// state is fresh) and the loader reports `download_control`, never a blocked one.
pub fn purges(removals: &[Removal], status: Option<&Value>, allowed: bool) -> Vec<Value> {
    if !allowed || !status.is_some_and(|s| s["download_control"] == true) {
        return vec![];
    }
    removals
        .iter()
        .filter(|r| !r.blocked)
        .map(removal_json)
        .collect()
}

pub fn removal_json(r: &Removal) -> Value {
    json!({"id": r.id, "model": r.model, "revision": r.revision})
}

// ---- inventory -----------------------------------------------------------------------------

/// The (repo, revision) of a Hugging Face object, as written.
fn hf_key(w: &Value) -> Option<Key> {
    let s = &w["spec"];
    Some((
        s["source"]["huggingFace"]["repo"].as_str()?.to_owned(),
        s["revision"].as_str()?.to_owned(),
    ))
}

/// Whether a hand-written object is exactly a pin: a Hugging Face source under the default
/// name, a commit, named nodes and `include` within the limits, and nothing else (no `exclude`,
/// selector, segment sizes or other source), and not in conflict. Anything else cannot be
/// restated as a pin, and importing it would change what it selects.
fn importable(w: &Value) -> bool {
    let s = &w["spec"];
    let Some((repo, revision)) = hf_key(w) else {
        return false;
    };
    let list = |v: &Value, max: usize, ok: fn(&str) -> bool| {
        v.is_null()
            || v.as_array()
                .is_some_and(|l| l.len() <= max && l.iter().all(|i| i.as_str().is_some_and(ok)))
    };
    valid_repo(&repo)
        && valid_revision(&revision)
        && s["source"]["http"].is_null()
        && s["source"]["p2p"].is_null()
        && s["name"]
            .as_str()
            .is_none_or(|n| n.is_empty() || n == model_name(&repo))
        && array(&s["exclude"]).is_empty()
        && array(&s["segmentSizes"]).is_empty()
        && s["nodes"]["selector"].is_null()
        && list(&s["nodes"]["names"], 128, valid_node)
        && list(&s["include"], MAX_PATTERNS, valid_pattern)
        && !conflicted(w)
}

/// The object is left out of the catalog or selection by the operator.
fn conflicted(w: &Value) -> bool {
    array(&w["status"]["conditions"]).iter().any(|c| {
        (c["type"] == "Conflict" && c["status"] == "True") || c["reason"] == "InvalidSource"
    })
}

/// A loader's message, reduced to a fixed vocabulary: loader errors can name paths and URLs.
fn safe_error(text: &str) -> &'static str {
    let t = text.to_ascii_lowercase();
    let any = |words: &[&str]| words.iter().any(|w| t.contains(w));
    if any(&["401", "403", "unauthorized", "forbidden", "gated"]) {
        "origin_denied"
    } else if any(&["404", "not found"]) {
        "not_found"
    } else if any(&["no space", "enospc", "disk"]) {
        "disk_full"
    } else if any(&["timeout", "timed out", "connect", "dns", "unreachable"]) {
        "origin_unreachable"
    } else {
        "transfer_failed"
    }
}

fn block_reason(reason: Option<&str>) -> &'static str {
    match reason {
        Some("pinned") => "pinned",
        Some("requested") => "requested",
        Some("dedup_copy") => "dedup_copy",
        Some("reconciling") => "reconciling",
        Some("serving_peer") => "serving_peer",
        _ => "in_use",
    }
}

fn loc(node: &str, state: &str, done: u64, total: u64, error: Option<&str>) -> Value {
    let mut l = json!({"node": node, "state": state, "bytes_done": done, "bytes_total": total});
    if let Some(e) = error {
        l["error"] = json!(e);
    }
    l
}

fn from_status(node: &str, m: &Value) -> Value {
    let state = m["state"]
        .as_str()
        .filter(|s| {
            matches!(
                *s,
                "pending" | "downloading" | "partial" | "ready" | "error"
            )
        })
        .unwrap_or("pending");
    let error = m["error"]
        .as_str()
        .filter(|e| !e.is_empty())
        .map(safe_error)
        .or((state == "error").then_some("transfer_failed"));
    let mut location = loc(
        node,
        state,
        m["bytes_done"].as_u64().unwrap_or_default(),
        m["bytes_total"].as_u64().unwrap_or_default(),
        error,
    );
    if state == "partial" && m["selection"] == "partial" && error.is_none() {
        location["selection_ready"] = json!(true);
    }
    location
}

fn rank(l: &Value) -> u8 {
    match l["state"].as_str() {
        Some("ready") => 4,
        Some("partial") => 3,
        Some("downloading") => 2,
        Some("pending") => 1,
        _ => 0,
    }
}

#[derive(Default)]
struct Acc {
    nodes: BTreeSet<String>,
    includes: Vec<Vec<String>>,
    external: bool,
    managed: bool,
    in_use: bool,
    removal: bool,
    locs: BTreeMap<String, Value>,
}

impl Acc {
    fn put(&mut self, l: Value) {
        let node = l["node"].as_str().unwrap_or_default().to_owned();
        if self.locs.get(&node).is_none_or(|old| rank(&l) > rank(old)) {
            self.locs.insert(node, l);
        }
    }
}

pub struct Observed<'a> {
    pub cluster: &'a Value,
    pub nodes: &'a [Value],
    pub models: &'a [Value],
    pub weights: &'a [Value],
    pub desired: &'a Value,
    pub loaders: &'a HashMap<String, Value>,
    pub root: Option<&'a Value>,
}

/// `model@revision` to repo, persisted in `INDEX_CONFIGMAP`.
pub type Index = BTreeMap<String, String>;

pub fn parse_index(cm: &Value) -> Index {
    cm["data"]["index.json"]
        .as_str()
        .and_then(|t| serde_json::from_str::<Index>(t).ok())
        .unwrap_or_default()
        .into_iter()
        .filter(|(k, r)| {
            valid_repo(r)
                && k.rsplit_once('@')
                    .is_some_and(|(_, rev)| valid_revision(rev))
        })
        .collect()
}

fn index_key(k: &Key) -> String {
    format!("{}@{}", k.0, k.1)
}

/// The `download_inventory` of a sync request, and the updated index when it changed.
pub fn inventory(o: &Observed, index: &Index) -> (Value, Option<Index>) {
    let pins = parse(o.desired).unwrap_or_default();
    let seed = seed_configured(o.cluster);
    let removing = removing_ids(&pins);
    let consumers = catalog::consumers(o.cluster, o.nodes, o.models, o.desired);
    let mut needed = weight_keys(o.weights, &removing);
    needed.extend(consumers.keys().cloned());
    let removals = removals(&pins, &needed);

    // Where each loader model name came from.
    let mut known: HashMap<Key, String> = index
        .iter()
        .filter_map(|(k, r)| {
            let (m, rev) = k.rsplit_once('@')?;
            Some(((m.to_owned(), rev.to_owned()), r.clone()))
        })
        .collect();
    let mut current: HashSet<Key> = HashSet::new();
    let mut accs: BTreeMap<(String, String), Acc> = BTreeMap::new();
    let joined: HashSet<&str> = o.nodes.iter().map(name).collect();
    for (key, repo) in &consumers {
        known.insert(key.clone(), repo.clone());
        current.insert(key.clone());
        accs.entry((repo.clone(), key.1.clone()))
            .or_default()
            .in_use = true;
    }
    // Hand-written objects per (repo, revision): only a lone one the portal can restate exactly
    // is reported. The rest are protected (never purged, never touched) and hidden: any row for
    // their revision would be importable without their filters.
    let mut manual: HashMap<Key, usize> = HashMap::new();
    for w in o.weights.iter().filter(|w| !mine(w, o.cluster)) {
        if let Some(k) = hf_key(w) {
            *manual.entry(k).or_default() += 1;
        }
    }
    let mut hidden: HashSet<Key> = HashSet::new();
    let mut hidden_models: HashSet<Key> = HashSet::new();
    for w in o.weights {
        let pin = label(w, LABEL_PIN);
        if pin.is_some_and(|id| removing.contains(id)) {
            continue;
        }
        let managed = mine(w, o.cluster);
        let loader_name = catalog::entry(&w["spec"], name(w)).map(|(k, _)| k);
        let Some(key) = hf_key(w) else {
            if !managed {
                hidden_models.extend(loader_name);
            }
            continue;
        };
        let (repo, revision) = &key;
        if !managed && (manual[&key] != 1 || !importable(w)) {
            hidden_models.extend(loader_name);
            hidden.insert(key);
            continue;
        }
        let loader_key = (model_name(repo), revision.clone());
        known.insert(loader_key.clone(), repo.clone());
        current.insert(loader_key);
        let acc = accs.entry(key.clone()).or_default();
        acc.nodes.extend(
            array(&w["spec"]["nodes"]["names"])
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned),
        );
        acc.includes.push(
            array(&w["spec"]["include"])
                .iter()
                .filter_map(|s| s.as_str().map(str::to_owned))
                .collect(),
        );
        if managed {
            acc.managed = true;
        } else {
            acc.external = true;
        }
    }
    for p in &pins.pins {
        let key = (model_name(&p.repo), p.revision.clone());
        known.insert(key.clone(), p.repo.clone());
        current.insert(key);
    }

    // Reported states. Loaders name models only; the index says which repo.
    let mut seen: HashSet<Key> = HashSet::new();
    let mut sources: Vec<(&str, &Value)> = o
        .loaders
        .iter()
        .filter(|(n, _)| joined.contains(n.as_str()))
        .map(|(n, s)| (n.as_str(), s))
        .collect();
    if let Some(r) = o.root.filter(|_| seed) {
        sources.push((SEED, r));
    }
    for (node, status) in &sources {
        // A disk snapshot can lag an active transfer. Only use it for unselected copies.
        for (m, held) in array(&status["models"])
            .iter()
            .map(|m| (m, false))
            .chain(array(&status["held"]).iter().map(|m| (m, true)))
        {
            let key = (
                m["model"].as_str().unwrap_or_default().to_owned(),
                m["revision"].as_str().unwrap_or_default().to_owned(),
            );
            let Some(repo) = known.get(&key) else {
                continue;
            };
            seen.insert(key.clone());
            let acc = accs.entry((repo.clone(), key.1)).or_default();
            if held {
                let bytes = m["bytes"].as_u64().unwrap_or_default();
                let state = match m["state"].as_str() {
                    Some("ready") | None => "ready",
                    Some("partial") => "partial",
                    _ => "pending",
                };
                acc.locs
                    .entry((*node).to_owned())
                    .or_insert_with(|| loc(node, state, bytes, bytes, None));
            } else {
                acc.put(from_status(node, m));
            }
        }
    }

    // Pinned targets that no loader reports yet.
    let down = |node: &str| -> &'static str {
        if node == SEED {
            "loader_unreachable"
        } else if !joined.contains(node) {
            "node_not_joined"
        } else {
            "loader_unreachable"
        }
    };
    for acc in accs.values_mut() {
        let mut targets: Vec<&str> = acc.nodes.iter().map(String::as_str).collect();
        if acc.managed && root_selects(o.cluster) {
            targets.push(SEED);
        }
        for node in targets {
            if acc.locs.contains_key(node) {
                continue;
            }
            let reachable = if node == SEED {
                o.root.is_some()
            } else {
                o.loaders.contains_key(node)
            };
            let error = (!reachable).then(|| down(node));
            acc.locs
                .insert(node.to_owned(), loc(node, "pending", 0, 0, error));
        }
    }

    // Removals: one answer per store, from the loader's acknowledgement.
    let stores: Vec<&str> = o
        .nodes
        .iter()
        .map(name)
        .chain(seed.then_some(SEED))
        .collect();
    for r in &removals {
        let acc = accs
            .entry((r.repo.clone(), r.revision.clone()))
            .or_default();
        acc.removal = true;
        for node in &stores {
            let status = if *node == SEED {
                o.root
            } else {
                o.loaders.get(*node)
            };
            let old = acc.locs.get(*node);
            let (done, total) = old.map_or((0, 0), |l| {
                (
                    l["bytes_done"].as_u64().unwrap_or_default(),
                    l["bytes_total"].as_u64().unwrap_or_default(),
                )
            });
            let (state, error) = if r.blocked {
                ("blocked", Some("in_use"))
            } else if let Some(a) = status.and_then(|s| {
                array(&s["removals"]).iter().find(|a| {
                    a["id"] == r.id && a["model"] == r.model && a["revision"] == r.revision
                })
            }) {
                match a["state"].as_str() {
                    Some("removed") => ("removed", None),
                    Some("blocked") => ("blocked", Some(block_reason(a["reason"].as_str()))),
                    Some("error") => ("error", Some("removal_failed")),
                    _ => ("pending", None),
                }
            } else if status.is_none() {
                ("pending", Some("loader_unreachable"))
            } else if status.is_some_and(|s| s["download_control"] != true) {
                ("pending", Some("loader_unsupported"))
            } else {
                ("pending", None)
            };
            let mut l = loc(node, state, done, total, error);
            l["removal_id"] = json!(r.id);
            acc.locs.insert((*node).to_owned(), l);
        }
    }

    accs.retain(|(repo, revision), _| {
        !hidden.contains(&(repo.clone(), revision.clone()))
            && !hidden_models.contains(&(model_name(repo), revision.clone()))
    });
    let mut entries: Vec<(bool, Value)> = vec![];
    for ((repo, revision), acc) in accs {
        let include = if acc.includes.iter().any(Vec::is_empty) {
            vec![]
        } else {
            acc.includes
                .iter()
                .flatten()
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        };
        // An entry whose filters cannot be stated exactly is left out: importing it would widen it.
        if include.len() > MAX_PATTERNS
            || include.iter().any(|p| p.len() > MAX_PATTERN_LEN)
            || (acc.locs.is_empty() && acc.nodes.is_empty() && !acc.external)
        {
            continue;
        }
        let mut locations: Vec<Value> = acc.locs.into_values().collect();
        locations.sort_by_key(|l| {
            (
                l["removal_id"].is_null(),
                l["node"].as_str().map(str::to_owned),
            )
        });
        locations.truncate(MAX_LOCATIONS);
        entries.push((
            acc.managed || acc.removal || acc.external,
            json!({
                "repo": repo, "revision": revision,
                "nodes": acc.nodes.into_iter().take(128).collect::<Vec<_>>(),
                "include": include, "external": acc.external, "in_use": acc.in_use,
                "locations": locations,
            }),
        ));
    }
    // Rows the portal acts on come first when the cap bites; the map order is stable.
    entries.sort_by_key(|(first, _)| !*first);
    entries.truncate(MAX_ENTRIES);

    let mut next: Index = current
        .iter()
        .chain(seen.iter())
        .filter_map(|k| Some((index_key(k), known.get(k)?.clone())))
        .collect();
    while next.len() > MAX_INDEX {
        next.pop_last();
    }
    let changed = (next != *index).then_some(next);
    (
        json!({
            "seed": seed,
            "entries": entries.into_iter().map(|(_, e)| e).collect::<Vec<_>>(),
            "applied_ids": applied_ids(o.cluster, o.weights, &pins),
        }),
        changed,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const REV: &str = "0123456789abcdef0123456789abcdef01234567";

    fn cluster() -> Value {
        json!({"metadata":{"uid":"c1"},"spec":{"modelStore":{"seed":{"claimName":"nas","mirror":"OnDemand"}}}})
    }

    fn desired(pins: Value) -> Value {
        json!({"deployments": [], "downloads": pins})
    }

    fn pin(id: &str, nodes: Value) -> Value {
        json!({"id": id, "repo": "org/model", "revision": REV, "nodes": nodes, "include": ["*.json"], "remove": false})
    }

    fn owned_by_cluster(mut w: Value) -> Value {
        w["metadata"]["ownerReferences"] = json!([{"controller": true, "uid": "c1"}]);
        w
    }

    #[test]
    fn pins_are_validated() {
        let bad = [
            json!({"id": "short", "repo": "org/m", "revision": REV}),
            json!({"id": "abcdefghijkl", "repo": "org", "revision": REV}),
            json!({"id": "abcdefghijkm", "repo": "org/m", "revision": "main"}),
            json!({"id": "abcdefghijkn", "repo": "org/m", "revision": REV, "include": ["../x"]}),
            json!({"id": "abcdefghijko", "repo": "org/m", "revision": REV, "nodes": ["Bad_Node"]}),
            json!({"id": "abcdefghijkp", "repo": "org/m", "revision": REV, "include": ["/abs"]}),
        ];
        let mut list = bad.to_vec();
        list.push(pin("abcdefghijkq", json!(["b", "a", "a"])));
        let pins = parse(&desired(json!(list))).unwrap();
        assert_eq!(pins.pins.len(), 1);
        assert_eq!(pins.pins[0].nodes, ["a", "b"]);
        // Entries with a usable id are remembered so their object is not deleted.
        assert_eq!(pins.invalid.len(), 5);
        assert_eq!(pins.notes.len(), 6);
        assert!(parse(&json!({"deployments": []})).is_none());
        assert!(parse(&desired(json!([]))).unwrap().pins.is_empty());
    }

    #[test]
    fn plan_creates_updates_and_only_deletes_its_own() {
        let cl = cluster();
        let want = render(
            &parse(&desired(json!([pin("abcdefghijkl", json!(["a"]))])))
                .unwrap()
                .pins[0],
        );
        let d = desired(json!([pin("abcdefghijkl", json!(["a"]))]));
        let p = plan(&cl, &[], &d);
        assert_eq!(p.apply, std::slice::from_ref(&want));
        // Identical object, defaults filled in: nothing to do.
        let mut live = owned_by_cluster(want.clone());
        live["spec"]["exclude"] = json!([]);
        live["spec"]["segmentSizes"] = json!([]);
        live["spec"]["name"] = json!("");
        assert!(plan(&cl, std::slice::from_ref(&live), &d).apply.is_empty());
        // Drifted spec is restored; a manual object and a foreign one are never touched.
        let mut drift = live.clone();
        drift["spec"]["nodes"]["names"] = json!(["b"]);
        assert_eq!(plan(&cl, &[drift], &d).apply.len(), 1);
        let manual = json!({"kind":"KindlingWeights","metadata":{"name":"qwen"},"spec":{}});
        let mut foreign = live.clone();
        foreign["metadata"]["ownerReferences"] = json!([{"controller": true, "uid": "other"}]);
        let p = plan(&cl, &[manual.clone(), foreign.clone()], &d);
        assert!(p.apply.is_empty() && p.delete.is_empty());
        assert_eq!(p.notes.len(), 1);
        // Dropped pin: only its object goes. A removal keeps no object either.
        let none = desired(json!([]));
        let p = plan(&cl, &[manual, live.clone()], &none);
        assert_eq!(p.delete, ["kindling-dl-abcdefghijkl"]);
        let mut rm = pin("abcdefghijkl", json!([]));
        rm["remove"] = json!(true);
        assert_eq!(
            plan(&cl, std::slice::from_ref(&live), &desired(json!([rm])))
                .delete
                .len(),
            1
        );
        // No downloads list at all: leave everything alone.
        let p = plan(&cl, &[live], &json!({"deployments": []}));
        assert!(p.apply.is_empty() && p.delete.is_empty());
    }

    #[test]
    fn applied_ids_need_an_identical_object() {
        let cl = cluster();
        let d = desired(json!([
            pin("abcdefghijkl", json!(["a"])),
            pin("abcdefghijkm", json!([]))
        ]));
        let pins = parse(&d).unwrap();
        let live = owned_by_cluster(render(&pins.pins[0]));
        assert_eq!(
            applied_ids(&cl, std::slice::from_ref(&live), &pins),
            ["abcdefghijkl"]
        );
        let mut other = live;
        other["spec"]["include"] = json!([]);
        assert!(applied_ids(&cl, &[other], &pins).is_empty());
    }

    fn observed<'a>(
        cl: &'a Value,
        weights: &'a [Value],
        d: &'a Value,
        loaders: &'a HashMap<String, Value>,
        nodes: &'a [Value],
        root: Option<&'a Value>,
    ) -> Observed<'a> {
        Observed {
            cluster: cl,
            nodes,
            models: &[],
            weights,
            desired: d,
            loaders,
            root,
        }
    }

    #[test]
    fn manual_pins_are_reported_with_filters_and_real_status() {
        let cl = cluster();
        let nodes = [
            json!({"metadata":{"name":"n1"}}),
            json!({"metadata":{"name":"n2"}}),
        ];
        let manual = json!({"kind":"KindlingWeights","metadata":{"name":"qwen"},"spec":{
            "source":{"huggingFace":{"repo":"org/model"}},"revision":REV,
            "include":["*.safetensors"],"nodes":{"names":["n1"]}}});
        let loaders: HashMap<_, _> = [
            (
                "n1".to_owned(),
                json!({"models":[{"model":"org--model","revision":REV,"state":"downloading",
                "bytes_done":5,"bytes_total":10,"error":"open /store/x: no space left"}],
                "held":[]}),
            ),
            (
                "n2".to_owned(),
                json!({"models":[], "held":[{"model":"org--model","revision":REV,"bytes":7}]}),
            ),
        ]
        .into();
        let d = desired(json!([]));
        let (inv, index) = inventory(
            &observed(&cl, &[manual], &d, &loaders, &nodes, None),
            &Index::new(),
        );
        let e = &inv["entries"][0];
        assert_eq!(e["external"], true);
        assert_eq!(e["nodes"], json!(["n1"]));
        assert_eq!(e["include"], json!(["*.safetensors"]));
        assert_eq!(e["locations"][0]["state"], "downloading");
        assert_eq!(e["locations"][0]["error"], "disk_full");
        // An unpinned copy is reported from the loader's held list.
        assert_eq!(
            e["locations"][1],
            json!({"node":"n2","state":"ready","bytes_done":7,"bytes_total":7})
        );
        assert_eq!(inv["seed"], true);
        assert!(index.unwrap().contains_key(&format!("org--model@{REV}")));
    }

    #[test]
    fn a_models_status_outranks_a_held_snapshot_of_the_same_revision() {
        let cl = cluster();
        let nodes = [
            json!({"metadata":{"name":"n1"}}),
            json!({"metadata":{"name":"n2"}}),
            json!({"metadata":{"name":"n3"}}),
            json!({"metadata":{"name":"n4"}}),
        ];
        let manual = json!({"kind":"KindlingWeights","metadata":{"name":"qwen"},"spec":{
            "source":{"huggingFace":{"repo":"org/model"}},"revision":REV,
            "nodes":{"names":["n1","n2","n3","n4"]}}});
        let loaders: HashMap<_, _> = [
            (
                "n1".to_owned(),
                json!({"models":[{"model":"org--model","revision":REV,"state":"downloading",
                "bytes_done":5,"bytes_total":10}],
                "held":[{"model":"org--model","revision":REV,"state":"partial","bytes":7}]}),
            ),
            (
                "n2".to_owned(),
                json!({"models":[{"model":"org--model","revision":REV,"state":"error",
                "bytes_done":2,"bytes_total":10,"error":"connection timed out"}],
                "held":[{"model":"org--model","revision":REV,"state":"partial","bytes":2}]}),
            ),
            (
                "n3".to_owned(),
                json!({"models":[],
                "held":[{"model":"org--model","revision":REV,"state":"partial","bytes":3}]}),
            ),
            (
                "n4".to_owned(),
                json!({"models":[{"model":"org--model","revision":REV,"state":"partial",
                "selection":"partial","bytes_done":3,"bytes_total":3}]}),
            ),
        ]
        .into();
        let d = desired(json!([]));
        let (inv, _) = inventory(
            &observed(&cl, &[manual], &d, &loaders, &nodes, None),
            &Index::new(),
        );
        let l = &inv["entries"][0]["locations"];
        assert_eq!(
            l[0],
            json!({"node":"n1","state":"downloading","bytes_done":5,"bytes_total":10})
        );
        assert_eq!(l[1]["state"], "error");
        assert_eq!(l[1]["error"], "origin_unreachable");
        assert_eq!(l[3]["selection_ready"], true);
        // A held copy no status names is still reported.
        assert_eq!(
            l[2],
            json!({"node":"n3","state":"partial","bytes_done":3,"bytes_total":3})
        );
    }

    #[test]
    fn held_copy_outlives_its_object_through_the_index() {
        let cl = cluster();
        let nodes = [json!({"metadata":{"name":"n1"}})];
        let loaders: HashMap<_, _> = [(
            "n1".to_owned(),
            json!({"models":[], "held":[{"model":"org--model","revision":REV,"bytes":9}]}),
        )]
        .into();
        let d = desired(json!([]));
        let mut index = Index::new();
        index.insert(format!("org--model@{REV}"), "org/model".into());
        let (inv, next) = inventory(&observed(&cl, &[], &d, &loaders, &nodes, None), &index);
        assert_eq!(inv["entries"][0]["repo"], "org/model");
        assert_eq!(inv["entries"][0]["external"], false);
        assert!(next.is_none());
        // Once the loader no longer holds it, the index forgets it.
        let empty: HashMap<String, Value> = [("n1".to_owned(), json!({"models":[]}))].into();
        let (inv, next) = inventory(&observed(&cl, &[], &d, &empty, &nodes, None), &index);
        assert!(inv["entries"].as_array().unwrap().is_empty());
        assert!(next.unwrap().is_empty());
    }

    #[test]
    fn removal_waits_for_every_store_and_never_purges_a_manual_pin() {
        let cl = cluster();
        let nodes = [
            json!({"metadata":{"name":"n1"}}),
            json!({"metadata":{"name":"n2"}}),
        ];
        let mut rm = pin("abcdefghijkl", json!([]));
        rm["remove"] = json!(true);
        let d = desired(json!([rm]));
        let ack = |state: &str| {
            json!({"download_control": true, "models": [],
            "removals":[{"id":"abcdefghijkl","model":"org--model","revision":REV,"state":state}]})
        };
        let loaders: HashMap<_, _> = [
            ("n1".to_owned(), ack("removed")),
            ("n2".to_owned(), json!({"models": []})),
        ]
        .into();
        let root = ack("removed");
        let (inv, _) = inventory(
            &observed(&cl, &[], &d, &loaders, &nodes, Some(&root)),
            &Index::new(),
        );
        let states: Vec<_> = inv["entries"][0]["locations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| {
                (
                    l["node"].as_str().unwrap(),
                    l["state"].as_str().unwrap(),
                    l["removal_id"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            states,
            [
                ("@seed", "removed", "abcdefghijkl"),
                ("n1", "removed", "abcdefghijkl"),
                ("n2", "pending", "abcdefghijkl")
            ]
        );
        assert_eq!(
            inv["entries"][0]["locations"][2]["error"],
            "loader_unsupported"
        );
        assert_eq!(inv["applied_ids"], json!(["abcdefghijkl"]));
        // The same revision pinned by hand: blocked everywhere, nothing is sent to a loader.
        let manual = json!({"kind":"KindlingWeights","metadata":{"name":"org--model"},"spec":{
            "source":{"huggingFace":{"repo":"org/model"}},"revision":REV,"nodes":{"names":["n1"]}}});
        let (inv, _) = inventory(
            &observed(
                &cl,
                std::slice::from_ref(&manual),
                &d,
                &loaders,
                &nodes,
                Some(&root),
            ),
            &Index::new(),
        );
        assert!(
            inv["entries"][0]["locations"]
                .as_array()
                .unwrap()
                .iter()
                .all(|l| l["state"] == "blocked")
        );
        let needed = weight_keys(&[manual], &HashSet::new());
        let r = removals(&parse(&d).unwrap(), &needed);
        assert!(r[0].blocked);

        // Loader-supplied blocked reasons are forwarded within the fixed vocabulary;
        // missing or unknown reasons fall back to `in_use`.
        let blocked_ack = |reason: Option<&str>| {
            let mut item =
                json!({"id":"abcdefghijkl","model":"org--model","revision":REV,"state":"blocked"});
            if let Some(r) = reason {
                item["reason"] = json!(r);
            }
            json!({"download_control": true, "models": [], "removals": [item]})
        };
        let loaders: HashMap<_, _> = [
            ("n1".to_owned(), blocked_ack(Some("dedup_copy"))),
            ("n2".to_owned(), blocked_ack(Some("unknown_reason"))),
        ]
        .into();
        let root = blocked_ack(None);
        let (inv, _) = inventory(
            &observed(&cl, &[], &d, &loaders, &nodes, Some(&root)),
            &Index::new(),
        );
        let errs: Vec<_> = inv["entries"][0]["locations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| (l["node"].as_str().unwrap(), l["error"].as_str().unwrap()))
            .collect();
        assert_eq!(
            errs,
            [("@seed", "in_use"), ("n1", "dedup_copy"), ("n2", "in_use"),]
        );
    }

    #[test]
    fn nas_only_pin_reports_the_seed() {
        let cl = cluster();
        let d = desired(json!([pin("abcdefghijkl", json!([]))]));
        let pins = parse(&d).unwrap();
        let live = owned_by_cluster(render(&pins.pins[0]));
        let root = json!({"download_control": true, "models":[{"model":"org--model","revision":REV,
            "state":"ready","bytes_done":3,"bytes_total":3}]});
        let loaders = HashMap::new();
        let (inv, _) = inventory(
            &observed(
                &cl,
                std::slice::from_ref(&live),
                &d,
                &loaders,
                &[],
                Some(&root),
            ),
            &Index::new(),
        );
        let e = &inv["entries"][0];
        assert_eq!(e["nodes"], json!([]));
        assert_eq!(e["external"], false);
        assert_eq!(e["locations"][0]["node"], "@seed");
        assert_eq!(e["locations"][0]["state"], "ready");
        assert_eq!(inv["applied_ids"], json!(["abcdefghijkl"]));
        // Root not answering: pending with a reason, never absent.
        let (inv, _) = inventory(
            &observed(&cl, &[live], &d, &loaders, &[], None),
            &Index::new(),
        );
        assert_eq!(
            inv["entries"][0]["locations"][0]["error"],
            "loader_unreachable"
        );
    }

    fn manual_obj(name: &str, extra: Value) -> Value {
        let mut w = json!({"kind":"KindlingWeights","metadata":{"name":name},"spec":{
            "source":{"huggingFace":{"repo":"org/model"}},"revision":REV,
            "include":["*.json"],"nodes":{"names":["n1"]}}});
        for (k, v) in extra.as_object().unwrap() {
            w["spec"][k] = v.clone();
        }
        w
    }

    #[test]
    fn a_pin_coexists_with_an_identical_manual_object() {
        let cl = cluster();
        let manual = manual_obj("qwen", json!({}));
        let d = desired(json!([pin("abcdefghijkl", json!(["n1"]))]));
        // Valid next to the manual object: applied, no note, manual untouched.
        let p = plan(&cl, std::slice::from_ref(&manual), &d);
        assert_eq!((p.apply.len(), p.delete.len(), p.notes.len()), (1, 0, 0));
        // Same loader model and source: the catalog sees one entry, not a conflict.
        let (k1, e1) = catalog::entry(&manual["spec"], "qwen").unwrap();
        let (k2, e2) = catalog::entry(&p.apply[0]["spec"], "kindling-dl-abcdefghijkl").unwrap();
        assert_eq!((&k1, &e1["source"]), (&k2, &e2["source"]));
        assert_eq!(k1.0, model_name("org/model"));
        // One merged row: external stays true, the pin's object is the managed one.
        let live = owned_by_cluster(p.apply[0].clone());
        let nodes = [json!({"metadata":{"name":"n1"}})];
        let (inv, _) = inventory(
            &observed(&cl, &[manual, live], &d, &HashMap::new(), &nodes, None),
            &Index::new(),
        );
        assert_eq!(inv["entries"].as_array().unwrap().len(), 1);
        assert_eq!(inv["entries"][0]["external"], true);
        assert_eq!(inv["applied_ids"], json!(["abcdefghijkl"]));
    }

    #[test]
    fn objects_that_a_pin_cannot_restate_are_never_offered() {
        let cl = cluster();
        let nodes = [json!({"metadata":{"name":"n1"}})];
        let d = desired(json!([]));
        let cases = [
            manual_obj("a", json!({"exclude": ["*.bin"]})),
            manual_obj("b", json!({"name": "custom"})),
            manual_obj("c", json!({"segmentSizes": [{"path": "x", "size": 4096}]})),
            manual_obj(
                "d",
                json!({"nodes": {"selector": {"matchLabels": {"x": "y"}}}}),
            ),
            manual_obj("e", json!({"include": ["../x"]})),
            manual_obj("f", json!({"revision": "main"})),
        ];
        for w in cases {
            let (inv, _) = inventory(
                &observed(&cl, &[w], &d, &HashMap::new(), &nodes, None),
                &Index::new(),
            );
            assert!(inv["entries"].as_array().unwrap().is_empty(), "{inv}");
        }
        // A conflicted object, and two objects for one revision, are skipped too.
        let mut conflicted = manual_obj("g", json!({}));
        conflicted["status"] = json!({"conditions":[{"type":"Conflict","status":"True"}]});
        let two = [
            manual_obj("h", json!({})),
            manual_obj("i", json!({"include": []})),
        ];
        for set in [vec![conflicted], two.to_vec()] {
            let (inv, _) = inventory(
                &observed(&cl, &set, &d, &HashMap::new(), &nodes, None),
                &Index::new(),
            );
            assert!(inv["entries"].as_array().unwrap().is_empty());
        }
        // They shield the revision from a purge, and no row for it is reported at all, whatever
        // else names it (a pin, a loader's status or held list, a removal): a row could be
        // imported without the object's filters.
        let narrow = manual_obj("a", json!({"exclude": ["*.bin"]}));
        let mut rm = pin("abcdefghijkl", json!([]));
        rm["remove"] = json!(true);
        let removal = desired(json!([rm]));
        let keys = weight_keys(std::slice::from_ref(&narrow), &HashSet::new());
        assert!(removals(&parse(&removal).unwrap(), &keys)[0].blocked);
        let pinned = desired(json!([pin("abcdefghijkm", json!(["n1"]))]));
        let live = owned_by_cluster(render(&parse(&pinned).unwrap().pins[0]));
        let loaders: HashMap<_, _> = [(
            "n1".to_owned(),
            json!({"models":[{"model":"org--model","revision":REV,"state":"ready"}],
                "held":[{"model":"org--model","revision":REV,"bytes":1}]}),
        )]
        .into();
        for (d, objects) in [
            (&pinned, vec![narrow.clone(), live]),
            (&removal, vec![narrow.clone()]),
        ] {
            let (inv, _) = inventory(
                &observed(&cl, &objects, d, &loaders, &nodes, None),
                &Index::new(),
            );
            assert!(inv["entries"].as_array().unwrap().is_empty(), "{inv}");
        }
        // The same holds for an object under another name or source that maps to the revision.
        let http = json!({"kind":"KindlingWeights","metadata":{"name":"org--model"},"spec":{
            "source":{"http":{"url":"https://example.com/w"}},"revision":REV}});
        let (inv, _) = inventory(
            &observed(
                &cl,
                &[http, manual_obj("x", json!({"include": []}))],
                &pinned,
                &loaders,
                &nodes,
                None,
            ),
            &Index::new(),
        );
        assert!(inv["entries"].as_array().unwrap().is_empty(), "{inv}");
    }

    #[test]
    fn purges_need_control_freshness_and_no_block() {
        let ack = |blocked| Removal {
            id: "abcdefghijkl".into(),
            repo: "org/model".into(),
            model: "org--model".into(),
            revision: REV.into(),
            blocked,
        };
        let new = json!({"download_control": true});
        let old = json!({"models": []});
        assert_eq!(purges(&[ack(false)], Some(&new), true).len(), 1);
        // Stale desired state (a restart, an outage), an old loader, no answer, a blocked pin.
        assert!(purges(&[ack(false)], Some(&new), false).is_empty());
        assert!(purges(&[ack(false)], Some(&old), true).is_empty());
        assert!(purges(&[ack(false)], None, true).is_empty());
        assert!(purges(&[ack(true)], Some(&new), true).is_empty());
    }

    #[test]
    fn a_conflicted_pin_is_not_applied() {
        let cl = cluster();
        let d = desired(json!([pin("abcdefghijkl", json!(["n1"]))]));
        let pins = parse(&d).unwrap();
        let mut live = owned_by_cluster(render(&pins.pins[0]));
        live["status"] = json!({"conditions":[{"type":"Conflict","status":"True"}]});
        assert!(applied_ids(&cl, &[live], &pins).is_empty());
    }

    #[test]
    fn loader_errors_are_reduced_to_safe_words() {
        for (raw, safe) in [
            ("GET https://hf.co/x?token=abc: 401", "origin_denied"),
            ("open /var/lib/x: no space left on device", "disk_full"),
            ("dial tcp 10.0.0.1: connect: refused", "origin_unreachable"),
            ("weird /secret/path", "transfer_failed"),
        ] {
            assert_eq!(safe_error(raw), safe);
        }
    }
}
