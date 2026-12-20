use crate::downloads::{self, LABEL_PIN};
use crate::infra::{CATALOG_CONFIGMAP, SELECTION_CONFIGMAP};
use crate::{Context, array, condition, models, name, nodes::matches};
use anyhow::Result;
use kindling_api::resolve_weights;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub type Key = (String, String);

pub const P2P_DISABLED_MSG: &str = "weights are only available via peer-to-peer, but peer-to-peer downloads are disabled on this cluster";

pub fn p2p_enabled(cluster: &Value) -> bool {
    cluster
        .pointer("/spec/modelStore/p2p/enabled")
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

fn is_p2p_only_source(source: &Value) -> bool {
    source["magnet"].as_str().is_some_and(|m| !m.is_empty())
        && source["repo"].as_str().is_none_or(str::is_empty)
        && source["url"].as_str().is_none_or(str::is_empty)
}

pub fn entry(s: &Value, id: &str) -> Option<(Key, Value)> {
    let revision = s["revision"].as_str()?;
    let src = &s["source"];
    let repo = if src["huggingFace"].is_null() {
        None
    } else {
        Some(
            src["huggingFace"]["repo"]
                .as_str()
                .filter(|r| !r.is_empty())?,
        )
    };
    let url = if src["http"].is_null() {
        None
    } else {
        Some(src["http"]["url"].as_str().filter(|u| !u.is_empty())?)
    };
    let magnet = if src["p2p"].is_null() {
        None
    } else {
        let m = src["p2p"]["magnet"].as_str().filter(|m| !m.is_empty())?;
        kindling_api::validate_magnet(m).ok()?;
        Some(m)
    };
    let (default, source) = match (repo, url, magnet) {
        (Some(r), None, None) => (r.replace('/', "--"), json!({"type":"huggingface","repo":r})),
        (Some(r), None, Some(m)) => (
            r.replace('/', "--"),
            json!({"type":"huggingface","repo":r,"magnet":m}),
        ),
        (None, None, Some(m)) => (id.into(), json!({"type":"p2p","magnet":m})),
        (None, Some(u), None) => (id.into(), json!({"type":"http","url":u})),
        _ => return None,
    };
    let n = s["name"]
        .as_str()
        .filter(|n| !n.is_empty())
        .unwrap_or(&default);
    if n.contains('/')
        || [n, revision]
            .iter()
            .any(|v| v.contains(['\\', '\0']) || v.split('/').any(|p| matches!(p, "" | "." | "..")))
    {
        return None;
    }
    let sizes = array(&s["segmentSizes"]);
    if sizes.iter().any(|r| {
        !r["size"]
            .as_u64()
            .is_some_and(|v| (4096..=67108864).contains(&v) && v % 4096 == 0)
    }) {
        return None;
    }
    Some((
        (n.into(), revision.into()),
        json!({"name":n,"revision":revision,"source":source,"segment_sizes":sizes}),
    ))
}

fn resolve_weights_entry(
    spec: &Value,
    id: &str,
    cluster: &Value,
) -> Result<(Key, Value), &'static str> {
    let Some((key, record)) = entry(spec, id) else {
        return Err("");
    };
    if is_p2p_only_source(&record["source"]) && !p2p_enabled(cluster) {
        return Err(P2P_DISABLED_MSG);
    }
    Ok((key, record))
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RecipePin {
    HuggingFace {
        repo: String,
        revision: String,
        magnet: Option<String>,
    },
    P2p {
        name: Option<String>,
        revision: String,
        magnet: String,
    },
}

fn valid_recipe_magnet(magnet: Option<&str>) -> Option<String> {
    magnet
        .map(str::trim)
        .filter(|m| kindling_api::validate_magnet(m).is_ok())
        .map(str::to_owned)
}

fn is_valid_catalog_name(n: &str) -> bool {
    !n.is_empty() && !n.contains(['/', '\\', '\0']) && !matches!(n, "." | "..")
}

fn p2p_revision(explicit: Option<&str>, magnet: &str) -> Option<String> {
    explicit
        .map(str::trim)
        .filter(|r| !r.is_empty())
        .map(str::to_owned)
        .or_else(|| kindling_api::magnet_primary_hash(magnet))
}

fn merge_pin(pins: &mut Vec<RecipePin>, pin: RecipePin) {
    match pin {
        RecipePin::HuggingFace {
            repo,
            revision,
            magnet,
        } => {
            if let Some(RecipePin::HuggingFace {
                magnet: existing, ..
            }) = pins.iter_mut().find(|p| {
                matches!(
                    p,
                    RecipePin::HuggingFace { repo: r, revision: v, .. }
                        if *r == repo && *v == revision
                )
            }) {
                if existing.is_none() && magnet.is_some() {
                    *existing = magnet;
                }
            } else {
                pins.push(RecipePin::HuggingFace {
                    repo,
                    revision,
                    magnet,
                });
            }
        }
        p2p @ RecipePin::P2p { .. } => {
            if !pins.contains(&p2p) {
                pins.push(p2p);
            }
        }
    }
}

fn pins_for_profile(recipe: &toml::Table, profile: Option<&str>, id: &str) -> Vec<RecipePin> {
    let resolved = resolve_weights(recipe, profile);
    let recipe_name = recipe
        .get("name")
        .and_then(|v| v.as_str())
        .filter(|s| is_valid_catalog_name(s));
    let mut pins = Vec::new();

    let primary_magnet = valid_recipe_magnet(resolved.magnet);
    if let Some(hf) = resolved.hf
        && let Some((repo, rev)) = kindling_core::recipe::parse_pinned_hf_parts(hf)
    {
        // HF-paired magnet always retains the pinned HF commit, never `[weights].revision`.
        merge_pin(
            &mut pins,
            RecipePin::HuggingFace {
                repo: repo.to_string(),
                revision: rev.to_string(),
                magnet: primary_magnet,
            },
        );
    } else if let Some(magnet) = primary_magnet
        && let Some(revision) = p2p_revision(resolved.revision, &magnet)
    {
        merge_pin(
            &mut pins,
            RecipePin::P2p {
                name: recipe_name.map(str::to_owned),
                revision,
                magnet,
            },
        );
    }

    let mut extra_keys: BTreeSet<&str> = BTreeSet::new();
    extra_keys.extend(resolved.extra.keys().copied());
    extra_keys.extend(resolved.extra_magnets.keys().copied());
    for k in extra_keys {
        let extra_hf = resolved.extra.get(k).copied();
        let extra_magnet = valid_recipe_magnet(resolved.extra_magnets.get(k).copied());
        if let Some(spec) = extra_hf
            && let Some((repo, rev)) = kindling_core::recipe::parse_pinned_hf_parts(spec)
        {
            merge_pin(
                &mut pins,
                RecipePin::HuggingFace {
                    repo: repo.to_string(),
                    revision: rev.to_string(),
                    magnet: extra_magnet,
                },
            );
        } else if let Some(magnet) = extra_magnet
            && let Some(revision) = p2p_revision(resolved.revision, &magnet)
        {
            let base = recipe_name.or_else(|| (!id.is_empty()).then_some(id));
            let extra_name = match base {
                Some(b) => format!("{b}-{k}"),
                None => k.to_string(),
            };
            merge_pin(
                &mut pins,
                RecipePin::P2p {
                    name: Some(extra_name),
                    revision,
                    magnet,
                },
            );
        }
    }
    pins
}

/// Weights a recipe needs. An explicit `profile` narrows to the pins the recipe resolves to for
/// that profile: its primary `hf` / `magnet` and `extra` / `extra_magnets` overlaid per key by
/// the profile. Without one, any profile may be picked at start, so the base and every profile's
/// resolved pins are merged (with any fallback `all` HF pins preserved).
fn needed_pins_of(
    toml: &str,
    profile: Option<&str>,
    id: &str,
    all: Vec<(String, String)>,
) -> Vec<RecipePin> {
    let recipe = toml.parse::<toml::Table>().ok();
    if let Some(profile) = profile.filter(|p| !p.is_empty()) {
        let Some(recipe) = recipe else {
            return all
                .into_iter()
                .map(|(repo, revision)| RecipePin::HuggingFace {
                    repo,
                    revision,
                    magnet: None,
                })
                .collect();
        };
        return pins_for_profile(&recipe, Some(profile), id);
    }
    let mut pins: Vec<RecipePin> = Vec::new();
    if let Some(recipe) = recipe {
        let mut profiles: Vec<Option<&str>> = vec![None];
        if let Some(table) = recipe.get("profile").and_then(|p| p.as_table()) {
            profiles.extend(table.keys().map(|k| Some(k.as_str())));
        }
        for p in profiles {
            for pin in pins_for_profile(&recipe, p, id) {
                merge_pin(&mut pins, pin);
            }
        }
    }
    for (repo, revision) in all {
        merge_pin(
            &mut pins,
            RecipePin::HuggingFace {
                repo,
                revision,
                magnet: None,
            },
        );
    }
    pins
}

fn pin_entry(pin: RecipePin, id: &str) -> Option<(Key, Value)> {
    match pin {
        RecipePin::HuggingFace {
            repo,
            revision,
            magnet,
        } => {
            let mut source = json!({"huggingFace": {"repo": repo}});
            if let Some(magnet) = magnet {
                source["p2p"] = json!({"magnet": magnet});
            }
            entry(&json!({"source": source, "revision": revision}), id)
        }
        RecipePin::P2p {
            name: hint,
            revision,
            magnet,
        } => {
            let mut spec = json!({
                "source": {"p2p": {"magnet": magnet}},
                "revision": revision,
            });
            if let Some(n) = hint.filter(|s| !s.is_empty()) {
                spec["name"] = json!(n);
            }
            entry(&spec, id)
        }
    }
}

const TTS_TOKENIZER: &str = "Qwen/Qwen3-TTS-Tokenizer-12Hz";

fn dependency_error_of(toml: &str, profile: Option<&str>) -> Option<String> {
    let recipe = toml.parse::<toml::Table>().ok()?;
    let profile = profile.filter(|p| !p.is_empty());
    let mut sets = vec![(profile, "[weights]".to_string())];
    if profile.is_none() {
        sets.extend(
            recipe
                .get("profile")
                .and_then(|p| p.as_table())
                .into_iter()
                .flatten()
                .map(|(p, _)| (Some(p.as_str()), format!("[profile.{p}.weights]"))),
        );
    }
    sets.into_iter().find_map(|(p, label)| {
        let resolved = resolve_weights(&recipe, p);
        let (hf, extra) = (resolved.hf, resolved.extra);
        // A live recipe carries its speech model as `extra.tts`.
        [hf, extra.get("tts").copied()]
            .into_iter()
            .flatten()
            .find_map(|spec| {
                let repo = kindling_core::recipe::parse_pinned_hf_parts(spec)?.0;
                let lower = repo.rsplit('/').next()?.to_ascii_lowercase();
                if !lower.contains("qwen3-tts") || lower.contains("tokenizer") {
                    return None;
                }
                let codec = extra
                    .get("codec_path")
                    .and_then(|s| kindling_core::recipe::parse_pinned_hf_parts(s));
                let codec_p2p =
                    valid_recipe_magnet(resolved.extra_magnets.get("codec_path").copied())
                        .is_some();
                match codec {
                    Some((r, _)) if r == TTS_TOKENIZER => None,
                    Some((r, _)) => Some(format!(
                        "{label} `extra.codec_path` is `{r}`; Qwen3-TTS needs `{TTS_TOKENIZER}@<commit>`"
                    )),
                    None if codec_p2p => None,
                    None => Some(format!(
                        "{label} serves a Qwen3-TTS model, which needs `extra.codec_path = \"{TTS_TOKENIZER}@<commit>\"`"
                    )),
                }
            })
    })
}

/// Weights a recipe needs besides its own `hf` that `validate_recipe` cannot know about:
/// a Qwen3-TTS model decodes audio with the Qwen3-TTS tokenizer, which the recipe must pin as
/// `[weights.extra] codec_path` (in `[weights]` or the `[profile.<name>.weights]` that is used).
/// A profile named by `spec.profile` is checked alone; otherwise the base and every profile are,
/// since any of them may be picked at start. Other models are not affected.
pub fn dependency_error(model: &Value) -> Option<String> {
    let base = crate::model_pod::variant_of(model, None);
    if let Some(err) = dependency_error_of(base.toml(), base.profile) {
        return Some(err);
    }
    for var in array(&model["spec"]["variants"]) {
        let rep = json!({"variant": var["name"]});
        let v = crate::model_pod::variant_of(model, Some(&rep));
        if let Some(err) = dependency_error_of(v.toml(), v.profile) {
            return Some(err);
        }
    }
    None
}

fn variant_entries(
    model: &Value,
    replica: Option<&Value>,
    all: Option<Vec<(String, String)>>,
) -> Vec<(Key, Value)> {
    let v = crate::model_pod::variant_of(model, replica);
    let all = all.unwrap_or_else(|| {
        kindling_core::recipe::validate_recipe(v.toml())
            .ok()
            .map(|r| r.pinned_repos)
            .unwrap_or_default()
    });
    needed_pins_of(v.toml(), v.profile, name(model), all)
        .into_iter()
        .filter_map(|pin| pin_entry(pin, name(model)))
        .collect()
}

fn model_entries(model: &Value, all: Vec<(String, String)>) -> Vec<(Key, Value)> {
    let variants = array(&model["spec"]["variants"]);
    if variants.is_empty() {
        return variant_entries(model, None, Some(all));
    }
    let mut out: Vec<(Key, Value)> = Vec::new();
    for var in variants {
        let rep = json!({"variant": var["name"]});
        for item in variant_entries(model, Some(&rep), None) {
            if !out.iter().any(|(k, _)| *k == item.0) {
                out.push(item);
            }
        }
    }
    out
}

/// One weights repo revision a model needs in the loader catalog.
pub struct Pin {
    pub repo: String,
    pub revision: String,
    /// What `status.catalog.pins` of a node holds once its loader lists the entry.
    pub hash: String,
}

fn pins_from_entries(entries: Vec<(Key, Value)>) -> Vec<Pin> {
    entries
        .into_iter()
        .map(|(_, e)| {
            let repo = e["source"]["repo"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| e["name"].as_str())
                .unwrap_or_default()
                .to_owned();
            Pin {
                repo,
                revision: e["revision"].as_str().unwrap_or_default().to_owned(),
                hash: kindling_api::catalog_source_pin_hash(
                    e["name"].as_str().unwrap_or_default(),
                    e["revision"].as_str().unwrap_or_default(),
                    e["source"]["repo"].as_str(),
                    e["source"]["url"].as_str(),
                    e["source"]["magnet"].as_str(),
                ),
            }
        })
        .collect()
}

/// The pins `model` needs (see `needed_pins_of`), with the hash of the entry written to the catalog.
pub fn pins(model: &Value, all: Vec<(String, String)>) -> Vec<Pin> {
    pins_from_entries(model_entries(model, all))
}

/// The pins needed by one replica's effective variant (falls back to top-level spec).
pub fn variant_pins(model: &Value, replica: Option<&Value>) -> Vec<Pin> {
    pins_from_entries(variant_entries(model, replica, None))
}

/// Weights that recipes and portal `prewarm` items need, with the repo each comes from: what
/// protects a revision from a download removal. Weights objects are not included.
pub fn consumers(
    cluster: &Value,
    nodes: &[Value],
    models: &[Value],
    desired: &Value,
) -> HashMap<Key, String> {
    let mut out = HashMap::new();
    let repo = |e: &Value| e["source"]["repo"].as_str().map(str::to_owned);
    for m in models {
        if let Ok(recipe) = models::validate(m, cluster, nodes, desired) {
            for (k, e) in model_entries(m, recipe.pinned_repos) {
                out.extend(repo(&e).map(|r| (k, r)));
            }
        }
    }
    for p in array(&desired["prewarm"]) {
        let variants = array(&p["variants"]);
        if variants.is_empty() {
            for (k, e) in prewarm_entries(p).into_iter().flatten() {
                out.extend(repo(&e).map(|r| (k, r)));
            }
        } else {
            for node_name in array(&p["nodes"]).iter().filter_map(Value::as_str) {
                for (k, e) in prewarm_entries_for_node(cluster, nodes, variants, p, node_name)
                    .into_iter()
                    .flatten()
                {
                    out.extend(repo(&e).map(|r| (k, r)));
                }
            }
        }
    }
    out
}

fn prewarm_recipe_entries(
    id: &str,
    toml: &str,
    profile: Option<&str>,
) -> Option<Vec<(Key, Value)>> {
    let all = kindling_core::recipe::validate_recipe(toml)
        .ok()?
        .pinned_repos;
    let profile = profile.filter(|s| !s.is_empty());
    if let Some(profile) = profile {
        toml.parse::<toml::Table>()
            .ok()?
            .get("profile")?
            .get(profile)?;
    }
    if dependency_error_of(toml, profile).is_some() {
        return None;
    }
    Some(
        needed_pins_of(toml, profile, id, all)
            .into_iter()
            .filter_map(|pin| pin_entry(pin, id))
            .collect(),
    )
}

/// Catalog entries of one portal `prewarm` item, or `None` when its recipe is not one the
/// operator would run: invalid, an undefined profile, or a missing Qwen3-TTS codec pin.
fn prewarm_entries(p: &Value) -> Option<Vec<(Key, Value)>> {
    let (id, toml) = (p["deployment_id"].as_str()?, p["recipe_toml"].as_str()?);
    prewarm_recipe_entries(id, toml, p["profile"].as_str())
}

fn prewarm_entries_for_node(
    cluster: &Value,
    nodes: &[Value],
    variants: &[Value],
    p: &Value,
    node_name: &str,
) -> Option<Vec<(Key, Value)>> {
    let id = p["deployment_id"].as_str()?;
    let node = nodes.iter().find(|n| name(n) == node_name)?;
    let v = variants.iter().find(|v| {
        crate::placement::variant_matches_node(
            cluster,
            node,
            &v["match"],
            v["min_tesserax"].as_str(),
        )
    })?;
    prewarm_recipe_entries(id, v["recipe_toml"].as_str()?, v["profile"].as_str())
}

fn add_prewarm_entries(
    node: &str,
    entries: Vec<(Key, Value)>,
    allow_p2p: bool,
    sources: &mut BTreeMap<Key, Value>,
    selections: &mut BTreeMap<&str, Vec<Value>>,
) {
    for (key, e) in entries {
        if !allow_p2p && is_p2p_only_source(&e["source"]) {
            continue;
        }
        if sources
            .get(&key)
            .is_some_and(|s| s["source"] != e["source"])
        {
            continue;
        }
        let list = selections.get_mut::<str>(node).expect("filtered above");
        if !list
            .iter()
            .any(|s| s["model"] == key.0 && s["revision"] == key.1)
        {
            list.push(json!({"model":key.0,"revision":key.1,"include":[],"exclude":[]}));
            sources.entry(key).or_insert(e);
        }
    }
}

/// Portal `prewarm`: whole selections of the pins each recipe needs, on the joined nodes it names
/// only. Nothing is started; an explicit `KindlingWeights` selection of the same revision on a
/// node, or a source that disagrees with the catalog so far, is left as it is. A pin leaves the
/// selection once no item names it, which makes it evictable like any other cached weights.
fn prewarm(
    cluster: &Value,
    nodes: &[Value],
    desired: &Value,
    sources: &mut BTreeMap<Key, Value>,
    selections: &mut BTreeMap<&str, Vec<Value>>,
) {
    let allow_p2p = p2p_enabled(cluster);
    for p in array(&desired["prewarm"]) {
        let mut target_nodes: Vec<&str> = array(&p["nodes"])
            .iter()
            .filter_map(Value::as_str)
            .filter(|n| selections.contains_key::<str>(n))
            .collect();
        target_nodes.sort_unstable();
        target_nodes.dedup();
        if target_nodes.is_empty() {
            continue;
        }
        let variants = array(&p["variants"]);
        if variants.is_empty() {
            let Some(entries) = prewarm_entries(p) else {
                continue;
            };
            for node in target_nodes {
                add_prewarm_entries(node, entries.clone(), allow_p2p, sources, selections);
            }
        } else {
            for node in target_nodes {
                if let Some(entries) = prewarm_entries_for_node(cluster, nodes, variants, p, node) {
                    add_prewarm_entries(node, entries, allow_p2p, sources, selections);
                }
            }
        }
    }
}

fn status_for(node: &str, loader: Option<&Value>, key: &Key) -> Value {
    let model = loader
        .and_then(|s| {
            array(&s["models"])
                .iter()
                .find(|m| m["model"] == key.0 && m["revision"] == key.1)
        })
        .unwrap_or(&Value::Null);
    json!({"name":node,"state":model["state"].as_str().unwrap_or("unknown"),"bytesDone":model["bytes_done"].as_u64().unwrap_or_default(),"bytesTotal":model["bytes_total"].as_u64().unwrap_or_default(),"error":model["error"].as_str().unwrap_or_default()})
}

/// Writes the catalog and the selections. Returns what the root loader must select and purge,
/// which the caller renders into the root selection.
#[allow(clippy::too_many_arguments)]
pub async fn sync(
    ctx: &Context,
    cluster: &Value,
    nodes: &[Value],
    kube_nodes: &[Value],
    models: &mut [Value],
    desired: &Value,
    loaders: &HashMap<String, Value>,
    root: Option<&Value>,
    purge: bool,
) -> Result<downloads::Root> {
    let weights = ctx.list("KindlingWeights").await?;
    let pins = downloads::parse(desired).unwrap_or_default();
    let removing = downloads::removing_ids(&pins);
    let mut needed = downloads::weight_keys(&weights, &removing);
    needed.extend(consumers(cluster, nodes, models, desired).into_keys());
    let removals = downloads::removals(&pins, &needed);
    let mut control = downloads::Root::default();
    let root_selects = downloads::root_selects(cluster);
    let mut sources = BTreeMap::new();
    let mut selections: BTreeMap<_, Vec<Value>> = nodes.iter().map(|n| (name(n), vec![])).collect();
    // The object of a pin being removed selects nothing; it is deleted by the portal link.
    let mut inputs: Vec<_> = weights
        .iter()
        .filter(|w| {
            !w["metadata"]["labels"][LABEL_PIN]
                .as_str()
                .is_some_and(|id| removing.contains(id))
        })
        .chain(models.iter())
        .collect();
    inputs.sort_by_key(|o| (o["metadata"]["creationTimestamp"].as_str(), name(o)));
    let mut conflicts = Vec::new();
    for obj in inputs {
        let s = &obj["spec"];
        let old = &obj["status"];
        if obj["kind"] == "KindlingModel" {
            let Ok(recipe) = models::validate(obj, cluster, nodes, desired) else {
                continue;
            };
            let entries = model_entries(obj, recipe.pinned_repos);
            if entries.iter().any(|(k, e)| {
                sources
                    .get(k)
                    .is_some_and(|prev: &Value| prev["source"] != e["source"])
            }) {
                conflicts.push(name(obj).to_string());
            } else {
                for (k, e) in entries {
                    sources.entry(k).or_insert(e);
                }
            }
            continue;
        }
        let (key, record) = match resolve_weights_entry(s, name(obj), cluster) {
            Ok(pair) => pair,
            Err(msg) => {
                let mut cond = condition(old, "Ready", false, "InvalidSource");
                if !msg.is_empty() {
                    cond["message"] = json!(msg);
                }
                ctx.status(obj, json!({"conditions":[cond]})).await?;
                continue;
            }
        };
        let conflict =
            sources.entry(key.clone()).or_insert(record.clone())["source"] != record["source"];
        let mut statuses = vec![];
        if !conflict {
            if root_selects && downloads::mine(obj, cluster) {
                let item = json!({"model":key.0,"revision":key.1,"include":array(&s["include"]),"exclude":array(&s["exclude"])});
                if !control.partial.contains(&item) {
                    control.partial.push(item);
                }
            }
            let target = &s["nodes"];
            let mut names: Vec<_> = array(&target["names"])
                .iter()
                .filter_map(Value::as_str)
                .collect();
            if target["selector"].is_object() {
                names.extend(
                    kube_nodes
                        .iter()
                        .filter(|n| {
                            selections.contains_key(name(n))
                                && matches(&target["selector"], &n["metadata"]["labels"])
                        })
                        .map(name),
                );
            }
            names.sort_unstable();
            names.dedup();
            for node in names {
                if let Some(list) = selections.get_mut(node) {
                    let item = json!({"model":key.0,"revision":key.1,"include":array(&s["include"]),"exclude":array(&s["exclude"])});
                    if !list.contains(&item) {
                        list.push(item);
                    }
                }
                statuses.push(status_for(node, loaders.get(node), &key));
            }
        }
        let ready = !conflict
            && statuses
                .iter()
                .all(|m| matches!(m["state"].as_str(), Some("ready" | "partial")));
        let mut conditions = vec![condition(
            old,
            "Ready",
            ready,
            if conflict {
                "Conflict"
            } else if ready {
                "Available"
            } else {
                "Waiting"
            },
        )];
        if conflict {
            conditions.push(condition(old, "Conflict", true, "SourceMismatch"));
        }
        ctx.status(obj,json!({"conditions":conditions,"nodes":statuses,"path":format!("models/{}/{}",key.0,key.1),"observedGeneration":obj["metadata"]["generation"]})).await?;
    }
    for model in models {
        if conflicts.iter().any(|n| n == name(model)) {
            model["catalogConflict"] = json!(true);
        }
    }
    prewarm(cluster, nodes, desired, &mut sources, &mut selections);
    let catalog = toml::to_string(&json!({"models":sources.into_values().collect::<Vec<_>>()}))?;
    let mut data = json!({});
    // Loaders that predate download control reject the field: only ones that report it get it.
    if downloads::seed_configured(cluster) {
        control.remove = downloads::purges(&removals, root, purge);
    }
    for (n, list) in selections {
        let mut doc = json!({"partial":list});
        let remove = downloads::purges(&removals, loaders.get(n), purge);
        if !remove.is_empty() {
            doc["remove"] = json!(remove);
        }
        data[format!("{n}.toml")] = json!(toml::to_string(&doc)?);
    }
    for (id, files) in [
        (CATALOG_CONFIGMAP, json!({"catalog.toml":catalog})),
        (SELECTION_CONFIGMAP, data),
    ] {
        ctx.apply(
            cluster,
            json!({"kind":"ConfigMap","metadata":{"name":id},"data":files}),
        )
        .await?;
    }
    Ok(control)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kindling_core::recipe::validate_recipe;
    #[test]
    fn explicit_profile_narrows_the_download_set() {
        let pin = |c: char| format!("org/{c}@{}", c.to_string().repeat(40));
        let recipe = format!(
            "name = \"m\"\n[weights]\nhf = \"{a}\"\n[weights.extra]\ndraft = \"{b}\"\nclip = \"{c}\"\n\
             [profile.big.weights]\nhf = \"{d}\"\n\
             [profile.fast.weights.extra]\ndraft = \"{e}\"\n\
             [profile.plain.serve]\nslots = 2\n",
            a = pin('a'),
            b = pin('b'),
            c = pin('c'),
            d = pin('d'),
            e = pin('e')
        );
        let cluster = json!({"metadata":{"uid":"c"},"spec":{}});
        let repos = |profile: Value| {
            let model = json!({"metadata":{"name":"m"},"spec":{"recipe":{"toml":recipe},
                "profile":profile,"placement":{"nodes":[["a"]]}}});
            let nodes = [json!({"metadata":{"name":"a"}})];
            let all = validate_recipe(&recipe).unwrap().pinned_repos;
            assert!(crate::models::validate(&model, &cluster, &nodes, &Value::Null).is_ok());
            let mut r: Vec<_> = model_entries(&model, all)
                .into_iter()
                .map(|((n, _), _)| n.chars().last().unwrap())
                .collect();
            r.sort();
            r.into_iter().collect::<String>()
        };
        // No explicit profile: tesserax may pick any, so every profile's weights stay.
        assert_eq!(repos(json!(null)), "abcde");
        assert_eq!(repos(json!("")), "abcde");
        // Base weights with the profile's `hf` replacing the base one.
        assert_eq!(repos(json!("big")), "bcd");
        // The profile's `extra` entry replaces the base entry of the same key.
        assert_eq!(repos(json!("fast")), "ace");
        assert_eq!(repos(json!("plain")), "abc");
    }

    fn tts(extra: &str, profile: Value) -> Value {
        let (a, b) = ("a".repeat(40), "b".repeat(40));
        let recipe = format!(
            "name = \"t\"\n[weights]\nhf = \"org/qwen3-tts-1.7b@{a}\"\n{extra}\n\
             [profile.fast.weights.extra]\ncodec_path = \"Qwen/Qwen3-TTS-Tokenizer-12Hz@{b}\"\n\
             [profile.plain.serve]\nslots = 2\n"
        );
        validate_recipe(&recipe).unwrap();
        json!({"metadata":{"name":"t"},"spec":{"recipe":{"toml":recipe},"profile":profile}})
    }

    #[test]
    fn qwen3_tts_needs_its_tokenizer_pinned() {
        let c = format!(
            "[weights.extra]\ncodec_path = \"Qwen/Qwen3-TTS-Tokenizer-12Hz@{}\"",
            "c".repeat(40)
        );
        // Base pin satisfies every profile.
        assert_eq!(dependency_error(&tts(&c, json!(null))), None);
        assert_eq!(dependency_error(&tts(&c, json!("plain"))), None);
        // Without one, the base fails and so does a profile that does not add it.
        let err = dependency_error(&tts("", json!(null))).unwrap();
        assert!(
            err.contains("[weights]") && err.contains("codec_path"),
            "{err}"
        );
        assert!(dependency_error(&tts("", json!("plain"))).is_some());
        // A profile's own pin is enough when only that profile is selected.
        assert_eq!(dependency_error(&tts("", json!("fast"))), None);
        // A pin to another repo is named in the message.
        let other = format!(
            "[weights.extra]\ncodec_path = \"org/other@{}\"",
            "d".repeat(40)
        );
        assert!(
            dependency_error(&tts(&other, json!(null)))
                .unwrap()
                .contains("org/other")
        );
    }

    #[test]
    fn live_recipes_cache_text_asr_speech_and_vad_pins() {
        let pin = |c: char| format!("org/{c}@{}", c.to_string().repeat(40));
        let recipe = format!(
            "name = \"l\"\n[weights]\nhf = \"{a}\"\n[weights.extra]\nasr = \"{b}\"\ntts = \"{c}\"\nvad = \"{d}\"\n\
             [serve]\ntask = \"live\"\n[profile.text.weights.extra]\ntts = \"{e}\"\n",
            a = pin('a'),
            b = pin('b'),
            c = pin('c'),
            d = pin('d'),
            e = pin('e')
        );
        let all = validate_recipe(&recipe).unwrap().pinned_repos;
        let repos = |profile: Value| {
            let model = json!({"metadata":{"name":"l"},"spec":{"recipe":{"toml":recipe},"profile":profile}});
            let mut r: Vec<_> = model_entries(&model, all.clone())
                .into_iter()
                .map(|((n, _), _)| n.chars().last().unwrap())
                .collect();
            r.sort();
            r.into_iter().collect::<String>()
        };
        assert_eq!(repos(json!(null)), "abcde");
        // The profile's speech model replaces the base one.
        assert_eq!(repos(json!("text")), "abde");
    }

    #[test]
    fn a_live_recipe_speech_model_needs_its_tokenizer_too() {
        let (a, b, c) = ("a".repeat(40), "b".repeat(40), "c".repeat(40));
        let live = |codec: &str| {
            let recipe = format!(
                "name = \"l\"\n[weights]\nhf = \"org/llm@{a}\"\n[weights.extra]\n\
                 asr = \"org/asr@{b}\"\ntts = \"org/qwen3-tts-1.7b@{c}\"\n{codec}\n"
            );
            json!({"spec":{"recipe":{"toml":recipe}}})
        };
        let err = dependency_error(&live("")).unwrap();
        assert!(
            err.contains("Qwen3-TTS") && err.contains("codec_path"),
            "{err}"
        );
        let codec = format!("codec_path = \"Qwen/Qwen3-TTS-Tokenizer-12Hz@{c}\"");
        assert_eq!(dependency_error(&live(&codec)), None);
    }

    #[test]
    fn other_models_have_no_extra_requirements() {
        let recipe = format!(
            "name = \"m\"\n[weights]\nhf = \"org/drama-3@{}\"\n",
            "a".repeat(40)
        );
        let m = json!({"spec":{"recipe":{"toml":recipe}}});
        assert_eq!(dependency_error(&m), None);
        // The tokenizer repo itself, and a malformed recipe, are left to validate_recipe.
        let tok = format!(
            "name = \"m\"\n[weights]\nhf = \"Qwen/Qwen3-TTS-Tokenizer-12Hz@{}\"\n",
            "a".repeat(40)
        );
        assert_eq!(
            dependency_error(&json!({"spec":{"recipe":{"toml":tok}}})),
            None
        );
        assert_eq!(
            dependency_error(&json!({"spec":{"recipe":{"toml":"x = ["}}})),
            None
        );
    }

    #[test]
    fn pins_carry_the_hash_the_agent_computes() {
        let recipe = format!(
            "name = \"m\"\n[weights]\nhf = \"org/w@{}\"\n",
            "a".repeat(40)
        );
        let m = json!({"metadata":{"name":"m"},"spec":{"recipe":{"toml":recipe}}});
        let all = validate_recipe(&recipe).unwrap().pinned_repos;
        let p = pins(&m, all);
        assert_eq!(p.len(), 1);
        assert_eq!((p[0].repo.as_str(), p[0].revision.len()), ("org/w", 40));
        assert_eq!(
            p[0].hash,
            kindling_api::catalog_pin_hash("org--w", &"a".repeat(40), "huggingface", "org/w")
        );
    }

    #[test]
    fn prewarm_selects_validated_pins_on_named_nodes_only() {
        let pin = |c: char| format!("org/{c}@{}", c.to_string().repeat(40));
        let recipe = format!(
            "name = \"m\"\n[weights]\nhf = \"{}\"\n[weights.extra]\ndraft = \"{}\"\n\
             [profile.big.weights]\nhf = \"{}\"\n",
            pin('a'),
            pin('b'),
            pin('c')
        );
        let item = |id: &str, profile: Value, nodes: Value| json!({"deployment_id":id,"recipe_toml":recipe,"profile":profile,"nodes":nodes});
        let run = |items: Vec<Value>, mut sources: BTreeMap<Key, Value>| {
            let mut sel: BTreeMap<&str, Vec<Value>> =
                [("a", vec![]), ("b", vec![]), ("c", vec![])].into();
            prewarm(
                &Value::Null,
                &[],
                &json!({"prewarm": items}),
                &mut sources,
                &mut sel,
            );
            (sources, sel)
        };
        let models = |l: &[Value]| {
            let mut v: Vec<char> = l
                .iter()
                .map(|s| s["model"].as_str().unwrap().chars().last().unwrap())
                .collect();
            v.sort_unstable();
            v.into_iter().collect::<String>()
        };
        // No profile: every profile's pins; unknown and duplicate node names are ignored.
        let (sources, sel) = run(
            vec![item("d1", json!(null), json!(["b", "b", "ghost"]))],
            BTreeMap::new(),
        );
        assert_eq!(models(&sel["b"]), "abc");
        assert!(sel["a"].is_empty() && sel["c"].is_empty());
        assert_eq!(sources.len(), 3);
        assert_eq!(sel["b"][0]["include"], json!([]));
        // A profile narrows to its own pins.
        assert_eq!(
            models(
                &run(
                    vec![item("d1", json!("big"), json!(["a"]))],
                    BTreeMap::new()
                )
                .1["a"]
            ),
            "bc"
        );
        // Invalid recipes, an undefined profile and nodeless items add nothing, and do not stop
        // the valid item after them.
        let mut bad = item("d0", json!(null), json!(["a"]));
        bad["recipe_toml"] = json!("x = [");
        let (sources, sel) = run(
            vec![
                bad,
                item("d2", json!("nope"), json!(["a"])),
                item("d3", json!(null), json!(["ghost"])),
                item("d4", json!(null), json!(["c"])),
            ],
            BTreeMap::new(),
        );
        assert!(sel["a"].is_empty());
        assert_eq!(models(&sel["c"]), "abc");
        assert_eq!(sources.len(), 3);
    }

    #[test]
    fn prewarm_never_overrides_explicit_selections_or_sources() {
        let recipe = format!(
            "name = \"m\"\n[weights]\nhf = \"org/a@{}\"\n",
            "a".repeat(40)
        );
        let items =
            json!({"prewarm":[{"deployment_id":"d","recipe_toml":recipe,"nodes":["a","b"]}]});
        let (key, record) = entry(
            &json!({"source":{"huggingFace":{"repo":"org/a"}},"revision":"a".repeat(40)}),
            "w",
        )
        .unwrap();
        let narrow = json!({"model":key.0,"revision":key.1,"include":["*.json"],"exclude":[]});
        let mut sources: BTreeMap<Key, Value> = [(key.clone(), record)].into();
        let mut sel: BTreeMap<&str, Vec<Value>> =
            [("a", vec![narrow.clone()]), ("b", vec![])].into();
        prewarm(&Value::Null, &[], &items, &mut sources, &mut sel);
        // Node a keeps only the administrator's narrower selection; b gets the whole revision.
        assert_eq!(sel["a"], vec![narrow]);
        assert_eq!(sel["b"].len(), 1);
        assert_eq!(sel["b"][0]["include"], json!([]));
        // Running it again changes nothing.
        let before = sel.clone();
        prewarm(&Value::Null, &[], &items, &mut sources, &mut sel);
        assert_eq!(sel, before);
        // A source the catalog already has under this name and revision for another origin wins.
        let mut other = sources[&key].clone();
        other["source"] = json!({"type":"http","url":"https://example.com/w"});
        let mut sources: BTreeMap<Key, Value> = [(key, other)].into();
        let mut sel: BTreeMap<&str, Vec<Value>> = [("a", vec![]), ("b", vec![])].into();
        prewarm(&Value::Null, &[], &items, &mut sources, &mut sel);
        assert!(sel["a"].is_empty() && sel["b"].is_empty());
    }

    #[test]
    fn pinned_name_and_progress() {
        let (key, m) = entry(
            &json!({"source":{"huggingFace":{"repo":"org/weights"}},"revision":"abc"}),
            "w",
        )
        .unwrap();
        assert_eq!(key.0, "org--weights");
        assert!(toml::to_string(&m).unwrap().contains("huggingface"));
        let report = json!({"models":[{"model":key.0,"revision":"old","state":"ready"},{"model":key.0,"revision":"abc","state":"partial","bytes_done":44}]});
        assert_eq!(status_for("n", Some(&report), &key)["bytesDone"], 44);
    }

    #[test]
    fn prewarm_with_variants_picks_matching_variant_per_node() {
        let pin = |c: char| format!("org/{c}@{}", c.to_string().repeat(40));
        let spark_recipe = format!("name = \"clef\"\n[weights]\nhf = \"{}\"\n", pin('a'));
        let strix_recipe = format!("name = \"clef\"\n[weights]\nhf = \"{}\"\n", pin('b'));
        let cluster =
            json!({"spec": {"engine": {"image": "tessera:0.8.0"}, "nodeClasses": [{"name": "c"}]}});
        let nodes = vec![
            json!({"metadata": {"name": "spark-1"}, "status": {"nodeClass": "c",
                "inventory": {"deviceMemoryBytes": 128u64 << 30, "backend": "cuda", "device": "NVIDIA GB10", "deviceArch": "sm_121"}}}),
            json!({"metadata": {"name": "strix-1"}, "status": {"nodeClass": "c",
                "inventory": {"deviceMemoryBytes": 128u64 << 30, "backend": "rocm", "device": "AMD Radeon", "deviceArch": "gfx1151"}}}),
            json!({"metadata": {"name": "cpu-1"}, "status": {"nodeClass": "c",
                "inventory": {"hostMemoryBytes": 64u64 << 30, "backend": "host", "device": "CPU", "arch": "x86_64"}}}),
        ];
        let desired = json!({
            "prewarm": [{
                "deployment_id": "d1",
                "recipe_toml": spark_recipe,
                "nodes": ["spark-1", "strix-1", "cpu-1"],
                "variants": [
                    {"catalog_id": "clef-spark", "recipe_toml": spark_recipe,
                     "match": {"backend": "cuda", "device_match": "GB10"}, "min_tesserax": "0.8.0"},
                    {"catalog_id": "clef-strix", "recipe_toml": strix_recipe,
                     "match": {"backend": "rocm", "arch_match": "gfx1151"}, "min_tesserax": "0.8.0"},
                ]
            }]
        });
        let mut sources = BTreeMap::new();
        let mut sel: BTreeMap<&str, Vec<Value>> =
            [("spark-1", vec![]), ("strix-1", vec![]), ("cpu-1", vec![])].into();
        prewarm(&cluster, &nodes, &desired, &mut sources, &mut sel);
        assert_eq!(sel["spark-1"].len(), 1);
        assert_eq!(sel["spark-1"][0]["model"], "org--a");
        assert_eq!(sel["strix-1"].len(), 1);
        assert_eq!(sel["strix-1"][0]["model"], "org--b");
        assert!(sel["cpu-1"].is_empty());
        assert_eq!(sources.len(), 2);

        // Without `prewarm[].variants`, uses the item's own recipe_toml/profile without consulting
        // `desired.deployments`.
        let desired_no_variants = json!({
            "deployments": [{
                "deployment_id": "d1",
                "variants": [
                    {"catalog_id": "clef-strix", "recipe_toml": strix_recipe,
                     "match": {"backend": "rocm", "arch_match": "gfx1151"}, "min_tesserax": "0.8.0"},
                ]
            }],
            "prewarm": [{
                "deployment_id": "d1",
                "recipe_toml": spark_recipe,
                "nodes": ["strix-1"],
            }]
        });
        let mut sources = BTreeMap::new();
        let mut sel: BTreeMap<&str, Vec<Value>> = [("strix-1", vec![])].into();
        prewarm(
            &cluster,
            &nodes,
            &desired_no_variants,
            &mut sources,
            &mut sel,
        );
        assert_eq!(sel["strix-1"].len(), 1);
        assert_eq!(sel["strix-1"][0]["model"], "org--a");
        assert_eq!(sources.len(), 1);
        let c = consumers(&cluster, &nodes, &[], &desired_no_variants);
        assert_eq!(c.len(), 1);
        assert!(c.values().any(|r| r == "org/a"));
    }

    #[test]
    fn model_entries_and_variant_pins_cover_all_and_single_variants() {
        let pin = |c: char| format!("org/{c}@{}", c.to_string().repeat(40));
        let spark_recipe = format!("name = \"clef\"\n[weights]\nhf = \"{}\"\n", pin('a'));
        let strix_recipe = format!("name = \"clef\"\n[weights]\nhf = \"{}\"\n", pin('b'));
        let m = json!({
            "metadata": {"name": "clef"},
            "spec": {
                "recipe": {"toml": spark_recipe},
                "variants": [
                    {"name": "clef-spark", "recipe": {"toml": spark_recipe}, "memoryBytes": 1000},
                    {"name": "clef-strix", "recipe": {"toml": strix_recipe}, "memoryBytes": 2000},
                ]
            }
        });
        let all = validate_recipe(&spark_recipe).unwrap().pinned_repos;
        let entries = model_entries(&m, all);
        assert_eq!(entries.len(), 2);
        let p_strix = variant_pins(&m, Some(&json!({"variant": "clef-strix"})));
        assert_eq!(p_strix.len(), 1);
        assert_eq!(p_strix[0].repo, "org/b");
    }

    #[test]
    fn p2p_only_and_dual_source_entries_and_disabled_gate() {
        let m = format!("magnet:?xt=urn:btmh:1220{}", "a".repeat(64));
        // Peer-to-peer only: catalog name defaults to object name, like http.
        let (key, rec) = entry(
            &json!({"source":{"p2p":{"magnet":m}},"revision":"v1"}),
            "my-weights",
        )
        .unwrap();
        assert_eq!(key, ("my-weights".into(), "v1".into()));
        assert_eq!(rec["source"], json!({"type":"p2p","magnet":m}));
        let toml_out = toml::to_string(&rec).unwrap();
        assert!(toml_out.contains("magnet = "));

        // Dual source: huggingFace + p2p uses repo--name default and emits both repo and magnet.
        let (dual_key, dual_rec) = entry(
            &json!({
                "source":{"huggingFace":{"repo":"org/weights"},"p2p":{"magnet":m}},
                "revision":"v1"
            }),
            "ignored-id",
        )
        .unwrap();
        assert_eq!(dual_key, ("org--weights".into(), "v1".into()));
        assert_eq!(
            dual_rec["source"],
            json!({"type":"huggingface","repo":"org/weights","magnet":m})
        );

        // Invalid combinations and malformed magnet URIs are rejected.
        for bad in [
            json!({"source":{},"revision":"v1"}),
            json!({"source":{"http":{"url":"https://e/x"},"p2p":{"magnet":m}},"revision":"v1"}),
            json!({"source":{"http":{"url":"https://e/x"},"huggingFace":{"repo":"a/b"}},"revision":"v1"}),
            json!({"source":{"p2p":{"magnet":"not-a-magnet"}},"revision":"v1"}),
            json!({"source":{"huggingFace":{"repo":""},"p2p":{"magnet":m}},"revision":"v1"}),
        ] {
            assert!(entry(&bad, "w").is_none(), "expected None for {bad}");
        }

        // Peer-to-peer disabled cluster rejects p2p-only with clear message, allows dual-source.
        let p2p_on = json!({"spec":{}});
        let p2p_off = json!({"spec":{"modelStore":{"p2p":{"enabled":false}}}});
        let p2p_only_spec = json!({"source":{"p2p":{"magnet":m}},"revision":"v1"});
        let dual_spec = json!({
            "source":{"huggingFace":{"repo":"org/weights"},"p2p":{"magnet":m}},
            "revision":"v1"
        });
        assert!(resolve_weights_entry(&p2p_only_spec, "w", &p2p_on).is_ok());
        assert_eq!(
            resolve_weights_entry(&p2p_only_spec, "w", &p2p_off).unwrap_err(),
            P2P_DISABLED_MSG
        );
        assert!(resolve_weights_entry(&dual_spec, "w", &p2p_off).is_ok());
    }

    #[test]
    fn recipe_magnet_propagates_to_catalog_and_pin_hash() {
        let rev_a = "a".repeat(40);
        let rev_b = "b".repeat(40);
        let rev_c = "c".repeat(40);
        let mag_a = format!("magnet:?xt=urn:btmh:1220{}", "1".repeat(64));
        let mag_b = format!("magnet:?xt=urn:btmh:1220{}", "2".repeat(64));
        let recipe = format!(
            "name = \"m\"\n\
             [weights]\n\
             hf = \"org/a@{rev_a}\"\n\
             magnet = \"{mag_a}\"\n\
             [profile.alt.weights]\n\
             hf = \"org/b@{rev_b}\"\n\
             magnet = \"{mag_b}\"\n\
             [profile.hfonly.weights]\n\
             hf = \"org/c@{rev_c}\"\n"
        );
        let all = vec![
            ("org/a".into(), rev_a.clone()),
            ("org/b".into(), rev_b.clone()),
            ("org/c".into(), rev_c.clone()),
        ];

        // No explicit profile: every pin keeps its own magnet (none for hfonly).
        let m_all = json!({"metadata":{"name":"m"},"spec":{"recipe":{"toml":recipe}}});
        let entries = model_entries(&m_all, all.clone());
        assert_eq!(entries.len(), 3);
        let by_name: HashMap<_, _> = entries
            .iter()
            .map(|((n, _), v)| (n.as_str(), v["source"].clone()))
            .collect();
        assert_eq!(
            by_name["org--a"],
            json!({"type":"huggingface","repo":"org/a","magnet":mag_a})
        );
        assert_eq!(
            by_name["org--b"],
            json!({"type":"huggingface","repo":"org/b","magnet":mag_b})
        );
        assert_eq!(
            by_name["org--c"],
            json!({"type":"huggingface","repo":"org/c"})
        );

        let all_pins = pins(&m_all, all.clone());
        assert_eq!(
            all_pins[0].hash,
            kindling_api::catalog_source_pin_hash(
                "org--a",
                &rev_a,
                Some("org/a"),
                None,
                Some(&mag_a)
            )
        );
        assert_eq!(
            all_pins[2].hash,
            kindling_api::catalog_pin_hash("org--c", &rev_c, "huggingface", "org/c")
        );

        // Explicit profile narrows to that profile's hf and magnet.
        let m_alt =
            json!({"metadata":{"name":"m"},"spec":{"recipe":{"toml":recipe},"profile":"alt"}});
        let alt_pins = pins(&m_alt, all.clone());
        assert_eq!(alt_pins.len(), 1);
        assert_eq!(
            alt_pins[0].hash,
            kindling_api::catalog_source_pin_hash(
                "org--b",
                &rev_b,
                Some("org/b"),
                None,
                Some(&mag_b)
            )
        );

        let m_hfonly =
            json!({"metadata":{"name":"m"},"spec":{"recipe":{"toml":recipe},"profile":"hfonly"}});
        let hfonly_pins = pins(&m_hfonly, all);
        assert_eq!(hfonly_pins.len(), 1);
        assert_eq!(
            hfonly_pins[0].hash,
            kindling_api::catalog_pin_hash("org--c", &rev_c, "huggingface", "org/c")
        );
    }

    #[test]
    fn p2p_only_and_extra_magnets_catalog_primary_companions_variants_and_prewarm() {
        let rev_llm = "a".repeat(40);
        let rev_asr = "b".repeat(40);
        let rev_tts = "c".repeat(40);
        let hash_p2p = "1".repeat(64);
        let hash_asr = "2".repeat(64);
        let hash_tts = "3".repeat(64);
        let hash_vad = "4".repeat(64);
        let hash_draft = "5".repeat(64);
        let mag_p2p = format!("magnet:?xt=urn:btmh:1220{hash_p2p}");
        let mag_asr = format!("magnet:?xt=urn:btmh:1220{hash_asr}");
        let mag_tts = format!("magnet:?xt=urn:btmh:1220{hash_tts}");
        let mag_vad = format!("magnet:?xt=urn:btmh:1220{hash_vad}");
        let mag_draft = format!("magnet:?xt=urn:btmh:1220{hash_draft}");

        // 1. Live recipe mixing HF-only primary, dual-source ASR (HF + extra_magnets),
        //    P2P-only VAD companion (extra_magnets only), and HF-paired magnet retaining HF commit.
        let live_recipe = format!(
            "name = \"talk\"\n\
             [weights]\n\
             hf = \"org/llm@{rev_llm}\"\n\
             magnet = \"{mag_p2p}\"\n\
             revision = \"should-not-override-hf-commit\"\n\
             [weights.extra]\n\
             asr = \"org/asr@{rev_asr}\"\n\
             tts = \"org/tts@{rev_tts}\"\n\
             [weights.extra_magnets]\n\
             asr = \"{mag_asr}\"\n\
             vad = \"{mag_vad}\"\n\
             [serve]\n\
             task = \"live\"\n\
             [profile.fast.weights.extra_magnets]\n\
             tts = \"{mag_tts}\"\n"
        );
        let all_live = validate_recipe(&live_recipe).unwrap().pinned_repos;
        let live_model = json!({
            "metadata": {"name": "talk-live"},
            "spec": {"recipe": {"toml": live_recipe}, "profile": "fast"}
        });
        let live_entries = model_entries(&live_model, all_live);
        let by_key: HashMap<Key, Value> = live_entries.into_iter().collect();
        // Primary HF + magnet retains 40-hex HF commit, not `[weights].revision`.
        assert_eq!(
            by_key[&("org--llm".into(), rev_llm.clone())]["source"],
            json!({"type": "huggingface", "repo": "org/llm", "magnet": mag_p2p})
        );
        // Companion ASR carries its `[weights.extra_magnets]` magnet instead of `magnet: None`.
        assert_eq!(
            by_key[&("org--asr".into(), rev_asr.clone())]["source"],
            json!({"type": "huggingface", "repo": "org/asr", "magnet": mag_asr})
        );
        // Profile-overlaid companion TTS magnet attaches to `org/tts`.
        assert_eq!(
            by_key[&("org--tts".into(), rev_tts.clone())]["source"],
            json!({"type": "huggingface", "repo": "org/tts", "magnet": mag_tts})
        );
        // P2P-only companion VAD uses `<recipe.name>-vad` and explicit `[weights].revision`.
        assert_eq!(
            by_key[&("talk-vad".into(), "should-not-override-hf-commit".into())]["source"],
            json!({"type": "p2p", "magnet": mag_vad})
        );
        assert_eq!(by_key.len(), 4);

        // 2. Pure P2P-only v2 model + P2P-only companion draft (no `revision` -> primary info-hash).
        let p2p_recipe = format!(
            "name = \"p2p-model\"\n\
             [weights]\n\
             magnet = \"{mag_p2p}\"\n\
             [weights.extra_magnets]\n\
             draft = \"{mag_draft}\"\n"
        );
        validate_recipe(&p2p_recipe).unwrap();
        let p2p_model = json!({
            "metadata": {"name": "my-p2p"},
            "spec": {
                "recipe": {"toml": p2p_recipe},
                "variants": [
                    {
                        "name": "cuda.sm_121/p2p:k4",
                        "recipe": {"toml": p2p_recipe},
                        "memoryBytes": 20_000_000_000u64,
                        "match": {"backend": "cuda", "sharesHostMemory": true}
                    }
                ]
            }
        });
        let p2p_pins = variant_pins(&p2p_model, Some(&json!({"variant": "cuda.sm_121/p2p:k4"})));
        assert_eq!(p2p_pins.len(), 2);
        assert!(p2p_pins.iter().any(|p| p.repo == "p2p-model"
            && p.revision == hash_p2p
            && p.hash == kindling_api::catalog_pin_hash("p2p-model", &hash_p2p, "p2p", &mag_p2p)));
        assert!(p2p_pins.iter().any(|p| p.repo == "p2p-model-draft"
            && p.revision == hash_draft
            && p.hash
                == kindling_api::catalog_pin_hash(
                    "p2p-model-draft",
                    &hash_draft,
                    "p2p",
                    &mag_draft
                )));

        // 3. Prewarm with P2P-only & live variants honors P2P enabled/disabled cluster setting.
        let cluster_p2p_on =
            json!({"spec": {"engine": {"image": "tessera:0.9.0"}, "nodeClasses": [{"name": "c"}]}});
        let cluster_p2p_off = json!({"spec": {
            "engine": {"image": "tessera:0.9.0"},
            "nodeClasses": [{"name": "c"}],
            "modelStore": {"p2p": {"enabled": false}}
        }});
        let nodes = vec![json!({
            "metadata": {"name": "spark-1"},
            "status": {"nodeClass": "c", "inventory": {
                "deviceMemoryBytes": 128u64 << 30, "sharesHostMemory": true,
                "backend": "cuda", "device": "NVIDIA GB10", "deviceArch": "sm_121"
            }}
        })];
        let desired = json!({
            "prewarm": [{
                "deployment_id": "d-p2p",
                "recipe_toml": p2p_recipe,
                "nodes": ["spark-1"],
                "variants": [{
                    "catalog_id": "cuda.sm_121/p2p:k4",
                    "recipe_toml": p2p_recipe,
                    "match": {"backend": "cuda", "sharesHostMemory": true},
                    "min_tesserax": "0.8.0"
                }]
            }]
        });

        let mut sources = BTreeMap::new();
        let mut sel: BTreeMap<&str, Vec<Value>> = [("spark-1", vec![])].into();
        prewarm(&cluster_p2p_on, &nodes, &desired, &mut sources, &mut sel);
        assert_eq!(sel["spark-1"].len(), 2);
        assert_eq!(sources.len(), 2);

        let mut sources_off = BTreeMap::new();
        let mut sel_off: BTreeMap<&str, Vec<Value>> = [("spark-1", vec![])].into();
        prewarm(
            &cluster_p2p_off,
            &nodes,
            &desired,
            &mut sources_off,
            &mut sel_off,
        );
        assert!(sel_off["spark-1"].is_empty());
        assert!(sources_off.is_empty());

        // 4. Qwen3-TTS with P2P-only codec_path magnet satisfies dependency check.
        let qwen_p2p_codec = format!(
            "name = \"tts\"\n[weights]\nhf = \"org/qwen3-tts-1.7b@{rev_tts}\"\n\
             [weights.extra_magnets]\ncodec_path = \"{mag_vad}\"\n"
        );
        assert_eq!(
            dependency_error(&json!({"spec": {"recipe": {"toml": qwen_p2p_codec}}})),
            None
        );
    }
}
