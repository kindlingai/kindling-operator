use crate::downloads::{self, LABEL_PIN};
use crate::infra::{CATALOG_CONFIGMAP, SELECTION_CONFIGMAP};
use crate::{Context, array, condition, models, name, nodes::matches};
use anyhow::Result;
use kindling_core::recipe::{is_json_recipe, parse_recipe, resolve_weights};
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
    let Some((key, mut record)) = entry(spec, id) else {
        return Err("");
    };
    if !p2p_enabled(cluster) {
        if is_p2p_only_source(&record["source"]) {
            return Err(P2P_DISABLED_MSG);
        }
        if let Some(src) = record["source"].as_object_mut() {
            src.remove("magnet");
        }
    }
    Ok((key, record))
}

struct RecipePin {
    repo: Option<String>,
    name: Option<String>,
    revision: String,
    magnet: Option<String>,
}

fn valid_recipe_magnet(magnet: Option<&str>) -> Option<String> {
    magnet
        .filter(|m| kindling_api::validate_magnet(m).is_ok())
        .map(str::to_owned)
}

fn p2p_catalog_name(hash: &str) -> String {
    format!("p2p-{}", &hash[..hash.len().min(16)])
}

fn push_pin(pins: &mut Vec<RecipePin>, pin: RecipePin) {
    if let Some(existing) = pins
        .iter_mut()
        .find(|p| p.repo == pin.repo && p.name == pin.name && p.revision == pin.revision)
    {
        if existing.magnet.is_none() && pin.magnet.is_some() {
            existing.magnet = pin.magnet;
        }
    } else {
        pins.push(pin);
    }
}

fn collect_profile_pins(
    recipe: &toml::Table,
    profile: Option<&str>,
    p2p: bool,
    out: &mut Vec<RecipePin>,
) {
    let resolved = resolve_weights(recipe, profile);
    let magnet = p2p.then(|| valid_recipe_magnet(resolved.magnet)).flatten();
    if let Some(hf) = resolved.hf
        && let Some((repo, rev)) = kindling_core::recipe::parse_pinned_hf_parts(hf)
    {
        push_pin(
            out,
            RecipePin {
                repo: Some(repo.to_string()),
                name: None,
                revision: rev.to_string(),
                magnet,
            },
        );
    } else if let Some(m) = magnet
        && let Some(hash) = kindling_api::magnet_info_hash(&m)
    {
        let rev = resolved.revision.unwrap_or(&hash).to_owned();
        push_pin(
            out,
            RecipePin {
                repo: None,
                name: Some(p2p_catalog_name(&hash)),
                revision: rev,
                magnet: Some(m),
            },
        );
    }
    let mut keys = BTreeSet::new();
    keys.extend(resolved.extra.keys().copied());
    keys.extend(resolved.extra_magnets.keys().copied());
    for k in keys {
        let m = p2p
            .then(|| valid_recipe_magnet(resolved.extra_magnets.get(k).copied()))
            .flatten();
        if let Some(spec) = resolved.extra.get(k).copied()
            && let Some((repo, rev)) = kindling_core::recipe::parse_pinned_hf_parts(spec)
        {
            push_pin(
                out,
                RecipePin {
                    repo: Some(repo.to_string()),
                    name: None,
                    revision: rev.to_string(),
                    magnet: m,
                },
            );
        } else if let Some(m) = m
            && let Some(hash) = kindling_api::magnet_info_hash(&m)
        {
            // Companion `extra_magnets` have no `[weights].revision`; canonical info-hash name
            // ensures recipes sharing one P2P companion publish a single catalog entry.
            push_pin(
                out,
                RecipePin {
                    repo: None,
                    name: Some(p2p_catalog_name(&hash)),
                    revision: hash,
                    magnet: Some(m),
                },
            );
        }
    }
}

/// Profiles that can actually run for `(recipe, profile)`, matching Tessera's `profile::resolve`
/// so inactive optional profiles never trigger P2P-disabled rejections.
fn active_profiles<'a>(recipe: &'a toml::Table, profile: Option<&'a str>) -> Vec<Option<&'a str>> {
    if let Some(p) = profile.filter(|p| !p.is_empty()) {
        return vec![Some(p)];
    }
    let default = recipe
        .get("default_profile")
        .and_then(toml::Value::as_str)
        .filter(|s| !s.is_empty());
    let Some(profiles) = recipe.get("profile").and_then(toml::Value::as_table) else {
        return vec![None];
    };
    let filtered: Vec<Option<&str>> = profiles
        .iter()
        .filter(|(_, p)| {
            p.get("filter")
                .and_then(toml::Value::as_table)
                .is_some_and(|f| !f.is_empty())
        })
        .map(|(k, _)| Some(k.as_str()))
        .collect();
    if !filtered.is_empty() {
        let mut out = filtered;
        if let Some(def) = default
            && !out.contains(&Some(def))
        {
            out.push(Some(def));
        }
        return out;
    }
    vec![default]
}

fn recipe_has_p2p_only(text: &str, profile: Option<&str>) -> bool {
    let Ok(recipe) = parse_recipe(text) else {
        return false;
    };
    active_profiles(&recipe, profile).into_iter().any(|p| {
        let w = resolve_weights(&recipe, p);
        (w.hf.is_none() && w.magnet.is_some())
            || w.extra_magnets.keys().any(|k| !w.extra.contains_key(k))
    })
}

/// Rejects models whose active weights are P2P-only when `modelStore.p2p.enabled == false`,
/// ignoring inactive optional profiles.
pub fn p2p_error(model: &Value, cluster: &Value) -> Option<&'static str> {
    if p2p_enabled(cluster) {
        return None;
    }
    let variants = array(&model["spec"]["variants"]);
    let has_p2p_only = if variants.is_empty() {
        let base = crate::model_pod::variant_of(model, None);
        recipe_has_p2p_only(base.text(), base.profile)
    } else {
        variants.iter().any(|var| {
            let rep = json!({"variant": var["name"]});
            let v = crate::model_pod::variant_of(model, Some(&rep));
            recipe_has_p2p_only(v.text(), v.profile)
        })
    };
    has_p2p_only.then_some(P2P_DISABLED_MSG)
}

/// Weights a recipe needs. An explicit `profile` narrows to that profile's resolved weights;
/// without one, every profile's weights stay so tesserax can pick any at start. When `p2p` is
/// `false`, `magnet` is stripped from dual-source pins and P2P-only pins are omitted.
fn needed_pins_of(
    text: &str,
    profile: Option<&str>,
    all: Vec<(String, String)>,
    p2p: bool,
) -> Vec<RecipePin> {
    let Some(recipe) = parse_recipe(text).ok() else {
        return all
            .into_iter()
            .map(|(repo, revision)| RecipePin {
                repo: Some(repo),
                name: None,
                revision,
                magnet: None,
            })
            .collect();
    };
    let mut pins = Vec::new();
    if let Some(profile) = profile.filter(|p| !p.is_empty()) {
        collect_profile_pins(&recipe, Some(profile), p2p, &mut pins);
        return pins;
    }
    collect_profile_pins(&recipe, None, p2p, &mut pins);
    if let Some(table) = recipe.get("profile").and_then(|p| p.as_table()) {
        for k in table.keys() {
            collect_profile_pins(&recipe, Some(k.as_str()), p2p, &mut pins);
        }
    }
    pins
}

fn pin_entry(pin: RecipePin, id: &str) -> Option<(Key, Value)> {
    let mut source = json!({});
    if let Some(repo) = pin.repo {
        source["huggingFace"] = json!({"repo": repo});
    }
    if let Some(magnet) = pin.magnet {
        source["p2p"] = json!({"magnet": magnet});
    }
    let mut spec = json!({"source": source, "revision": pin.revision});
    if let Some(cname) = pin.name {
        spec["name"] = json!(cname);
    }
    entry(&spec, id)
}

const TTS_TOKENIZER: &str = "Qwen/Qwen3-TTS-Tokenizer-12Hz";

fn dependency_error_of(text: &str, profile: Option<&str>) -> Option<String> {
    let recipe = parse_recipe(text).ok()?;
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
                match codec {
                    Some((r, _)) if r == TTS_TOKENIZER => None,
                    Some((r, _)) => Some(format!(
                        "{label} `extra.codec_path` is `{r}`; Qwen3-TTS needs `{TTS_TOKENIZER}@<commit>`"
                    )),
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
    if let Some(err) = dependency_error_of(base.text(), base.profile) {
        return Some(err);
    }
    for var in array(&model["spec"]["variants"]) {
        let rep = json!({"variant": var["name"]});
        let v = crate::model_pod::variant_of(model, Some(&rep));
        if let Some(err) = dependency_error_of(v.text(), v.profile) {
            return Some(err);
        }
    }
    None
}

fn variant_entries(
    model: &Value,
    replica: Option<&Value>,
    all: Option<Vec<(String, String)>>,
    p2p: bool,
) -> Vec<(Key, Value)> {
    let v = crate::model_pod::variant_of(model, replica);
    let all = all.unwrap_or_else(|| {
        kindling_core::recipe::validate_recipe(v.text())
            .ok()
            .map(|r| r.pinned_repos)
            .unwrap_or_default()
    });
    needed_pins_of(v.text(), v.profile, all, p2p)
        .into_iter()
        .filter_map(|pin| pin_entry(pin, name(model)))
        .collect()
}

fn sources_compatible(existing: &Value, incoming: &Value) -> bool {
    let (a, b) = (&existing["source"], &incoming["source"]);
    if a == b {
        return true;
    }
    a["type"] == "huggingface"
        && b["type"] == "huggingface"
        && a["repo"] == b["repo"]
        && (a.get("magnet").is_none() || b.get("magnet").is_none())
}

fn upgrade_magnet(existing: &mut Value, incoming: &Value) {
    if existing["source"].get("magnet").is_none()
        && let Some(m) = incoming["source"].get("magnet").cloned()
        && let Some(obj) = existing["source"].as_object_mut()
    {
        obj.insert("magnet".into(), m);
    }
}

fn upsert_source(sources: &mut BTreeMap<Key, Value>, key: Key, entry: Value) {
    match sources.get_mut(&key) {
        None => {
            sources.insert(key, entry);
        }
        Some(existing) => upgrade_magnet(existing, &entry),
    }
}

fn dedup_p2p_companions(
    sources: &mut BTreeMap<Key, Value>,
    selections: &mut BTreeMap<&str, Vec<Value>>,
) {
    let mut dual_by_hash: HashMap<String, Key> = HashMap::new();
    for (k, v) in sources.iter() {
        if v["source"]["type"] == "huggingface"
            && let Some(hash) = v["source"]["magnet"]
                .as_str()
                .and_then(kindling_api::magnet_info_hash)
        {
            dual_by_hash.entry(hash).or_insert_with(|| k.clone());
        }
    }
    if dual_by_hash.is_empty() {
        return;
    }
    let mut redirects: HashMap<Key, Key> = HashMap::new();
    for (k, v) in sources.iter() {
        if v["source"]["type"] == "p2p"
            && let Some(hash) = v["source"]["magnet"]
                .as_str()
                .and_then(kindling_api::magnet_info_hash)
            && k.0 == p2p_catalog_name(&hash)
            && k.1 == hash
            && let Some(target) = dual_by_hash.get(&hash)
        {
            redirects.insert(k.clone(), target.clone());
        }
    }
    for old_key in redirects.keys() {
        sources.remove(old_key);
    }
    if redirects.is_empty() {
        return;
    }
    for list in selections.values_mut() {
        let mut rewritten = Vec::with_capacity(list.len());
        for mut item in std::mem::take(list) {
            if let (Some(m), Some(r)) = (item["model"].as_str(), item["revision"].as_str())
                && let Some(target) = redirects.get(&(m.to_owned(), r.to_owned()))
            {
                item["model"] = json!(target.0);
                item["revision"] = json!(target.1);
            }
            if !rewritten.contains(&item) {
                rewritten.push(item);
            }
        }
        *list = rewritten;
    }
}

fn model_entries(model: &Value, all: Vec<(String, String)>, p2p: bool) -> Vec<(Key, Value)> {
    let variants = array(&model["spec"]["variants"]);
    if variants.is_empty() {
        return variant_entries(model, None, Some(all), p2p);
    }
    let mut out: Vec<(Key, Value)> = Vec::new();
    for var in variants {
        let rep = json!({"variant": var["name"]});
        for item in variant_entries(model, Some(&rep), None, p2p) {
            if let Some((_, existing)) = out.iter_mut().find(|(k, _)| *k == item.0) {
                if sources_compatible(existing, &item.1) {
                    upgrade_magnet(existing, &item.1);
                }
            } else {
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

fn pin_of(e: &Value) -> Pin {
    let repo = e["source"]["repo"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| e["name"].as_str().unwrap_or_default())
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
}

fn resolve_pins(entries: Vec<(Key, Value)>, published: &BTreeMap<Key, Value>) -> Vec<Pin> {
    let mut out: Vec<Pin> = Vec::new();
    for (key, e) in entries {
        let effective = published
            .get(&key)
            .or_else(|| {
                if e["source"]["type"] != "p2p" {
                    return None;
                }
                let hash = e["source"]["magnet"]
                    .as_str()
                    .and_then(kindling_api::magnet_info_hash)?;
                if key.0 != p2p_catalog_name(&hash) || key.1 != hash {
                    return None;
                }
                published.values().find(|pub_e| {
                    pub_e["source"]["type"] == "huggingface"
                        && pub_e["source"]["magnet"]
                            .as_str()
                            .and_then(kindling_api::magnet_info_hash)
                            .as_deref()
                            == Some(hash.as_str())
                })
            })
            .unwrap_or(&e);
        let pin = pin_of(effective);
        if !out.iter().any(|p| p.hash == pin.hash) {
            out.push(pin);
        }
    }
    out
}

/// The pins `model` needs (see `needed_pins_of`), with the hash of the entry written to the catalog.
#[cfg(test)]
pub fn pins(model: &Value, all: Vec<(String, String)>, p2p: bool) -> Vec<Pin> {
    resolve_pins(model_entries(model, all, p2p), &BTreeMap::new())
}

/// The pins `model` needs resolved against the catalog entries actually published in this pass.
pub fn pins_resolved(
    model: &Value,
    all: Vec<(String, String)>,
    p2p: bool,
    published: &BTreeMap<Key, Value>,
) -> Vec<Pin> {
    resolve_pins(model_entries(model, all, p2p), published)
}

/// The pins needed by one replica's effective variant (falls back to top-level spec).
#[cfg(test)]
pub fn variant_pins(model: &Value, replica: Option<&Value>, p2p: bool) -> Vec<Pin> {
    resolve_pins(variant_entries(model, replica, None, p2p), &BTreeMap::new())
}

/// The pins needed by one replica's effective variant, resolved against the published catalog.
pub fn variant_pins_resolved(
    model: &Value,
    replica: Option<&Value>,
    p2p: bool,
    published: &BTreeMap<Key, Value>,
) -> Vec<Pin> {
    resolve_pins(variant_entries(model, replica, None, p2p), published)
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
    let p2p = p2p_enabled(cluster);
    let repo = |e: &Value| e["source"]["repo"].as_str().map(str::to_owned);
    for m in models {
        if let Ok(recipe) = models::validate(m, cluster, nodes, desired) {
            for (k, e) in model_entries(m, recipe.pinned_repos, p2p) {
                out.extend(repo(&e).map(|r| (k, r)));
            }
        }
    }
    for p in array(&desired["prewarm"]) {
        let variants = array(&p["variants"]);
        if variants.is_empty() {
            for (k, e) in prewarm_entries(p, p2p).into_iter().flatten() {
                out.extend(repo(&e).map(|r| (k, r)));
            }
        } else {
            for node_name in array(&p["nodes"]).iter().filter_map(Value::as_str) {
                for (k, e) in prewarm_entries_for_node(cluster, nodes, variants, p, node_name, p2p)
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

/// The text of a portal item's recipe, as for `KindlingModel`: see [`kindling_api::recipe_text`].
fn portal_recipe(item: &Value) -> Option<&str> {
    let field = |k: &str| item[k].as_str().unwrap_or_default();
    Some(kindling_api::recipe_text(
        field("recipe_toml"),
        field("recipe_json"),
    ))
    .filter(|t| !t.is_empty())
}

fn prewarm_recipe_entries(
    id: &str,
    text: &str,
    profile: Option<&str>,
    p2p: bool,
) -> Option<Vec<(Key, Value)>> {
    let all = kindling_core::recipe::validate_recipe(text)
        .ok()?
        .pinned_repos;
    let profile = profile.filter(|s| !s.is_empty());
    // A JSON recipe has its profile applied already.
    if let Some(profile) = profile.filter(|_| !is_json_recipe(text)) {
        parse_recipe(text).ok()?.get("profile")?.get(profile)?;
    }
    if dependency_error_of(text, profile).is_some() || (!p2p && recipe_has_p2p_only(text, profile))
    {
        return None;
    }
    Some(
        needed_pins_of(text, profile, all, p2p)
            .into_iter()
            .filter_map(|pin| pin_entry(pin, id))
            .collect(),
    )
}

/// Catalog entries of one portal `prewarm` item, or `None` when its recipe is not one the
/// operator would run: invalid, an undefined profile, or a missing Qwen3-TTS codec pin.
fn prewarm_entries(p: &Value, p2p: bool) -> Option<Vec<(Key, Value)>> {
    let id = p["deployment_id"].as_str()?;
    prewarm_recipe_entries(id, portal_recipe(p)?, p["profile"].as_str(), p2p)
}

fn prewarm_entries_for_node(
    cluster: &Value,
    nodes: &[Value],
    variants: &[Value],
    p: &Value,
    node_name: &str,
    p2p: bool,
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
    prewarm_recipe_entries(id, portal_recipe(v)?, v["profile"].as_str(), p2p)
}

fn add_prewarm_entries(
    node: &str,
    entries: Vec<(Key, Value)>,
    sources: &mut BTreeMap<Key, Value>,
    selections: &mut BTreeMap<&str, Vec<Value>>,
) {
    for (key, e) in entries {
        if sources
            .get(&key)
            .is_some_and(|s| !sources_compatible(s, &e))
        {
            continue;
        }
        let list = selections.get_mut::<str>(node).expect("filtered above");
        if !list
            .iter()
            .any(|s| s["model"] == key.0 && s["revision"] == key.1)
        {
            list.push(json!({"model":key.0,"revision":key.1,"include":[],"exclude":[]}));
        }
        upsert_source(sources, key, e);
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
        let p2p = p2p_enabled(cluster);
        let variants = array(&p["variants"]);
        if variants.is_empty() {
            let Some(entries) = prewarm_entries(p, p2p) else {
                continue;
            };
            for node in target_nodes {
                add_prewarm_entries(node, entries.clone(), sources, selections);
            }
        } else {
            for node in target_nodes {
                if let Some(entries) =
                    prewarm_entries_for_node(cluster, nodes, variants, p, node, p2p)
                {
                    add_prewarm_entries(node, entries, sources, selections);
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

/// Output of `catalog::sync`: root download instructions and the published catalog entries.
pub struct SyncResult {
    pub root: downloads::Root,
    pub sources: BTreeMap<Key, Value>,
}

/// Writes the catalog and the selections. Returns what the root loader must select and purge,
/// along with the published catalog entries so model pin readiness hashes match `catalog.toml`.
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
) -> Result<SyncResult> {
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
    let p2p = p2p_enabled(cluster);
    let mut conflicts = Vec::new();
    for obj in inputs {
        let s = &obj["spec"];
        let old = &obj["status"];
        if obj["kind"] == "KindlingModel" {
            let Ok(recipe) = models::validate(obj, cluster, nodes, desired) else {
                continue;
            };
            let entries = model_entries(obj, recipe.pinned_repos, p2p);
            if entries.iter().any(|(k, e)| {
                sources
                    .get(k)
                    .is_some_and(|prev| !sources_compatible(prev, e))
            }) {
                conflicts.push(name(obj).to_string());
            } else {
                for (k, e) in entries {
                    upsert_source(&mut sources, k, e);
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
        let conflict = sources
            .get(&key)
            .is_some_and(|prev| !sources_compatible(prev, &record));
        if !conflict {
            upsert_source(&mut sources, key.clone(), record.clone());
        }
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
    dedup_p2p_companions(&mut sources, &mut selections);
    let catalog = toml::to_string(&json!({"models":sources.values().collect::<Vec<_>>()}))?;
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
    Ok(SyncResult {
        root: control,
        sources,
    })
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
            let mut r: Vec<_> = model_entries(&model, all, true)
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
            let mut r: Vec<_> = model_entries(&model, all.clone(), true)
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
        let p = pins(&m, all, true);
        assert_eq!(p.len(), 1);
        assert_eq!((p[0].repo.as_str(), p[0].revision.len()), ("org/w", 40));
        assert_eq!(
            p[0].hash,
            kindling_api::catalog_pin_hash("org--w", &"a".repeat(40), "huggingface", "org/w")
        );
    }

    #[test]
    fn a_json_recipe_alone_needs_the_same_weights_as_its_toml() {
        let (a, b) = ("a".repeat(40), "b".repeat(40));
        let toml = format!(
            "name = \"m\"\n[weights]\nhf = \"org/a@{a}\"\n[weights.extra]\ndraft = \"org/b@{b}\"\n"
        );
        let json = format!(
            r#"{{"schema":"2.0.1","kind":"model","model":{{"id":"m"}},"variants":[{{"name":"k",
            "weights":{{"hf":"org/a@{a}","extra":{{"draft":"org/b@{b}"}}}}}}]}}"#
        );
        let pins = |recipe: Value, profile: Value| {
            let model = json!({"metadata":{"name":"m"},"spec":{"recipe":recipe,"profile":profile}});
            let all = validate_recipe(recipe_of(&model)).unwrap().pinned_repos;
            let mut p: Vec<_> = model_entries(&model, all, true)
                .into_iter()
                .map(|(k, _)| k)
                .collect();
            p.sort();
            p
        };
        fn recipe_of(model: &Value) -> &str {
            kindling_api::recipe_text(
                model["spec"]["recipe"]["toml"].as_str().unwrap_or_default(),
                model["spec"]["recipe"]["json"].as_str().unwrap_or_default(),
            )
        }
        let want = pins(json!({"toml": toml}), json!(null));
        assert_eq!(want.len(), 2);
        assert_eq!(pins(json!({"json": json}), json!(null)), want);
        // A profile on JSON is applied already.
        assert_eq!(pins(json!({"json": json}), json!("fast")), want);
        assert_eq!(pins(json!({"toml": toml, "json": json}), json!(null)), want);

        let prewarm_pins = |item: Value| prewarm_entries(&item, true).map(|e| e.len());
        let item = |extra: Value| {
            let mut d = json!({"deployment_id": "d", "nodes": ["a"]});
            d.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            d
        };
        assert_eq!(prewarm_pins(item(json!({"recipe_toml": toml}))), Some(2));
        assert_eq!(prewarm_pins(item(json!({"recipe_json": json}))), Some(2));
        assert_eq!(
            prewarm_pins(item(json!({"recipe_json": json, "profile": "fast"}))),
            Some(2)
        );
        assert_eq!(prewarm_pins(item(json!({}))), None);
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
        let entries = model_entries(&m, all, true);
        assert_eq!(entries.len(), 2);
        let p_strix = variant_pins(&m, Some(&json!({"variant": "clef-strix"})), true);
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
        // Dual-source KindlingWeights strips magnet when p2p is disabled.
        let (_, stripped) = resolve_weights_entry(&dual_spec, "w", &p2p_off).unwrap();
        assert_eq!(
            stripped["source"],
            json!({"type":"huggingface","repo":"org/weights"})
        );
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
        let entries = model_entries(&m_all, all.clone(), true);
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

        let all_pins = pins(&m_all, all.clone(), true);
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
        let alt_pins = pins(&m_alt, all.clone(), true);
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
        let hfonly_pins = pins(&m_hfonly, all, true);
        assert_eq!(hfonly_pins.len(), 1);
        assert_eq!(
            hfonly_pins[0].hash,
            kindling_api::catalog_pin_hash("org--c", &rev_c, "huggingface", "org/c")
        );
    }

    #[test]
    fn p2p_only_primary_companions_dedup_and_p2p_disabled_gating() {
        let h_main = "1".repeat(64);
        let h_asr = "2".repeat(64);
        let m_main = format!("magnet:?xt=urn:btmh:1220{h_main}");
        let m_asr = format!("magnet:?xt=urn:btmh:1220{h_asr}");
        let hf_a = format!("org/a@{}", "a".repeat(40));

        // 1. P2P-only primary uses profile's revision override; companion extra_magnets have no
        //    revision and share one canonical info-hash-based catalog entry across two recipes.
        let r1 = format!(
            "name = \"r1\"\n[weights]\nmagnet = \"{m_main}\"\nrevision = \"base-rev\"\n\
             [weights.extra_magnets]\nasr = \"{m_asr}\"\n\
             [profile.p2.weights]\nrevision = \"p2-rev\"\n"
        );
        let r2 = format!(
            "name = \"r2\"\n[weights]\nhf = \"{hf_a}\"\n[weights.extra_magnets]\nasr = \"{m_asr}\"\n"
        );
        let m1 = json!({"metadata":{"name":"m1"},"spec":{"recipe":{"toml":r1},"profile":"p2"}});
        let m2 = json!({"metadata":{"name":"m2"},"spec":{"recipe":{"toml":r2}}});
        let e1 = model_entries(&m1, vec![], true);
        let e2 = model_entries(&m2, vec![], true);
        assert_eq!(e1.len(), 2);
        assert_eq!(e1[0].0, (format!("p2p-{}", &h_main[..16]), "p2-rev".into()));
        let comp1 = &e1[1];
        let comp2 = e2.iter().find(|(k, _)| k.0.starts_with("p2p-")).unwrap();
        assert_eq!(comp1.0, (format!("p2p-{}", &h_asr[..16]), h_asr.clone()));
        assert_eq!(comp1, comp2);

        // 2. When p2p.enabled == false: strip magnet from dual-source, reject active P2P-only,
        //    and ignore inactive optional profiles with P2P-only weights.
        let p2p_off = json!({"spec":{"modelStore":{"p2p":{"enabled":false}}}});
        let dual_with_opt_p2p = format!(
            "name = \"d\"\n[weights]\nhf = \"{hf_a}\"\nmagnet = \"{m_main}\"\n\
             [profile.opt_p2p.weights]\nmagnet = \"{m_asr}\"\n"
        );
        let m_dual = json!({"metadata":{"name":"d"},"spec":{"recipe":{"toml":dual_with_opt_p2p}}});
        assert_eq!(p2p_error(&m_dual, &p2p_off), None);
        let stripped = model_entries(&m_dual, vec![], false);
        assert_eq!(stripped.len(), 1);
        assert_eq!(
            stripped[0].1["source"],
            json!({"type":"huggingface","repo":"org/a"})
        );

        // Active P2P-only primary or companion is rejected when p2p is disabled.
        assert_eq!(p2p_error(&m1, &p2p_off), Some(P2P_DISABLED_MSG));
        assert_eq!(p2p_error(&m2, &p2p_off), Some(P2P_DISABLED_MSG));
        // Inactive optional P2P-only profile when explicit HF profile is selected is allowed.
        let r_sel = format!(
            "name = \"s\"\n[weights]\nmagnet = \"{m_main}\"\n\
             [profile.hf.weights]\nhf = \"{hf_a}\"\n"
        );
        let m_sel =
            json!({"metadata":{"name":"s"},"spec":{"recipe":{"toml":r_sel},"profile":"hf"}});
        assert_eq!(p2p_error(&m_sel, &p2p_off), None);
    }

    #[test]
    fn floating_variant_and_shared_companion_pins_match_published_catalog() {
        let rev_llm = "a".repeat(40);
        let rev_asr = "b".repeat(40);
        let h_asr = "2".repeat(64);
        let m_asr = format!("magnet:?xt=urn:btmh:1220{h_asr}");

        // 1. Floating model where v1 has HF-only companion and v2 adds extra_magnets.asr.
        //    Published entry upgrades to dual-source and BOTH variants resolve to its hash.
        let r_hf_only = format!(
            "name = \"live\"\n[weights]\nhf = \"org/llm@{rev_llm}\"\n\
             [weights.extra]\nasr = \"org/asr@{rev_asr}\"\n"
        );
        let r_dual = format!(
            "name = \"live\"\n[weights]\nhf = \"org/llm@{rev_llm}\"\n\
             [weights.extra]\nasr = \"org/asr@{rev_asr}\"\n\
             [weights.extra_magnets]\nasr = \"{m_asr}\"\n"
        );
        let floating = json!({
            "metadata": {"name": "live"},
            "spec": {
                "recipe": {"toml": r_hf_only},
                "variants": [
                    {"name": "v-hf", "recipe": {"toml": r_hf_only}, "memoryBytes": 1000},
                    {"name": "v-dual", "recipe": {"toml": r_dual}, "memoryBytes": 1000},
                ]
            }
        });
        let mut published = BTreeMap::new();
        for (k, e) in model_entries(&floating, vec![], true) {
            upsert_source(&mut published, k, e);
        }
        assert_eq!(
            published[&("org--asr".into(), rev_asr.clone())]["source"]["magnet"],
            json!(m_asr)
        );
        let p_hf = variant_pins_resolved(
            &floating,
            Some(&json!({"variant": "v-hf"})),
            true,
            &published,
        );
        let p_dual = variant_pins_resolved(
            &floating,
            Some(&json!({"variant": "v-dual"})),
            true,
            &published,
        );
        assert_eq!(
            p_hf.iter().find(|p| p.repo == "org/asr").unwrap().hash,
            p_dual.iter().find(|p| p.repo == "org/asr").unwrap().hash
        );

        // 2. Second recipe references the same companion via P2P-only magnet:
        //    dedup_p2p_companions drops the duplicate p2p-* entry, rewrites prewarm selection,
        //    and resolve_pins maps the P2P-only companion to the published dual-source entry.
        let r_p2p_comp = format!(
            "name = \"other\"\n[weights]\nhf = \"org/llm@{rev_llm}\"\n\
             [weights.extra_magnets]\nasr = \"{m_asr}\"\n"
        );
        let other =
            json!({"metadata": {"name": "other"}, "spec": {"recipe": {"toml": r_p2p_comp}}});
        for (k, e) in model_entries(&other, vec![], true) {
            upsert_source(&mut published, k, e);
        }
        let p2p_key = (p2p_catalog_name(&h_asr), h_asr.clone());
        assert!(published.contains_key(&p2p_key));
        let mut sel: BTreeMap<&str, Vec<Value>> = [(
            "n1",
            vec![json!({"model": p2p_key.0, "revision": p2p_key.1, "include": [], "exclude": []})],
        )]
        .into();
        dedup_p2p_companions(&mut published, &mut sel);
        assert!(!published.contains_key(&p2p_key));
        assert_eq!(published.len(), 2);
        assert_eq!(sel["n1"][0]["model"], "org--asr");
        assert_eq!(sel["n1"][0]["revision"], rev_asr);

        let p_other = pins_resolved(&other, vec![], true, &published);
        let expected_hash = kindling_api::catalog_source_pin_hash(
            "org--asr",
            &rev_asr,
            Some("org/asr"),
            None,
            Some(&m_asr),
        );
        assert!(p_other.iter().any(|p| p.hash == expected_hash));
    }
}
