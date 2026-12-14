use crate::downloads::{self, LABEL_PIN};
use crate::infra::{CATALOG_CONFIGMAP, SELECTION_CONFIGMAP};
use crate::{Context, array, condition, models, name, nodes::matches};
use anyhow::Result;
use kindling_api::resolve_weights;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};

pub type Key = (String, String);
pub fn entry(s: &Value, id: &str) -> Option<(Key, Value)> {
    let revision = s["revision"].as_str()?;
    let repo = s["source"]["huggingFace"]["repo"].as_str();
    let (default, source) = match (repo, s["source"]["http"]["url"].as_str()) {
        (Some(r), None) if !r.is_empty() => {
            (r.replace('/', "--"), json!({"type":"huggingface","repo":r}))
        }
        (None, Some(u)) if !u.is_empty() => (id.into(), json!({"type":"http","url":u})),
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
/// Weights a model needs. An explicit `spec.profile` narrows `all` (every profile's pins) to the
/// pins the recipe resolves to for that profile: its `hf`, else the base `hf`, and the base
/// `extra` entries overlaid per key by the profile's. Without one, any profile may be picked at
/// start, so `all` stays.
fn needed_pins(model: &Value, all: Vec<(String, String)>) -> Vec<(String, String)> {
    let Some(profile) = model["spec"]["profile"].as_str().filter(|p| !p.is_empty()) else {
        return all;
    };
    let Some(recipe) = model["spec"]["recipe"]["toml"]
        .as_str()
        .and_then(|t| t.parse::<toml::Table>().ok())
    else {
        return all;
    };
    let (hf, extra) = resolve_weights(&recipe, Some(profile));
    let mut pins: Vec<(String, String)> = Vec::new();
    for spec in hf.into_iter().chain(extra.into_values()) {
        if let Some((repo, rev)) = kindling::recipe::parse_pinned_hf_parts(spec) {
            let pin = (repo.to_string(), rev.to_string());
            if !pins.contains(&pin) {
                pins.push(pin);
            }
        }
    }
    pins
}

const TTS_TOKENIZER: &str = "Qwen/Qwen3-TTS-Tokenizer-12Hz";

/// Weights a recipe needs besides its own `hf` that `validate_recipe` cannot know about:
/// a Qwen3-TTS model decodes audio with the Qwen3-TTS tokenizer, which the recipe must pin as
/// `[weights.extra] codec_path` (in `[weights]` or the `[profile.<name>.weights]` that is used).
/// A profile named by `spec.profile` is checked alone; otherwise the base and every profile are,
/// since any of them may be picked at start. Other models are not affected.
pub fn dependency_error(model: &Value) -> Option<String> {
    let recipe = model["spec"]["recipe"]["toml"]
        .as_str()?
        .parse::<toml::Table>()
        .ok()?;
    let profile = model["spec"]["profile"].as_str().filter(|p| !p.is_empty());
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
        let (hf, extra) = resolve_weights(&recipe, p);
        // A live recipe carries its speech model as `extra.tts`.
        [hf, extra.get("tts").copied()]
            .into_iter()
            .flatten()
            .find_map(|spec| {
                let repo = kindling::recipe::parse_pinned_hf_parts(spec)?.0;
                let lower = repo.rsplit('/').next()?.to_ascii_lowercase();
                if !lower.contains("qwen3-tts") || lower.contains("tokenizer") {
                    return None;
                }
                let codec = extra
                    .get("codec_path")
                    .and_then(|s| kindling::recipe::parse_pinned_hf_parts(s));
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

fn model_entries(model: &Value, all: Vec<(String, String)>) -> Vec<(Key, Value)> {
    needed_pins(model, all)
        .into_iter()
        .filter_map(|(repo, rev)| {
            entry(
                &json!({"source":{"huggingFace":{"repo":repo}},"revision":rev}),
                name(model),
            )
        })
        .collect()
}

/// One weights repo revision a model needs in the loader catalog.
pub struct Pin {
    pub repo: String,
    pub revision: String,
    /// What `status.catalog.pins` of a node holds once its loader lists the entry.
    pub hash: String,
}

/// The pins `model` needs (see `needed_pins`), with the hash of the entry written to the catalog.
pub fn pins(model: &Value, all: Vec<(String, String)>) -> Vec<Pin> {
    model_entries(model, all)
        .into_iter()
        .map(|(_, e)| {
            let text = |v: &Value| v.as_str().unwrap_or_default().to_owned();
            Pin {
                repo: text(&e["source"]["repo"]),
                revision: text(&e["revision"]),
                hash: kindling_api::catalog_pin_hash(
                    e["name"].as_str().unwrap_or_default(),
                    e["revision"].as_str().unwrap_or_default(),
                    "huggingface",
                    e["source"]["repo"].as_str().unwrap_or_default(),
                ),
            }
        })
        .collect()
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
        for (k, e) in prewarm_entries(p).into_iter().flatten() {
            out.extend(repo(&e).map(|r| (k, r)));
        }
    }
    out
}

/// Catalog entries of one portal `prewarm` item, or `None` when its recipe is not one the
/// operator would run: invalid, an undefined profile, or a missing Qwen3-TTS codec pin.
fn prewarm_entries(p: &Value) -> Option<Vec<(Key, Value)>> {
    let (id, toml) = (p["deployment_id"].as_str()?, p["recipe_toml"].as_str()?);
    let all = kindling::recipe::validate_recipe(toml).ok()?.pinned_repos;
    let profile = p["profile"].as_str().filter(|s| !s.is_empty());
    if let Some(profile) = profile {
        toml.parse::<toml::Table>()
            .ok()?
            .get("profile")?
            .get(profile)?;
    }
    let model = json!({"metadata":{"name":id},"spec":{"profile":profile,"recipe":{"toml":toml}}});
    if dependency_error(&model).is_some() {
        return None;
    }
    Some(model_entries(&model, all))
}

/// Portal `prewarm`: whole selections of the pins each recipe needs, on the joined nodes it names
/// only. Nothing is started; an explicit `KindlingWeights` selection of the same revision on a
/// node, or a source that disagrees with the catalog so far, is left as it is. A pin leaves the
/// selection once no item names it, which makes it evictable like any other cached weights.
fn prewarm(
    desired: &Value,
    sources: &mut BTreeMap<Key, Value>,
    selections: &mut BTreeMap<&str, Vec<Value>>,
) {
    for p in array(&desired["prewarm"]) {
        let Some(entries) = prewarm_entries(p) else {
            continue;
        };
        let mut nodes: Vec<&str> = array(&p["nodes"])
            .iter()
            .filter_map(Value::as_str)
            .filter(|n| selections.contains_key::<str>(n))
            .collect();
        nodes.sort_unstable();
        nodes.dedup();
        for (key, e) in entries {
            if sources
                .get(&key)
                .is_some_and(|s| s["source"] != e["source"])
            {
                continue;
            }
            let mut wanted = false;
            for node in &nodes {
                let list = selections.get_mut::<str>(node).expect("filtered above");
                if !list
                    .iter()
                    .any(|s| s["model"] == key.0 && s["revision"] == key.1)
                {
                    list.push(json!({"model":key.0,"revision":key.1,"include":[],"exclude":[]}));
                    wanted = true;
                }
            }
            if wanted {
                sources.entry(key).or_insert(e);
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
        let Some((key, record)) = entry(s, name(obj)) else {
            ctx.status(
                obj,
                json!({"conditions":[condition(old,"Ready",false,"InvalidSource")]}),
            )
            .await?;
            continue;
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
    prewarm(desired, &mut sources, &mut selections);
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
    use kindling::recipe::validate_recipe;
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
            prewarm(&json!({"prewarm": items}), &mut sources, &mut sel);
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
        prewarm(&items, &mut sources, &mut sel);
        // Node a keeps only the administrator's narrower selection; b gets the whole revision.
        assert_eq!(sel["a"], vec![narrow]);
        assert_eq!(sel["b"].len(), 1);
        assert_eq!(sel["b"][0]["include"], json!([]));
        // Running it again changes nothing.
        let before = sel.clone();
        prewarm(&items, &mut sources, &mut sel);
        assert_eq!(sel, before);
        // A source the catalog already has under this name and revision for another origin wins.
        let mut other = sources[&key].clone();
        other["source"] = json!({"type":"http","url":"https://example.com/w"});
        let mut sources: BTreeMap<Key, Value> = [(key, other)].into();
        let mut sel: BTreeMap<&str, Vec<Value>> = [("a", vec![]), ("b", vec![])].into();
        prewarm(&items, &mut sources, &mut sel);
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
}
