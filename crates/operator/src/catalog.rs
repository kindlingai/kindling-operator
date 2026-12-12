use crate::infra::{CATALOG_CONFIGMAP, SELECTION_CONFIGMAP};
use crate::{Context, array, condition, models, name, nodes::matches};
use anyhow::Result;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};

type Key = (String, String);
fn entry(s: &Value, id: &str) -> Option<(Key, Value)> {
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
    let base = recipe.get("weights");
    let over = recipe
        .get("profile")
        .and_then(|p| p.get(profile))
        .and_then(|p| p.get("weights"));
    let mut specs: Vec<&str> = [over, base]
        .into_iter()
        .flatten()
        .find_map(|w| w.get("hf")?.as_str())
        .into_iter()
        .collect();
    let mut extra = BTreeMap::new();
    for w in [base, over].into_iter().flatten() {
        for (k, v) in w
            .get("extra")
            .and_then(|e| e.as_table())
            .into_iter()
            .flatten()
        {
            extra.insert(k.as_str(), v.as_str().unwrap_or_default());
        }
    }
    specs.extend(extra.into_values());
    let mut pins: Vec<(String, String)> = Vec::new();
    for spec in specs {
        if let Some((repo, rev)) = kindling::recipe::parse_pinned_hf_parts(spec) {
            let pin = (repo.to_string(), rev.to_string());
            if !pins.contains(&pin) {
                pins.push(pin);
            }
        }
    }
    pins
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

pub async fn sync(
    ctx: &Context,
    cluster: &Value,
    nodes: &[Value],
    kube_nodes: &[Value],
    models: &mut [Value],
    desired: &Value,
    loaders: &HashMap<String, Value>,
) -> Result<()> {
    let weights = ctx.list("KindlingWeights").await?;
    let mut sources = BTreeMap::new();
    let mut selections: BTreeMap<_, Vec<Value>> = nodes.iter().map(|n| (name(n), vec![])).collect();
    let mut inputs: Vec<_> = weights.iter().chain(models.iter()).collect();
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
                    list.push(json!({"model":key.0,"revision":key.1,"include":array(&s["include"]),"exclude":array(&s["exclude"])}));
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
    let catalog = toml::to_string(&json!({"models":sources.into_values().collect::<Vec<_>>()}))?;
    let mut data = json!({});
    for (n, list) in selections {
        data[format!("{n}.toml")] = json!(toml::to_string(&json!({"partial":list}))?);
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
    Ok(())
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
