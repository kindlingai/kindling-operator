//! Expand the administrator's policy into node classes for this reconciliation only.
use crate::{array, hash, name, nodes::matches as selected};
use anyhow::{Context, Result, bail};
use kindling_api::{DonationDefault, HardwareProfile, NodeClass};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;

const PROFILES: [&str; 4] = ["dgx-spark", "amd-strix-halo", "nvidia", "amd"];
pub const AMD_RESOURCES: [&str; 2] = ["squat.ai/amdgpu", "amd.com/gpu"];

fn validate(d: &Value) -> Result<()> {
    for field in ["inferenceSelector", "donationSelector", "excludeSelector"] {
        if !d[field].is_null() {
            valid_selector(&d[field]).with_context(|| format!("spec.discovery.{field}"))?;
        }
    }
    for (key, profile) in d["profiles"].as_object().into_iter().flatten() {
        if !PROFILES.contains(&key.as_str()) {
            bail!("spec.discovery.profiles.{key}: unknown profile, expected one of {PROFILES:?}");
        }
        if let Some(n) = profile["name"].as_str()
            && (n.is_empty()
                || n.len() > 30
                || n.starts_with('-')
                || n.ends_with('-')
                || !n
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'))
        {
            bail!(
                "spec.discovery.profiles.{key}.name must be a lowercase DNS label of at most 30 characters"
            );
        }
        if profile["gpu"]["resourceName"] == "" {
            bail!("spec.discovery.profiles.{key}.gpu.resourceName must not be empty");
        }
    }
    Ok(())
}

// Kubernetes can prune misspelled fields to {}, which must not authorize every node.
fn valid_selector(s: &Value) -> Result<()> {
    let Some(m) = s.as_object() else {
        bail!("must be a LabelSelector object");
    };
    if let Some(k) = m
        .keys()
        .find(|k| !matches!(k.as_str(), "matchLabels" | "matchExpressions"))
    {
        bail!("unknown field {k:?}");
    }
    let labels = m.get("matchLabels").filter(|v| !v.is_null());
    let exprs = m.get("matchExpressions").filter(|v| !v.is_null());
    if labels.is_none() && exprs.is_none() {
        bail!(
            "must set matchLabels or matchExpressions; use an Exists expression to select every node with a label"
        );
    }
    if let Some(l) = labels {
        let ok = l.as_object().is_some_and(|l| {
            !l.is_empty() && l.iter().all(|(k, v)| !k.is_empty() && v.is_string())
        });
        if !ok {
            bail!("matchLabels must be a non-empty map of strings");
        }
    }
    if let Some(e) = exprs {
        let Some(e) = e.as_array().filter(|e| !e.is_empty()) else {
            bail!("matchExpressions must be a non-empty list");
        };
        for x in e {
            let values = x["values"].as_array();
            let strings = values.is_some_and(|v| v.iter().all(Value::is_string));
            let ok = x["key"].as_str().is_some_and(|k| !k.is_empty())
                && match x["operator"].as_str() {
                    Some("In" | "NotIn") => strings && values.is_some_and(|v| !v.is_empty()),
                    Some("Exists" | "DoesNotExist") => values.is_none_or(Vec::is_empty),
                    _ => false,
                };
            if !ok {
                bail!(
                    "invalid matchExpressions entry {x}: need a key and operator In/NotIn (non-empty values) or Exists/DoesNotExist (no values)"
                );
            }
        }
    }
    Ok(())
}

fn label<'a>(n: &'a Value, key: &str) -> Option<&'a str> {
    n["metadata"]["labels"][key].as_str()
}

/// A label that says "yes": present and not an explicit false/0.
fn flag(n: &Value, key: &str) -> bool {
    label(n, key).is_some_and(|v| v != "false" && v != "0")
}

/// Extended-resource quantity; 0 when the plugin has not (yet) registered.
fn qty(n: &Value, resource: &str) -> u64 {
    ["capacity", "allocatable"]
        .iter()
        .filter_map(|k| n["status"][k][resource].as_str()?.parse::<u64>().ok())
        .max()
        .unwrap_or(0)
}

fn detect(n: &Value) -> Option<&'static str> {
    let kind = label(n, "node.kubernetes.io/instance-type");
    let product = label(n, "nvidia.com/gpu.product").unwrap_or_default();
    if kind == Some("dgx-spark") || product.starts_with("NVIDIA-GB10") {
        return Some("dgx-spark");
    }
    if kind == Some("amd-strix-halo") || flag(n, "hardware.amd.com/gfx1151") {
        return Some("amd-strix-halo");
    }
    let amd = AMD_RESOURCES.iter().any(|r| qty(n, r) > 0)
        || n["metadata"]["labels"].as_object().is_some_and(|l| {
            l.keys().any(|k| {
                (k.starts_with("amd.com/gpu.") || k.starts_with("beta.amd.com/gpu.")) && flag(n, k)
            })
        });
    if amd {
        return Some("amd");
    }
    let nvidia = flag(n, "nvidia.com/gpu.present")
        || flag(n, "nvidia.com/gpu.count")
        || !product.is_empty()
        || qty(n, "nvidia.com/gpu") > 0;
    nvidia.then_some("nvidia")
}

/// Why a Node must not be auto-joined; manual classes are not subject to this.
fn ineligible(n: &Value) -> Option<&'static str> {
    let os = label(n, "kubernetes.io/os")
        .or_else(|| label(n, "beta.kubernetes.io/os"))
        .or_else(|| n["status"]["nodeInfo"]["operatingSystem"].as_str());
    if os.is_some_and(|os| os != "linux") {
        return Some("NotLinux");
    }
    const CONTROL_PLANE: [&str; 2] = [
        "node-role.kubernetes.io/control-plane",
        "node-role.kubernetes.io/master",
    ];
    let tainted = array(&n["spec"]["taints"])
        .iter()
        .any(|t| CONTROL_PLANE.iter().any(|k| t["key"] == *k));
    (tainted
        || CONTROL_PLANE
            .iter()
            .any(|k| !n["metadata"]["labels"][k].is_null()))
    .then_some("ControlPlane")
}

struct Config {
    resource: String,
    runtime: String,
    rdma: String,
    body: Value,
}

fn config(p: &str, o: &HardwareProfile, d: &Value, n: &Value, nvidia_runtime: bool) -> Config {
    let nvidia = matches!(p, "dgx-spark" | "nvidia");
    let g = o.gpu.as_ref();
    let resource = match g.and_then(|g| g.resource_name.clone()) {
        Some(r) => r,
        None if nvidia => "nvidia.com/gpu".into(),
        None => AMD_RESOURCES
            .iter()
            .find(|r| qty(n, r) > 0)
            .copied()
            .unwrap_or("amd.com/gpu")
            .into(),
    };
    let runtime = g
        .and_then(|g| g.runtime_class_name.clone())
        .unwrap_or_else(|| {
            if nvidia && nvidia_runtime {
                "nvidia".into()
            } else {
                String::new()
            }
        });
    let rdma = o
        .rdma
        .as_ref()
        .map(|r| r.resource_name.clone())
        .unwrap_or_else(|| {
            // Multiple device pools may be on different fabrics. Require an override to choose.
            let mut devices = n["status"]["capacity"]
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(k, v)| k.starts_with("rdma/") && v != &"0")
                .map(|(k, _)| k);
            match (devices.next(), devices.next()) {
                (Some(resource), None) => resource.clone(),
                _ => String::new(),
            }
        });
    let groups = g
        .and_then(|g| g.supplemental_groups.clone())
        .unwrap_or_else(|| {
            // The shared iGPU's /dev/kfd and /dev/dri are 0660 root:video.
            if resource == "squat.ai/amdgpu" {
                vec![44]
            } else {
                vec![]
            }
        });
    let mut body = json!({
        "tolerations": [{"key": if nvidia { "nvidia.com/gpu" } else { "amd.com/gpu" }, "operator": "Exists", "effect": "NoSchedule"}],
        "gpu": {"access": "Resource", "resourceName": resource},
    });
    if !runtime.is_empty() {
        body["gpu"]["runtimeClassName"] = json!(runtime);
    }
    if !groups.is_empty() {
        body["gpu"]["supplementalGroups"] = json!(groups);
    }
    if !rdma.is_empty() {
        body["rdma"] = json!({"resourceName": rdma});
    }
    for (key, v) in [
        (
            "storeHostPath",
            o.store_host_path.as_deref().or(d["storeHostPath"].as_str()),
        ),
        ("diskBudget", o.disk_budget.as_deref()),
        ("minFree", o.min_free.as_deref()),
        ("mentatAnnounceIfaces", o.mentat_announce_ifaces.as_deref()),
    ] {
        if let Some(v) = v {
            body[key] = json!(v);
        }
    }
    Config {
        resource,
        runtime,
        rdma,
        body,
    }
}

struct Group {
    base: String,
    body: Value,
    nodes: Vec<String>,
    records: Vec<usize>,
}

/// The cluster's donation default: the recorded one, else `None` (nothing is recorded yet).
/// An unreadable or unknown record is `Legacy`, which never grants more than before.
pub fn recorded_default(status: &Value) -> Option<DonationDefault> {
    match &status["donationDefault"] {
        Value::Null => None,
        v if v == "Portal" => Some(DonationDefault::Portal),
        _ => Some(DonationDefault::Legacy),
    }
}

/// Default for a cluster with no record: `Portal` only when no operator has written anything
/// to its status and no `KindlingNode` exists. Leftover conditions or nodes mean it was
/// observed before, so it stays `Legacy`.
pub fn initial_default(status: &Value, kindling_nodes: &[Value]) -> DonationDefault {
    let seen = status
        .as_object()
        .is_some_and(|s| s.keys().any(|k| k != "donationDefault"));
    if seen || !kindling_nodes.is_empty() {
        DonationDefault::Legacy
    } else {
        DonationDefault::Portal
    }
}

/// The operator and only the operator may set internal membership and consent fields.
pub fn expand(
    spec: &mut Value,
    kube_nodes: &[Value],
    runtime_classes: &[Value],
    default: DonationDefault,
) -> Result<Value> {
    if let Some(c) = spec["nodeClasses"].as_array_mut() {
        c.retain(|c| c.get("_nodes").is_none());
    }
    spec.as_object_mut().map(|s| s.remove("_donationPolicy"));
    let d = &spec["discovery"];
    validate(d)?;
    let enabled = d["enabled"] != false;
    let nvidia_runtime = runtime_classes.iter().any(|r| name(r) == "nvidia");
    let hit = |key: &str, labels: &Value| d[key].is_object() && selected(&d[key], labels);
    // An explicit selector always restricts. It was validated above, so an unreadable one
    // never reads as absent.
    let restricted = d["donationSelector"].is_object();
    let mut policies = json!({});
    let mut excluded = vec![];
    let mut records = vec![];
    let mut groups: BTreeMap<(String, String), Group> = BTreeMap::new();
    for n in kube_nodes {
        let id = name(n);
        let labels = &n["metadata"]["labels"];
        let revoked = hit("excludeSelector", labels);
        let manual = array(&spec["nodeClasses"])
            .iter()
            .find(|c| selected(&c["selector"], labels))
            .and_then(|c| c["name"].as_str());
        let blocked = ineligible(n);
        let inference =
            enabled && !revoked && blocked.is_none() && hit("inferenceSelector", labels);
        // Revocation is policy-driven, not the disappearance of a plugin or its labels.
        if revoked || (manual.is_none() && !inference) {
            excluded.push(id.to_owned());
        }
        let auto = manual.is_none() && inference;
        // A manual class keeps the portal grant as its only gate.
        if manual.is_some() && !revoked {
            policies[id] = "portal".into();
        }
        let Some(p) = enabled.then(|| detect(n)).flatten() else {
            continue;
        };
        // `blocked` and `legacy` apply to automatic joins only.
        let policy = if revoked {
            None
        } else if manual.is_some() {
            Some("portal")
        } else if !auto {
            None
        } else if restricted {
            Some(if hit("donationSelector", labels) {
                "portal"
            } else {
                "blocked"
            })
        } else {
            Some(match default {
                DonationDefault::Portal => "portal",
                DonationDefault::Legacy => "legacy",
            })
        };
        if auto && let Some(p) = policy {
            policies[id] = p.into();
        }
        let (profile, joined, reason) = (
            p,
            !revoked && (manual.is_some() || auto),
            if revoked {
                "Excluded"
            } else if manual.is_some() {
                "ManualNodeClass"
            } else if let Some(b) = blocked {
                b
            } else if auto {
                "Joined"
            } else {
                "NotSelected"
            },
        );
        let o = d["profiles"]
            .get(profile)
            .map(HardwareProfile::deserialize)
            .transpose()?
            .unwrap_or_default();
        let c = config(profile, &o, d, n, nvidia_runtime);
        records.push(json!({
            "name": id, "profile": profile, "gpuResource": c.resource,
            "runtimeClassName": c.runtime, "rdmaResource": c.rdma,
            "joined": joined, "reason": reason,
            "inference": inference, "donation": auto && policy == Some("portal"),
            "donationPolicy": policy,
            "capacity": qty(n, &c.resource),
            "product": label(n, "nvidia.com/gpu.product"),
            "class": manual,
        }));
        if auto {
            let base = o.name.unwrap_or_else(|| profile.into());
            let g = groups
                .entry((base.clone(), c.body.to_string()))
                .or_insert_with(|| Group {
                    base,
                    body: c.body,
                    nodes: vec![],
                    records: vec![],
                });
            g.nodes.push(id.to_owned());
            g.records.push(records.len() - 1);
        }
    }
    let mut variants: BTreeMap<&str, usize> = BTreeMap::new();
    for g in groups.values() {
        *variants.entry(&g.base).or_default() += 1;
    }
    let mut classes = vec![];
    for g in groups.values() {
        let class = if variants[g.base.as_str()] == 1 {
            g.base.clone()
        } else {
            format!("{}-{}", g.base, &hash(&g.body)[..8])
        };
        if array(&spec["nodeClasses"])
            .iter()
            .any(|c| c["name"] == class)
            || classes.iter().any(|c: &Value| c["name"] == class)
        {
            bail!(
                "discovered node class {class:?} collides with another node class; rename it with spec.discovery.profiles.<profile>.name"
            );
        }
        for &i in &g.records {
            records[i]["class"] = json!(class);
        }
        let mut c = g.body.clone();
        c["name"] = json!(class);
        let mut c = serde_json::to_value(serde_json::from_value::<NodeClass>(c)?)?;
        c["_nodes"] = json!(g.nodes);
        classes.push(c);
    }
    if !classes.is_empty() {
        match spec["nodeClasses"].as_array_mut() {
            Some(a) => a.extend(classes),
            None => spec["nodeClasses"] = Value::Array(classes),
        }
    }
    excluded.sort_unstable();
    spec["_excludedNodes"] = json!(excluded);
    spec["_donationPolicy"] = policies;
    records.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    Ok(Value::Array(records))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, labels: Value, capacity: Value) -> Value {
        let mut labels = labels;
        labels["kubernetes.io/hostname"] = json!(id);
        json!({"metadata":{"name":id,"labels":labels},"status":{"capacity":capacity}})
    }
    fn fleet() -> Vec<Value> {
        vec![
            node(
                "rtx",
                json!({"nvidia.com/gpu.product":"NVIDIA-GeForce-RTX-2080-SHARED","kubernetes.io/os":"linux"}),
                json!({"nvidia.com/gpu":"4"}),
            ),
            node(
                "strix-0",
                json!({"node.kubernetes.io/instance-type":"amd-strix-halo","hardware.amd.com/gfx1151":"true"}),
                json!({"squat.ai/amdgpu":"4"}),
            ),
            node(
                "spark-0",
                json!({"node.kubernetes.io/instance-type":"dgx-spark","nvidia.com/gpu.product":"NVIDIA-GB10-SHARED"}),
                json!({"nvidia.com/gpu":"4","rdma/spark_roce":"1k"}),
            ),
            node("plain", json!({}), json!({})),
        ]
    }
    /// Every fleet node has a hostname label.
    fn all() -> Value {
        json!({"matchExpressions":[{"key":"kubernetes.io/hostname","operator":"Exists"}]})
    }
    fn nvidia_rt() -> Vec<Value> {
        vec![json!({"metadata":{"name":"nvidia"}})]
    }
    fn class<'a>(spec: &'a Value, name: &str) -> &'a Value {
        array(&spec["nodeClasses"])
            .iter()
            .find(|c| c["name"] == name)
            .unwrap()
    }

    #[test]
    fn default_is_inventory_only() {
        let mut spec =
            json!({"nodeClasses":[{"name":"manual","selector":{"matchLabels":{"x":"y"}}}]});
        let out = expand(&mut spec, &fleet(), &nvidia_rt(), DonationDefault::Legacy).unwrap();
        assert_eq!(array(&spec["nodeClasses"]).len(), 1);
        assert_eq!(spec["_donationPolicy"], json!({}));
        // Sorted, GPU nodes only, nobody joined.
        let names: Vec<_> = array(&out).iter().map(name_of).collect();
        assert_eq!(names, ["rtx", "spark-0", "strix-0"]);
        assert!(
            array(&out)
                .iter()
                .all(|r| r["joined"] == false && r["reason"] == "NotSelected")
        );
    }
    fn name_of(r: &Value) -> &str {
        r["name"].as_str().unwrap()
    }

    #[test]
    fn profiles_match_cluster_classes() {
        let mut spec = json!({"discovery":{"inferenceSelector":all()}});
        let out = expand(&mut spec, &fleet(), &nvidia_rt(), DonationDefault::Legacy).unwrap();
        let spark = class(&spec, "dgx-spark");
        assert_eq!(spark["_nodes"], json!(["spark-0"]));
        assert_eq!(spark["selector"], json!({}));
        assert_eq!(spark["gpu"]["resourceName"], "nvidia.com/gpu");
        assert_eq!(spark["gpu"]["runtimeClassName"], "nvidia");
        assert_eq!(spark["rdma"]["resourceName"], "rdma/spark_roce");
        assert_eq!(spark["diskBudget"], "70%");
        assert_eq!(spark["storeHostPath"], "/var/lib/model-loader");
        let strix = class(&spec, "amd-strix-halo");
        assert_eq!(strix["gpu"]["resourceName"], "squat.ai/amdgpu");
        assert_eq!(strix["gpu"]["supplementalGroups"], json!([44]));
        assert_eq!(strix["tolerations"][0]["key"], "amd.com/gpu");
        assert_eq!(strix["gpu"]["runtimeClassName"], "");
        assert_eq!(strix["rdma"]["resourceName"], "");
        assert_eq!(class(&spec, "nvidia")["_nodes"], json!(["rtx"]));
        assert_eq!(out[2]["class"], "amd-strix-halo");
        assert_eq!(out[1]["rdmaResource"], "rdma/spark_roce");
    }

    #[test]
    fn missing_runtime_class_and_plugin_outage() {
        let mut spec = json!({"discovery":{"inferenceSelector":all(),"donationSelector":all()}});
        let mut nodes = fleet();
        nodes[0]["status"]["capacity"] = json!({}); // plugin restarting
        nodes[1]["status"]["capacity"] = json!({});
        let out = expand(&mut spec, &nodes, &[], DonationDefault::Legacy).unwrap();
        assert_eq!(class(&spec, "nvidia")["gpu"]["runtimeClassName"], "");
        assert_eq!(
            class(&spec, "amd-strix-halo")["gpu"]["resourceName"],
            "amd.com/gpu"
        );
        assert_eq!(out[0]["joined"], true);
        assert_eq!(out[0]["capacity"], 0);
        assert_eq!(out[0]["donation"], true);
        assert_eq!(spec["_donationPolicy"]["rtx"], "portal");
        assert_eq!(spec["_excludedNodes"], json!([]));
    }

    #[test]
    fn inference_and_donation_are_separate() {
        let sel = |k: &str| json!({"matchLabels":{"node.kubernetes.io/instance-type":k}});
        let mut spec = json!({"discovery":{"inferenceSelector":sel("dgx-spark"),"donationSelector":sel("amd-strix-halo")}});
        let out = expand(&mut spec, &fleet(), &nvidia_rt(), DonationDefault::Legacy).unwrap();
        assert_eq!(
            (out[1]["inference"].clone(), out[1]["donation"].clone()),
            (json!(true), json!(false))
        );
        assert_eq!(out[2]["joined"], false);
        assert_eq!(spec["_donationPolicy"], json!({"spark-0":"blocked"}));
        assert!(array(&spec["_excludedNodes"]).contains(&json!("strix-0")));
        let mut only = json!({"discovery":{"donationSelector":all()}});
        expand(&mut only, &fleet(), &[], DonationDefault::Legacy).unwrap();
        assert!(array(&only["nodeClasses"]).is_empty());
        spec["discovery"]["inferenceSelector"] = all();
        expand(&mut spec, &fleet(), &[], DonationDefault::Legacy).unwrap();
        assert_eq!(
            spec["_donationPolicy"],
            json!({"spark-0":"blocked","rtx":"blocked","strix-0":"portal"})
        );
    }

    #[test]
    fn exclude_wins_over_manual_and_control_plane_is_skipped() {
        let mut nodes = fleet();
        nodes.push(node(
            "cp",
            json!({"node-role.kubernetes.io/control-plane":"","nvidia.com/gpu.present":"true"}),
            json!({}),
        ));
        nodes.push(node(
            "win",
            json!({"kubernetes.io/os":"windows","nvidia.com/gpu.present":"true"}),
            json!({}),
        ));
        let mut spec = json!({
            "nodeClasses":[{"name":"all","selector":{"matchLabels":{"node.kubernetes.io/instance-type":"dgx-spark"}}}],
            "discovery":{"inferenceSelector":all(),"excludeSelector":{"matchLabels":{"kubernetes.io/os":"linux"}}}
        });
        let out = expand(&mut spec, &nodes, &[], DonationDefault::Legacy).unwrap();
        assert_eq!(spec["_excludedNodes"], json!(["cp", "rtx", "win"]));
        let by = |n: &str| {
            array(&out)
                .iter()
                .find(|r| name_of(r) == n)
                .unwrap()
                .clone()
        };
        assert_eq!(
            (by("rtx")["joined"].clone(), by("rtx")["reason"].clone()),
            (json!(false), json!("Excluded"))
        );
        assert_eq!(by("cp")["reason"], "ControlPlane");
        assert_eq!(by("win")["reason"], "NotLinux");
        assert_eq!(by("spark-0")["reason"], "ManualNodeClass");
        assert_eq!(by("spark-0")["class"], "all");
        // Manual precedence: spark-0 is not in an auto class; strix-0 is.
        assert!(
            array(&spec["nodeClasses"])
                .iter()
                .all(|c| c["_nodes"] != json!(["spark-0"]))
        );
        assert_eq!(class(&spec, "amd-strix-halo")["_nodes"], json!(["strix-0"]));
    }

    #[test]
    fn collision_and_bad_input_are_rejected() {
        let mut spec = json!({"nodeClasses":[{"name":"nvidia","selector":{"matchLabels":{"x":"y"}}}],"discovery":{"inferenceSelector":all()}});
        assert!(
            expand(&mut spec, &fleet(), &[], DonationDefault::Legacy)
                .unwrap_err()
                .to_string()
                .contains("collides")
        );
        // No auto class would be created, so the same name is fine.
        let mut spec = json!({"nodeClasses":[{"name":"nvidia","selector":{"matchLabels":{"x":"y"}}}],"discovery":{}});
        expand(&mut spec, &fleet(), &[], DonationDefault::Legacy).unwrap();
        for bad in [
            json!({"profiles":{"tpu":{}}}),
            json!({"profiles":{"nvidia":{"gpu":{"resourceName":""}}}}),
            json!({"profiles":{"nvidia":{"name":"Bad_Name"}}}),
            json!({"inferenceSelector":"all"}),
            json!({"inferenceSelector":{}}),
            json!({"donationSelector":{"matchLabels":{}}}),
            json!({"inferenceSelector":{"matchExpressions":[]}}),
            json!({"excludeSelector":{}}),
            json!({"inferenceSelector":{"matchExpressions":[{"key":"a","operator":"In"}]}}),
            json!({"inferenceSelector":{"matchExpressions":[{"key":"a","operator":"NotIn","values":[]}]}}),
            json!({"inferenceSelector":{"matchExpressions":[{"key":"a","operator":"Exists","values":["x"]}]}}),
        ] {
            let mut spec = json!({"discovery":bad});
            assert!(expand(&mut spec, &fleet(), &[], DonationDefault::Legacy).is_err());
        }
    }

    #[test]
    fn overrides_variants_and_idempotence() {
        let mut nodes = fleet();
        nodes.push(node(
            "strix-1",
            json!({"node.kubernetes.io/instance-type":"amd-strix-halo"}),
            json!({"amd.com/gpu":"1"}),
        ));
        let mut spec = json!({"discovery":{
            "enabled": true, "inferenceSelector":all(), "storeHostPath":"/store",
            "profiles":{"nvidia":{"name":"rtx2080","diskBudget":"64G","gpu":{"runtimeClassName":""}},
                        "dgx-spark":{"gpu":{"resourceName":"nvidia.com/gb10","supplementalGroups":[7]},"rdma":{"resourceName":""}}}}});
        expand(&mut spec, &nodes, &nvidia_rt(), DonationDefault::Legacy).unwrap();
        let rtx = class(&spec, "rtx2080");
        assert_eq!(
            (rtx["diskBudget"].clone(), rtx["storeHostPath"].clone()),
            (json!("64G"), json!("/store"))
        );
        assert_eq!(rtx["gpu"]["runtimeClassName"], "");
        let spark = class(&spec, "dgx-spark");
        assert_eq!(spark["gpu"]["resourceName"], "nvidia.com/gb10");
        assert_eq!(spark["gpu"]["supplementalGroups"], json!([7]));
        assert_eq!(spark["rdma"]["resourceName"], "");
        // squat vs ROCm plugin on the same profile: two stable, hash-suffixed classes.
        let strix: Vec<_> = array(&spec["nodeClasses"])
            .iter()
            .filter(|c| c["name"].as_str().unwrap().starts_with("amd-strix-halo-"))
            .collect();
        assert_eq!(strix.len(), 2);
        assert!(
            strix
                .iter()
                .any(|c| c["gpu"]["resourceName"] == "amd.com/gpu"
                    && c["gpu"]["supplementalGroups"] == json!([]))
        );
        let before = spec["nodeClasses"].clone();
        expand(&mut spec, &nodes, &nvidia_rt(), DonationDefault::Legacy).unwrap();
        assert_eq!(spec["nodeClasses"], before);
    }

    fn policies(spec: &Value) -> Value {
        spec["_donationPolicy"].clone()
    }

    #[test]
    fn unselected_donation_follows_the_recorded_default() {
        let mut fresh = json!({"discovery":{"inferenceSelector":all()}});
        expand(&mut fresh, &fleet(), &nvidia_rt(), DonationDefault::Portal).unwrap();
        let portal = json!({"rtx":"portal","spark-0":"portal","strix-0":"portal"});
        assert_eq!(policies(&fresh), portal);
        let mut old = json!({"discovery":{"inferenceSelector":all()}});
        let out = expand(&mut old, &fleet(), &nvidia_rt(), DonationDefault::Legacy).unwrap();
        assert_eq!(
            policies(&old),
            json!({"rtx":"legacy","spark-0":"legacy","strix-0":"legacy"})
        );
        // The record decides, not whatever the spec held before.
        assert_eq!(out[0]["donationPolicy"], "legacy");
        assert_eq!(out[0]["donation"], false);
    }

    #[test]
    fn explicit_selector_restricts_under_either_default() {
        let spark = json!({"matchLabels":{"node.kubernetes.io/instance-type":"dgx-spark"}});
        for default in [DonationDefault::Portal, DonationDefault::Legacy] {
            let mut spec =
                json!({"discovery":{"inferenceSelector":all(),"donationSelector":spark}});
            expand(&mut spec, &fleet(), &nvidia_rt(), default).unwrap();
            assert_eq!(
                policies(&spec),
                json!({"rtx":"blocked","spark-0":"portal","strix-0":"blocked"})
            );
        }
    }

    #[test]
    fn exclusion_and_manual_classes_keep_their_meaning() {
        let mut nodes = fleet();
        nodes[0]["metadata"]["labels"]["x/exclude"] = json!("1");
        let mut spec = json!({
            "nodeClasses":[{"name":"hand","selector":{"matchLabels":{"node.kubernetes.io/instance-type":"dgx-spark"}}}],
            "discovery":{"inferenceSelector":all(),"excludeSelector":{"matchLabels":{"x/exclude":"1"}}}});
        expand(&mut spec, &nodes, &nvidia_rt(), DonationDefault::Portal).unwrap();
        // A revoked node has no policy at all and a manual class stays gated by the portal grant.
        assert!(policies(&spec).get("rtx").is_none());
        assert_eq!(policies(&spec)["spark-0"], "portal");
        assert_eq!(policies(&spec)["strix-0"], "portal");
    }

    #[test]
    fn malformed_selectors_never_read_as_absent() {
        for bad in [
            json!({}),
            json!({"matchLabel":{"a":"b"}}),
            json!({"matchLabels":{}}),
            json!({"matchExpressions":[]}),
            json!("all"),
            json!([]),
            json!(0),
        ] {
            let mut spec = json!({"discovery":{"inferenceSelector":all(),"donationSelector":bad}});
            assert!(expand(&mut spec, &fleet(), &[], DonationDefault::Portal).is_err());
        }
    }

    #[test]
    fn forged_policy_is_overwritten() {
        let mut spec = json!({"_donationPolicy":{"rtx":"portal","ghost":"portal"},
            "discovery":{"inferenceSelector":all()}});
        expand(&mut spec, &fleet(), &nvidia_rt(), DonationDefault::Legacy).unwrap();
        assert_eq!(policies(&spec)["rtx"], "legacy");
        assert!(policies(&spec).get("ghost").is_none());
        let mut off = json!({"_donationPolicy":{"x":"portal"},"discovery":{"enabled":false}});
        expand(&mut off, &fleet(), &[], DonationDefault::Portal).unwrap();
        assert_eq!(policies(&off), json!({}));
    }

    #[test]
    fn the_default_is_recorded_once_and_never_widens() {
        let node = json!({"metadata":{"name":"w"}});
        for (status, nodes, want) in [
            (Value::Null, vec![], DonationDefault::Portal),
            (json!({}), vec![], DonationDefault::Portal),
            // an old operator wrote anything, even error conditions only
            (
                json!({"conditions":[{"type":"Ready","status":"False"}]}),
                vec![],
                DonationDefault::Legacy,
            ),
            (json!({"mode":"Offline"}), vec![], DonationDefault::Legacy),
            // leftover nodes with a wiped status
            (Value::Null, vec![node], DonationDefault::Legacy),
        ] {
            assert_eq!(recorded_default(&status), None);
            assert_eq!(initial_default(&status, &nodes), want, "{status}");
        }
        assert_eq!(
            recorded_default(&json!({"donationDefault":"Portal","conditions":[]})),
            Some(DonationDefault::Portal)
        );
        for odd in [
            json!("Legacy"),
            json!("portal"),
            json!("Other"),
            json!(7),
            json!({}),
        ] {
            assert_eq!(
                recorded_default(&json!({"donationDefault":odd})),
                Some(DonationDefault::Legacy)
            );
        }
    }
}
