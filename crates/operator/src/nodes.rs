use crate::{Context, array, condition, infra, name, owned, ready};
use anyhow::Result;
use chrono::{DateTime, Utc};
use futures::{StreamExt, stream};
use kindling_api::LABEL_NODE_CLASS;
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};

pub fn matches(selector: &Value, labels: &Value) -> bool {
    selector["matchLabels"]
        .as_object()
        .into_iter()
        .flatten()
        .all(|(k, v)| labels[k] == *v)
        && array(&selector["matchExpressions"]).iter().all(|expr| {
            let Some(key) = expr["key"].as_str() else {
                return false;
            };
            let value = &labels[key];
            match expr["operator"].as_str() {
                Some("In") => array(&expr["values"]).contains(value),
                Some("NotIn") => !array(&expr["values"]).contains(value),
                Some("Exists") => !value.is_null(),
                Some("DoesNotExist") => value.is_null(),
                _ => false,
            }
        })
}

fn node_class<'a>(spec: &'a Value, node: &Value) -> Option<&'a Value> {
    let id = &node["metadata"]["name"];
    if array(&spec["_excludedNodes"]).contains(id) {
        return None;
    }
    array(&spec["nodeClasses"]).iter().find(|class| {
        if let Some(names) = class.get("_nodes") {
            array(names).contains(id)
        } else {
            matches(&class["selector"], &node["metadata"]["labels"])
        }
    })
}

pub async fn join(ctx: &Context, spec: &Value, kube_nodes: &[Value]) -> Result<Vec<Value>> {
    let mut known: HashMap<_, _> = ctx
        .list("KindlingNode")
        .await?
        .into_iter()
        .map(|n| (name(&n).to_owned(), n))
        .collect();
    let mut nodes = vec![];
    for n in kube_nodes {
        let id = name(n);
        let labels = &n["metadata"]["labels"];
        let class = node_class(spec, n);
        let label = class.map(|c| &c["name"]).unwrap_or(&Value::Null);
        if labels[LABEL_NODE_CLASS] != *label {
            ctx.patch(
                "Node",
                id,
                json!({"metadata":{"labels":{LABEL_NODE_CLASS:label}}}),
            )
            .await?;
        }
        let prev = known.remove(id);
        if class.is_none() {
            if prev.is_some_and(|o| owned(&o, n)) {
                ctx.delete("KindlingNode", id, false).await?;
            }
            continue;
        }
        let mut obj = match prev {
            Some(o) if owned(&o, n) => o,
            Some(_) => continue,
            None => {
                ctx.apply(n,json!({"kind":"KindlingNode","metadata":{"name":id},"spec":{"schedulable":true}})).await?;
                let Some(o) = ctx.get("KindlingNode", id).await? else {
                    continue;
                };
                o
            }
        };
        let addr = array(&n["status"]["addresses"])
            .iter()
            .find(|a| a["type"] == "InternalIP")
            .and_then(|a| a["address"].as_str())
            .unwrap_or_default();
        let s = &mut obj["status"];
        let live = s["live"]["observedAt"]
            .as_str()
            .and_then(|v| DateTime::parse_from_rfc3339(v).ok())
            .is_some_and(|t| (0..=60).contains(&(Utc::now().timestamp() - t.timestamp())));
        let ok = ready(n) && live;
        s["nodeClass"] = label.clone();
        s["address"] = json!(addr);
        s["conditions"] = json!([condition(
            s,
            "Ready",
            ok,
            if ok {
                "Reporting"
            } else if !ready(n) {
                "NodeNotReady"
            } else {
                "StaleTelemetry"
            }
        )]);
        // A kubelet cordon must not overwrite the administrator's KindlingNode setting.
        if n["spec"]["unschedulable"] == true {
            obj["spec"]["schedulable"] = false.into();
        }
        nodes.push(obj);
    }
    Ok(nodes)
}

async fn probe(ctx: &Context, addr: &str, port: u16) -> Option<Value> {
    let ip = addr.parse::<std::net::IpAddr>().ok()?;
    let url = format!("http://{}/status", std::net::SocketAddr::new(ip, port));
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

#[derive(Default)]
pub struct Reports {
    pub loaders: HashMap<String, Value>,
    /// The seed root loader's status; `None` without a seed or while it does not answer.
    pub root: Option<Value>,
    mesh: HashMap<String, Value>,
    last: Option<std::time::Instant>,
}
impl Reports {
    pub async fn refresh(
        &mut self,
        ctx: &Context,
        nodes: &mut [Value],
        pods: &[Value],
        spec: &Value,
    ) {
        let mentat = spec["mentat"]["enabled"] != false;
        if self
            .last
            .is_none_or(|t| t.elapsed() >= Duration::from_secs(15))
        {
            let mut probes = stream::iter(nodes.iter().map(|n| async move {
                let addr = n["status"]["address"].as_str().unwrap_or_default();
                // Pod-network loaders do not bind to the node's InternalIP.
                let loader = pods
                    .iter()
                    .find(|p| {
                        p["metadata"]["labels"]["app.kubernetes.io/name"] == infra::LOADER_NAME
                            && p["metadata"]["labels"]["kindlingai.dev/role"] == "peer"
                            && p["spec"]["nodeName"] == name(n)
                            && p["metadata"]["deletionTimestamp"].is_null()
                    })
                    .and_then(|p| p["status"]["podIP"].as_str())
                    .unwrap_or(addr);
                let (l, m) = tokio::join!(probe(ctx, loader, 7762), async {
                    if mentat {
                        probe(ctx, addr, 6380).await
                    } else {
                        None
                    }
                });
                (name(n).to_owned(), l, m)
            }))
            .buffer_unordered(16);
            let root_ip = pods
                .iter()
                .find(|p| {
                    p["metadata"]["labels"]["app.kubernetes.io/name"] == infra::LOADER_NAME
                        && p["metadata"]["labels"]["kindlingai.dev/role"] == "root"
                        && p["metadata"]["deletionTimestamp"].is_null()
                })
                .and_then(|p| p["status"]["podIP"].as_str())
                .map(str::to_owned);
            self.root = match root_ip {
                Some(ip) => probe(ctx, &ip, 7762).await,
                None => None,
            };
            self.loaders.clear();
            self.mesh.clear();
            while let Some((id, l, m)) = probes.next().await {
                if let Some(l) = l {
                    self.loaders.insert(id.clone(), l);
                }
                if let Some(m) = m {
                    self.mesh.insert(id, m);
                }
            }
            self.last = Some(std::time::Instant::now());
        }
        for n in nodes {
            let m = self.mesh.get(name(n));
            let seen = m
                .and_then(|s| s["peers"].as_object())
                .into_iter()
                .flat_map(|p| p.values())
                .filter(|p| p["alive"] == true)
                .count();
            n["status"]["components"] = json!({"modelLoader":{"state":if self.loaders.contains_key(name(n)){"ready"}else{"unknown"}},"mentat":{"state":if !mentat{"disabled"}else if m.is_some(){"ready"}else{"unknown"},"peersSeen":seen,"headNodeId":m.and_then(|s|s["head_node_id"].as_str()).unwrap_or_default()}});
            if let Some(c) = self.loaders.get(name(n)).and_then(|l| cache(&l["disk"])) {
                n["status"]["components"]["modelLoader"]["cache"] = c;
            }
        }
    }
}

/// `status.components.modelLoader.cache` from `/status.disk`; `None` unless the three sizes are
/// non-negative integers.
fn cache(disk: &Value) -> Option<Value> {
    let size = |k: &str| disk[k].as_u64();
    let mut c = json!({"usedBytes":size("used_bytes")?,"budgetBytes":size("budget_bytes")?,
        "evictableBytes":size("evictable_bytes")?});
    for (from, to) in [
        ("min_free_bytes", "minFreeBytes"),
        ("evicted_bytes", "evictedBytes"),
    ] {
        if let Some(v) = size(from) {
            c[to] = json!(v);
        }
    }
    Some(c)
}

pub async fn save(ctx: &Context, nodes: &[Value]) -> Result<()> {
    for n in nodes {
        let mut status = n["status"].clone();
        if let Some(obj) = status.as_object_mut() {
            for field in ["inventory", "live", "net", "catalog"] {
                obj.remove(field);
            }
            if status_is_agent(n) {
                obj.remove("encoder");
            }
        }
        ctx.status(n, status).await?;
    }
    Ok(())
}
fn status_is_agent(n: &Value) -> bool {
    n["status"]["encoder"]["kind"] != "contribution"
}

pub fn hosting_ranks(node: &mut Value, pods: &[Value]) -> bool {
    if !pods.iter().any(|pod| {
        pod["spec"]["nodeName"] == name(node)
            && pod["metadata"]["labels"]["kindlingai.dev/rank"].is_string()
            && pod["spec"]["hostNetwork"] == true
    }) {
        return false;
    }
    let pending = condition(&node["status"], "MentatUpdatePending", true, "HostingRanks");
    node["status"]["conditions"]
        .as_array_mut()
        .unwrap()
        .push(pending);
    true
}

pub async fn roll(
    ctx: &Context,
    rendered: &[Value],
    pods: &[Value],
    nodes: &mut [Value],
) -> Result<()> {
    let mesh: Vec<_> = pods
        .iter()
        .filter(|p| p["metadata"]["labels"]["app.kubernetes.io/name"] == infra::MENTAT_NAME)
        .collect();
    let mut updating = mesh.len() != nodes.len()
        || mesh
            .iter()
            .any(|p| !ready(p) || !p["metadata"]["deletionTimestamp"].is_null());
    for p in mesh {
        let id = &p["spec"]["nodeName"];
        let Some(node) = nodes.iter_mut().find(|n| name(n) == id) else {
            continue;
        };
        let Some(ds) = rendered.iter().find(|ds| {
            ds["kind"] == "DaemonSet"
                && array(&p["metadata"]["ownerReferences"]).iter().any(|r| {
                    r["controller"] == true && r["kind"] == "DaemonSet" && r["name"] == name(ds)
                })
        }) else {
            continue;
        };
        let current = &p["metadata"]["annotations"];
        let target = &ds["spec"]["template"]["metadata"]["annotations"];
        let tags = |a: &Value| {
            infra::mentat_node_hash(
                a[infra::MENTAT_IFACES_HASHES].as_str().unwrap_or_default(),
                name(node),
            )
        };
        if current[infra::TEMPLATE_HASH] == target[infra::TEMPLATE_HASH]
            && (current[infra::MENTAT_IFACES_HASHES] == target[infra::MENTAT_IFACES_HASHES]
                || tags(current) == tags(target))
        {
            continue;
        }
        if !hosting_ranks(node, pods) && !updating {
            ctx.delete("Pod", name(p), false).await?;
            updating = true;
        }
    }
    Ok(())
}

#[test]
fn loader_disk_becomes_live_cache() {
    let c = cache(&json!({"budget_bytes":10,"used_bytes":7,"evictable_bytes":3,"evicted_bytes":1}));
    assert_eq!(
        c,
        Some(json!({"usedBytes":7,"budgetBytes":10,"evictableBytes":3,"evictedBytes":1}))
    );
    assert_eq!(
        cache(&json!({"budget_bytes":10,"used_bytes":-1,"evictable_bytes":0})),
        None
    );
    assert_eq!(cache(&json!({"budget_bytes":10,"used_bytes":7})), None);
    assert_eq!(cache(&Value::Null), None);
}

#[test]
fn auto_classes_only_join_listed_nodes_and_exclusion_wins() {
    let spec = json!({"nodeClasses":[
        {"name":"manual","selector":{"matchLabels":{"pool":"manual"}}},
        {"name":"auto","selector":{},"_nodes":["worker","blocked"]}
    ],"_excludedNodes":["blocked"]});
    let node = |id, pool| json!({"metadata":{"name":id,"labels":{"pool":pool}}});
    assert_eq!(
        node_class(&spec, &node("worker", "")).unwrap()["name"],
        "auto"
    );
    assert!(node_class(&spec, &node("other", "")).is_none());
    assert!(node_class(&spec, &node("blocked", "manual")).is_none());
}

#[test]
fn node_selector() {
    let s = json!({"matchLabels":{"gpu":"a"},"matchExpressions":[{"key":"role","operator":"NotIn","values":["control"]}]});
    assert!(matches(&s, &json!({"gpu":"a"})));
    assert!(!matches(&s, &json!({"gpu":"a","role":"control"})));
}
