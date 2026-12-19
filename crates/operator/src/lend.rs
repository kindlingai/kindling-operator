//! One ConfigMap per lending session, retained through failure until the portal drops it.
use crate::{Context, array, class, model_pod::ANN_NODE, name, owned, placement, ready};
use anyhow::Result;
use kindling_api::LABEL_MODEL;
use kube::Api;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const SESSION: &str = "kindlingai.dev/lend-session";

fn suffix(id: &str) -> Option<&str> {
    id.strip_prefix("ls_")
        .filter(|s| s.len() == 16 && s.bytes().all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f')))
}

fn plan(
    spec: &Value,
    nodes: &[Value],
    pods: &[Value],
    lend: &Value,
    session: &Value,
) -> Result<usize, &'static str> {
    let label = session["label"].as_str().unwrap_or_default();
    if !lend["relay_public_key"]
        .as_str()
        .is_some_and(|k| k.starts_with("ssh-ed25519 "))
        || !session["image"]
            .as_str()
            .is_some_and(|s| s.starts_with("ghcr.io/kindlingai/lend:"))
        || !(1..=27).contains(&label.len())
        || label.starts_with('-')
        || label.ends_with('-')
        || !label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err("invalid");
    }
    nodes
        .iter()
        .enumerate()
        .filter(|(_, n)| {
            let status = &n["status"];
            let gpu = &class(spec, n)["gpu"];
            let resource = match gpu["access"].as_str().unwrap_or("Resource") {
                "Resource" if gpu["resourceName"].as_str().is_some_and(|r| !r.is_empty()) => {
                    gpu["resourceName"].as_str()
                }
                "Runtime"
                    if gpu["runtimeClassName"]
                        .as_str()
                        .is_some_and(|r| !r.is_empty()) =>
                {
                    None
                }
                _ => return false,
            };
            array(&lend["nodes"]).contains(&n["metadata"]["name"])
                && status["nodeClass"] == session["class"]
                && ready(n)
                && n["spec"]["schedulable"].as_bool().unwrap_or(true)
                && status["reservedFor"]
                    .as_str()
                    .unwrap_or_default()
                    .is_empty()
                && !pods.iter().any(|p| {
                    if gone(Some(&p["status"]["phase"])) {
                        return false;
                    }
                    p["metadata"]["annotations"][ANN_NODE] == name(n)
                        || (p["spec"]["nodeName"] == name(n)
                            && (p["metadata"]["labels"][LABEL_MODEL].is_string()
                                || p["metadata"]["labels"][SESSION].is_string()
                                || (gpu["access"] == "Runtime"
                                    && p["spec"]["runtimeClassName"] == gpu["runtimeClassName"])
                                || resource.is_some_and(|r| placement::requested(p, r) > 0)))
                })
        })
        .min_by_key(|(_, n)| name(n))
        .map(|(i, _)| i)
        .ok_or("no_idle_node")
}

fn pod(ns: &str, cm: &Value, session: &Value, cls: &Value) -> Value {
    let gpu = &cls["gpu"];
    let mut resources = json!({"requests":{},"limits":{}});
    if gpu["access"].as_str().unwrap_or("Resource") == "Resource"
        && let Some(r) = gpu["resourceName"].as_str()
    {
        resources["limits"][r] = json!(1);
    }
    if let Some(bytes) = session["memory_bytes"].as_u64() {
        resources["requests"]["memory"] = json!(bytes.to_string());
        resources["limits"]["memory"] = json!(bytes.to_string());
    }
    let mut p = json!({
        "apiVersion":"v1","kind":"Pod",
        "metadata":{"namespace":ns,"name":name(cm),"labels":{SESSION:session["id"]}},
        "spec":{
            "hostname":session["label"],"restartPolicy":"Never","automountServiceAccountToken":false,"enableServiceLinks":false,
            "affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{
                "nodeSelectorTerms":[{"matchExpressions":[{"key":"kubernetes.io/hostname","operator":"In",
                    "values":[cm["metadata"]["annotations"][ANN_NODE]]}]}]}}},
            "containers":[{"name":"lend","image":session["image"],"resources":resources,
                "securityContext":{"allowPrivilegeEscalation":false,"seccompProfile":{"type":"RuntimeDefault"},"capabilities":{"drop":["ALL"],
                    "add":["CHOWN","DAC_OVERRIDE","FOWNER","SETUID","SETGID","SYS_CHROOT","KILL","AUDIT_WRITE","NET_BIND_SERVICE"]}},
                "volumeMounts":[{"name":"work","mountPath":"/work"},{"name":"session","mountPath":"/run/kindling","readOnly":true}]}],
            "volumes":[{"name":"work","emptyDir":{}},{"name":"session","configMap":{"name":name(cm)}}]
        }
    });
    if gpu["access"] == "Runtime" {
        p["spec"]["containers"][0]["env"] = json!([
            {"name":"NVIDIA_VISIBLE_DEVICES","value":"all"},
            {"name":"NVIDIA_DRIVER_CAPABILITIES","value":"compute,utility"}
        ]);
    }
    let groups = array(&gpu["supplementalGroups"]);
    if !groups.is_empty() {
        p["spec"]["securityContext"] = json!({"supplementalGroups":groups});
    }
    if !array(&cls["tolerations"]).is_empty() {
        p["spec"]["tolerations"] = cls["tolerations"].clone();
    }
    if let Some(rc) = gpu["runtimeClassName"].as_str().filter(|s| !s.is_empty()) {
        p["spec"]["runtimeClassName"] = json!(rc);
    }
    p
}

fn eviction(s: &Value, now: i64, available: Option<u64>, stored: &Value) -> (Value, Option<Value>) {
    let mut next = stored.clone();
    let mut consider = |reason: &str, deadline: i64, grace: i64| {
        if next["deadline"].as_i64().is_none_or(|d| deadline < d) {
            next = json!({"reason":reason,"deadline":deadline,"grace_s":grace});
        }
    };
    if s["evict"]["reason"] == "reclaim"
        && let Some(deadline) = s["evict"]["deadline"].as_i64()
    {
        consider("reclaim", deadline, 120);
    }
    if let Some(expires) = s["expires_at"].as_i64()
        && now >= expires - 120
    {
        consider("expired", expires, 120);
    }
    if available.is_some_and(|bytes| (1..2 << 30).contains(&bytes)) {
        consider("low_memory", now + 10, 10);
    }
    let ended = next["deadline"]
        .as_i64()
        .filter(|&d| now >= d)
        .map(|_| json!({"state":"stopped","reason":next["reason"]}));
    (next, ended)
}

fn failed(reason: &str) -> Value {
    json!({"state":"failed","reason":reason})
}

fn record(hex: &str, lend: &Value, s: &Value, placement: Result<&str, &str>) -> Value {
    let id = &s["id"];
    let key = format!("kindling-lend-{hex}");
    let mut cm = json!({"kind":"ConfigMap","metadata":{"name":key,"annotations":{SESSION:id}}});
    match placement {
        Ok(node) => {
            cm["metadata"]["annotations"][ANN_NODE] = json!(node);
            cm["data"] = json!({"authorized_keys":lend["relay_public_key"],
                "session.json":json!({"session_id":id,"label":s["label"],"expires_at":s["expires_at"]}).to_string()});
        }
        Err(reason) => cm["data"] = json!({"ended":failed(reason).to_string()}),
    }
    cm
}

pub async fn records(ctx: &Context, cluster: &Value) -> Result<BTreeMap<String, Value>> {
    Ok(ctx
        .list("ConfigMap")
        .await?
        .into_iter()
        .filter(|cm| name(cm).starts_with("kindling-lend-") && owned(cm, cluster))
        .filter_map(|cm| {
            Some((
                cm["metadata"]["annotations"][SESSION].as_str()?.to_owned(),
                cm,
            ))
        })
        .collect())
}

fn pod_status<'a>(cm: &Value, pods: &'a [Value]) -> Option<&'a Value> {
    pods.iter()
        .find(|p| {
            name(p) == name(cm)
                && p["metadata"]["labels"][SESSION] == cm["metadata"]["annotations"][SESSION]
        })
        .map(|p| &p["status"])
}

fn gone(phase: Option<&Value>) -> bool {
    phase.is_none() || matches!(phase.and_then(Value::as_str), Some("Failed" | "Succeeded"))
}

pub fn report(records: &BTreeMap<String, Value>, pods: &[Value]) -> Result<Vec<Value>> {
    let mut sessions = Vec::new();
    for (id, cm) in records {
        if suffix(id).is_none() {
            continue;
        }
        let key = &cm["data"]["host_key"];
        let phase = pod_status(cm, pods).map(|status| &status["phase"]);
        let state = if let Some(end) = cm["data"]["ended"].as_str() {
            serde_json::from_str(end)?
        } else if gone(phase) {
            failed("pod_gone")
        } else if let Some(raw) = cm["data"]["eviction.json"].as_str() {
            let eviction: Value = serde_json::from_str(raw)?;
            json!({"state":"evicting","reason":eviction["reason"]})
        } else if phase.is_some_and(|v| v == "Running") && key.is_string() {
            json!({"state":"running"})
        } else {
            json!({"state":"starting"})
        };
        sessions.push(
            json!({"id":id, "node":cm["metadata"]["annotations"][ANN_NODE],
            "host_key":key, "state":state["state"], "reason":state["reason"]}),
        );
    }
    Ok(sessions)
}

fn host_key(log: &str) -> Option<&str> {
    log.lines().find(|line| {
        line.strip_prefix("ssh-ed25519 ").is_some_and(|s| {
            !s.is_empty()
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'='))
        })
    })
}

// A deletion request does not free the GPU until the Pod has actually stopped.
fn reservation(current: &str, session: Option<&str>, pods: &[Value]) -> Option<String> {
    if let Some(id) = current.strip_prefix("lend/") {
        if pods
            .iter()
            .any(|p| p["metadata"]["labels"][SESSION] == id && !gone(Some(&p["status"]["phase"])))
        {
            return Some(current.to_owned());
        }
    } else if !current.is_empty() {
        return Some(current.to_owned());
    }
    session.map(|id| format!("lend/{id}"))
}

pub type Tunnels = BTreeMap<String, (String, tokio::task::JoinHandle<()>)>;

fn tunnel_targets<'a>(
    sessions: &'a [Value],
    records: &BTreeMap<String, Value>,
    pods: &[Value],
) -> BTreeMap<&'a str, (String, &'a str, &'a str)> {
    sessions
        .iter()
        .filter_map(|s| {
            let id = s["id"].as_str()?;
            suffix(id)?;
            let cm = records.get(id)?;
            let status = pod_status(cm, pods)?;
            if status["phase"] != "Running"
                || !cm["data"]["host_key"].is_string()
                || !cm["data"]["ended"].is_null()
            {
                return None;
            }
            let ip = status["podIP"].as_str()?.parse().ok()?;
            let target = std::net::SocketAddr::new(ip, 22).to_string();
            Some((id, (target, s["label"].as_str()?, s["token"].as_str()?)))
        })
        .collect()
}

pub async fn reconcile(
    ctx: &Context,
    cluster: &Value,
    nodes: &mut [Value],
    pods: &[Value],
    desired: &Value,
    tunnels: &mut Tunnels,
) -> Result<()> {
    let spec = &cluster["spec"];
    let lend = if spec["lend"]["enabled"] == true {
        &desired["lend"]
    } else {
        &Value::Null
    };
    let sessions = array(&lend["sessions"]);
    let mut records = records(ctx, cluster).await?;
    let now = chrono::Utc::now().timestamp();
    let wanted = |id: &str| {
        suffix(id)?;
        sessions.iter().find(|s| s["id"] == id)
    };
    for p in pods {
        if let Some(id) = p["metadata"]["labels"][SESSION].as_str()
            && owned(p, cluster)
            && (wanted(id).is_none() || gone(Some(&p["status"]["phase"])))
        {
            ctx.delete("Pod", name(p), false).await?;
        }
    }
    for n in nodes.iter_mut() {
        let current = n["status"]["reservedFor"].as_str().unwrap_or_default();
        if current.starts_with("lend/")
            && reservation(current, None, pods).is_none()
            && let Some(status) = n["status"].as_object_mut()
        {
            status.remove("reservedFor");
        }
    }
    let params = kube::api::LogParams {
        limit_bytes: Some(4096),
        ..Default::default()
    };
    let api: Api<k8s_openapi::api::core::v1::Pod> = Api::namespaced(ctx.client.clone(), &ctx.ns);
    for (id, cm) in &mut records {
        let Some(s) = wanted(id) else {
            ctx.delete("ConfigMap", name(cm), false).await?;
            continue;
        };
        if !cm["data"]["ended"].is_null() {
            continue;
        }
        let phase = pod_status(cm, pods).map(|status| &status["phase"]);
        if gone(phase) {
            ctx.patch(
                "ConfigMap",
                name(cm),
                json!({"data":{"ended":failed("pod_gone").to_string()}}),
            )
            .await?;
            continue;
        }
        let mut available = None;
        if let Some(n) = nodes
            .iter_mut()
            .find(|n| cm["metadata"]["annotations"][ANN_NODE] == name(n))
        {
            let current = n["status"]["reservedFor"].as_str().unwrap_or_default();
            n["status"]["reservedFor"] = json!(reservation(current, Some(id), pods));
            available = n["status"]["live"]["hostAvailableBytes"].as_u64();
        }
        let stored = cm["data"]["eviction.json"]
            .as_str()
            .map(serde_json::from_str)
            .transpose()?
            .unwrap_or(Value::Null);
        let (next, ended) = eviction(s, now, available, &stored);
        if next != stored {
            ctx.patch(
                "ConfigMap",
                name(cm),
                json!({"data":{"eviction.json":next.to_string()}}),
            )
            .await?;
            ctx.patch(
                "Pod",
                name(cm),
                json!({"metadata":{"annotations":{
                    "kindlingai.dev/lend-evict":next["deadline"].to_string()
                }}}),
            )
            .await?;
        }
        if let Some(end) = ended {
            match api
                .delete(
                    name(cm),
                    &kube::api::DeleteParams::default().grace_period(10),
                )
                .await
            {
                Ok(_) => (),
                Err(kube::Error::Api(e)) if e.code == 404 => (),
                Err(e) => return Err(e.into()),
            }
            cm["data"]["ended"] = json!(end.to_string());
            ctx.patch(
                "ConfigMap",
                name(cm),
                json!({"data":{"ended":cm["data"]["ended"]}}),
            )
            .await?;
            continue;
        }
        if phase.is_some_and(|v| v == "Running")
            && cm["data"]["host_key"].is_null()
            && let Ok(Ok(log)) = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                api.logs(name(cm), &params),
            )
            .await
            && let Some(key) = host_key(&log)
        {
            ctx.patch("ConfigMap", name(cm), json!({"data":{"host_key":key}}))
                .await?;
            cm["data"]["host_key"] = json!(key);
        }
    }
    let relay = lend["relay_url"].as_str();
    let targets = tunnel_targets(sessions, &records, pods);
    tunnels.retain(|id, (target, task)| {
        let keep = relay.is_some()
            && !task.is_finished()
            && targets
                .get(id.as_str())
                .is_some_and(|(addr, _, _)| addr == target);
        if !keep {
            task.abort();
        }
        keep
    });
    if let Some(url) = relay {
        for (id, (target, label, token)) in targets {
            tunnels.entry(id.to_owned()).or_insert_with(|| {
                let task = tokio::spawn(kindling::lend_tunnel::run_tunnel(
                    url.to_owned(),
                    id.to_owned(),
                    label.to_owned(),
                    token.to_owned(),
                    target.clone(),
                ));
                (target, task)
            });
        }
    }
    let mut seen: BTreeSet<_> = records.keys().map(String::as_str).collect();
    let mut slots = None;
    for s in sessions {
        let id = s["id"].as_str().unwrap_or_default();
        let Some(hex) = suffix(id) else { continue };
        if !seen.insert(id) {
            continue;
        }
        let slots = match &slots {
            Some(pods) => pods,
            None => slots.insert(ctx.all_pods().await?),
        };
        let choice = plan(spec, nodes, slots, lend, s);
        let cm = record(hex, lend, s, choice.map(|i| name(&nodes[i])));
        ctx.apply(cluster, cm.clone()).await?;
        if let Ok(i) = choice {
            let current = nodes[i]["status"]["reservedFor"]
                .as_str()
                .unwrap_or_default();
            nodes[i]["status"]["reservedFor"] = json!(reservation(current, Some(id), pods));
            ctx.apply(cluster, pod(&ctx.ns, &cm, s, class(spec, &nodes[i])))
                .await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session() -> Value {
        json!({"id":"ls_0123456789abcdef","class":"gpu","label":"gpu-123","image":"ghcr.io/kindlingai/lend:cuda","memory_bytes":null,"expires_at":123})
    }

    fn gpu_class() -> Value {
        json!({"name":"gpu","gpu":{"access":"Resource","resourceName":"nvidia.com/gpu","runtimeClassName":"nvidia"},
            "tolerations":[{"key":"gpu","operator":"Exists"}]})
    }

    #[test]
    fn session_pod() {
        let mut s = session();
        let cls = gpu_class();
        let cm = record(
            "0123456789abcdef",
            &json!({"relay_public_key":"ssh-ed25519 AAAA"}),
            &s,
            Ok("a"),
        );
        assert_eq!(cm["data"]["authorized_keys"], "ssh-ed25519 AAAA");
        assert_eq!(
            serde_json::from_str::<Value>(cm["data"]["session.json"].as_str().unwrap()).unwrap(),
            json!({"session_id":s["id"],"label":"gpu-123","expires_at":123})
        );
        let p = pod("ns", &cm, &s, &cls);
        assert_eq!(name(&p), "kindling-lend-0123456789abcdef");
        assert_eq!(p["metadata"]["labels"][SESSION], s["id"]);
        let spec = &p["spec"];
        assert_eq!(spec["hostname"], "gpu-123");
        assert_eq!(spec["restartPolicy"], "Never");
        assert_eq!(spec["automountServiceAccountToken"], false);
        assert_eq!(spec["enableServiceLinks"], false);
        assert_eq!(spec["runtimeClassName"], "nvidia");
        assert_eq!(spec["tolerations"], cls["tolerations"]);
        assert_eq!(
            spec["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
                [0]["matchExpressions"][0],
            json!({"key":"kubernetes.io/hostname","operator":"In","values":["a"]})
        );
        let c = &spec["containers"][0];
        assert_eq!(
            c["securityContext"],
            json!({"allowPrivilegeEscalation":false,"seccompProfile":{"type":"RuntimeDefault"},"capabilities":{"drop":["ALL"],
            "add":["CHOWN","DAC_OVERRIDE","FOWNER","SETUID","SETGID","SYS_CHROOT","KILL","AUDIT_WRITE","NET_BIND_SERVICE"]}})
        );
        assert_eq!(
            c["resources"],
            json!({"limits":{"nvidia.com/gpu":1},"requests":{}})
        );
        assert_eq!(spec["volumes"][0]["emptyDir"], json!({}));
        assert_eq!(spec["volumes"][1]["configMap"], json!({"name":name(&p)}));
        assert_eq!(
            c["volumeMounts"],
            json!([{"name":"work","mountPath":"/work"},{"name":"session","mountPath":"/run/kindling","readOnly":true}])
        );
        assert!(c["env"].is_null());
        let runtime = json!({"gpu":{"access":"Runtime","runtimeClassName":"nvidia","supplementalGroups":[44,109]}});
        let runtime_pod = pod("ns", &cm, &s, &runtime);
        assert_eq!(
            runtime_pod["spec"]["securityContext"]["supplementalGroups"],
            json!([44, 109])
        );
        assert_eq!(
            runtime_pod["spec"]["containers"][0]["env"],
            json!([
                {"name":"NVIDIA_VISIBLE_DEVICES","value":"all"},
                {"name":"NVIDIA_DRIVER_CAPABILITIES","value":"compute,utility"}
            ])
        );
        s["memory_bytes"] = json!(4294967296u64);
        assert_eq!(
            pod("ns", &cm, &s, &cls)["spec"]["containers"][0]["resources"],
            json!({"limits":{"nvidia.com/gpu":1,"memory":"4294967296"},"requests":{"memory":"4294967296"}})
        );
    }

    #[test]
    fn first_idle_node() {
        let mut spec = json!({"nodeClasses":[gpu_class()]});
        let mut nodes:Vec<_>=["a","b","c","d","e","f","g","h","z","i"].iter().map(|n|json!({
            "metadata":{"name":n},"status":{"nodeClass":"gpu","conditions":[{"type":"Ready","status":"True"}]}})).collect();
        let lend = json!({"relay_public_key":"ssh-ed25519 AAAA","nodes":["z","b","c","d","e","f","g","h","i"]});
        nodes[1]["status"]["nodeClass"] = json!("other");
        nodes[2]["status"]["reservedFor"] = json!("contribution/1");
        nodes[3]["spec"]["schedulable"] = json!(false);
        nodes[4]["status"]["conditions"] = json!([]);
        let pods = [
            json!({"spec":{"nodeName":"f"},"metadata":{"labels":{LABEL_MODEL:"m"}}}),
            json!({"spec":{"nodeName":"g"},"metadata":{"labels":{SESSION:"other"}}}),
            json!({"spec":{"nodeName":"h","initContainers":[{"resources":{"requests":{"nvidia.com/gpu":"1"}}}]}}),
        ];
        assert_eq!(plan(&spec, &nodes, &pods, &lend, &session()), Ok(9));
        nodes[9]["status"]["reservedFor"] = json!("lend/other");
        assert_eq!(plan(&spec, &nodes, &pods, &lend, &session()), Ok(8));
        let choice = plan(&spec, &nodes[..8], &pods, &lend, &session());
        assert_eq!(choice, Err("no_idle_node"));
        assert_eq!(
            record(
                "0123456789abcdef",
                &lend,
                &session(),
                choice.map(|i| name(&nodes[i]))
            )["data"],
            json!({"ended":failed("no_idle_node").to_string()})
        );
        spec["nodeClasses"][0]["gpu"] = json!({"access":"Runtime"});
        assert_eq!(
            plan(&spec, &nodes, &pods, &lend, &session()),
            Err("no_idle_node")
        );
        spec["nodeClasses"][0]["gpu"]["runtimeClassName"] = json!("nvidia");
        assert_eq!(plan(&spec, &nodes, &[], &lend, &session()), Ok(5));
        let mut busy = [
            json!({"spec":{"nodeName":"f","runtimeClassName":"nvidia"}}),
            json!({"metadata":{"annotations":{ANN_NODE:"g"}},"status":{"phase":"Pending"}}),
        ];
        assert_eq!(plan(&spec, &nodes, &busy[..1], &lend, &session()), Ok(6));
        assert_eq!(plan(&spec, &nodes, &busy, &lend, &session()), Ok(7));
        busy[0]["status"]["phase"] = json!("Succeeded");
        busy[1]["status"]["phase"] = json!("Failed");
        assert_eq!(plan(&spec, &nodes, &busy, &lend, &session()), Ok(5));
    }

    #[test]
    fn invalid_sessions() {
        assert_eq!(suffix("bad/id"), None);
        assert_eq!(suffix("ls_0123456789abcdeF"), None);
        for key in [
            Value::Null,
            json!(42),
            json!("ssh-rsa AAAA"),
            json!("ssh-ed25519"),
        ] {
            assert_eq!(
                plan(
                    &Value::Null,
                    &[],
                    &[],
                    &json!({"relay_public_key":key}),
                    &session()
                ),
                Err("invalid")
            );
        }
        let lend = json!({"relay_public_key":"ssh-ed25519 AAAA"});
        for (field, value) in [
            ("image", "ghcr.io/kindlingai/lend-other:cuda"),
            ("label", "bad-"),
            ("label", "-bad"),
            ("label", "abcdefghijklmnopqrstuvwxyz12"),
        ] {
            let mut s = session();
            s[field] = json!(value);
            assert_eq!(plan(&Value::Null, &[], &[], &lend, &s), Err("invalid"));
        }
    }

    #[test]
    fn reservations() {
        assert_eq!(reservation("", Some("x"), &[]).as_deref(), Some("lend/x"));
        assert_eq!(
            reservation("contribution/y", Some("x"), &[]).as_deref(),
            Some("contribution/y")
        );
        let mut pods = [
            json!({"metadata":{"labels":{SESSION:"x"},"deletionTimestamp":"2026-01-01T00:00:00Z"},"status":{"phase":"Running"}}),
        ];
        assert_eq!(
            reservation("lend/x", None, &pods).as_deref(),
            Some("lend/x")
        );
        assert_eq!(reservation("lend/x", None, &[]), None);
        for phase in ["Failed", "Succeeded"] {
            pods[0]["status"]["phase"] = json!(phase);
            assert_eq!(reservation("lend/x", None, &pods), None);
        }
    }

    #[test]
    fn eviction_deadlines() {
        let mut s = session();
        for available in [None, Some(0), Some(2 << 30)] {
            assert_eq!(
                eviction(&s, 2, available, &Value::Null),
                (Value::Null, None)
            );
        }
        let expired = json!({"reason":"expired","deadline":123,"grace_s":120});
        assert_eq!(eviction(&s, 3, None, &Value::Null), (expired.clone(), None));
        s["evict"] = json!({"reason":"reclaim","deadline":90});
        let reclaim = json!({"reason":"reclaim","deadline":90,"grace_s":120});
        assert_eq!(eviction(&s, 3, None, &expired), (reclaim.clone(), None));
        let urgent = json!({"reason":"low_memory","deadline":13,"grace_s":10});
        assert_eq!(eviction(&s, 3, Some(1), &reclaim), (urgent.clone(), None));
        assert_eq!(eviction(&s, 4, Some(1), &urgent), (urgent.clone(), None));
        s["evict"]["deadline"] = json!(13);
        for now in [13, 14] {
            assert_eq!(
                eviction(&s, now, None, &urgent),
                (
                    urgent.clone(),
                    Some(json!({"state":"stopped","reason":"low_memory"}))
                )
            );
        }
    }

    #[test]
    fn session_tunnels() {
        let mut s = session();
        s["token"] = json!("token");
        let id = s["id"].as_str().unwrap();
        let cm = record(suffix(id).unwrap(), &Value::Null, &s, Ok("a"));
        let mut pods = [pod("ns", &cm, &s, &gpu_class())];
        let mut records = BTreeMap::from([(id.to_owned(), cm)]);
        let sessions = std::slice::from_ref(&s);
        pods[0]["status"] = json!({"phase":"Running","podIP":"10.0.0.7"});
        assert!(tunnel_targets(sessions, &records, &pods).is_empty());
        records.get_mut(id).unwrap()["data"]["host_key"] = json!("ssh-ed25519 AAAA");
        assert_eq!(
            tunnel_targets(sessions, &records, &pods)[id].0,
            "10.0.0.7:22"
        );
        assert!(tunnel_targets(&[], &records, &pods).is_empty());
        assert!(tunnel_targets(sessions, &records, &[]).is_empty());
        pods[0]["status"]["phase"] = json!("Pending");
        assert!(tunnel_targets(sessions, &records, &pods).is_empty());
        pods[0]["status"] = json!({"phase":"Running"});
        assert!(tunnel_targets(sessions, &records, &pods).is_empty());
        pods[0]["status"]["podIP"] = json!("10.0.0.8");
        records.get_mut(id).unwrap()["data"]["eviction.json"] = json!("{}");
        assert_eq!(
            tunnel_targets(sessions, &records, &pods)[id].0,
            "10.0.0.8:22"
        );
        records.get_mut(id).unwrap()["data"]["ended"] = json!("{}");
        assert!(tunnel_targets(sessions, &records, &pods).is_empty());
    }

    #[test]
    fn reports() {
        let mut s = session();
        let mut records = BTreeMap::new();
        let mut pods = vec![];
        for i in 0..3 {
            let id = format!("ls_{i:016x}");
            s["id"] = json!(id);
            let mut cm = record(
                suffix(&id).unwrap(),
                &Value::Null,
                &s,
                if i == 2 { Err("no_idle_node") } else { Ok("a") },
            );
            if i != 2 {
                let mut p = pod("ns", &cm, &s, &gpu_class());
                p["status"]["phase"] = json!("Running");
                pods.push(p);
            }
            if i == 1 {
                cm["data"]["host_key"] = json!(host_key(
                    "ssh-ed25519 bad comment\nssh-ed25519 A+/=\nssh-ed25519 BBB"
                ));
            }
            records.insert(id, cm);
        }
        assert_eq!(
            json!(report(&records, &pods).unwrap()),
            json!([
                {"id":"ls_0000000000000000","node":"a","state":"starting","reason":null,"host_key":null},
                {"id":"ls_0000000000000001","node":"a","state":"running","reason":null,"host_key":"ssh-ed25519 A+/="},
                {"id":"ls_0000000000000002","node":null,"state":"failed","reason":"no_idle_node","host_key":null}
            ])
        );
        for phase in ["Failed", "Succeeded"] {
            pods[0]["status"]["phase"] = json!(phase);
            assert_eq!(report(&records, &pods).unwrap()[0]["reason"], "pod_gone");
        }
        assert_eq!(report(&records, &[]).unwrap()[1]["reason"], "pod_gone");
        records.get_mut("ls_0000000000000001").unwrap()["data"]["eviction.json"] =
            json!(json!({"reason":"reclaim","deadline":4102444800_i64,"grace_s":120}).to_string());
        let report = report(&records, &pods).unwrap();
        assert_eq!(report[1]["state"], "evicting");
        assert_eq!(report[1]["reason"], "reclaim");
    }
}
