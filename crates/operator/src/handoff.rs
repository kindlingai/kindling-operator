//! A loader store has one writer and Mentat binds host ports. Never let two controllers
//! target the same node during a change of group, including upgrades from per-class sets.
use crate::{Context, array, class, infra, name, nodes, owned, ready};
use anyhow::Result;
use serde_json::{Value, json};

const DRAINING: &str = "draining";
const APP: &str = "app.kubernetes.io/name";

// Only the two vendor NoSchedule tolerations can be combined by the renderer. Do not
// use a different class's toleration to enroll a worker with the wrong GPU taint.
fn eligible(class: &Value, node: &Value) -> bool {
    array(&node["spec"]["taints"]).iter().all(|t| {
        t["effect"] != "NoSchedule"
            || !infra::GPU_TAINTS.contains(&t["key"].as_str().unwrap_or_default())
            || array(&class["tolerations"]).iter().any(|tol| {
                (tol["effect"].as_str().unwrap_or_default().is_empty()
                    || tol["effect"] == t["effect"])
                    && (tol["key"] == t["key"]
                        || (tol["operator"] == "Exists"
                            && tol["key"].as_str().unwrap_or_default().is_empty()))
                    && (tol["operator"] == "Exists"
                        || tol["value"].as_str().unwrap_or_default()
                            == t["value"].as_str().unwrap_or_default())
            })
    })
}

fn on_node(pod: &Value, id: &str, app: &str) -> bool {
    pod["metadata"]["labels"][APP] == app
        && pod["metadata"]["labels"]["kindlingai.dev/role"] != "root"
        && (pod["spec"]["nodeName"] == id
            // The daemon controller pins a pod by field affinity before the scheduler binds it.
            || (pod["spec"]["nodeName"].is_null() && pod.pointer("/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchFields/0/values/0").is_some_and(|n| n == id)))
}

fn target<'a>(rendered: &'a [Value], key: &str, class: &str) -> Option<&'a str> {
    rendered
        .iter()
        .find(|ds| {
            ds["kind"] == "DaemonSet"
                && ds["spec"]["template"]["spec"]["nodeSelector"][key].is_string()
                && ds["metadata"]["annotations"][infra::CLASSES_ANNOTATION]
                    .as_str()
                    .is_some_and(|s| s.split(',').any(|c| c == class))
        })
        .map(name)
}

// OnDelete keeps the old pods in place until their own node enters the handoff.
async fn fence(ctx: &Context, ds: &Value, key: &str) -> Result<bool> {
    let affinity = json!({"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":key,"operator":"DoesNotExist"}]}]}}});
    if ds["spec"]["template"]["spec"]["affinity"] != affinity
        || ds["spec"]["updateStrategy"]["type"] != "OnDelete"
    {
        ctx.patch("DaemonSet", name(ds), json!({
            "metadata":{"resourceVersion":ds["metadata"]["resourceVersion"]},
            "spec":{"updateStrategy":{"type":"OnDelete","rollingUpdate":null},"template":{"spec":{"affinity":affinity}}}
        })).await?;
        return Ok(false);
    }
    Ok(ds["metadata"]["generation"] == ds["status"]["observedGeneration"])
}

/// Every DaemonSet group: `(app, node label)`.
pub const GROUPS: [(&str, &str); 3] = [
    (infra::AGENT_NAME, infra::AGENT_GROUP),
    (infra::LOADER_NAME, infra::LOADER_GROUP),
    (infra::MENTAT_NAME, infra::MENTAT_GROUP),
];

/// Moves nodes between the DaemonSets of `groups`; `rendered` must hold every DaemonSet of them.
pub async fn reconcile(
    ctx: &Context,
    cluster: &Value,
    rendered: &[Value],
    nodes: &mut [Value],
    kube_nodes: &[Value],
    pods: &[Value],
    groups: &[(&str, &str)],
) -> Result<bool> {
    let sets = ctx.list("DaemonSet").await?;
    let mut mesh_moving = false;
    for &(app, key) in groups {
        let mut legacy = vec![];
        let mut busy = false;
        for ds in sets
            .iter()
            .filter(|ds| owned(ds, cluster) && ds["metadata"]["labels"][APP] == app)
        {
            if rendered
                .iter()
                .any(|o| o["kind"] == "DaemonSet" && name(o) == name(ds))
            {
                continue;
            }
            let old = ds["spec"]["selector"]["matchLabels"][infra::NODE_CLASS_LABEL].as_str();
            let needed = kube_nodes.iter().any(|n| {
                let labels = &n["metadata"]["labels"];
                labels[key] == name(ds)
                    || old.is_some_and(|c| {
                        labels[key].is_null()
                            && labels[infra::NODE_CLASS_LABEL] == c
                            && target(rendered, key, c).is_some()
                    })
            });
            if !needed {
                ctx.delete("DaemonSet", name(ds), false).await?;
            } else if let Some(c) = old {
                legacy.push(c);
                busy |= !fence(ctx, ds, key).await?;
            }
        }
        // One replacement per component at a time. Fresh installs can start in parallel.
        busy |= kube_nodes.iter().any(|n| {
            let Some(group) = n["metadata"]["labels"][key].as_str() else {
                return false;
            };
            group == DRAINING
                || (ready(n)
                    && rendered
                        .iter()
                        .any(|o| o["kind"] == "DaemonSet" && name(o) == group)
                    && !pods.iter().any(|p| {
                        on_node(p, name(n), app)
                            && ready(p)
                            && p["metadata"]["deletionTimestamp"].is_null()
                    }))
        });
        for n in kube_nodes {
            let id = name(n);
            let current = n["metadata"]["labels"][key].as_str();
            let joined = nodes.iter_mut().find(|node| name(node) == id);
            let class = joined
                .as_deref()
                .map(|node| class(&cluster["spec"], node))
                .unwrap_or(&Value::Null);
            let class_name = class["name"].as_str().unwrap_or_default();
            let desired = target(rendered, key, class_name).filter(|_| eligible(class, n));
            if current == desired {
                continue;
            }
            let mut next = desired;
            if desired.is_some() {
                let occupied = pods.iter().any(|p| on_node(p, id, app));
                if current == Some(DRAINING) {
                    if occupied {
                        continue;
                    }
                } else if current.is_some() || legacy.contains(&class_name) || occupied {
                    if app == infra::MENTAT_NAME && nodes::hosting_ranks(joined.unwrap(), pods) {
                        continue;
                    }
                    if busy {
                        continue;
                    }
                    busy = true;
                    next = Some(DRAINING);
                }
            }
            ctx.patch(
                "Node",
                id,
                json!({"metadata":{"uid":n["metadata"]["uid"],"labels":{key:next}}}),
            )
            .await?;
        }
        if app == infra::MENTAT_NAME {
            mesh_moving = busy;
        }
    }
    Ok(mesh_moving)
}

#[test]
fn shared_vendor_tolerations_do_not_enroll_the_wrong_gpu() {
    let class =
        json!({"tolerations":[{"key":"amd.com/gpu","operator":"Exists","effect":"NoSchedule"}]});
    let node =
        |key| json!({"spec":{"taints":[{"key":key,"effect":"NoSchedule","value":"present"}]}});
    assert!(eligible(&class, &node("amd.com/gpu")));
    assert!(!eligible(&class, &node("nvidia.com/gpu")));
}

#[test]
fn handoff_waits_for_terminating_and_unbound_peers_not_the_seed() {
    let app = infra::LOADER_NAME;
    let mut pod = json!({"metadata":{"labels":{APP:app},"deletionTimestamp":"2026-12-13T00:00:00Z"},
        "spec":{"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchFields":[{"key":"metadata.name","operator":"In","values":["a"]}]}]}}}}});
    assert!(on_node(&pod, "a", app));
    assert!(!on_node(&pod, "b", app));
    pod["spec"]["nodeName"] = json!("a");
    assert!(on_node(&pod, "a", app));
    pod["metadata"]["labels"]["kindlingai.dev/role"] = json!("root");
    assert!(!on_node(&pod, "a", app));
}
