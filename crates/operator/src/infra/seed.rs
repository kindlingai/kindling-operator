//! Hardware-derived defaults for the rendered spec, from the node agents' `status.net`: where the
//! seed root prefers to run and the mentat interface tags of discovered node classes. Both are
//! pure functions of the joined nodes and only fill what the user left unset.

use super::{obj_at, str_at};
use serde_json::{Value, json};
use std::cmp::Reverse;
use std::collections::BTreeMap;

/// Call after `nodes::join` and before `render`. `nodes` are the joined `KindlingNode`s.
///
/// - `modelStore.seed.rootAffinity`, unless set: a *preferred* node affinity (never required, so a
///   cordoned, NotReady or tainted node can't strand the root) in tiers of equal hardware, best
///   first. The key is the speed of the default-route link (the NAS path), then the fastest RDMA
///   link, then the RDMA link count, then the fastest link. Readiness and telemetry age are
///   ignored: a blip must not rewrite the pod template, which would restart the root.
/// - `mentatAnnounceIfaces` of every class with a `_nodes` array, unless set.
pub fn prefer_seed(spec: &mut Value, nodes: &[Value]) {
    announce(spec, nodes);
    root_affinity(spec, nodes);
}

fn addressed(node: &Value) -> impl Iterator<Item = &Value> {
    node.pointer("/status/net/interfaces")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|i| i["addrs"].as_array().is_some_and(|a| !a.is_empty()))
}

fn is_rdma(i: &Value) -> bool {
    i["rdma"].as_array().is_some_and(|d| !d.is_empty())
}

fn is_default(i: &Value) -> bool {
    i["defaultRoute"] == true
}

fn speed(i: &Value) -> u64 {
    i["speedMbps"].as_u64().unwrap_or(0)
}

fn root_affinity(spec: &mut Value, nodes: &[Value]) {
    if str_at(spec, "/modelStore/seed/claimName").is_none()
        || obj_at(spec, "/modelStore/seed/rootAffinity").is_some()
    {
        return;
    }
    let mut tiers: BTreeMap<_, Vec<&str>> = BTreeMap::new();
    for n in nodes {
        let joined = str_at(n, "/status/nodeClass").is_some();
        let free = n["spec"]["schedulable"] != false && str_at(n, "/status/reservedFor").is_none();
        let Some(name) = str_at(n, "/metadata/name").filter(|_| joined && free) else {
            continue;
        };
        let mut key = (0, 0, 0, 0);
        let mut any = false;
        for i in addressed(n) {
            any = true;
            key.3 = key.3.max(speed(i));
            if is_rdma(i) {
                key.1 = key.1.max(speed(i));
                key.2 += 1;
            }
            if is_default(i) {
                key.0 = key.0.max(speed(i));
            }
        }
        if any {
            tiers.entry(Reverse(key)).or_default().push(name);
        }
    }
    if tiers.is_empty() {
        return;
    }
    // Kubernetes permits exactly one metadata.name value per field selector.
    let mut terms = vec![];
    for (rank, mut names) in tiers.into_values().take(7).enumerate() {
        names.sort_unstable();
        for name in names {
            terms.push(
                json!({"weight": 100 >> rank, "preference": {"matchFields": [
                    {"key": "metadata.name", "operator": "In", "values": [name]},
                ]}}),
            );
        }
    }
    spec["modelStore"]["seed"]["rootAffinity"] =
        json!({"nodeAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": terms}});
}

fn announce(spec: &mut Value, nodes: &[Value]) {
    let Some(classes) = spec.get_mut("nodeClasses").and_then(Value::as_array_mut) else {
        return;
    };
    for class in classes {
        let discovered = class["_nodes"]
            .as_array()
            .is_some_and(|a| a.iter().all(Value::is_string));
        if !discovered || str_at(class, "/mentatAnnounceIfaces").is_some() {
            continue;
        }
        let members = nodes
            .iter()
            .filter(|n| n["status"]["nodeClass"] == class["name"]);
        if let Some(ifaces) = derive(members) {
            class["mentatAnnounceIfaces"] = json!(ifaces);
        }
    }
}

// Use exact interface names. A glob inferred from two hosts could match an unrelated link
// on a third. Leave Mentat defaults alone when the same name has different roles.
fn derive<'a>(members: impl Iterator<Item = &'a Value>) -> Option<String> {
    let mut links = BTreeMap::new();
    let mut has_rdma = false;
    for n in members {
        let (mut seen, mut lan) = (false, false);
        for i in addressed(n) {
            let name = str_at(i, "/name")?;
            if name.contains(['*', '?', ',', '=', '+']) {
                return None;
            }
            seen = true;
            lan |= is_default(i);
            has_rdma |= is_rdma(i);
            let tags = match (is_rdma(i), is_default(i)) {
                (true, true) => "rdma+lan",
                (true, false) => "rdma",
                (false, true) => "lan",
                _ => "",
            };
            if links
                .insert(name, tags)
                .is_some_and(|previous| previous != tags)
            {
                return None;
            }
        }
        if seen && !lan {
            return None;
        }
    }
    has_rdma.then(|| {
        links
            .into_iter()
            .filter(|(_, t)| !t.is_empty())
            .map(|(name, t)| format!("{name}={t}"))
            .collect::<Vec<_>>()
            .join(",")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `(name, rdma, default, Mbps)`; every link has an address.
    fn node(id: &str, class: &str, links: &[(&str, bool, bool, u64)]) -> Value {
        let interfaces: Vec<Value> = links
            .iter()
            .map(|(name, rdma, default, mbps)| {
                json!({"name": name, "addrs": ["10.0.0.1"], "defaultRoute": default,
                       "rdma": if *rdma { vec!["roce0"] } else { vec![] }, "speedMbps": mbps})
            })
            .collect();
        json!({"metadata": {"name": id}, "spec": {"schedulable": true},
               "status": {"nodeClass": class, "net": {"interfaces": interfaces}}})
    }

    fn spark(i: u8) -> Value {
        let (default, mbps) = if i < 4 {
            ("enp1s0f1np1", 200_000)
        } else {
            ("enp1s0f0np0", 100_000)
        };
        node(
            &format!("spark-{i}"),
            "auto",
            &[
                (default, true, true, mbps),
                ("enP2p1s0f1np1", true, false, mbps),
                ("enP7s7", false, false, 1000),
                ("cni0", false, false, 0),
            ],
        )
    }

    fn spec() -> Value {
        json!({"nodeClasses": [{"name": "auto", "_nodes": ["spark-0"]}],
               "modelStore": {"seed": {"claimName": "nas"}}})
    }

    fn weights(spec: &Value) -> Vec<(u64, &str)> {
        spec["modelStore"]["seed"]["rootAffinity"]["nodeAffinity"]
            ["preferredDuringSchedulingIgnoredDuringExecution"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| {
                let v = &t["preference"]["matchFields"][0]["values"];
                assert_eq!(v.as_array().unwrap().len(), 1);
                (t["weight"].as_u64().unwrap(), v[0].as_str().unwrap())
            })
            .collect()
    }

    #[test]
    fn sparks_tier_by_default_route_and_tag_both_rails() {
        let nodes: Vec<_> = (0..6).map(spark).collect();
        let mut s = spec();
        prefer_seed(&mut s, &nodes);
        assert_eq!(
            weights(&s),
            [
                (100, "spark-0"),
                (100, "spark-1"),
                (100, "spark-2"),
                (100, "spark-3"),
                (50, "spark-4"),
                (50, "spark-5"),
            ]
        );
        assert_eq!(
            s["nodeClasses"][0]["mentatAnnounceIfaces"],
            "enP2p1s0f1np1=rdma,enp1s0f0np0=rdma+lan,enp1s0f1np1=rdma+lan"
        );
        // The rendered root keeps the affinity as a preference only.
        let root = super::super::render(&s, "ns", &[], &nodes, &Default::default());
        let root = root.iter().find(|o| o["kind"] == "Deployment").unwrap();
        assert!(
            root["spec"]["template"]["spec"]["affinity"]["nodeAffinity"]
                .get("requiredDuringSchedulingIgnoredDuringExecution")
                .is_none()
        );
    }

    #[test]
    fn explicit_settings_and_manual_classes_are_kept() {
        let nodes: Vec<_> = (0..6).map(spark).collect();
        let mut s = spec();
        s["modelStore"]["seed"]["rootAffinity"] = json!({"nodeAffinity": {"x": 1}});
        s["nodeClasses"][0]["mentatAnnounceIfaces"] = json!("en*=lan");
        s["nodeClasses"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name": "auto2"}));
        let before = s.clone();
        prefer_seed(&mut s, &nodes);
        assert_eq!(s, before);
        // A manual class (no `_nodes`) is never tagged, a discovered one without a seed claim only is.
        s = json!({"nodeClasses": [{"name": "auto"}]});
        prefer_seed(&mut s, &nodes);
        assert!(s["nodeClasses"][0].get("mentatAnnounceIfaces").is_none());
        s = json!({"nodeClasses": [{"name": "auto", "_nodes": []}]});
        prefer_seed(&mut s, &nodes);
        assert!(s["nodeClasses"][0]["mentatAnnounceIfaces"].is_string());
        assert!(s.get("modelStore").is_none());
    }

    #[test]
    fn skips_cordoned_reserved_unjoined_and_ignores_staleness() {
        let mut nodes: Vec<_> = (0..6).map(spark).collect();
        nodes[0]["spec"]["schedulable"] = json!(false);
        nodes[1]["status"]["reservedFor"] = json!("contribution/x");
        nodes[2]["status"]["nodeClass"] = json!(null);
        // spark-3 is stale; it still ranks first, so the template does not change.
        nodes[3]["status"]["conditions"] =
            json!([{"type": "Ready", "status": "False", "reason": "StaleTelemetry"}]);
        let mut s = spec();
        prefer_seed(&mut s, &nodes);
        assert_eq!(
            weights(&s),
            [(100, "spark-3"), (50, "spark-4"), (50, "spark-5"),]
        );
    }

    #[test]
    fn one_tier_still_prefers_joined_nodes_over_unrelated_hosts() {
        let mut s = spec();
        prefer_seed(&mut s, &[spark(0), spark(1)]);
        assert_eq!(weights(&s), [(100, "spark-0"), (100, "spark-1")]);
        let mut s = spec();
        let silent = json!({"metadata": {"name": "n"}, "status": {"nodeClass": "auto"}});
        prefer_seed(&mut s, &[silent, spark(4)]);
        assert_eq!(weights(&s), [(100, "spark-4")]);
        assert!(s["nodeClasses"][0]["mentatAnnounceIfaces"].is_string());
    }

    #[test]
    fn unsafe_tags_are_not_derived() {
        let ok = |nodes: &[Value]| {
            let mut s = spec();
            prefer_seed(&mut s, nodes);
            s["nodeClasses"][0]["mentatAnnounceIfaces"].is_string()
        };
        // No RDMA anywhere: nothing to tag.
        let plain = node("a", "auto", &[("eth0", false, true, 1000)]);
        assert!(!ok(std::slice::from_ref(&plain)));
        let conflicting = node("b", "auto", &[("eth0", true, true, 100_000)]);
        assert!(!ok(&[plain, conflicting]));
        // A reporting node without a default-route link would announce nothing.
        let headless = node("b", "auto", &[("enp1s0f0np0", true, false, 100_000)]);
        assert!(!ok(&[spark(0), headless]));
        // A node that has not reported does not block the others.
        let silent = json!({"metadata": {"name": "n"}, "status": {"nodeClass": "auto"}});
        assert!(ok(&[spark(0), silent]));
        // Another class's nodes are not considered.
        let other = node("c", "other", &[("eth0", false, true, 1000)]);
        assert!(ok(&[spark(0), other]));
    }

    #[test]
    fn similar_names_keep_separate_tags() {
        // `eth*` for the RDMA link would swallow the LAN link `eth0` ahead of its own entry.
        let n = node(
            "a",
            "auto",
            &[
                ("eth1", true, false, 100_000),
                ("eth0", false, true, 10_000),
                ("eth2", false, false, 1),
            ],
        );
        let mut s = spec();
        prefer_seed(&mut s, &[n]);
        assert_eq!(
            s["nodeClasses"][0]["mentatAnnounceIfaces"],
            "eth0=lan,eth1=rdma"
        );
    }
}
