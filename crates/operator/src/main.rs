mod catalog;
mod discovery;
mod downloads;
mod encoder;
mod engine;
mod gateway;
mod handoff;
mod infra;
mod kubernetes;
mod lend;
mod maintenance;
mod model_pod;
mod models;
mod nodes;
mod placement;
mod portal;
mod storage;
mod usage;

use anyhow::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures::{StreamExt, TryStreamExt};
use kindling_api::{ClusterSpec, ModelSpec};
use kube::runtime::{WatchStreamExt, watcher};
use kubernetes::*;
use serde_json::{Value, json};
use std::{collections::HashSet, time::Duration};
use tokio::sync::mpsc;
use tracing::{info, warn};

/// Whether a node's inventory represents unified host+device memory (`sharesHostMemory`, `host`,
/// or Apple `metal`). Shared across placement, pod rendering, and portal node reporting.
pub fn shares_host_memory(inventory: &Value) -> bool {
    inventory["sharesHostMemory"].as_bool().unwrap_or(false)
        || inventory["backend"]
            .as_str()
            .is_some_and(|b| b.eq_ignore_ascii_case("host") || b.eq_ignore_ascii_case("metal"))
}

/// Validates and normalizes one `KindlingModel`'s `spec` in place, filling `ModelSpec` defaults.
///
/// Malformed directly-submitted CRDs (e.g., non-boolean or conflicting `VariantMatch` alias
/// fields, or invalid `ModelSpec` fields) record a per-model `specError` instead of aborting the
/// cluster reconciliation pass.
fn normalize_model_spec(m: &mut Value) {
    if let Some(variants) = m
        .pointer_mut("/spec/variants")
        .and_then(Value::as_array_mut)
    {
        for (idx, v) in variants.iter_mut().enumerate() {
            let Some(raw_match) = v.get_mut("match").filter(|val| !val.is_null()) else {
                continue;
            };
            let Some(obj) = raw_match.as_object_mut() else {
                m["specError"] = json!(format!("variants[{idx}].match must be an object"));
                return;
            };
            let mut shares: Option<bool> = None;
            for key in ["sharesHostMemory", "shares_host_memory", "integrated"] {
                let Some(val) = obj.get(key).filter(|val| !val.is_null()) else {
                    continue;
                };
                let Some(b) = val.as_bool() else {
                    m["specError"] =
                        json!(format!("variants[{idx}].match.{key} must be a boolean"));
                    return;
                };
                if let Some(prev) = shares
                    && prev != b
                {
                    m["specError"] = json!(format!(
                        "variants[{idx}].match has conflicting sharesHostMemory/shares_host_memory/integrated values"
                    ));
                    return;
                }
                shares = Some(b);
            }
            obj.remove("shares_host_memory");
            obj.remove("integrated");
            if let Some(b) = shares {
                obj.insert("sharesHostMemory".into(), json!(b));
            }
        }
    }
    match serde_json::from_value::<ModelSpec>(m["spec"].clone()) {
        Ok(parsed) => match serde_json::to_value(parsed) {
            Ok(val) => m["spec"] = val,
            Err(e) => {
                warn!(model = name(m), error = %e, "failed to serialize KindlingModel spec");
                m["specError"] = json!(format!("invalid spec: {e}"));
            }
        },
        Err(e) => {
            warn!(model = name(m), error = %e, "ignoring malformed KindlingModel spec");
            m["specError"] = json!(format!("invalid spec: {e}"));
        }
    }
}

async fn infrastructure(
    ctx: &Context,
    cluster: &Value,
    nodes: &mut [Value],
    kube_nodes: &[Value],
    pods: &[Value],
    desired: &Value,
    root: &downloads::Root,
) -> Result<()> {
    let spec = &cluster["spec"];
    let mut peers: Vec<_> = nodes
        .iter()
        .filter_map(|n| {
            n["status"]["address"]
                .as_str()
                .filter(|a| !a.is_empty())
                .map(str::to_owned)
        })
        .collect();
    peers.sort_unstable();
    if spec["mentat"]["enabled"] != false
        && spec["mentat"]["secretRef"].is_null()
        && ctx.get("Secret", infra::MENTAT_SECRET).await?.is_none()
    {
        let secret = hex::encode(rand::random::<[u8; 32]>());
        ctx.apply(cluster,json!({"kind":"Secret","metadata":{"name":infra::MENTAT_SECRET},"data":{"secret":STANDARD.encode(secret)}})).await?;
    }
    let mut rendered = infra::render(spec, &ctx.ns, &peers, nodes, root);
    // Mentat reads its key at startup. Roll one peer at a time when linking an offline mesh.
    if spec["mentat"]["secretRef"].is_null() && desired["mentat_secret"].is_string() {
        for obj in &mut rendered {
            if obj["kind"] == "DaemonSet" && name(obj).starts_with(infra::MENTAT_NAME) {
                let digest =
                    &mut obj["spec"]["template"]["metadata"]["annotations"][infra::TEMPLATE_HASH];
                *digest = json!(hash(&json!([digest, desired["mentat_secret"]])));
            }
        }
    }
    let mut keep = HashSet::new();
    for obj in &rendered {
        keep.insert(name(obj));
        ctx.apply(cluster, obj.clone()).await?;
    }
    let moving = handoff::reconcile(
        ctx,
        cluster,
        &rendered,
        nodes,
        kube_nodes,
        pods,
        &handoff::GROUPS,
    )
    .await?;
    for kind in ["Deployment", "ConfigMap"] {
        for obj in ctx.list(kind).await? {
            let id = name(&obj);
            if owned(&obj, cluster)
                && !keep.contains(id)
                && matches!(
                    id,
                    infra::ROOT_NAME | infra::ROOT_SELECTION | infra::MENTAT_IFACES_CONFIGMAP
                )
            {
                ctx.delete(kind, id, false).await?;
            }
        }
    }
    if !moving && maintenance::is_open(spec) {
        nodes::roll(ctx, &rendered, pods, nodes).await?;
    }
    Ok(())
}

async fn reconcile(
    ctx: &Context,
    reports: &mut nodes::Reports,
    portal: &mut portal::Portal,
    updates: &mut engine::Updates,
    tunnels: &mut lend::Tunnels,
) -> Result<()> {
    let mut clusters = ctx.list("KindlingCluster").await?;
    for obj in clusters.iter().filter(|o| name(o) != "default") {
        ctx.status(
            obj,
            json!({"conditions":[condition(&obj["status"],"Ignored",true,"NotDefault")]}),
        )
        .await?;
    }
    let Some(cluster) = clusters.iter_mut().find(|o| name(o) == "default") else {
        for (_, task) in std::mem::take(tunnels).into_values() {
            task.abort();
        }
        return Ok(());
    };
    // Nothing else may write this cluster's status before the default is recorded and
    // acknowledged, and nothing joins until then. Any failure here stops the pass.
    let donation_default = match discovery::recorded_default(&cluster["status"]) {
        Some(d) => d,
        None => {
            let nodes = ctx.list("KindlingNode").await?;
            let d = discovery::initial_default(&cluster["status"], &nodes);
            ctx.record_donation_default(cluster, d).await?;
            d
        }
    };
    let mut spec = serde_json::to_value(serde_json::from_value::<ClusterSpec>(
        cluster["spec"].take(),
    )?)?;
    if let Err(error) = storage::seed(ctx, &mut spec["modelStore"]["seed"]).await {
        let status = &cluster["status"];
        ctx.status(
            cluster,
            json!({"conditions":[
                condition(status,"Ready",false,"SeedUnavailable"),
                condition(status,"ModelStoreReady",false,"SeedUnavailable")
            ]}),
        )
        .await?;
        return Err(error);
    }
    spec["clusterDomain"] =
        json!(std::env::var("CLUSTER_DOMAIN").unwrap_or_else(|_| "cluster.local".into()));
    let (kube_nodes, pods) = tokio::try_join!(ctx.list("Node"), ctx.list("Pod"))?;
    let runtimes = if spec["discovery"]["enabled"] == true {
        ctx.list("RuntimeClass").await?
    } else {
        vec![]
    };
    let discovered = match discovery::expand(&mut spec, &kube_nodes, &runtimes, donation_default) {
        Ok(inventory) => inventory,
        Err(error) => {
            ctx.status(
                cluster,
                json!({"conditions":[
                    condition(&cluster["status"],"Ready",false,"InvalidDiscovery")
                ]}),
            )
            .await?;
            return Err(error);
        }
    };
    portal.preload(ctx, cluster, &spec).await?;
    let now = chrono::Utc::now();
    let mut window = maintenance::resolve(&spec, portal.desired(), now);
    window.apply_to_spec(&mut spec);
    let (engine_condition, pending) = updates.resolve(ctx, cluster, &mut spec).await?;
    let mut nodes = nodes::join(ctx, &spec, &kube_nodes).await?;
    // Before anything validates a recipe: the engine says which recipe keys are allowed.
    let surface = gateway::engine_surface(&nodes);
    gateway::adopt_engine_surface(surface.as_deref());
    if surface.is_none() && !nodes.is_empty() {
        // No agent has reported the engine's recipe keys yet (first pass after an upgrade, or a
        // new cluster), so every recipe that sets a serve key would look invalid. Roll the node
        // agents, which ask the engine, and leave models and weights alone until one reports.
        let agents: Vec<Value> = infra::render(&spec, &ctx.ns, &[], &nodes, &Default::default())
            .into_iter()
            .filter(|o| o["kind"] == "DaemonSet" && name(o).starts_with(infra::AGENT_NAME))
            .collect();
        for agent in &agents {
            ctx.apply(cluster, agent.clone()).await?;
        }
        // Labels the nodes for their agent DaemonSet; the other groups stay as they are.
        cluster["spec"] = spec;
        handoff::reconcile(
            ctx,
            cluster,
            &agents,
            &mut nodes,
            &kube_nodes,
            &pods,
            &handoff::GROUPS[..1],
        )
        .await?;
        warn!(
            "waiting for a node agent to report the engine surface (needs tesserax 0.8.3 or later)"
        );
        let status = &cluster["status"];
        ctx.status(
            cluster,
            json!({"conditions":[condition(status,"Ready",false,"EngineSurfaceUnknown")]}),
        )
        .await?;
        return Ok(());
    }
    infra::prefer_seed(&mut spec, &nodes);
    cluster["spec"] = spec;
    reports
        .refresh(ctx, &mut nodes, &pods, &cluster["spec"])
        .await;
    let mut models = ctx.list("KindlingModel").await?;
    if portal
        .reconcile(
            ctx, cluster, &mut nodes, &models, &pods, reports, &window, &pending,
        )
        .await?
    {
        models = ctx.list("KindlingModel").await?;
    }
    // Fresh clock: the sync above can take seconds, and no roll may start after the window closes.
    // shortcut: a schedule first delivered by this sync cannot undo a channel version adopted
    // earlier in the same pass; resolve channels after the sync if that ever matters.
    window = maintenance::resolve(&cluster["spec"], portal.desired(), chrono::Utc::now());
    window.apply_to_spec(&mut cluster["spec"]);
    let ha = maintenance::resolve_ha(&cluster["spec"], portal.desired());
    ha.apply_to_spec(&mut cluster["spec"]);
    let spec = &cluster["spec"];
    models.retain(|m| m["metadata"]["deletionTimestamp"].is_null());
    let desired = portal.desired();
    for m in &mut models {
        normalize_model_spec(m);
    }
    let synced = catalog::sync(
        ctx,
        cluster,
        &nodes,
        &kube_nodes,
        &mut models,
        desired,
        &reports.loaders,
        reports.root.as_ref(),
        // Without the engine's recipe keys a recipe's weights cannot be told from unused ones.
        portal.purge_allowed() && surface.is_some(),
    )
    .await?;
    infrastructure(
        ctx,
        cluster,
        &mut nodes,
        &kube_nodes,
        &pods,
        desired,
        &synced.root,
    )
    .await?;
    gateway::reconcile(ctx, cluster, desired, surface.as_deref()).await?;
    encoder::reconcile(ctx, cluster, &mut nodes, &models, &pods, portal).await?;
    lend::reconcile(ctx, cluster, &mut nodes, &pods, desired, tunnels).await?;
    models.sort_by_key(|m| {
        models::validate(m, cluster, &nodes, desired).is_err() || m["catalogConflict"] == true
    });
    let valid = models.partition_point(|m| {
        models::validate(m, cluster, &nodes, desired).is_ok() && m["catalogConflict"] != true
    });
    mark_ha_eligibility(cluster, &mut models[..valid], async |m| {
        storage::ha_storage_ok(ctx, cluster, m).await
    })
    .await?;
    let slots = if models[..valid]
        .iter()
        .any(|m| m["spec"]["placement"]["mode"] == "Auto")
    {
        ctx.all_pods().await?
    } else {
        vec![]
    };
    placement::place(
        cluster,
        &mut nodes,
        &mut models[..valid],
        &kube_nodes,
        &slots,
        chrono::Utc::now().timestamp(),
    );
    models::reconcile(ctx, cluster, &nodes, &mut models, desired, &synced.sources).await?;
    nodes::save(ctx, &nodes).await?;
    let count = nodes.iter().filter(|n| ready(n)).count();
    let store = nodes
        .iter()
        .all(|n| n["status"]["components"]["modelLoader"]["state"] == "ready");
    let mesh = spec["mentat"]["enabled"] == false
        || nodes.iter().all(|n| {
            let m = &n["status"]["components"]["mentat"];
            m["state"] == "ready"
                && m["peersSeen"].as_u64().unwrap_or_default() + 1 >= nodes.len() as u64
        });
    let ok = store && mesh && count == nodes.len() && count > 0;
    let status = &cluster["status"];
    let mode = if spec["portal"].is_null() {
        "Offline"
    } else {
        "Portal"
    };
    ctx.status(
        cluster,
        json!({
            "mode": mode,
            "portal": portal.status(),
            "maintenance": window.status(&pending),
            "observedGeneration": cluster["metadata"]["generation"],
            "nodes": {"joined":nodes.len(), "ready":count},
            "discoveredNodes": discovered,
            "conditions": [
                condition(status,"Ready",ok,if ok{"Available"}else{"Progressing"}),
                condition(status,"MeshReady",mesh,"PeerDiscovery"),
                condition(status,"ModelStoreReady",store,"LoaderStatus"),
                engine_condition,
                window.condition(status),
                portal.condition(status)
            ]
        }),
    )
    .await
}

async fn mark_ha_eligibility(
    cluster: &Value,
    models: &mut [Value],
    mut storage_ok: impl AsyncFnMut(&Value) -> Result<bool>,
) -> Result<()> {
    for m in models {
        let check = maintenance::effective_ha(cluster, m)
            && m["spec"]["placement"]["mode"] == "Auto"
            && m["spec"]["ranks"].as_u64().unwrap_or(1) == 1
            && m["spec"]["replicas"].as_u64().unwrap_or(1) > 0;
        if !check {
            m["haEligible"] = json!(false);
            continue;
        }
        // An unreadable claim is unknown, never "not eligible": end the pass and retry.
        m["haEligible"] = json!(storage_ok(m).await?);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let ctx = Context {
        client: kube::Client::try_default().await?,
        ns: std::env::var("NAMESPACE")?,
        http: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()?,
    };
    ctx.patch(
        "Namespace",
        &ctx.ns,
        json!({"metadata":{"labels":{"pod-security.kubernetes.io/enforce":"privileged"}}}),
    )
    .await?;
    let (tx, mut rx) = mpsc::channel(1);
    for kind in [
        "KindlingCluster",
        "Node",
        "KindlingNode",
        "KindlingWeights",
        "KindlingModel",
        "Pod",
        "DaemonSet",
        "Deployment",
        "ConfigMap",
        "Service",
        "Secret",
    ] {
        let api = ctx.api(kind);
        let tx = tx.clone();
        tokio::spawn(async move {
            let stream = watcher(api, watcher::Config::default())
                .default_backoff()
                .touched_objects()
                .map_ok(|_| ());
            tokio::pin!(stream);
            while let Some(event) = stream.next().await {
                match event {
                    Ok(()) => {
                        let _ = tx.try_send(());
                    }
                    Err(e) => warn!(kind, "watch: {e}"),
                }
            }
        });
    }
    let mut reports = nodes::Reports::default();
    let mut portal = portal::Portal::default();
    let mut updates = engine::Updates::default();
    let mut tunnels = lend::Tunnels::new();
    info!(namespace = ctx.ns, "starting reconciliation");
    loop {
        if let Err(e) = reconcile(&ctx, &mut reports, &mut portal, &mut updates, &mut tunnels).await
        {
            warn!("reconcile: {e:#}");
        }
        tokio::select! {_=rx.recv()=>tokio::time::sleep(Duration::from_secs(1)).await,_=tokio::time::sleep(Duration::from_secs(5))=>()}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mark_ha_eligibility_short_circuits_and_fails_the_pass_on_a_lookup_error() {
        let mk = |n: &str, mode: &str, rep: u64, ranks: u64, ha: Value| {
            json!({"metadata": {"name": n}, "spec": {
                "replicas": rep, "ranks": ranks,
                "placement": {"mode": mode}, "rollout": {"highAvailability": ha}
            }})
        };
        let cluster = json!({"spec": {"rollout": {"highAvailability": true}}});
        let mut models = vec![
            mk("zero", "Auto", 0, 1, Value::Null),
            mk("ha-off", "Auto", 1, 1, json!(false)),
            mk("manual", "Manual", 1, 1, Value::Null),
            mk("multi", "Auto", 1, 2, Value::Null),
            mk("good-pvc", "Auto", 1, 1, Value::Null),
            mk("bad-pvc", "Auto", 1, 1, Value::Null),
        ];
        let mut looked_up = vec![];
        let result = mark_ha_eligibility(&cluster, &mut models, async |m| {
            looked_up.push(name(m).to_string());
            if name(m) == "bad-pvc" {
                Err(anyhow::anyhow!("apiserver timeout"))
            } else {
                Ok(true)
            }
        })
        .await;

        assert!(result.is_err());
        assert_eq!(looked_up, ["good-pvc", "bad-pvc"]);
        for m in &models[..4] {
            assert_eq!(m["haEligible"], json!(false), "{}", name(m));
        }
        assert_eq!(models[4]["haEligible"], json!(true));
        assert!(models[5].get("haEligible").is_none());
    }

    #[test]
    fn normalize_model_spec_isolates_malformed_match_and_spec_errors_per_model() {
        let mut models = vec![
            // Healthy model must still normalize cleanly alongside malformed siblings.
            json!({
                "metadata": {"name": "healthy"},
                "spec": {
                    "recipe": {"toml": "name = \"ok\"\n"},
                    "placement": {"mode": "Auto"},
                    "variants": [{
                        "name": "cuda/ok:k4",
                        "recipe": {"toml": "name = \"ok\"\n"},
                        "memoryBytes": 1000,
                        "match": {"backend": "cuda", "sharesHostMemory": true, "shares_host_memory": true}
                    }]
                }
            }),
            // Direct CRD with non-boolean legacy alias fails per-model instead of aborting.
            json!({
                "metadata": {"name": "bad-alias-type"},
                "spec": {
                    "recipe": {"toml": "name = \"bad\"\n"},
                    "placement": {"mode": "Auto"},
                    "variants": [{
                        "name": "v1",
                        "recipe": {"toml": "name = \"bad\"\n"},
                        "memoryBytes": 1000,
                        "match": {"integrated": "yes"}
                    }]
                }
            }),
            // Direct CRD with conflicting alias values fails per-model.
            json!({
                "metadata": {"name": "bad-alias-conflict"},
                "spec": {
                    "recipe": {"toml": "name = \"bad\"\n"},
                    "placement": {"mode": "Auto"},
                    "variants": [{
                        "name": "v1",
                        "recipe": {"toml": "name = \"bad\"\n"},
                        "memoryBytes": 1000,
                        "match": {"sharesHostMemory": true, "integrated": false}
                    }]
                }
            }),
            // Direct CRD with invalid ModelSpec field type fails per-model without aborting.
            json!({
                "metadata": {"name": "bad-spec"},
                "spec": {"recipe": {"toml": "name = \"bad\"\n"}, "replicas": "not-a-number"}
            }),
        ];

        for m in &mut models {
            normalize_model_spec(m);
        }

        assert!(models[0].get("specError").is_none());
        assert_eq!(models[0]["spec"]["replicas"], 1);
        assert_eq!(
            models[0]["spec"]["variants"][0]["match"],
            json!({"backend": "cuda", "sharesHostMemory": true})
        );
        assert!(
            models[1]["specError"]
                .as_str()
                .is_some_and(|e| e.contains("integrated"))
        );
        assert!(
            models[2]["specError"]
                .as_str()
                .is_some_and(|e| e.contains("conflicting"))
        );
        assert!(
            models[3]["specError"]
                .as_str()
                .is_some_and(|e| e.contains("invalid spec"))
        );
    }
}
