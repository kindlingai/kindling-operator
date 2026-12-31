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

use anyhow::{Context as _, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures::{StreamExt, TryStreamExt};
use kindling_api::{ClusterSpec, ModelSpec};
use kube::runtime::{WatchStreamExt, watcher};
use kubernetes::*;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    signal::unix::{SignalKind, signal},
    sync::mpsc,
};
use tracing::{info, warn};

const HEALTHZ_PORT: u16 = 8081;
const RECONCILE_TIMEOUT: Duration = Duration::from_secs(120);
const HEALTHZ_STALE_AFTER: Duration = Duration::from_secs(180);
const HEALTHZ_CONN_TIMEOUT: Duration = Duration::from_secs(2);

/// Monotonic heartbeat updated whenever a reconcile pass completes (whether `Ok` or `Err`).
/// A pass that hits `RECONCILE_TIMEOUT` does not update the heartbeat, so repeated stalls flip
/// `/healthz` to 503 for the kubelet liveness probe.
#[derive(Clone)]
struct Heartbeat {
    started: Instant,
    last_ms: Arc<AtomicU64>,
    stale_after: Duration,
}

impl Heartbeat {
    fn new(stale_after: Duration) -> Self {
        Self {
            started: Instant::now(),
            last_ms: Arc::new(AtomicU64::new(0)),
            stale_after,
        }
    }

    fn beat(&self) {
        self.beat_at(Instant::now());
    }

    fn beat_at(&self, now: Instant) {
        let ms = u64::try_from(now.saturating_duration_since(self.started).as_millis())
            .unwrap_or(u64::MAX);
        self.last_ms.store(ms, Ordering::Relaxed);
    }

    fn healthy(&self) -> bool {
        self.healthy_at(Instant::now())
    }

    fn healthy_at(&self, now: Instant) -> bool {
        let elapsed_ms = u64::try_from(now.saturating_duration_since(self.started).as_millis())
            .unwrap_or(u64::MAX);
        let last_ms = self.last_ms.load(Ordering::Relaxed);
        let limit_ms = u64::try_from(self.stale_after.as_millis()).unwrap_or(u64::MAX);
        elapsed_ms.saturating_sub(last_ms) <= limit_ms
    }
}

async fn handle_healthz(mut stream: TcpStream, heartbeat: &Heartbeat) {
    let mut buf = [0u8; 1024];
    let mut read = 0;
    let deadline = tokio::time::Instant::now() + HEALTHZ_CONN_TIMEOUT;
    while read < buf.len() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return;
        }
        match tokio::time::timeout(remaining, stream.read(&mut buf[read..])).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                read += n;
                if buf[..read].contains(&b'\n') {
                    break;
                }
            }
            Ok(Err(_)) | Err(_) => return,
        }
    }
    let line = std::str::from_utf8(&buf[..read])
        .ok()
        .and_then(|s| s.lines().next())
        .unwrap_or_default();
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts
        .next()
        .and_then(|p| p.split('?').next())
        .unwrap_or_default();
    let (status, body) = match (method, path) {
        ("GET" | "HEAD", "/healthz") if heartbeat.healthy() => ("200 OK", "ok"),
        ("GET" | "HEAD", "/healthz") => ("503 Service Unavailable", "reconcile stale"),
        _ => ("404 Not Found", "not found"),
    };
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = tokio::time::timeout(HEALTHZ_CONN_TIMEOUT, async {
        stream.write_all(head.as_bytes()).await?;
        if method != "HEAD" {
            stream.write_all(body.as_bytes()).await?;
        }
        stream.shutdown().await
    })
    .await;
}

async fn serve_healthz(listener: TcpListener, heartbeat: Heartbeat) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let heartbeat = heartbeat.clone();
                tokio::spawn(async move {
                    handle_healthz(stream, &heartbeat).await;
                });
            }
            Err(e) => {
                warn!("healthz accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

async fn run_reconcile_pass<F>(timeout: Duration, heartbeat: &Heartbeat, fut: F)
where
    F: Future<Output = Result<()>>,
{
    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(())) => heartbeat.beat(),
        Ok(Err(e)) => {
            warn!("reconcile: {e:#}");
            heartbeat.beat();
        }
        Err(_) => {
            warn!(timeout_secs = timeout.as_secs(), "reconcile pass timed out");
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
        m["spec"] = serde_json::to_value(serde_json::from_value::<ModelSpec>(m["spec"].take())?)?;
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
    let heartbeat = Heartbeat::new(HEALTHZ_STALE_AFTER);
    let healthz_addr =
        std::env::var("HEALTHZ_ADDR").unwrap_or_else(|_| format!("0.0.0.0:{HEALTHZ_PORT}"));
    let healthz_listener = TcpListener::bind(&healthz_addr)
        .await
        .with_context(|| format!("bind healthz listener on {healthz_addr}"))?;
    tokio::spawn(serve_healthz(healthz_listener, heartbeat.clone()));
    let (client, watch_client) = kubernetes::clients().await?;
    let ctx = Context {
        client,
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
        let api = ctx.watch_api(&watch_client, kind);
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
    let mut term = signal(SignalKind::terminate())?;
    info!(namespace = ctx.ns, "starting reconciliation");
    loop {
        tokio::select! {
            _ = run_reconcile_pass(
                RECONCILE_TIMEOUT,
                &heartbeat,
                reconcile(&ctx, &mut reports, &mut portal, &mut updates, &mut tunnels),
            ) => {}
            _ = term.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
        tokio::select! {
            _ = rx.recv() => {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    _ = term.recv() => break,
                    _ = tokio::signal::ctrl_c() => break,
                }
            }
            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            _ = term.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    for (_, task) in std::mem::take(&mut tunnels).into_values() {
        task.abort();
    }
    Ok(())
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
    fn heartbeat_tracks_freshness_and_staleness() {
        let hb = Heartbeat::new(Duration::from_secs(180));
        assert!(hb.healthy_at(hb.started));
        assert!(hb.healthy_at(hb.started + Duration::from_secs(180)));
        assert!(!hb.healthy_at(hb.started + Duration::from_millis(180_001)));

        hb.beat_at(hb.started + Duration::from_secs(200));
        assert!(hb.healthy_at(hb.started + Duration::from_secs(200)));
        assert!(hb.healthy_at(hb.started + Duration::from_secs(380)));
        assert!(!hb.healthy_at(hb.started + Duration::from_millis(380_001)));
    }

    #[tokio::test]
    async fn reconcile_pass_updates_heartbeat_on_ok_and_err_but_not_timeout() {
        let hb = Heartbeat::new(Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(15)).await;
        run_reconcile_pass(Duration::from_secs(1), &hb, async { Ok(()) }).await;
        let after_ok = hb.last_ms.load(Ordering::Relaxed);
        assert!(after_ok > 0);

        tokio::time::sleep(Duration::from_millis(15)).await;
        run_reconcile_pass(Duration::from_secs(1), &hb, async {
            Err(anyhow::anyhow!("apiserver down"))
        })
        .await;
        let after_err = hb.last_ms.load(Ordering::Relaxed);
        assert!(after_err > after_ok);

        tokio::time::sleep(Duration::from_millis(15)).await;
        run_reconcile_pass(
            Duration::from_millis(20),
            &hb,
            std::future::pending::<Result<()>>(),
        )
        .await;
        assert_eq!(hb.last_ms.load(Ordering::Relaxed), after_err);
    }

    #[tokio::test]
    async fn healthz_endpoint_reflects_heartbeat_state() {
        async fn send(addr: std::net::SocketAddr, req: &str) -> String {
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(req.as_bytes()).await.unwrap();
            let mut resp = String::new();
            s.read_to_string(&mut resp).await.unwrap();
            resp
        }

        let hb = Heartbeat::new(Duration::from_millis(50));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_healthz(listener, hb.clone()));

        let ok = send(addr, "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
        assert!(ok.ends_with("\r\n\r\nok"), "{ok}");

        let head = send(
            addr,
            "HEAD /healthz?verbose HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await;
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert!(head.ends_with("\r\n\r\n"), "{head}");

        let missing = send(addr, "GET /nope HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(
            missing.starts_with("HTTP/1.1 404 Not Found\r\n"),
            "{missing}"
        );

        tokio::time::sleep(Duration::from_millis(75)).await;
        let stale = send(addr, "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(
            stale.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
            "{stale}"
        );
        assert!(stale.ends_with("\r\n\r\nreconcile stale"), "{stale}");

        hb.beat();
        let recovered = send(addr, "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(recovered.starts_with("HTTP/1.1 200 OK\r\n"), "{recovered}");

        server.abort();
    }
}
