//! `kindling-gateway`: the cluster's single front door for API traffic.
//!
//! Runs the Kindling proxy over a [`KubeRouteTable`] built from watches, so it only routes and
//! counts. It never talks to the portal: the operator reads `/internal/usage` from every
//! gateway pod, merges the counters and reports them.

mod routes;

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context as _, Result};
use bytes::Bytes;
use futures::StreamExt;
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode, body::Incoming, server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use k8s_openapi::api::core::v1::Secret;
use kindling_api::{KindlingModel, LABEL_OWNER, OWNER_PORTAL};
use kindling_core::idle::IdleTracker;
use kindling_core::metrics::{MetricsStore, now_epoch_ms};
use kindling_proxy::{DEFAULT_MAX_MULTIPART_BODY_BYTES, ProxyContext, RetryPolicy, run_proxy};
use kube::{
    Api, Client, Resource,
    runtime::{WatchStreamExt, reflector, watcher},
};
use serde_json::json;
use tokio::{net::TcpListener, signal::unix, sync::watch};
use tracing::{info, warn};

use routes::{GATEWAY_KEYS_SECRET, INTERNAL_KEY_SECRET, KubeRouteTable};

pub const PROXY_PORT: u16 = 8080;
const ADMIN_PORT: u16 = 9090;
/// After SIGTERM: stay up (not ready) this long so Service endpoints drop the pod first.
const DRAIN_DELAY: Duration = Duration::from_secs(5);
/// Then wait this long for in-flight requests (streams included) before exiting.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(40);
// Keep 9090 alive for one 10s sync plus reconciliation overhead, within the pod's 60s grace.
const FINAL_SCRAPE: Duration = Duration::from_secs(14);

struct Admin {
    route: Arc<KubeRouteTable>,
    metrics: Arc<MetricsStore>,
    boot_id: String,
    draining: AtomicBool,
}

impl Admin {
    async fn respond(&self, method: &Method, path: &str) -> (StatusCode, String) {
        match (method, path) {
            (&Method::GET, "/healthz") => (StatusCode::OK, "ok".into()),
            (&Method::GET, "/readyz")
                if self.route.ready() && !self.draining.load(Ordering::Relaxed) =>
            {
                (StatusCode::OK, "ok".into())
            }
            (&Method::GET, "/readyz") => (StatusCode::SERVICE_UNAVAILABLE, "not ready".into()),
            // Never acknowledged: sealed buckets are re-sent until they age out of the store,
            // and the operator dedups by (boot_id, instance_id, start).
            (&Method::GET, "/internal/usage") => {
                let pending = self.metrics.prepare_sync_buckets(now_epoch_ms()).await;
                let body = json!({"boot_id": self.boot_id, "buckets": pending.buckets});
                (StatusCode::OK, body.to_string())
            }
            _ => (StatusCode::NOT_FOUND, "not found".into()),
        }
    }
}

async fn serve_admin(admin: Arc<Admin>, listener: TcpListener) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let admin = Arc::clone(&admin);
        tokio::spawn(async move {
            let svc = service_fn(move |req: Request<Incoming>| {
                let admin = Arc::clone(&admin);
                async move {
                    let (status, body) = admin.respond(req.method(), req.uri().path()).await;
                    let mut resp = Response::new(Full::new(Bytes::from(body)));
                    *resp.status_mut() = status;
                    Ok::<_, Infallible>(resp)
                }
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), svc)
                .await;
        });
    }
}

/// Keeps `writer`'s store current from a watch; errors back off and retry forever.
fn reflect<K>(api: Api<K>, config: watcher::Config, writer: reflector::store::Writer<K>)
where
    K: Resource
        + Clone
        + k8s_openapi::serde::de::DeserializeOwned
        + std::fmt::Debug
        + Send
        + Sync
        + 'static,
    K::DynamicType: Default + Eq + std::hash::Hash + Clone + Send + Sync,
{
    tokio::spawn(async move {
        reflector::reflector(writer, watcher(api, config))
            .default_backoff()
            .for_each(|event| {
                if let Err(e) = event {
                    warn!("watch {}: {e}", std::any::type_name::<K>());
                }
                std::future::ready(())
            })
            .await;
    });
}

fn start(client: Client, ns: &str) -> Arc<KubeRouteTable> {
    let (models, models_w) = reflector::store::<KindlingModel>();
    reflect(
        Api::namespaced(client.clone(), ns),
        watcher::Config::default().labels(&format!("{LABEL_OWNER}={OWNER_PORTAL}")),
        models_w,
    );
    // Selecting by `metadata.name` is what the Role's `resourceNames` rule allows for list/watch.
    let secret = |name: &str| {
        let (store, w) = reflector::store::<Secret>();
        reflect(
            Api::namespaced(client.clone(), ns),
            watcher::Config::default().fields(&format!("metadata.name={name}")),
            w,
        );
        store
    };
    let keys = secret(GATEWAY_KEYS_SECRET);
    let internal = secret(INTERNAL_KEY_SECRET);
    let route = Arc::new(KubeRouteTable::new(
        models.clone(),
        keys.clone(),
        internal.clone(),
    ));
    let synced = Arc::clone(&route);
    tokio::spawn(async move {
        let (m, k, i) = tokio::join!(
            models.wait_until_ready(),
            keys.wait_until_ready(),
            internal.wait_until_ready()
        );
        if m.and(k).and(i).is_ok() {
            info!("watches synced");
            synced.mark_synced();
        }
    });
    route
}

async fn terminated() -> Result<()> {
    let mut term = unix::signal(unix::SignalKind::terminate())?;
    let mut int = unix::signal(unix::SignalKind::interrupt())?;
    tokio::select! { _ = term.recv() => {}, _ = int.recv() => {} }
    Ok(())
}

fn parse_max_multipart_bytes(raw: Option<&str>) -> usize {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return DEFAULT_MAX_MULTIPART_BODY_BYTES;
    };
    match val.parse::<usize>() {
        Ok(n) if n > 0 => n,
        _ => {
            warn!(
                value = val,
                default = DEFAULT_MAX_MULTIPART_BODY_BYTES,
                "invalid MAX_MULTIPART_BODY_BYTES; using default"
            );
            DEFAULT_MAX_MULTIPART_BODY_BYTES
        }
    }
}

fn parse_u64_env(name: &str, raw: Option<&str>, default: u64) -> u64 {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return default;
    };
    match val.parse::<u64>() {
        Ok(n) => n,
        Err(_) => {
            warn!(
                env = name,
                value = val,
                default,
                "invalid integer env; using default"
            );
            default
        }
    }
}

fn parse_bool_env(name: &str, raw: Option<&str>, default: bool) -> bool {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return default;
    };
    match val.to_ascii_lowercase().as_str() {
        "true" | "1" => true,
        "false" | "0" => false,
        _ => {
            warn!(
                env = name,
                value = val,
                default,
                "invalid boolean env; using default"
            );
            default
        }
    }
}

fn retry_policy_from_env<F>(get: F) -> RetryPolicy
where
    F: Fn(&str) -> Option<String>,
{
    let d = RetryPolicy::default();
    let max_retries = parse_u64_env(
        "GATEWAY_MAX_RETRIES",
        get("GATEWAY_MAX_RETRIES").as_deref(),
        d.max_retries as u64,
    ) as usize;
    let retry_5xx = parse_bool_env(
        "GATEWAY_RETRY_5XX",
        get("GATEWAY_RETRY_5XX").as_deref(),
        d.retry_5xx,
    );
    let unhealthy_threshold = parse_u64_env(
        "GATEWAY_UNHEALTHY_THRESHOLD",
        get("GATEWAY_UNHEALTHY_THRESHOLD").as_deref(),
        u64::from(d.unhealthy_threshold),
    )
    .min(u64::from(u32::MAX)) as u32;
    let cooldown = Duration::from_secs(parse_u64_env(
        "GATEWAY_COOLDOWN_SECONDS",
        get("GATEWAY_COOLDOWN_SECONDS").as_deref(),
        d.cooldown.as_secs(),
    ));
    let connect_timeout = Duration::from_secs(parse_u64_env(
        "GATEWAY_CONNECT_TIMEOUT_SECONDS",
        get("GATEWAY_CONNECT_TIMEOUT_SECONDS").as_deref(),
        d.connect_timeout.as_secs(),
    ));
    RetryPolicy {
        max_retries,
        retry_5xx,
        unhealthy_threshold,
        cooldown,
        connect_timeout,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let client = Client::try_default().await.context("kube client")?;
    let ns = std::env::var("NAMESPACE").unwrap_or_else(|_| client.default_namespace().to_owned());
    let max_multipart_body_bytes =
        parse_max_multipart_bytes(std::env::var("MAX_MULTIPART_BODY_BYTES").ok().as_deref());
    let retry_policy = retry_policy_from_env(|k| std::env::var(k).ok());

    let route = start(client, &ns);
    let metrics = MetricsStore::new();
    let idle = IdleTracker::new();
    let admin = Arc::new(Admin {
        route: Arc::clone(&route),
        metrics: Arc::clone(&metrics),
        boot_id: uuid::Uuid::new_v4().to_string(),
        draining: AtomicBool::new(false),
    });
    let listener = TcpListener::bind(("0.0.0.0", ADMIN_PORT))
        .await
        .context("bind admin port")?;
    tokio::spawn(serve_admin(Arc::clone(&admin), listener));

    let (stop, shutdown) = watch::channel(false);
    let ctx = ProxyContext::with_route_table(route, None, metrics, Arc::clone(&idle))
        .with_multipart_limit(max_multipart_body_bytes)
        .with_retry_policy(retry_policy);
    let mut proxy = tokio::spawn(run_proxy(ctx, shutdown));
    info!(namespace = %ns, max_multipart_body_bytes, ?retry_policy, "gateway started");

    tokio::select! {
        r = terminated() => r?,
        _ = &mut proxy => anyhow::bail!("proxy stopped unexpectedly"),
    }
    info!("draining");
    admin.draining.store(true, Ordering::Relaxed);
    tokio::time::sleep(DRAIN_DELAY).await;
    let _ = stop.send(true);
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, async {
        while idle.in_flight() > 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await;
    tokio::time::sleep(FINAL_SCRAPE).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kindling_proxy::RouteTable;

    fn admin(synced: bool) -> Admin {
        let (m, _) = reflector::store::<KindlingModel>();
        let (s, _) = reflector::store::<Secret>();
        let route = Arc::new(KubeRouteTable::new(m, s.clone(), s));
        if synced {
            route.mark_synced();
        }
        Admin {
            route,
            metrics: MetricsStore::new(),
            boot_id: "boot".into(),
            draining: AtomicBool::new(false),
        }
    }

    #[tokio::test]
    async fn usage_reports_boot_id_and_buckets() {
        let a = admin(true);
        a.metrics
            .end_request(
                "i1",
                "/v1/chat/completions",
                200,
                10,
                Some(5),
                Some("key_a"),
                now_epoch_ms(),
            )
            .await;
        let (status, body) = a.respond(&Method::GET, "/internal/usage").await;
        assert_eq!(status, StatusCode::OK);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["boot_id"], "boot");
        assert_eq!(v["buckets"][0]["instance_id"], "i1");
        assert_eq!(v["buckets"][0]["by_key"]["key_a"], 1);
        // Not acknowledged: the same bucket is reported again.
        let (_, again) = a.respond(&Method::GET, "/internal/usage").await;
        let v: serde_json::Value = serde_json::from_str(&again).unwrap();
        assert_eq!(v["buckets"][0]["instance_id"], "i1");
    }

    #[tokio::test]
    async fn readiness_needs_sync_bound_listener_and_no_drain() {
        let a = admin(true);
        assert_eq!(a.respond(&Method::GET, "/healthz").await.0, StatusCode::OK);
        assert_eq!(
            a.respond(&Method::GET, "/readyz").await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        a.route.set_proxy_error(None).await;
        assert_eq!(a.respond(&Method::GET, "/readyz").await.0, StatusCode::OK);
        a.draining.store(true, Ordering::Relaxed);
        assert_eq!(
            a.respond(&Method::GET, "/readyz").await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            a.respond(&Method::POST, "/readyz").await.0,
            StatusCode::NOT_FOUND
        );
    }

    #[test]
    fn parses_retry_policy_env_with_defaults_and_overrides() {
        assert_eq!(retry_policy_from_env(|_| None), RetryPolicy::default());
        let custom = retry_policy_from_env(|k| match k {
            "GATEWAY_MAX_RETRIES" => Some("0".into()),
            "GATEWAY_RETRY_5XX" => Some("false".into()),
            "GATEWAY_UNHEALTHY_THRESHOLD" => Some("5".into()),
            "GATEWAY_COOLDOWN_SECONDS" => Some("45".into()),
            "GATEWAY_CONNECT_TIMEOUT_SECONDS" => Some("10".into()),
            _ => None,
        });
        assert_eq!(
            custom,
            RetryPolicy {
                max_retries: 0,
                retry_5xx: false,
                unhealthy_threshold: 5,
                cooldown: Duration::from_secs(45),
                connect_timeout: Duration::from_secs(10),
            }
        );
        // Invalid values fall back safely to defaults.
        assert_eq!(
            retry_policy_from_env(|_| Some("bogus".into())),
            RetryPolicy::default()
        );
    }

    #[test]
    fn parses_max_multipart_body_bytes_env() {
        assert_eq!(
            parse_max_multipart_bytes(None),
            DEFAULT_MAX_MULTIPART_BODY_BYTES
        );
        assert_eq!(
            parse_max_multipart_bytes(Some("")),
            DEFAULT_MAX_MULTIPART_BODY_BYTES
        );
        assert_eq!(
            parse_max_multipart_bytes(Some("0")),
            DEFAULT_MAX_MULTIPART_BODY_BYTES
        );
        assert_eq!(
            parse_max_multipart_bytes(Some("not-a-number")),
            DEFAULT_MAX_MULTIPART_BODY_BYTES
        );
        assert_eq!(
            parse_max_multipart_bytes(Some("209715200")),
            200 * 1024 * 1024
        );
    }
}
