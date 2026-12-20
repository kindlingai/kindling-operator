//! Per-node agent: probes the GPU, memory, disk and network and writes the results to
//! `KindlingNode.status` (`inventory`, `live`, `net`, `encoder`, `catalog`) with server-side apply.

mod catalog;
mod donate;
mod hw;
mod status;

use anyhow::{Context, Result};
use kindling_core::machine::{
    MachineProbe, detect_backend_native, disk_free_bytes, host_available_bytes, parse_machine_json,
};
use kube::api::{Api, ApiResource, DynamicObject, GroupVersionKind, Patch, PatchParams};
use serde_json::Value;
use status::{Live, Sent, Snapshot};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

const FIELD_MANAGER: &str = "kindling-node-agent";
const STORE_DEFAULT: &str = "/store";
const INTERVAL: Duration = Duration::from_secs(10);
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

/// `tesserax machine` with the pod's own environment (GPU variables, `FAKE_MACHINE` in e2e).
async fn probe(node: &str) -> Result<MachineProbe> {
    let mut cmd = Command::new("tesserax");
    cmd.arg("machine")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(PROBE_TIMEOUT, cmd.output())
        .await
        .context("tesserax machine timed out")?
        .context("cannot run tesserax machine")?;
    anyhow::ensure!(
        out.status.success(),
        "tesserax machine exited with {}",
        out.status
    );
    parse_machine_json(&String::from_utf8_lossy(&out.stdout), node.to_owned())
}

/// `tesserax --version` prints `tesserax <semver>`.
async fn tesserax_version() -> String {
    let mut cmd = Command::new("tesserax");
    cmd.arg("--version")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(PROBE_TIMEOUT, cmd.output()).await;
    if let Ok(Ok(o)) = out
        && o.status.success()
        && let Some(v) = String::from_utf8_lossy(&o.stdout).strip_prefix("tesserax ")
        && let Some(v) = v.split_whitespace().next()
    {
        return v.to_owned();
    }
    "unknown".to_owned()
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let node = std::env::var("NODE_NAME").context("NODE_NAME is not set")?;
    let client = kube::Client::try_default().await?;
    let gvk = GroupVersionKind::gvk("kindlingai.dev", "v1alpha1", "KindlingNode");
    let nodes: Api<DynamicObject> = Api::all_with(
        client,
        &ApiResource::from_gvk_with_plural(&gvk, "kindlingnodes"),
    );
    let params = PatchParams::apply(FIELD_MANAGER).force();

    let store = PathBuf::from(std::env::var("STORE_PATH").unwrap_or_else(|_| STORE_DEFAULT.into()));
    let loader = catalog::client(&store)?;
    let version = tesserax_version().await;
    // Written by the `engine-surface` init container, which runs the cluster's engine image.
    let surface = std::env::var("ENGINE_CLI_JSON")
        .ok()
        .and_then(|path| std::fs::read(path).ok())
        .and_then(|bytes| status::engine_surface(&bytes));
    if surface.is_none() {
        tracing::warn!("no engine surface: the operator will reject recipes that set serve keys");
    }
    let mut sent = Sent::default();
    let mut inventory: Option<Value> = None;
    let mut tick = tokio::time::interval(INTERVAL);
    let shared = Arc::new(donate::Shared::default());
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut gate = None;
    let mut term = signal(SignalKind::terminate())?;
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = term.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
        let live = match probe(&node).await {
            Ok(p) => {
                if gate.is_none()
                    && kindling_core::machine::is_supported_gpu_backend(&p.inventory.backend)
                {
                    gate = Some(tokio::spawn(donate::run(
                        p.clone(),
                        nodes.clone(),
                        node.clone(),
                        shared.clone(),
                        stop_rx.clone(),
                    )));
                }
                inventory = Some(status::inventory(
                    &p,
                    &version,
                    detect_backend_native(),
                    hw::disk(&store),
                    surface.as_ref(),
                ));
                Some(Live {
                    host_available_bytes: host_available_bytes(),
                    device_free_bytes: p.device_free_bytes,
                    disk_free_bytes: disk_free_bytes(&store),
                })
            }
            Err(e) => {
                tracing::warn!("probe failed: {e:#}");
                None
            }
        };
        // No inventory yet: nothing the operator could use.
        let Some(inventory) = inventory.clone() else {
            continue;
        };
        let snap = Snapshot {
            inventory,
            live,
            net: status::net(
                &kindling_core::net::to_net_inventory(),
                Path::new("/sys"),
                Path::new("/dev"),
            ),
            catalog: catalog::pins(&loader).await,
            encoder: shared.encoder.lock().unwrap().clone(),
        };
        let now = Instant::now();
        if !sent.due(&snap, now) {
            continue;
        }
        let observed_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let body = status::apply_body(&snap, &observed_at);
        match nodes
            .patch_status(&node, &params, &Patch::Apply(&body))
            .await
        {
            Ok(_) => sent.record(snap, now),
            Err(e) => tracing::warn!("status patch failed: {e}"),
        }
    }
    // Let the gate pause the encoder before the pod goes away.
    let _ = stop_tx.send(true);
    if let Some(g) = gate {
        let _ = tokio::time::timeout(Duration::from_secs(5), g).await;
    }
    Ok(())
}
