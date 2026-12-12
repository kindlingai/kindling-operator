//! Auto-donate gate: when the operator sets `kindlingai.dev/donate` on this `KindlingNode`
//! (`{"pct":50,"hours":{"start_min":..,"end_min":..}|null}`), run `DonateGate` and keep the busy
//! file the encoder pod watches. Request idleness and loading models are covered by the
//! encoder's own `prom` pause targets, so the gate sees an always-idle supervisor.

use kindling::donate::{
    DonateGate, DonateIdle, DonateSupervisorSnapshot, DonateSupervisorView, DonateTimings,
    GateSpec, SystemDonateClock,
};
use kindling::gpu::OwnPidGpuProbe;
use kindling::guard::SysinfoMemoryReader;
use kindling::machine::MachineProbe;
use kindling::proto::default_headroom_bytes;
use kube::api::{Api, DynamicObject};
use serde_json::{Value, json};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

const DIR: &str = "/var/lib/kindling/donate";
const ANNOTATION: &str = "kindlingai.dev/donate";

/// Written by the probe loop, read by the gate and the status loop.
#[derive(Default)]
pub struct Shared {
    /// Device memory in use by anything, the gate's stand-in for the active model budgets.
    pub used_bytes: AtomicU64,
    /// `status.encoder`; `None` while donation is not configured for the node.
    pub encoder: Mutex<Option<Value>>,
}

struct View {
    shared: Arc<Shared>,
    total: u64,
    headroom: u64,
}

impl DonateSupervisorView for View {
    fn snapshot<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = DonateSupervisorSnapshot> + Send + 'a>> {
        Box::pin(async move {
            DonateSupervisorSnapshot {
                active_budget_sum: self.shared.used_bytes.load(Ordering::Relaxed),
                has_blocking_instance: false,
                headroom_bytes: self.headroom,
                total_memory_bytes: self.total,
            }
        })
    }
}

struct AlwaysIdle;

impl DonateIdle for AlwaysIdle {
    fn is_idle_for(&self, _: std::time::Duration) -> bool {
        true
    }
}

/// The agent sees the host PID namespace: a compute process is ours when its binary is one of these.
fn is_own(pid: u32) -> bool {
    std::fs::read_link(format!("/proc/{pid}/exe"))
        .is_ok_and(|p| p.ends_with("tesserax") || p.ends_with("exlr8enc"))
}

fn spec_of(node: &DynamicObject) -> Option<GateSpec> {
    let raw = node.metadata.annotations.as_ref()?.get(ANNOTATION)?;
    serde_json::from_str(raw)
        .inspect_err(|e| tracing::warn!("bad {ANNOTATION} annotation: {e}"))
        .ok()
}

pub async fn run(
    probe: MachineProbe,
    nodes: Api<DynamicObject>,
    node: String,
    shared: Arc<Shared>,
    mut shutdown: watch::Receiver<bool>,
) {
    let inv = &probe.inventory;
    let view = View {
        shared: shared.clone(),
        total: inv.device_memory_bytes,
        headroom: default_headroom_bytes(inv.device_memory_bytes, inv.shares_host_memory),
    };
    let timings = DonateTimings::default();
    let interval = timings.loop_interval;
    let gate = DonateGate::new(
        PathBuf::from(DIR),
        probe,
        Arc::new(view),
        Arc::new(AlwaysIdle),
        Arc::new(OwnPidGpuProbe::new(is_own)),
        Arc::new(SysinfoMemoryReader),
        Arc::new(SystemDonateClock),
        timings,
    );
    let mut spec = None;
    while !*shutdown.borrow() {
        // On a read error keep the last spec: a flaky API server must not stop a donation.
        match nodes.get(&node).await {
            Ok(n) => spec = spec_of(&n),
            Err(e) => tracing::warn!("cannot read KindlingNode: {e}"),
        }
        let was_on = gate.spec().await.is_some();
        gate.set_spec(spec.clone()).await;
        let encoder = if spec.is_some() {
            if !was_on {
                gate.ensure_busy_file(); // paused until the first evaluation allows
            }
            let state = gate.tick(&mut shutdown).await;
            Some(json!({"state": state, "activeSecondsTotal": gate.active_s_total().await}))
        } else {
            if was_on {
                gate.remove_busy_file();
            }
            None
        };
        *shared.encoder.lock().unwrap() = encoder;
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = shutdown.changed() => {}
        }
    }
    // Agent going away: leave the encoder paused rather than ungated.
    if spec.is_some() {
        gate.ensure_busy_file();
    }
    gate.persist_total().await;
}
