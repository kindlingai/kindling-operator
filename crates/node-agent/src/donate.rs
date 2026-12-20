//! Auto-donate gate: when the operator sets `kindlingai.dev/donate` on this `KindlingNode`
//! (`{"pct":50,"hours":{"start_min":..,"end_min":..}|null}`), run `DonateGate` and keep the busy
//! file the encoder pod watches. Request idleness and loading models are covered by the
//! encoder's own `prom` pause targets, so the gate sees an always-idle supervisor.

use kindling_core::machine::MachineProbe;
use kindling_core::proto::default_headroom_bytes;
#[cfg(not(feature = "kind-e2e"))]
use kindling_core::{gpu::OwnPidGpuProbe, guard::SysinfoMemoryReader};
use kindling_donate::{
    DonateGate, DonateIdle, DonateSupervisorSnapshot, DonateSupervisorView, DonateTimings,
    GateSpec, SystemDonateClock,
};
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
    /// `KindlingNode.status.allocatedBytes`: the budgets of the model replicas placed here, the
    /// gate's active budget sum. Device memory in use would count the encoder's own scratch and
    /// make the gate pause the encoder it is meant to allow.
    pub allocated_bytes: AtomicU64,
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
                active_budget_sum: self.shared.allocated_bytes.load(Ordering::Relaxed),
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
#[cfg(not(feature = "kind-e2e"))]
fn is_own(pid: u32) -> bool {
    std::fs::read_link(format!("/proc/{pid}/exe"))
        .is_ok_and(|p| p.ends_with("tesserax") || p.ends_with("exlr8enc"))
}

// Only the kind test image has simulated hardware. Run the real gate, including its duty cycle.
#[cfg(feature = "kind-e2e")]
struct FakeDevice;

#[cfg(feature = "kind-e2e")]
impl kindling_core::guard::MemoryReader for FakeDevice {
    fn host_available_bytes(&self) -> u64 {
        128 << 30
    }
}

#[cfg(feature = "kind-e2e")]
impl kindling_core::gpu::GpuProbe for FakeDevice {
    fn utilization<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<u8>> + Send + 'a>> {
        Box::pin(async { Some(0) })
    }
}

fn allocated_of(node: &DynamicObject) -> u64 {
    node.data["status"]["allocatedBytes"]
        .as_u64()
        .unwrap_or_default()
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
        #[cfg(not(feature = "kind-e2e"))]
        Arc::new(OwnPidGpuProbe::new(is_own)),
        #[cfg(not(feature = "kind-e2e"))]
        Arc::new(SysinfoMemoryReader),
        #[cfg(feature = "kind-e2e")]
        Arc::new(FakeDevice),
        #[cfg(feature = "kind-e2e")]
        Arc::new(FakeDevice),
        Arc::new(SystemDonateClock),
        timings,
    );
    let mut spec = None;
    while !*shutdown.borrow() {
        // On a read error keep the last spec: a flaky API server must not stop a donation.
        match nodes.get(&node).await {
            Ok(n) => {
                spec = spec_of(&n);
                shared
                    .allocated_bytes
                    .store(allocated_of(&n), Ordering::Relaxed);
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn node(v: Value) -> DynamicObject {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn gate_input_comes_from_the_operators_view_of_the_node() {
        let n = node(json!({
            "apiVersion": "kindlingai.dev/v1alpha1", "kind": "KindlingNode",
            "metadata": {"name": "n", "annotations": {ANNOTATION: r#"{"pct":50,"hours":{"start_min":60,"end_min":120}}"#}},
            "status": {"allocatedBytes": 1234},
        }));
        assert_eq!(allocated_of(&n), 1234);
        let spec = spec_of(&n).unwrap();
        assert_eq!(spec.pct, 50);
        assert_eq!(spec.hours.unwrap().end_min, 120);
        let bare = node(
            json!({"apiVersion": "kindlingai.dev/v1alpha1", "kind": "KindlingNode", "metadata": {"name": "n"}}),
        );
        assert_eq!(allocated_of(&bare), 0);
        assert!(spec_of(&bare).is_none());
    }
}
