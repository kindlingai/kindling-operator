//! Builds the `KindlingNode.status` fields owned by the agent (camelCase, as the CRD spells them)
//! and decides when a new snapshot is worth a patch.

use kindling::machine::MachineProbe;
use kindling::proto::NetInventory;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

const GIB: u64 = 1 << 30;
const HEARTBEAT: Duration = Duration::from_secs(30);

/// One probe round; `live` is `None` when `tesserax machine` failed.
pub struct Snapshot {
    pub inventory: Value,
    pub live: Option<Live>,
    pub net: Value,
    pub encoder: Option<Value>,
    /// Pin hashes of the loader catalog; `None` when the loader's socket does not answer.
    pub catalog: Option<Vec<String>>,
}

#[derive(Clone, Copy)]
pub struct Live {
    pub host_available_bytes: u64,
    pub device_free_bytes: Option<u64>,
    pub disk_free_bytes: u64,
}

pub fn inventory(probe: &MachineProbe, tesserax_version: &str) -> Value {
    let i = &probe.inventory;
    json!({
        "os": i.os,
        "arch": i.arch,
        "device": i.device,
        "backend": i.backend,
        "deviceArch": i.device_arch,
        "driver": i.driver,
        "sharesHostMemory": i.shares_host_memory,
        "deviceMemoryBytes": i.device_memory_bytes,
        "hostMemoryBytes": i.host_memory_bytes,
        "tesseraxVersion": tesserax_version,
    })
}

pub fn net(n: &NetInventory) -> Value {
    json!({
        "interfaces": n.interfaces.iter().map(|i| json!({
            "name": i.name,
            "addrs": i.addrs,
            "defaultRoute": i.default_route,
            "rdma": i.rdma,
        })).collect::<Vec<_>>(),
        "memlockUnlimited": n.memlock_unlimited,
    })
}

/// The server-side-apply body for `kindlingnodes/status`. Fields left out are released by SSA,
/// so a failed probe (no `live`) makes `status.live` disappear and the node goes not Ready.
pub fn apply_body(s: &Snapshot, observed_at: &str) -> Value {
    let mut status = json!({"inventory": s.inventory, "net": s.net});
    if let Some(l) = s.live {
        let mut live = json!({
            "hostAvailableBytes": l.host_available_bytes,
            "diskFreeBytes": l.disk_free_bytes,
            "observedAt": observed_at,
        });
        if let Some(d) = l.device_free_bytes {
            live["deviceFreeBytes"] = d.into();
        }
        status["live"] = live;
    }
    if let Some(e) = &s.encoder {
        status["encoder"] = e.clone();
    }
    status["catalog"] = match &s.catalog {
        Some(pins) => json!({"observedAt": observed_at, "pins": pins}),
        None => json!({"observedAt": observed_at, "error": "loader_unreachable"}),
    };
    json!({"apiVersion": "kindlingai.dev/v1alpha1", "kind": "KindlingNode", "status": status})
}

/// Remembers the last snapshot sent.
#[derive(Default)]
pub struct Sent {
    last: Option<(Instant, Snapshot)>,
}

impl Sent {
    /// Inventory, net, encoder or catalog changed, `live` appeared/vanished or moved >= 1 GiB, or 30 s passed.
    pub fn due(&self, s: &Snapshot, now: Instant) -> bool {
        let Some((at, p)) = &self.last else {
            return true;
        };
        let moved = |a: u64, b: u64| a.abs_diff(b) >= GIB;
        let live_changed = match (&p.live, &s.live) {
            (None, None) => false,
            (Some(a), Some(b)) => {
                moved(a.host_available_bytes, b.host_available_bytes)
                    || moved(a.disk_free_bytes, b.disk_free_bytes)
                    || match (a.device_free_bytes, b.device_free_bytes) {
                        (Some(x), Some(y)) => moved(x, y),
                        (None, None) => false,
                        _ => true,
                    }
            }
            _ => true,
        };
        live_changed
            || p.catalog != s.catalog
            || p.inventory != s.inventory
            || p.net != s.net
            || p.encoder.as_ref().map(|e| &e["state"]) != s.encoder.as_ref().map(|e| &e["state"])
            || now.duration_since(*at) >= HEARTBEAT
    }

    pub fn record(&mut self, s: Snapshot, now: Instant) {
        self.last = Some((now, s));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(host: u64) -> Snapshot {
        Snapshot {
            inventory: json!({"backend": "cuda"}),
            live: Some(Live {
                host_available_bytes: host,
                device_free_bytes: Some(5),
                disk_free_bytes: 7,
            }),
            net: json!({}),
            encoder: None,
            catalog: Some(vec![]),
        }
    }

    #[test]
    fn body_is_camel_case_and_drops_missing_live() {
        let mut s = snap(9);
        let b = apply_body(&s, "2026-01-01T00:00:00Z");
        assert_eq!(b["status"]["live"]["hostAvailableBytes"], 9);
        assert_eq!(b["status"]["live"]["deviceFreeBytes"], 5);
        assert!(b["status"].get("encoder").is_none());
        s.live = None;
        assert!(apply_body(&s, "t")["status"].get("live").is_none());
    }

    #[test]
    fn catalog_is_reported_as_pins_or_an_error_code() {
        let mut s = snap(0);
        s.catalog = Some(vec!["0123456789abcdef".into()]);
        let c = &apply_body(&s, "t")["status"]["catalog"];
        assert_eq!(c["pins"], json!(["0123456789abcdef"]));
        assert_eq!(c["observedAt"], "t");
        s.catalog = None;
        let c = &apply_body(&s, "t")["status"]["catalog"];
        assert_eq!(c["error"], "loader_unreachable");
        assert!(c.get("pins").is_none());
        let t = Instant::now();
        let mut sent = Sent::default();
        sent.record(snap(0), t);
        assert!(sent.due(&s, t));
    }

    #[test]
    fn patches_only_on_change_or_heartbeat() {
        let t = Instant::now();
        let mut sent = Sent::default();
        assert!(sent.due(&snap(0), t));
        sent.record(snap(0), t);
        assert!(!sent.due(&snap(GIB - 1), t));
        assert!(sent.due(&snap(GIB), t));
        assert!(sent.due(&snap(0), t + HEARTBEAT));
        let mut gone = snap(0);
        gone.live = None;
        assert!(sent.due(&gone, t));
    }
}
