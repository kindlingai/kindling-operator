//! Builds the `KindlingNode.status` fields owned by the agent (camelCase, as the CRD spells them)
//! and decides when a new snapshot is worth a patch.

use crate::hw;
use kindling_core::machine::{MachineProbe, is_supported_backend};
use kindling_core::proto::{MachineInventory, NetInventory};
use serde_json::{Value, json};
use std::path::Path;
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

/// `unified` (GPU and CPU share one pool), `discrete` (dedicated device memory) or `none` (no
/// device memory: CPU-only host or a failed GPU probe).
fn memory_topology(i: &MachineInventory) -> &'static str {
    if i.shares_host_memory || i.backend == "metal" {
        "unified"
    } else if i.device_memory_bytes > 0 {
        "discrete"
    } else {
        "none"
    }
}

/// `detected_backend` is what the pod's own `/dev` and `/sys` show (`detect_backend_native`); next
/// to `backend` (what `tesserax machine` runs) it exposes a GPU runtime that is not wired into the
/// pod. `disk` is `hw::disk` of the store.
pub fn inventory(
    probe: &MachineProbe,
    tesserax_version: &str,
    detected_backend: &str,
    disk: Option<Value>,
    engine_surface: Option<&Value>,
) -> Value {
    let i = &probe.inventory;
    let mut v = json!({
        "hostname": i.hostname,
        "os": i.os,
        "arch": i.arch,
        "device": i.device,
        "backend": i.backend,
        "deviceArch": i.device_arch,
        "driver": i.driver,
        "sharesHostMemory": i.shares_host_memory,
        "deviceMemoryBytes": i.device_memory_bytes,
        "hostMemoryBytes": i.host_memory_bytes,
        "memoryTopology": memory_topology(i),
        "backendSupported": is_supported_backend(&i.backend),
        "backendDetected": detected_backend,
        "tesseraxVersion": tesserax_version,
    });
    if !probe.class.is_empty() {
        v["class"] = probe.class.clone().into();
    }
    if let Some(step) = u32::try_from(probe.ram_step).ok().filter(|&s| s > 0) {
        v["ramStep"] = step.into();
    }
    if let Some(d) = disk {
        v["disk"] = d;
    }
    if let Some(s) = engine_surface {
        v["engineSurface"] = s.clone();
    }
    v
}

/// The parts of `tesserax --cli-json` the operator and the gateway read; `None` when the output
/// is not a JSON object.
pub fn engine_surface(cli_json: &[u8]) -> Option<Value> {
    let doc: Value = serde_json::from_slice(cli_json).ok()?;
    let doc = doc.as_object()?;
    let kept = ["schema", "routes", "recipe"]
        .into_iter()
        .filter_map(|k| Some((k.to_owned(), doc.get(k)?.clone())))
        .collect();
    Some(Value::Object(kept))
}

/// `sys` and `dev` are `/sys` and `/dev`.
pub fn net(n: &NetInventory, sys: &Path, dev: &Path) -> Value {
    let interfaces: Vec<Value> = n
        .interfaces
        .iter()
        .map(|i| {
            let mut v = json!({
                "name": i.name,
                "addrs": i.addrs,
                "defaultRoute": i.default_route,
                "rdma": i.rdma,
            });
            if let Some(s) = hw::speed_mbps(sys, &i.name) {
                v["speedMbps"] = s.into();
            }
            v
        })
        .collect();
    json!({
        "interfaces": interfaces,
        "memlockUnlimited": n.memlock_unlimited,
        "rdmaDevices": hw::rdma_devices(sys),
        "rdmaUverbs": hw::rdma_uverbs(dev),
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
    use crate::hw::tests::{put, temp};
    use kindling_core::proto::NetInterface;

    fn machine(backend: &str, shares: bool, device_mem: u64) -> MachineProbe {
        MachineProbe {
            class: String::new(),
            ram_step: 0,
            inventory: MachineInventory {
                hostname: "h".into(),
                os: "linux".into(),
                arch: "aarch64".into(),
                device: "d".into(),
                backend: backend.into(),
                device_arch: String::new(),
                driver: String::new(),
                shares_host_memory: shares,
                device_memory_bytes: device_mem,
                host_memory_bytes: 1,
            },
            device_free_bytes: None,
            host_available_bytes: 0,
            supported: true,
        }
    }

    #[test]
    fn inventory_names_topology_runtime_and_disk() {
        let disk = json!({"path": "/store", "totalBytes": 9, "fsType": "xfs"});
        let v = inventory(
            &machine("cuda", true, 8),
            "1",
            "cuda",
            Some(disk.clone()),
            None,
        );
        assert_eq!(v["memoryTopology"], "unified");
        assert_eq!(v["backendSupported"], true);
        assert_eq!(v["backendDetected"], "cuda");
        assert_eq!(v["hostname"], "h");
        assert_eq!(v["disk"], disk);
        let v = inventory(&machine("rocm", false, 8), "1", "host", None, None);
        assert_eq!(v["memoryTopology"], "discrete");
        assert_eq!(v["backendDetected"], "host");
        assert!(v.get("disk").is_none());
        // Metal is unified even if the probe forgot the flag; no GPU memory is `none`.
        assert_eq!(
            inventory(&machine("metal", false, 8), "1", "metal", None, None)["memoryTopology"],
            "unified"
        );
        let v = inventory(&machine("host", false, 0), "1", "host", None, None);
        assert_eq!(v["memoryTopology"], "none");
        assert_eq!(v["backendSupported"], true);
        let v = inventory(&machine("unknown", false, 0), "1", "unknown", None, None);
        assert_eq!(v["memoryTopology"], "none");
        assert_eq!(v["backendSupported"], false);
        assert!(v.get("class").is_none());
        assert!(v.get("ramStep").is_none());

        let mut classified = machine("cuda", true, 128 * GIB);
        classified.class = "cuda.sm_121.128g.1x".into();
        classified.ram_step = 128;
        let v = inventory(&classified, "1", "cuda", None, None);
        assert_eq!(v["class"], "cuda.sm_121.128g.1x");
        assert_eq!(v["ramStep"], 128);
    }

    #[test]
    fn net_adds_link_speed_only_when_known_and_rdma_ports() {
        let sys = temp("net-sys");
        let dev = temp("net-dev");
        put(&sys, "class/net/eth0/speed", "10000\n");
        put(&sys, "class/net/eth1/speed", "-1\n");
        put(&sys, "class/infiniband/mlx5_0/ports/1/state", "4: ACTIVE\n");
        put(&dev, "infiniband/uverbs0", "");
        let iface = |name: &str| NetInterface {
            name: name.into(),
            addrs: vec!["10.0.0.1/24".into()],
            default_route: name == "eth0",
            rdma: vec![],
        };
        let n = NetInventory {
            interfaces: vec![iface("eth0"), iface("eth1")],
            memlock_unlimited: true,
        };
        let v = net(&n, &sys, &dev);
        assert_eq!(v["interfaces"][0]["speedMbps"], 10000);
        assert_eq!(v["interfaces"][0]["defaultRoute"], true);
        assert!(v["interfaces"][1].get("speedMbps").is_none());
        assert_eq!(v["rdmaDevices"][0]["ports"][0]["state"], "ACTIVE");
        assert_eq!(v["rdmaUverbs"], true);
        assert_eq!(v["memlockUnlimited"], true);
    }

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

    #[test]
    fn engine_surface_keeps_only_what_the_operator_reads() {
        let cli = br#"{"schema":1,"commands":["serve"],"routes":[{"path":"/v1/x"}],"recipe":{"remote_allow":["a"]}}"#;
        let surface = engine_surface(cli).unwrap();
        assert_eq!(
            surface,
            json!({"schema": 1, "routes": [{"path": "/v1/x"}], "recipe": {"remote_allow": ["a"]}})
        );
        let v = inventory(
            &machine("host", false, 0),
            "1",
            "host",
            None,
            Some(&surface),
        );
        assert_eq!(v["engineSurface"], surface);
        assert_eq!(engine_surface(b"not json"), None);
        assert_eq!(engine_surface(b"[]"), None);
    }
}
