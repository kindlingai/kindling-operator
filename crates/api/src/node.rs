use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Condition;

/// Hash that stands for one model-loader catalog entry in `status.catalog.pins`, so the report
/// carries no repository names, magnet URIs, or source URLs. The node agent hashes what the
/// loader's local `GET /catalog` lists; the operator hashes the entry it wrote. `kind` is the
/// source type (`huggingface`, `http`, or `p2p`) and `locator` its repo, URL, or magnet URI.
/// 16 hex characters.
pub fn catalog_pin_hash(name: &str, revision: &str, kind: &str, locator: &str) -> String {
    let mut h = Sha256::new();
    for part in [name, revision, kind, locator] {
        h.update(part.as_bytes());
        h.update([0]);
    }
    hex::encode(&h.finalize()[..8])
}

/// Hash for a catalog entry's origin locators, matching `catalog_pin_hash` identically for
/// single-source `huggingface`, `http`, and `p2p` entries, and deterministically covering
/// dual-source (`repo` + `magnet`) entries across operator and node-agent.
pub fn catalog_source_pin_hash(
    name: &str,
    revision: &str,
    repo: Option<&str>,
    url: Option<&str>,
    magnet: Option<&str>,
) -> String {
    let repo = repo.filter(|s| !s.is_empty());
    let url = url.filter(|s| !s.is_empty());
    let magnet = magnet.filter(|s| !s.is_empty());
    match (repo, url, magnet) {
        (Some(r), None, None) => catalog_pin_hash(name, revision, "huggingface", r),
        (None, Some(u), None) => catalog_pin_hash(name, revision, "http", u),
        (None, None, Some(m)) => catalog_pin_hash(name, revision, "p2p", m),
        (Some(r), None, Some(m)) => {
            let mut h = Sha256::new();
            for part in [name, revision, "huggingface", r, "p2p", m] {
                h.update(part.as_bytes());
                h.update([0]);
            }
            hex::encode(&h.finalize()[..8])
        }
        _ => {
            let mut h = Sha256::new();
            for part in [
                name,
                revision,
                repo.unwrap_or_default(),
                url.unwrap_or_default(),
                magnet.unwrap_or_default(),
            ] {
                h.update(part.as_bytes());
                h.update([0]);
            }
            hex::encode(&h.finalize()[..8])
        }
    }
}

/// One per joined Node, same name, created by the operator.
#[derive(CustomResource, Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[kube(
    group = "kindlingai.dev",
    version = "v1alpha1",
    kind = "KindlingNode",
    status = "NodeStatus",
    printcolumn = r#"{"name":"Class","type":"string","jsonPath":".status.nodeClass"}"#,
    printcolumn = r#"{"name":"Address","type":"string","jsonPath":".status.address"}"#,
    printcolumn = r#"{"name":"Device","type":"string","jsonPath":".status.inventory.device"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct NodeSpec {
    /// `false`: no new replicas, existing ones are re-placed.
    #[serde(default = "d_true")]
    pub schedulable: bool,
}

impl Default for NodeSpec {
    fn default() -> Self {
        Self { schedulable: true }
    }
}

/// Written by the operator and, for `inventory`, `live`, `net`, `encoder` and `catalog`, by the
/// node agent (server-side apply, field managers `kindling-operator` and `kindling-node-agent`).
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct NodeStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_class: Option<String>,
    /// Node InternalIP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    /// From the portal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inventory: Option<Inventory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live: Option<Live>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net: Option<Net>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encoder: Option<Encoder>,
    /// What the node's model-loader catalog names. Absent from agents that predate it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<CatalogReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub components: Option<Components>,
    /// Sum of the budgets of replica ranks placed here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocated_bytes: Option<u64>,
    /// Seconds an encoder pod was really encoding for donation. Operator-owned: the agent's
    /// gate total also counts time its pod was pending or crashing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub donated_seconds: Option<u64>,
    /// For example `contribution/<id>`; placement skips the node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserved_for: Option<String>,
    /// RFC 3339; since when the Node has not been Ready (failover timing).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_ready_since: Option<String>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct Inventory {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_arch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    /// Machine class reported by `tesserax machine` (e.g. `cuda-sm_121-128g`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    /// Quantized RAM step in GiB reported by `tesserax machine`.
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "ramStep")]
    pub ram_step: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shares_host_memory: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_memory_bytes: Option<u64>,
    /// `unified` (GPU and CPU share one memory pool), `discrete` or `none` (no device memory).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_topology: Option<String>,
    /// Whether `backend` is one the engine can run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_supported: Option<bool>,
    /// Backend the agent's own `/dev` and `/sys` show; differs from `backend` when the GPU
    /// runtime is not wired into the pod.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_detected: Option<String>,
    /// The model store's filesystem.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<StoreDisk>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tesserax_version: Option<String>,
    /// `schema`, `routes` and `recipe` of `tesserax --cli-json`, asked of the cluster's engine
    /// image on this node. The operator and the gateway take the engine's routes and the recipe
    /// keys a shared recipe may set from here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
    pub engine_surface: Option<serde_json::Value>,
}

/// Whether device memory shares the host RAM pool (`sharesHostMemory`, `host`, or `metal`).
pub fn shares_host_memory(inv: &Inventory) -> bool {
    inv.shares_host_memory.unwrap_or(false)
        || inv
            .backend
            .as_deref()
            .is_some_and(|b| b.eq_ignore_ascii_case("host") || b.eq_ignore_ascii_case("metal"))
}

/// Static facts of the filesystem under the node agent's `STORE_PATH`; free space is
/// `live.diskFreeBytes`.
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct StoreDisk {
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub total_bytes: u64,
    /// For example `xfs`; absent when the mount table does not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fs_type: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct Live {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_available_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_free_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_free_bytes: Option<u64>,
    /// RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<String>,
}

/// Local cache usage. A free space reserve may still trigger eviction when the budget is zero.
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct Cache {
    pub used_bytes: u64,
    pub budget_bytes: u64,
    /// What eviction could free now.
    pub evictable_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_free_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evicted_bytes: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct Net {
    #[serde(default)]
    pub interfaces: Vec<NetInterface>,
    #[serde(default)]
    pub memlock_unlimited: bool,
    /// Every RDMA device the agent sees, including ones no interface claims.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rdma_devices: Vec<RdmaDevice>,
    /// `/dev/infiniband/uverbs*` is visible, so RDMA can be opened from a pod.
    #[serde(default)]
    pub rdma_uverbs: bool,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct RdmaDevice {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub ports: Vec<RdmaPort>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct RdmaPort {
    #[serde(default)]
    pub port: u32,
    /// Kernel port state: `ACTIVE`, `DOWN`, `INIT`, ...
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// `Ethernet` (RoCE) or `InfiniBand`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link_layer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_mbps: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct NetInterface {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub addrs: Vec<String>,
    #[serde(default)]
    pub default_route: bool,
    /// RDMA device names on this interface.
    #[serde(default)]
    pub rdma: Vec<String>,
    /// Link speed from sysfs; absent for virtual or down links.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed_mbps: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct Encoder {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_seconds_total: Option<u64>,
}

/// The loader catalog as the node agent read it from the loader's local socket.
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct CatalogReport {
    /// RFC 3339; when the agent last read the catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<String>,
    /// Sorted `catalog_pin_hash` of every catalog entry.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pins: Vec<String>,
    /// Set instead of `pins` when the catalog could not be read: `loader_unreachable`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct Components {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_loader: Option<LoaderState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentat: Option<MentatState>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct LoaderState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Absent when the node loader has no current disk report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<Cache>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct MentatState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peers_seen: Option<u32>,
}

fn d_true() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_source_pin_hash_matches_legacy_and_handles_p2p() {
        let m = format!("magnet:?xt=urn:btmh:1220{}", "a".repeat(64));
        // Single-source huggingface and http stay 100% identical to catalog_pin_hash.
        assert_eq!(
            catalog_source_pin_hash("a--b", "rev1", Some("a/b"), None, None),
            catalog_pin_hash("a--b", "rev1", "huggingface", "a/b")
        );
        assert_eq!(
            catalog_source_pin_hash("w", "rev2", None, Some("https://files.example/w"), None),
            catalog_pin_hash("w", "rev2", "http", "https://files.example/w")
        );
        assert_eq!(
            catalog_source_pin_hash("p", "rev3", None, None, Some(&m)),
            catalog_pin_hash("p", "rev3", "p2p", &m)
        );
        // Dual-source (repo + magnet) is deterministic and distinct from either alone.
        let dual = catalog_source_pin_hash("a--b", "rev1", Some("a/b"), None, Some(&m));
        assert_eq!(dual.len(), 16);
        assert_eq!(
            dual,
            catalog_source_pin_hash("a--b", "rev1", Some("a/b"), None, Some(&m))
        );
        assert_ne!(
            dual,
            catalog_source_pin_hash("a--b", "rev1", Some("a/b"), None, None)
        );
        assert_ne!(
            dual,
            catalog_source_pin_hash("a--b", "rev1", None, None, Some(&m))
        );
    }

    #[test]
    fn inventory_class_ram_step_and_shares_host_memory() {
        let inv: Inventory = serde_json::from_str(
            r#"{"backend":"metal","class":"metal-apple9-128g","ramStep":128}"#,
        )
        .unwrap();
        assert_eq!(inv.class.as_deref(), Some("metal-apple9-128g"));
        assert_eq!(inv.ram_step, Some(128));
        assert!(shares_host_memory(&inv));
        let v = serde_json::to_value(&inv).unwrap();
        assert_eq!(v["class"], "metal-apple9-128g");
        assert_eq!(v["ramStep"], 128);

        let discrete = Inventory {
            backend: Some("cuda".into()),
            shares_host_memory: Some(false),
            ..Default::default()
        };
        assert!(!shares_host_memory(&discrete));
        let dv = serde_json::to_value(&discrete).unwrap();
        assert!(dv.get("class").is_none() && dv.get("ramStep").is_none());

        let host = Inventory {
            backend: Some("host".into()),
            ..Default::default()
        };
        assert!(shares_host_memory(&host));
    }
}
