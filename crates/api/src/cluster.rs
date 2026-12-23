use k8s_openapi::api::core::v1::{
    Affinity, LocalObjectReference, ResourceRequirements, Toleration,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{Condition, RolloutSpec, SecretKeyRef};

/// Cluster-wide configuration. The operator reconciles only the object named `default`.
#[derive(CustomResource, Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[kube(
    group = "kindlingai.dev",
    version = "v1alpha1",
    kind = "KindlingCluster",
    status = "ClusterStatus",
    printcolumn = r#"{"name":"Mode","type":"string","jsonPath":".status.mode"}"#,
    printcolumn = r#"{"name":"Joined","type":"integer","jsonPath":".status.nodes.joined"}"#,
    printcolumn = r#"{"name":"Ready","type":"integer","jsonPath":".status.nodes.ready"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct ClusterSpec {
    /// Absent means offline mode.
    #[serde(default)]
    pub portal: Option<PortalSpec>,
    /// Release channel for automatic component image updates (`stable`, `canary`, or `pinned`).
    /// Applies to Tessera, model-loader, and Mentat when `portal.url` is set and the component's
    /// image uses its official Kindling repository with a numeric release tag.
    #[serde(default)]
    pub channel: ReleaseChannel,
    /// Maintenance window schedule for update-driven restarts. Absent means always open
    /// (unless configured in the portal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance: Option<MaintenanceSpec>,
    /// Cluster-wide rollout defaults for replacing running model replicas.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollout: Option<RolloutSpec>,
    /// Inventory by default. Joining a GPU worker requires an inference selector or a manual class.
    #[serde(default)]
    pub discovery: HardwareDiscovery,
    /// First match wins. Manual classes take precedence over hardware profiles.
    #[serde(default)]
    pub node_classes: Vec<NodeClass>,
    #[serde(default)]
    pub model_store: ModelStoreSpec,
    #[serde(default)]
    pub storage: StorageSpec,
    #[serde(default)]
    pub mentat: MentatSpec,
    #[serde(default)]
    pub engine: EngineSpec,
    #[serde(default)]
    pub lend: LendSpec,
    #[serde(default)]
    pub node_agent: ImageSpec,
    /// Portal mode only.
    #[serde(default)]
    pub gateway: GatewaySpec,
    #[serde(default)]
    pub encoder: EncoderSpec,
    #[serde(default)]
    pub image_pull_secrets: Vec<LocalObjectReference>,
    #[serde(default = "d_failover")]
    pub failover_after_seconds: u32,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveryGpu {
    pub resource_name: Option<String>,
    pub runtime_class_name: Option<String>,
    pub supplemental_groups: Option<Vec<i64>>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HardwareProfile {
    pub name: Option<String>,
    pub gpu: Option<DiscoveryGpu>,
    pub rdma: Option<RdmaSpec>,
    pub store_host_path: Option<String>,
    pub disk_budget: Option<String>,
    pub min_free: Option<String>,
    pub mentat_announce_ifaces: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HardwareDiscovery {
    #[serde(default = "d_true")]
    pub enabled: bool,
    /// Select GPU workers to join. Absent means no automatic joins.
    pub inference_selector: Option<LabelSelector>,
    /// Restricts donation to the matching automatically joined GPU workers. Absent: a cluster
    /// created with this field available lets every such worker donate when the portal grants
    /// it, and an older cluster lets none. Donation always also needs a portal grant.
    pub donation_selector: Option<LabelSelector>,
    /// Takes precedence over both inference and manual classes.
    pub exclude_selector: Option<LabelSelector>,
    pub store_host_path: Option<String>,
    #[serde(default)]
    pub profiles: std::collections::BTreeMap<String, HardwareProfile>,
}

impl Default for HardwareDiscovery {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StorageSpec {
    /// Persistent application data, separate from cached weights and compiled kernels.
    #[serde(default)]
    pub model_data: Option<ModelDataSpec>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ModelDataSpec {
    #[serde(default)]
    pub enabled: bool,
    /// Absent selects the default StorageClass. An empty string disables dynamic provisioning.
    #[serde(default)]
    pub storage_class_name: Option<String>,
    #[serde(default = "data_size")]
    pub size: String,
    #[serde(default = "data_modes")]
    pub access_modes: Vec<String>,
    #[serde(default)]
    pub retention_policy: DataRetention,
    /// Workloads that get a claim automatically. An explicit binding also enables a model.
    #[serde(default = "data_workloads")]
    pub workloads: Vec<crate::Workload>,
    /// Keys are portal-<deployment ID> or model-<manual model UID>.
    #[serde(default)]
    pub bindings: std::collections::BTreeMap<String, DataBinding>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum DataRetention {
    #[default]
    Retain,
    DeleteWithCluster,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DataBinding {
    pub existing_claim: String,
}

fn data_size() -> String {
    "1Gi".into()
}

fn data_modes() -> Vec<String> {
    vec!["ReadWriteMany".into()]
}

fn data_workloads() -> Vec<crate::Workload> {
    vec![crate::Workload::speech(), crate::Workload::live()]
}

impl Default for ClusterSpec {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PortalSpec {
    #[serde(default = "d_portal_url")]
    pub url: String,
    pub token_secret_ref: SecretKeyRef,
    /// Also report hand-written `KindlingModel`s to the portal: name, workload, replicas, memory budget and the node, state and resident bytes of each rank.
    #[serde(default)]
    pub report_manual_models: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct NodeClass {
    pub name: String,
    /// An empty selector matches every node.
    #[serde(default)]
    pub selector: LabelSelector,
    #[serde(default)]
    pub tolerations: Vec<Toleration>,
    #[serde(default)]
    pub gpu: GpuSpec,
    #[serde(default)]
    pub rdma: RdmaSpec,
    #[serde(default = "d_store_path")]
    pub store_host_path: String,
    #[serde(default = "d_state_path")]
    pub state_host_path: String,
    /// Limit the local cache. An empty string disables this limit.
    #[serde(default = "d_disk_budget")]
    pub disk_budget: String,
    /// Reserve free space on the store filesystem. Defaults to 15% with the bundled loader.
    #[serde(default)]
    pub min_free: Option<String>,
    /// Default: `kindling_core::proto::default_headroom_bytes`.
    #[serde(default)]
    pub headroom_bytes: Option<u64>,
    /// `MENTAT_ANNOUNCE_IFACES`.
    #[serde(default)]
    pub mentat_announce_ifaces: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GpuSpec {
    #[serde(default)]
    pub access: GpuAccess,
    /// `Resource` mode: pods request one of this resource.
    #[serde(default = "d_gpu_resource")]
    pub resource_name: String,
    #[serde(default)]
    pub runtime_class_name: String,
    /// For example `[44]` for `/dev/kfd`.
    #[serde(default)]
    pub supplemental_groups: Vec<i64>,
}

impl Default for GpuSpec {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum GpuAccess {
    #[default]
    Resource,
    Runtime,
    /// CPU-only node class: no GPU resource limits, runtimeClassName, or NVIDIA env vars.
    None,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RdmaSpec {
    /// For example `rdma/spark_roce`; empty means privileged `/dev/infiniband`.
    #[serde(default)]
    pub resource_name: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ModelStoreSpec {
    #[serde(default = "d_loader_image")]
    pub image: String,
    #[serde(default)]
    pub hf_token_secret_ref: Option<SecretKeyRef>,
    #[serde(default)]
    pub discovery: Discovery,
    #[serde(default)]
    pub mentat_prefer_tags: Vec<String>,
    /// Forced on when discovery is `Mentat`.
    #[serde(default)]
    pub host_network: bool,
    /// For example `["--dedup=copy"]`.
    #[serde(default)]
    pub extra_args: Vec<String>,
    /// Optional shared store (NAS). Absent: every node pulls from the origin itself.
    #[serde(default)]
    pub seed: Option<SeedSpec>,
    /// Peer-to-peer distribution settings for `model-loader`.
    #[serde(default)]
    pub p2p: Option<P2pSpec>,
}

/// Peer-to-peer distribution settings for `model-loader`.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct P2pSpec {
    /// Enable peer-to-peer downloads (enabled by default).
    #[serde(default = "d_true")]
    pub enabled: bool,
    /// Opt in to seeding verified peer-to-peer weights back to the public peer-to-peer network.
    #[serde(default)]
    pub seed: bool,
    /// Cap on peer-to-peer download rate in bytes/sec (e.g. `50M`); absent or `0` disables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_rate: Option<String>,
    /// Cap on peer-to-peer upload/seeding rate in bytes/sec (e.g. `10M`); absent or `0` disables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed_rate: Option<String>,
    /// Peer-to-peer TCP listen port (`0` or absent lets `model-loader` choose an available port).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

impl Default for P2pSpec {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

impl Default for ModelStoreSpec {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum Discovery {
    #[default]
    K8s,
    Mentat,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SeedSpec {
    /// Existing RWX claim. Mutually exclusive with provisioning fields.
    #[serde(default)]
    pub claim_name: Option<String>,
    /// Request a retained RWX claim of this size.
    #[serde(default)]
    pub size: Option<String>,
    #[serde(default)]
    pub storage_class_name: Option<String>,
    /// Pre-bind a static seed volume instead of provisioning dynamically.
    #[serde(default)]
    pub volume_name: Option<String>,
    #[serde(default)]
    pub sub_path: String,
    #[serde(default)]
    pub mirror: Mirror,
    /// Affinity for the root pod.
    #[serde(default)]
    pub root_affinity: Option<Affinity>,
    /// For example `["--pull-workers=16"]`.
    #[serde(default)]
    pub root_extra_args: Vec<String>,
    #[serde(default)]
    pub root_resources: Option<ResourceRequirements>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum Mirror {
    #[default]
    OnDemand,
    All,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MentatSpec {
    #[serde(default = "d_true")]
    pub enabled: bool,
    #[serde(default = "d_mentat_image")]
    pub image: String,
    #[serde(default = "d_universe")]
    pub universe: String,
    /// Generated when absent.
    #[serde(default)]
    pub secret_ref: Option<SecretKeyRef>,
    /// 0 disables UDP announce.
    #[serde(default = "d_announce_port")]
    pub announce_port: u16,
}

impl Default for MentatSpec {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct EngineSpec {
    #[serde(default = "d_engine_image")]
    pub image: String,
    /// Allow portal workloads to compact host memory before starting.
    #[serde(default, rename = "allowPortalCompaction")]
    pub allow_portal_compaction: bool,
    /// Deprecated and ignored: `memoryPolicy: Reservation` is the default and needs no permission.
    /// Kept so that a spec that still sets it applies.
    #[serde(default, rename = "allowReservationOnly")]
    pub allow_reservation_only: bool,
    /// Override `spec.channel` for the engine alone (`stable` or `canary`). Absent inherits
    /// `spec.channel`. Needs `portal.url`, the default Kindling engine repository without a
    /// digest, and a model without its own `image`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<EngineChannel>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
pub struct LendSpec {
    /// Allow GPU lending in this cluster.
    #[serde(default)]
    pub enabled: bool,
}

/// Cluster-wide release channel for automatic component updates.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ReleaseChannel {
    #[default]
    Stable,
    Canary,
    Pinned,
}

/// Release track of the default engine (overrides `spec.channel` for the engine when set).
#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum EngineChannel {
    Stable,
    Canary,
}

/// Cluster-wide maintenance window schedule for update-driven restarts.
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceSpec {
    /// Recurring UTC windows during which update-driven restarts may start (at most 16).
    /// Empty means always open.
    #[serde(default)]
    pub windows: Vec<MaintenanceWindow>,
}

/// One recurring maintenance window in UTC.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceWindow {
    /// UTC days of the week (`Mon`..`Sun`) when the window starts. Omitted or empty means every day.
    #[serde(default)]
    pub days: Vec<Weekday>,
    /// Start time in 24-hour `HH:MM` UTC.
    pub start: String,
    /// Duration in minutes (`1` to `1440`).
    pub duration_minutes: u32,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq, Hash)]
pub enum Weekday {
    Mon,
    Tue,
    Wed,
    Thu,
    Fri,
    Sat,
    Sun,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum MaintenanceState {
    Open,
    Closed,
    Unrestricted,
    Invalid,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum MaintenanceSource {
    Cluster,
    Portal,
    None,
}

/// Channel versions offered and waiting for the next maintenance window.
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct MaintenancePending {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loader_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentat_version: Option<String>,
}

/// Effective maintenance window status.
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct MaintenanceStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<MaintenanceState>,
    /// RFC 3339 timestamp of the next window start. Absent when unrestricted or invalid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<MaintenanceSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<MaintenancePending>,
}

impl Default for EngineSpec {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

/// Empty image means the chart's appVersion.
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
pub struct ImageSpec {
    #[serde(default)]
    pub image: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GatewaySpec {
    /// Empty means the chart's appVersion.
    #[serde(default)]
    pub image: String,
    #[serde(default = "d_gateway_replicas")]
    pub replicas: u32,
    #[serde(default = "d_service_type")]
    pub service_type: String,
    /// Maximum multipart/form-data request body buffered for model-name routing, in bytes (default 100 MiB).
    #[serde(default = "d_max_multipart_body_bytes")]
    pub max_multipart_body_bytes: u64,
    /// Upstream retry, failover, and passive replica health policy.
    #[serde(default)]
    pub retries: GatewayRetrySpec,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GatewayRetrySpec {
    /// Maximum failover attempts onto other replicas after an initial failure (`0` disables retries).
    #[serde(default = "d_gateway_max_retries")]
    pub max_retries: u32,
    /// Retry upstream `502`/`503`/`504` responses in addition to connection/transport errors.
    #[serde(default = "d_true")]
    pub retry_5xx: bool,
    /// Consecutive retryable failures before placing a replica into cooldown (`0` disables cooldowns).
    #[serde(default = "d_gateway_unhealthy_threshold")]
    pub unhealthy_threshold: u32,
    /// Seconds a cooled-down replica is skipped before becoming eligible again.
    #[serde(default = "d_gateway_cooldown_seconds")]
    pub cooldown_seconds: u64,
    /// TCP connect timeout for upstream model pods in seconds (`0` disables timeout).
    #[serde(default = "d_gateway_connect_timeout_seconds")]
    pub connect_timeout_seconds: u64,
}

impl Default for GatewayRetrySpec {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

impl Default for GatewaySpec {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct EncoderSpec {
    #[serde(default = "d_encoder_repo")]
    pub repository: String,
}

impl Default for EncoderSpec {
    fn default() -> Self {
        serde_json::from_str("{}").expect("all fields default")
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum ClusterMode {
    Portal,
    Offline,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct ClusterStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<ClusterMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub portal: Option<PortalStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nodes: Option<NodeCounts>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    /// Recorded once, before the operator first acts on the cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub donation_default: Option<DonationDefault>,
    /// The `spec.channel` that `loaderVersion` and `mentatVersion` were resolved for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    /// The effective channel (`engine.channel` or `spec.channel`) that `engineVersion` was resolved for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_channel: Option<String>,
    /// Last good engine version resolved from the channel. Kept across operator restarts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_version: Option<String>,
    /// Last good model-loader version resolved from the channel. Kept across operator restarts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loader_version: Option<String>,
    /// Last good mentat version resolved from the channel. Kept across operator restarts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentat_version: Option<String>,
    /// Effective maintenance window state and pending channel updates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance: Option<MaintenanceStatus>,
    /// `Ready`, `PortalLinked`, `MeshReady`, `ModelStoreReady`, `Ignored`, ...
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

/// What automatically joined GPU workers may do about donation when no `donationSelector` is set.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum DonationDefault {
    /// The portal decides per worker through its own donation grant.
    Portal,
    /// The cluster existed before this default: donation needs a `donationSelector`.
    Legacy,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct PortalStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sync_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_attempt_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consecutive_failures: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct NodeCounts {
    #[serde(default)]
    pub joined: u32,
    #[serde(default)]
    pub ready: u32,
}

fn d_true() -> bool {
    true
}
fn d_failover() -> u32 {
    120
}
fn d_portal_url() -> String {
    "https://app.kindlingai.dev".into()
}
fn d_store_path() -> String {
    "/var/lib/model-loader".into()
}
fn d_state_path() -> String {
    "/var/lib/kindling".into()
}
fn d_gpu_resource() -> String {
    "nvidia.com/gpu".into()
}
pub const DEFAULT_LOADER_IMAGE: &str = "ghcr.io/kindlingai/model-loader:0.3.2";
fn d_loader_image() -> String {
    DEFAULT_LOADER_IMAGE.into()
}

fn d_disk_budget() -> String {
    "70%".into()
}
pub const DEFAULT_MENTAT_IMAGE: &str = "ghcr.io/kindlingai/mentatd:0.29.0";
fn d_mentat_image() -> String {
    DEFAULT_MENTAT_IMAGE.into()
}
fn d_universe() -> String {
    "default".into()
}
fn d_announce_port() -> u16 {
    6382
}
pub const DEFAULT_ENGINE_IMAGE: &str = "ghcr.io/kindlingai/tessera:0.8.14";
fn d_engine_image() -> String {
    DEFAULT_ENGINE_IMAGE.into()
}
fn d_gateway_replicas() -> u32 {
    2
}
fn d_service_type() -> String {
    "ClusterIP".into()
}
pub const DEFAULT_MAX_MULTIPART_BODY_BYTES: u64 = 100 * 1024 * 1024;
fn d_max_multipart_body_bytes() -> u64 {
    DEFAULT_MAX_MULTIPART_BODY_BYTES
}
pub const DEFAULT_GATEWAY_MAX_RETRIES: u32 = 2;
pub const DEFAULT_GATEWAY_UNHEALTHY_THRESHOLD: u32 = 3;
pub const DEFAULT_GATEWAY_COOLDOWN_SECONDS: u64 = 30;
pub const DEFAULT_GATEWAY_CONNECT_TIMEOUT_SECONDS: u64 = 5;
fn d_gateway_max_retries() -> u32 {
    DEFAULT_GATEWAY_MAX_RETRIES
}
fn d_gateway_unhealthy_threshold() -> u32 {
    DEFAULT_GATEWAY_UNHEALTHY_THRESHOLD
}
fn d_gateway_cooldown_seconds() -> u64 {
    DEFAULT_GATEWAY_COOLDOWN_SECONDS
}
fn d_gateway_connect_timeout_seconds() -> u64 {
    DEFAULT_GATEWAY_CONNECT_TIMEOUT_SECONDS
}
fn d_encoder_repo() -> String {
    "ghcr.io/kindlingai/exlr8enc".into()
}
