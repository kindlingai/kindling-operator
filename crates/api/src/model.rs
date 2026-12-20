use k8s_openapi::api::core::v1::EnvVar;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{Condition, Progress, RolloutSpec, SecretKeyRef};

/// A Tessera model served from a recipe, one pod per (replica, rank).
#[derive(CustomResource, Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[kube(
    group = "kindlingai.dev",
    version = "v1alpha1",
    kind = "KindlingModel",
    namespaced,
    status = "ModelStatus",
    printcolumn = r#"{"name":"Replicas","type":"integer","jsonPath":".spec.replicas"}"#,
    printcolumn = r#"{"name":"Ready","type":"integer","jsonPath":".status.readyReplicas"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct ModelSpec {
    pub recipe: Recipe,
    #[serde(default)]
    pub workload: Workload,
    /// Default: `kindling_core::recipe::effective_model_name`.
    #[serde(default)]
    pub served_model_name: String,
    #[serde(default)]
    pub knobs: Knobs,
    /// Recipe `[profile.<name>]` passed as `tesserax --profile`. Absent lets tesserax pick.
    #[serde(default)]
    pub profile: Option<String>,
    /// Memory budget; required for `placement.mode: Auto`.
    #[serde(default)]
    pub memory_bytes: Option<u64>,
    /// Additional host RAM budget (e.g. discrete-GPU PLE tables).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_memory_bytes: Option<u64>,
    #[serde(default = "one")]
    pub replicas: u32,
    /// Greater than 1: each replica spans this many nodes.
    #[serde(default = "one")]
    pub ranks: u32,
    #[serde(default)]
    pub mentat_shape: MentatShape,
    #[serde(default)]
    pub placement: Placement,
    /// Default: the cluster engine image.
    #[serde(default)]
    pub image: String,
    /// Absent means no API key.
    #[serde(default)]
    pub api_key_secret_ref: Option<SecretKeyRef>,
    /// Run `tesserax compact-memory` before each start.
    #[serde(default)]
    pub compact_memory: bool,
    /// Pass `tesserax --guided`. `llm` only.
    #[serde(default)]
    pub guided: bool,
    /// Pass `tesserax --default-thinking-budget`, 1..=2147483647 tokens. `llm` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_thinking_budget: Option<u32>,
    /// `Reservation` keeps `memoryBytes` for placement only: no engine memory cap and no pod
    /// memory request or limit derived from it.
    #[serde(default)]
    pub memory_policy: MemoryPolicy,
    /// The model streams audio over `/v1/realtime`. `transcribe` and `live` only; `live` needs it.
    #[serde(default)]
    pub realtime: bool,
    /// Raise to restart every replica.
    #[serde(default = "one64")]
    pub start_seq: u64,
    /// Rollout overrides for this model. Absent inherits the cluster default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollout: Option<RolloutSpec>,
    #[serde(default)]
    pub extra_args: Vec<String>,
    #[serde(default)]
    pub env: Vec<EnvVar>,
    /// Ordered hardware variants for floating deployments. Empty uses the top-level fields.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub variants: Vec<ModelVariant>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ModelVariant {
    pub name: String,
    pub recipe: Recipe,
    pub memory_bytes: u64,
    /// Additional host RAM budget for this variant (e.g. discrete-GPU PLE tables).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default)]
    pub knobs: Knobs,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#match: Option<VariantMatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_tesserax: Option<String>,
}

/// Hardware match for one variant (same keys as the `kindlingai.dev/match` annotation).
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct VariantMatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_match: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch_match: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_host_memory_bytes: Option<u64>,
    #[serde(
        default,
        rename = "sharesHostMemory",
        skip_serializing_if = "Option::is_none"
    )]
    pub shares_host_memory: Option<bool>,
}

/// Validates a variant / canonical v2 catalog identifier.
///
/// Accepts legacy tokens (`[A-Za-z0-9._-]+`) and canonical v2 identifiers containing `/` and `:`
/// (e.g. `cuda.sm_121.128g.1x/k4:bf16`), while rejecting empty strings, > 128 chars, leading
/// non-alphanumerics, trailing `/` or `:`, path traversal (`..` or `.` segments), empty
/// segments (`//`, `::`, `/:`, `:/`), whitespace, control chars, or other characters.
pub fn is_valid_variant_name(s: &str) -> bool {
    if s.is_empty() || s.len() > 128 {
        return false;
    }
    if !s.starts_with(|c: char| c.is_ascii_alphanumeric()) {
        return false;
    }
    if s.ends_with(['/', ':']) {
        return false;
    }
    if !s
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/' | b':'))
    {
        return false;
    }
    if s.contains("..")
        || s.contains("//")
        || s.contains("::")
        || s.contains("/:")
        || s.contains(":/")
    {
        return false;
    }
    s.split('/')
        .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct Recipe {
    pub toml: String,
}

/// Open workload identifier (`^[a-z][a-z0-9_-]{0,31}$`, default `llm`).
/// Stored as a validated string rather than a closed enum so new engine workloads pass through
/// the operator and CRDs without requiring CRD upgrades.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, JsonSchema)]
#[serde(transparent)]
#[schemars(extend("pattern" = "^[a-z][a-z0-9_-]{0,31}$"))]
pub struct Workload(String);

impl Workload {
    pub const LLM: &'static str = "llm";
    pub const SPEECH: &'static str = "speech";
    pub const TRANSCRIBE: &'static str = "transcribe";
    pub const LIVE: &'static str = "live";

    pub fn is_valid(s: &str) -> bool {
        let bytes = s.as_bytes();
        (1..=32).contains(&bytes.len())
            && bytes[0].is_ascii_lowercase()
            && bytes[1..]
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn speech() -> Self {
        Self(Self::SPEECH.into())
    }
}

impl Default for Workload {
    fn default() -> Self {
        Self(Self::LLM.into())
    }
}

impl AsRef<str> for Workload {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl std::fmt::Display for Workload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl PartialEq<&str> for Workload {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl<'de> Deserialize<'de> for Workload {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        if Self::is_valid(&s) {
            Ok(Self(s))
        } else {
            Err(serde::de::Error::custom(format!(
                "invalid workload `{s}`: must match ^[a-z][a-z0-9_-]{{0,31}}$"
            )))
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MentatShape {
    #[default]
    Mesh,
    Ring,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Knobs {
    #[serde(default)]
    pub max_model_len: Option<u64>,
    #[serde(default)]
    pub slots: Option<u64>,
    #[serde(default)]
    pub kv_cache_tokens: Option<u64>,
    /// Passed as `tesserax --default-reasoning-effort`; tesserax checks it against the chat template.
    #[serde(default)]
    pub default_reasoning_effort: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum MemoryPolicy {
    #[default]
    Enforced,
    Reservation,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Placement {
    #[serde(default)]
    pub mode: PlacementMode,
    /// Only nodes of this `KindlingNode` class host the model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_class: Option<String>,
    /// `Manual`: one list per replica, `ranks` node names each, the first is the head.
    #[serde(default)]
    pub nodes: Vec<Vec<String>>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub enum PlacementMode {
    #[default]
    Manual,
    /// Portal-managed objects only.
    Auto,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct ModelStatus {
    #[serde(default)]
    pub replicas: Vec<ReplicaStatus>,
    #[serde(default)]
    pub ready_replicas: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    /// Managed by the operator: true when a prompt-cache-sensitive model is scaled horizontally (`spec.replicas > 1`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sticky_sessions: bool,
    /// `Ready`, `Placed`, `NotInPortal`, ...
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

/// `state` and `reason` hold `kindling_core::proto::InstanceState` and `InstanceReason` strings.
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct ReplicaStatus {
    #[serde(default)]
    pub index: u32,
    #[serde(default)]
    pub start_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Restart attempts of a multi-box replica.
    #[serde(default)]
    pub attempts: u32,
    /// `ip:port` of the serving pod.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Peer port of a multi-box replica (HTTP is this plus 100).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_port: Option<u16>,
    /// Nodes where this replica already failed at `startSeq`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_nodes: Vec<String>,
    /// RFC 3339; earliest time to recreate the rank pods after a restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<String>,
    /// RFC 3339; since when the head has been Ready (resets `attempts` after 600 s).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthy_since: Option<String>,
    /// RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed_at: Option<String>,
    /// Variant name chosen for this replica when `spec.variants` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default)]
    pub ranks: Vec<RankStatus>,
    /// In-flight HA replacement for this replica. Present only while a successor is starting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<ReplicaNextStatus>,
}

/// In-flight HA successor of one serving replica.
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct ReplicaNextStatus {
    /// Why this replacement was started (`update`, `restart`, or `move`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// `startSeq` the successor runs.
    #[serde(default)]
    pub start_seq: u64,
    /// Current state of the successor (`pending`, `fetching`, `loading`, `running`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Human-readable status or reason the successor could not be placed yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Variant name chosen for the successor when `spec.variants` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// Placed rank of the successor; empty until placed.
    #[serde(default)]
    pub ranks: Vec<RankStatus>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct RankStatus {
    #[serde(default)]
    pub rank: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod: Option<String>,
    /// 12 random chars from `[a-z0-9]`, kept until the replica is removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<Progress>,
    /// Current loading step label reported by the engine (e.g. `loading weights`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    /// Human-readable container/init/loading status detail for operators and Portal UI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resident_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load_seconds: Option<f64>,
    /// RFC 3339; since when the rank's node has not been Ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_not_ready_since: Option<String>,
}

fn one() -> u32 {
    1
}
fn one64() -> u64 {
    1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn execution_fields_default_off_and_round_trip_camel_case() {
        let m: ModelSpec = serde_json::from_str(r#"{"recipe":{"toml":"x"}}"#).unwrap();
        assert!(!m.guided && !m.realtime && !m.compact_memory);
        assert_eq!(m.default_thinking_budget, None);
        assert_eq!(m.memory_policy, MemoryPolicy::Enforced);
        assert_eq!(m.placement.node_class, None);
        let v = serde_json::to_value(&m).unwrap();
        assert!(v.get("defaultThinkingBudget").is_none());
        assert!(v["placement"].get("nodeClass").is_none());

        let m: ModelSpec = serde_json::from_str(
            r#"{"recipe":{"toml":"x"},"guided":true,"defaultThinkingBudget":2048,
                "memoryPolicy":"Reservation","realtime":true,"placement":{"nodeClass":"dgx"}}"#,
        )
        .unwrap();
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(v["defaultThinkingBudget"], 2048);
        assert_eq!(v["memoryPolicy"], "Reservation");
        assert_eq!(v["placement"]["nodeClass"], "dgx");
        assert_eq!(
            (v["guided"].as_bool(), v["realtime"].as_bool()),
            (Some(true), Some(true))
        );
    }

    #[test]
    fn workload_accepts_open_lowercase_identifiers_and_rejects_invalid() {
        let default_m: ModelSpec = serde_json::from_str(r#"{"recipe":{"toml":"x"}}"#).unwrap();
        assert_eq!(default_m.workload.as_str(), "llm");

        for ok in ["llm", "decide", "rerank", "ocr_v2", "a-1"] {
            let w: Workload = serde_json::from_value(serde_json::json!(ok)).unwrap();
            assert_eq!(w.as_str(), ok);
        }
        for bad in ["", "LLM", "1bad", "bad/path", "bad space", &"a".repeat(33)] {
            assert!(
                serde_json::from_value::<Workload>(serde_json::json!(bad)).is_err(),
                "{bad:?} should fail"
            );
        }
    }

    #[test]
    fn variants_default_empty_and_round_trip() {
        let plain: ModelSpec = serde_json::from_str(r#"{"recipe":{"toml":"x"}}"#).unwrap();
        assert!(plain.variants.is_empty());
        assert_eq!(plain.host_memory_bytes, None);
        let plain_v = serde_json::to_value(&plain).unwrap();
        assert!(plain_v.get("variants").is_none());
        assert!(plain_v.get("hostMemoryBytes").is_none());

        let m: ModelSpec = serde_json::from_str(
            r#"{"recipe":{"toml":"x"},"hostMemoryBytes":42949672960,"variants":[
                {"name":"clef-spark","recipe":{"toml":"a"},"memoryBytes":1000,
                 "hostMemoryBytes":21474836480,
                 "profile":"fast","knobs":{"slots":4},
                 "match":{"backend":"cuda","device_match":"GB10"},"minTesserax":"0.8.0"}
            ]}"#,
        )
        .unwrap();
        assert_eq!(m.host_memory_bytes, Some(42_949_672_960));
        assert_eq!(m.variants.len(), 1);
        assert_eq!(m.variants[0].host_memory_bytes, Some(21_474_836_480));
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(v["hostMemoryBytes"], 42_949_672_960u64);
        assert_eq!(v["variants"][0]["name"], "clef-spark");
        assert_eq!(v["variants"][0]["memoryBytes"], 1000);
        assert_eq!(v["variants"][0]["hostMemoryBytes"], 21_474_836_480u64);
        assert_eq!(v["variants"][0]["match"]["device_match"], "GB10");
        assert_eq!(v["variants"][0]["minTesserax"], "0.8.0");

        let st: ReplicaStatus =
            serde_json::from_str(r#"{"index":0,"variant":"clef-spark"}"#).unwrap();
        assert_eq!(st.variant.as_deref(), Some("clef-spark"));
        assert_eq!(serde_json::to_value(&st).unwrap()["variant"], "clef-spark");
    }

    #[test]
    fn variant_match_shares_host_memory_is_strictly_typed_without_alias_hazard() {
        let plain: VariantMatch = serde_json::from_str(r#"{"backend":"cuda"}"#).unwrap();
        assert_eq!(plain.shares_host_memory, None);
        assert!(
            serde_json::to_value(&plain)
                .unwrap()
                .get("sharesHostMemory")
                .is_none()
        );

        let unified: VariantMatch = serde_json::from_str(r#"{"sharesHostMemory":true}"#).unwrap();
        assert_eq!(unified.shares_host_memory, Some(true));
        assert_eq!(
            serde_json::to_value(&unified).unwrap()["sharesHostMemory"],
            true
        );

        let discrete: VariantMatch = serde_json::from_str(r#"{"sharesHostMemory":false}"#).unwrap();
        assert_eq!(discrete.shares_host_memory, Some(false));
        assert_eq!(
            serde_json::to_value(&discrete).unwrap()["sharesHostMemory"],
            false
        );

        // Unknown/duplicate/non-boolean legacy alias fields on directly submitted CRDs must NOT
        // fail serde deserialization (which would break reflector/reconcile for the whole cluster).
        for raw in [
            r#"{"sharesHostMemory":true,"shares_host_memory":true}"#,
            r#"{"sharesHostMemory":true,"integrated":"yes"}"#,
            r#"{"integrated":"yes","shares_host_memory":123}"#,
        ] {
            let vm: VariantMatch = serde_json::from_str(raw).unwrap();
            let expected = raw.contains(r#""sharesHostMemory":true"#).then_some(true);
            assert_eq!(vm.shares_host_memory, expected, "{raw}");
        }
    }

    #[test]
    fn variant_name_allows_canonical_v2_ids_and_rejects_traversal_or_control() {
        for ok in [
            "clef-spark",
            "cuda.sm_121.128g.1x/k4:bf16",
            "drama-3/q4_k_m:spark",
            "org/model:2x-ring",
            "a",
        ] {
            assert!(is_valid_variant_name(ok), "{ok:?} should be valid");
        }
        for bad in [
            "",
            "-flag",
            "/leading-slash",
            ":leading-colon",
            "trailing/slash/",
            "trailing:colon:",
            "a/../b",
            "a/..",
            "a/.",
            "a//b",
            "a::b",
            "a/:b",
            "a:/b",
            "has space",
            "has\nnewline",
            "has\x00nul",
            "back\\slash",
            &"a".repeat(129),
        ] {
            assert!(!is_valid_variant_name(bad), "{bad:?} should be rejected");
        }
    }
}
