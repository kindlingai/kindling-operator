use k8s_openapi::api::core::v1::EnvVar;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{Condition, Progress, SecretKeyRef};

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
    /// Default: `kindling::recipe::effective_model_name`.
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
    #[serde(default)]
    pub extra_args: Vec<String>,
    #[serde(default)]
    pub env: Vec<EnvVar>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct Recipe {
    pub toml: String,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Workload {
    #[default]
    Llm,
    Embed,
    Image,
    Transcribe,
    Diarize,
    Speech,
    Detect,
    /// One single-rank process with the recipe's text model, a streaming ASR and optional speech.
    Live,
    /// SystemOne structured decision model (`/v1/systemone`).
    Decide,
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
    /// `Ready`, `Placed`, `NotInPortal`, ...
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

/// `state` and `reason` hold `kindling::proto::InstanceState` and `InstanceReason` strings.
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
}
