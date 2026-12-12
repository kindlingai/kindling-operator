use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::Condition;

/// Weights for workloads the operator does not run, pre-seeded on chosen nodes.
#[derive(CustomResource, Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[kube(
    group = "kindlingai.dev",
    version = "v1alpha1",
    kind = "KindlingWeights",
    plural = "kindlingweights",
    namespaced,
    status = "WeightsStatus",
    printcolumn = r#"{"name":"Revision","type":"string","jsonPath":".spec.revision"}"#,
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type==\"Ready\")].status"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct WeightsSpec {
    /// Exactly one of `huggingFace` or `http`.
    pub source: WeightsSource,
    /// Pinned revision.
    pub revision: String,
    /// Catalog name; default is the repo with `/` replaced by `--`.
    #[serde(default)]
    pub name: String,
    /// Globs; both lists empty means the whole revision.
    #[serde(default)]
    pub include: Vec<String>,
    #[serde(default)]
    pub exclude: Vec<String>,
    #[serde(default)]
    pub segment_sizes: Vec<SegmentSize>,
    /// Empty targets no node (catalog only).
    #[serde(default)]
    pub nodes: WeightsNodes,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WeightsSource {
    #[serde(default)]
    pub hugging_face: Option<HuggingFaceSource>,
    #[serde(default)]
    pub http: Option<HttpSource>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct HuggingFaceSource {
    /// `org/name`.
    pub repo: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct HttpSource {
    pub url: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct SegmentSize {
    pub path: String,
    pub size: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
pub struct WeightsNodes {
    #[serde(default)]
    pub names: Vec<String>,
    #[serde(default)]
    pub selector: Option<LabelSelector>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct WeightsStatus {
    /// Relative to the node's store path: `models/<name>/<revision>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default)]
    pub nodes: Vec<WeightsNodeStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    /// `Ready`, `Conflict`, ...
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct WeightsNodeStatus {
    #[serde(default)]
    pub name: String,
    /// Model-loader state, passed through.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_done: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}
