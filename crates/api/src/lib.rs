//! CRD types for the Kindling operator. Group `kindlingai.dev`, version `v1alpha1`.
//!
//! The operator renders and patches these objects as camelCase JSON; the types exist to
//! generate the CRD schemas and to give typed reads. Business validation (shape of
//! `placement.nodes`, ring sizes, name conflicts, ...) is the operator's job, so the
//! schemas only constrain types and enum values. Every status object keeps unknown
//! fields (`x-kubernetes-preserve-unknown-fields`) so internal bookkeeping survives pruning.

mod cluster;
mod common;
mod model;
mod node;
mod recipe;
mod weights;

pub use cluster::*;
pub use common::*;
pub use model::*;
pub use node::*;
pub use recipe::*;
pub use weights::*;

pub const GROUP: &str = "kindlingai.dev";

/// Server-side-apply field managers.
pub const MANAGER_OPERATOR: &str = "kindling-operator";
pub const MANAGER_NODE_AGENT: &str = "kindling-node-agent";
/// Sole owner of `KindlingCluster` `status.donationDefault`, so the operator's other status
/// writes (which replace everything under `MANAGER_OPERATOR`) never prune it.
pub const MANAGER_DONATION_DEFAULT: &str = "kindling-operator-donation-default";

/// On every object the operator renders (value `kindling-operator`), and on portal-owned
/// `KindlingModel`s (value `portal`).
pub const LABEL_MANAGED_BY: &str = "app.kubernetes.io/managed-by";
pub const MANAGED_BY_OPERATOR: &str = "kindling-operator";
/// `KindlingModel` label naming who owns the object: `portal`.
pub const LABEL_OWNER: &str = "kindlingai.dev/managed-by";
pub const OWNER_PORTAL: &str = "portal";
pub const LABEL_DEPLOYMENT_ID: &str = "kindlingai.dev/deployment-id";
/// Label on a Node: selects the node class explicitly (first match still wins).
pub const LABEL_NODE_CLASS: &str = "kindlingai.dev/node-class";
/// Pod labels.
pub const LABEL_MODEL: &str = "kindlingai.dev/model";
pub const LABEL_REPLICA: &str = "kindlingai.dev/replica";
pub const LABEL_RANK: &str = "kindlingai.dev/rank";
pub const LABEL_SERVING: &str = "kindlingai.dev/serving";
/// `KindlingModel` annotation: the portal's placement `match` object as JSON.
pub const ANNOTATION_MATCH: &str = "kindlingai.dev/match";
/// `KindlingNode` annotation: donate gate input, JSON `{pct, hours}`.
pub const ANNOTATION_DONATE: &str = "kindlingai.dev/donate";

/// Name of the one `KindlingCluster` the operator reconciles.
pub const DEFAULT_CLUSTER: &str = "default";

#[cfg(test)]
mod tests {
    use super::*;
    use kube::CustomResourceExt;

    #[test]
    fn spec_defaults_apply_to_empty_objects() {
        let c: ClusterSpec = serde_json::from_str("{}").unwrap();
        assert_eq!(c.failover_after_seconds, 120);
        assert_eq!(c.gateway.replicas, 2);
        assert_eq!(c.mentat.announce_port, 6382);
        assert!(!c.lend.enabled);
        let class: NodeClass = serde_json::from_str(r#"{"name":"gpu"}"#).unwrap();
        assert_eq!(class.disk_budget, "70%");
        let m: ModelSpec = serde_json::from_str(r#"{"recipe":{"toml":"x"}}"#).unwrap();
        assert_eq!((m.replicas, m.ranks, m.start_seq), (1, 1, 1));
        assert_eq!(m.placement.mode, PlacementMode::Manual);
        assert!(c.model_store.p2p.is_none());
        let p2p: P2pSpec = serde_json::from_str("{}").unwrap();
        assert!(p2p.enabled);
        assert!(!p2p.seed);
        assert!(p2p.download_rate.is_none());
        assert!(p2p.seed_rate.is_none());
        assert!(p2p.port.is_none());
    }

    #[test]
    fn status_keeps_unknown_fields_in_schema() {
        for crd in [
            KindlingCluster::crd(),
            KindlingNode::crd(),
            KindlingWeights::crd(),
            KindlingModel::crd(),
        ] {
            let v = serde_json::to_value(&crd).unwrap();
            let status =
                &v["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["status"];
            assert_eq!(
                status["x-kubernetes-preserve-unknown-fields"], true,
                "{:?}",
                crd.spec.names.kind
            );
        }
    }
}
