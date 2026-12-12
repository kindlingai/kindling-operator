//! The cluster gateway: Deployment `kindling-gateway`, Service `kindling-gateway` and Secret
//! `kindling-gateway-keys` (the portal's account API keys as `[{id, sha256}]` under `keys.json`).
//!
//! Rendered only when the cluster is linked to a portal. Without one the objects are removed.
//! The ServiceAccount, Role and NetworkPolicy come from the chart; the internal key Secret
//! `kindling-internal-key` belongs to the portal sync and is only read by the gateway.

use anyhow::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use crate::{Context, array, owned};

pub const NAME: &str = "kindling-gateway";
pub const KEYS_SECRET: &str = "kindling-gateway-keys";
pub const PROXY_PORT: u16 = 8080;
/// `/healthz`, `/readyz` and `/internal/usage`; reachable from the operator only.
pub const ADMIN_PORT: u16 = 9090;
const NAME_LABEL: &str = "app.kubernetes.io/name";
const MANAGED_BY: &str = "app.kubernetes.io/managed-by";
const OWN_VERSION: &str = env!("CARGO_PKG_VERSION");

fn str_at<'a>(v: &'a Value, ptr: &str) -> Option<&'a str> {
    v.pointer(ptr)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

fn meta(ns: &str, name: &str) -> Value {
    json!({"name": name, "namespace": ns,
        "labels": {NAME_LABEL: NAME, MANAGED_BY: "kindling-operator"}})
}

fn deployment(spec: &Value, ns: &str) -> Value {
    let labels = json!({NAME_LABEL: NAME});
    let image = str_at(spec, "/gateway/image")
        .map(String::from)
        .unwrap_or_else(|| format!("ghcr.io/kindlingai/kindling-gateway:{OWN_VERSION}"));
    let replicas = spec
        .pointer("/gateway/replicas")
        .and_then(Value::as_u64)
        .unwrap_or(2);
    let mut pod = json!({
        "serviceAccountName": NAME,
        // Drain: 5 s unready + up to 40 s for streams in flight (see the gateway's main).
        "terminationGracePeriodSeconds": 60,
        "securityContext": {"runAsNonRoot": true, "seccompProfile": {"type": "RuntimeDefault"}},
        "affinity": {"podAntiAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [{
            "weight": 100,
            "podAffinityTerm": {"labelSelector": {"matchLabels": labels},
                "topologyKey": "kubernetes.io/hostname"},
        }]}},
        "containers": [{
            "name": "gateway",
            "image": image,
            "ports": [
                {"name": "http", "containerPort": PROXY_PORT},
                {"name": "admin", "containerPort": ADMIN_PORT},
            ],
            "env": [{"name": "NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}}],
            "readinessProbe": {"httpGet": {"path": "/readyz", "port": "admin"},
                "periodSeconds": 5, "failureThreshold": 2},
            "livenessProbe": {"httpGet": {"path": "/healthz", "port": "admin"},
                "periodSeconds": 10, "failureThreshold": 3},
            // Request bodies up to 64 MiB are buffered to read the model name.
            "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}, "limits": {"memory": "1Gi"}},
            "securityContext": {"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true,
                "capabilities": {"drop": ["ALL"]}},
        }],
    });
    if let Some(pull) = spec
        .get("imagePullSecrets")
        .filter(|p| p.as_array().is_some_and(|a| !a.is_empty()))
    {
        pod["imagePullSecrets"] = pull.clone();
    }
    json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": meta(ns, NAME),
        "spec": {
            "replicas": replicas,
            "strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": 0, "maxSurge": 1}},
            "selector": {"matchLabels": labels},
            "template": {"metadata": {"labels": labels}, "spec": pod},
        },
    })
}

fn service(spec: &Value, ns: &str) -> Value {
    json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": meta(ns, NAME),
        "spec": {
            "type": str_at(spec, "/gateway/serviceType").unwrap_or("ClusterIP"),
            "selector": {NAME_LABEL: NAME},
            "ports": [{"name": "http", "port": PROXY_PORT, "targetPort": "http"}],
        },
    })
}

/// The Secret the gateways watch; only `id` and `sha256` of each key are stored.
fn keys_secret(ns: &str, keys: &[Value]) -> Value {
    let list: Vec<Value> = keys
        .iter()
        .map(|k| json!({"id": k["id"], "sha256": k["sha256"]}))
        .collect();
    json!({
        "apiVersion": "v1", "kind": "Secret",
        "metadata": meta(ns, KEYS_SECRET),
        "type": "Opaque",
        "data": {"keys.json": STANDARD.encode(Value::Array(list).to_string())},
    })
}

/// Deletes an object this cluster owns; anything else with the name is left alone.
async fn remove(ctx: &Context, cluster: &Value, kind: &str, name: &str) -> Result<()> {
    if let Some(obj) = ctx.get(kind, name).await?
        && owned(&obj, cluster)
    {
        ctx.delete(kind, name, false).await?;
    }
    Ok(())
}

/// Brings the gateway in line with the cluster: rendered with a portal, removed without.
/// `desired` is the portal's desired state; `null` before the first sync.
pub async fn reconcile(ctx: &Context, cluster: &Value, desired: &Value) -> Result<()> {
    let spec = &cluster["spec"];
    if spec["portal"].is_null() {
        for (kind, name) in [
            ("Deployment", NAME),
            ("Service", NAME),
            ("Secret", KEYS_SECRET),
        ] {
            remove(ctx, cluster, kind, name).await?;
        }
        return Ok(());
    }
    // Before the first sync keep whatever keys exist (or none): the gateway then answers 401.
    if desired.is_object() || ctx.get("Secret", KEYS_SECRET).await?.is_none() {
        ctx.apply(cluster, keys_secret(&ctx.ns, array(&desired["keys"])))
            .await?;
    }
    ctx.apply(cluster, deployment(spec, &ctx.ns)).await?;
    ctx.apply(cluster, service(spec, &ctx.ns)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pod(d: &Value) -> &Value {
        &d["spec"]["template"]["spec"]
    }

    #[test]
    fn deployment_is_ha_and_matches_the_chart_policies() {
        let d = deployment(&json!({"gateway": {"replicas": 3}}), "kindling-system");
        assert_eq!(d["spec"]["replicas"], 3);
        assert_eq!(d["spec"]["strategy"]["rollingUpdate"]["maxUnavailable"], 0);
        // Selected by the chart's NetworkPolicy and Role binding.
        assert_eq!(
            d["spec"]["template"]["metadata"]["labels"][NAME_LABEL],
            "kindling-gateway"
        );
        assert_eq!(pod(&d)["serviceAccountName"], "kindling-gateway");
        let c = &pod(&d)["containers"][0];
        assert_eq!(c["ports"][0]["containerPort"], 8080);
        assert_eq!(c["ports"][1]["containerPort"], 9090);
        assert_eq!(c["readinessProbe"]["httpGet"]["path"], "/readyz");
        assert_eq!(c["livenessProbe"]["httpGet"]["path"], "/healthz");
        assert!(pod(&d).get("hostNetwork").is_none());
        let anti = &pod(&d)["affinity"]["podAntiAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"]
            [0];
        assert_eq!(
            anti["podAffinityTerm"]["topologyKey"],
            "kubernetes.io/hostname"
        );
        assert_eq!(
            deployment(&json!({}), "n")["spec"]["replicas"],
            2,
            "default replicas"
        );
    }

    #[test]
    fn image_and_pull_secrets_come_from_the_spec() {
        let d = deployment(&json!({}), "n");
        assert_eq!(
            pod(&d)["containers"][0]["image"],
            format!("ghcr.io/kindlingai/kindling-gateway:{OWN_VERSION}")
        );
        assert!(pod(&d).get("imagePullSecrets").is_none());
        let d = deployment(
            &json!({"gateway": {"image": "reg/gw:1"}, "imagePullSecrets": [{"name": "pull"}]}),
            "n",
        );
        assert_eq!(pod(&d)["containers"][0]["image"], "reg/gw:1");
        assert_eq!(pod(&d)["imagePullSecrets"], json!([{"name": "pull"}]));
    }

    #[test]
    fn service_exposes_only_the_api_port() {
        let s = service(&json!({"gateway": {"serviceType": "LoadBalancer"}}), "n");
        assert_eq!(s["spec"]["type"], "LoadBalancer");
        assert_eq!(
            s["spec"]["ports"],
            json!([{"name": "http", "port": 8080, "targetPort": "http"}])
        );
        assert_eq!(service(&json!({}), "n")["spec"]["type"], "ClusterIP");
    }

    #[test]
    fn keys_secret_holds_only_id_and_hash() {
        let s = keys_secret(
            "n",
            &[json!({"id": "key_a", "sha256": "ab", "label": "secret-ish"})],
        );
        let raw = STANDARD
            .decode(s["data"]["keys.json"].as_str().unwrap())
            .unwrap();
        let v: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(v, json!([{"id": "key_a", "sha256": "ab"}]));
        let empty = keys_secret("n", &[]);
        assert_eq!(
            STANDARD
                .decode(empty["data"]["keys.json"].as_str().unwrap())
                .unwrap(),
            b"[]"
        );
    }
}
