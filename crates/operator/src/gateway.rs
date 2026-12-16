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
const DEFAULT_MAX_MULTIPART_BODY_BYTES: u64 = kindling_api::DEFAULT_MAX_MULTIPART_BODY_BYTES;
const MIN_MEMORY_LIMIT_BYTES: u64 = 1024 * 1024 * 1024;
const MEMORY_HEADROOM_BYTES: u64 = 256 * 1024 * 1024;

fn max_multipart_bytes(spec: &Value) -> u64 {
    spec.pointer("/gateway/maxMultipartBodyBytes")
        .and_then(Value::as_u64)
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_MAX_MULTIPART_BODY_BYTES)
}

fn memory_limit(max_multipart: u64) -> String {
    let needed = max_multipart
        .saturating_mul(2)
        .saturating_add(MEMORY_HEADROOM_BYTES);
    if needed <= MIN_MEMORY_LIMIT_BYTES {
        "1Gi".into()
    } else {
        let mib = needed.div_ceil(1024 * 1024);
        format!("{mib}Mi")
    }
}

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
    let max_multipart = max_multipart_bytes(spec);
    let mem_limit = memory_limit(max_multipart);
    let max_retries = spec
        .pointer("/gateway/retries/maxRetries")
        .and_then(Value::as_u64)
        .unwrap_or(u64::from(kindling_api::DEFAULT_GATEWAY_MAX_RETRIES));
    let retry_5xx = spec
        .pointer("/gateway/retries/retry5xx")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let unhealthy_threshold = spec
        .pointer("/gateway/retries/unhealthyThreshold")
        .and_then(Value::as_u64)
        .unwrap_or(u64::from(kindling_api::DEFAULT_GATEWAY_UNHEALTHY_THRESHOLD));
    let cooldown_seconds = spec
        .pointer("/gateway/retries/cooldownSeconds")
        .and_then(Value::as_u64)
        .unwrap_or(kindling_api::DEFAULT_GATEWAY_COOLDOWN_SECONDS);
    let connect_timeout_seconds = spec
        .pointer("/gateway/retries/connectTimeoutSeconds")
        .and_then(Value::as_u64)
        .unwrap_or(kindling_api::DEFAULT_GATEWAY_CONNECT_TIMEOUT_SECONDS);
    let mut pod = json!({
        "serviceAccountName": NAME,
        // Drain: 5 s unready + up to 40 s for streams + 14 s for the final usage scrape.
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
            "env": [
                {"name": "NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}},
                {"name": "MAX_MULTIPART_BODY_BYTES", "value": max_multipart.to_string()},
                {"name": "GATEWAY_MAX_RETRIES", "value": max_retries.to_string()},
                {"name": "GATEWAY_RETRY_5XX", "value": retry_5xx.to_string()},
                {"name": "GATEWAY_UNHEALTHY_THRESHOLD", "value": unhealthy_threshold.to_string()},
                {"name": "GATEWAY_COOLDOWN_SECONDS", "value": cooldown_seconds.to_string()},
                {"name": "GATEWAY_CONNECT_TIMEOUT_SECONDS", "value": connect_timeout_seconds.to_string()},
            ],
            "readinessProbe": {"httpGet": {"path": "/readyz", "port": "admin"},
                "periodSeconds": 5, "failureThreshold": 2},
            "livenessProbe": {"httpGet": {"path": "/healthz", "port": "admin"},
                "periodSeconds": 10, "failureThreshold": 3},
            // Request bodies are buffered up to the configured JSON/multipart limits to read the model name.
            "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}, "limits": {"memory": mem_limit}},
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

    #[test]
    fn retry_policy_defaults_and_overrides_propagate_to_env() {
        let env_map = |d: &Value| -> std::collections::HashMap<String, String> {
            pod(d)["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|e| {
                    Some((
                        e["name"].as_str()?.to_owned(),
                        e["value"].as_str()?.to_owned(),
                    ))
                })
                .collect()
        };

        let def = env_map(&deployment(&json!({}), "n"));
        assert_eq!(def["GATEWAY_MAX_RETRIES"], "2");
        assert_eq!(def["GATEWAY_RETRY_5XX"], "true");
        assert_eq!(def["GATEWAY_UNHEALTHY_THRESHOLD"], "3");
        assert_eq!(def["GATEWAY_COOLDOWN_SECONDS"], "30");
        assert_eq!(def["GATEWAY_CONNECT_TIMEOUT_SECONDS"], "5");

        let custom = env_map(&deployment(
            &json!({"gateway": {"retries": {
                "maxRetries": 4,
                "retry5xx": false,
                "unhealthyThreshold": 5,
                "cooldownSeconds": 60,
                "connectTimeoutSeconds": 10
            }}}),
            "n",
        ));
        assert_eq!(custom["GATEWAY_MAX_RETRIES"], "4");
        assert_eq!(custom["GATEWAY_RETRY_5XX"], "false");
        assert_eq!(custom["GATEWAY_UNHEALTHY_THRESHOLD"], "5");
        assert_eq!(custom["GATEWAY_COOLDOWN_SECONDS"], "60");
        assert_eq!(custom["GATEWAY_CONNECT_TIMEOUT_SECONDS"], "10");
    }

    #[test]
    fn max_multipart_limit_propagates_to_env_and_scales_memory_limit() {
        let default_d = deployment(&json!({}), "n");
        let default_c = &pod(&default_d)["containers"][0];
        assert_eq!(
            default_c["env"][1],
            json!({"name": "MAX_MULTIPART_BODY_BYTES", "value": "104857600"})
        );
        assert_eq!(default_c["resources"]["limits"]["memory"], "1Gi");

        // 200 MiB fits within 1 GiB (2 * 200 + 256 = 656 MiB <= 1024 MiB).
        let med_d = deployment(
            &json!({"gateway": {"maxMultipartBodyBytes": 209_715_200}}),
            "n",
        );
        let med_c = &pod(&med_d)["containers"][0];
        assert_eq!(
            med_c["env"][1],
            json!({"name": "MAX_MULTIPART_BODY_BYTES", "value": "209715200"})
        );
        assert_eq!(med_c["resources"]["limits"]["memory"], "1Gi");

        // 512 MiB bumps the memory limit to 2 * 512 + 256 = 1280 MiB.
        let big_d = deployment(
            &json!({"gateway": {"maxMultipartBodyBytes": 536_870_912}}),
            "n",
        );
        let big_c = &pod(&big_d)["containers"][0];
        assert_eq!(
            big_c["env"][1],
            json!({"name": "MAX_MULTIPART_BODY_BYTES", "value": "536870912"})
        );
        assert_eq!(big_c["resources"]["limits"]["memory"], "1280Mi");
    }
}
