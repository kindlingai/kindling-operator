use anyhow::{Context as _, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::Utc;
use kindling_api::{DonationDefault, LABEL_MANAGED_BY, MANAGER_DONATION_DEFAULT, MANAGER_OPERATOR};
use kube::{
    Api, Client, Config,
    api::{
        ApiResource, DeleteParams, DynamicObject, GroupVersionKind, ListParams, Patch, PatchParams,
        PostParams,
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;

const KUBE_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const KUBE_READ_TIMEOUT: Duration = Duration::from_secs(30);
const KUBE_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Bounds non-watch API calls so a half-open connection during a control-plane outage cannot wedge
/// the reconcile loop forever. Watch streams stay on a separate client with `read_timeout: None`
/// so `kube-runtime::watcher` manages idle watch reconnects without dropping quiet streams early.
pub fn request_config(mut config: Config) -> Config {
    config.connect_timeout = Some(KUBE_CONNECT_TIMEOUT);
    config.read_timeout = Some(KUBE_READ_TIMEOUT);
    config.write_timeout = Some(KUBE_WRITE_TIMEOUT);
    config.reset_reader_on_write = true;
    config
}

/// Returns `(request_client, watch_client)` backed by the inferred cluster config.
pub async fn clients() -> Result<(Client, Client)> {
    let watch_config = Config::infer().await?;
    let request_client = Client::try_from(request_config(watch_config.clone()))?;
    let watch_client = Client::try_from(watch_config)?;
    Ok((request_client, watch_client))
}

pub struct Context {
    pub client: Client,
    pub ns: String,
    pub http: reqwest::Client,
}

pub fn name(obj: &Value) -> &str {
    obj["metadata"]["name"].as_str().unwrap_or_default()
}
pub fn array(v: &Value) -> &[Value] {
    v.as_array().map(Vec::as_slice).unwrap_or_default()
}
pub fn hash(v: &Value) -> String {
    hex::encode(Sha256::digest(v.to_string()))
}
pub fn owned(obj: &Value, owner: &Value) -> bool {
    let uid = &owner["metadata"]["uid"];
    uid.is_string()
        && array(&obj["metadata"]["ownerReferences"])
            .iter()
            .any(|r| r["controller"] == true && r["uid"] == *uid)
}
pub fn condition(old: &Value, ty: &str, ok: bool, reason: &str) -> Value {
    let status = if ok { "True" } else { "False" };
    let since = array(&old["conditions"])
        .iter()
        .find(|c| c["type"] == ty && c["status"] == status)
        .and_then(|c| c["lastTransitionTime"].as_str());
    json!({"type":ty,"status":status,"reason":reason,"message":"","lastTransitionTime":since.map(str::to_owned).unwrap_or_else(||Utc::now().to_rfc3339())})
}
pub fn ready(node: &Value) -> bool {
    array(&node["status"]["conditions"])
        .iter()
        .any(|c| c["type"] == "Ready" && c["status"] == "True")
}
pub fn class<'a>(spec: &'a Value, node: &Value) -> &'a Value {
    array(&spec["nodeClasses"])
        .iter()
        .find(|c| c["name"] == node["status"]["nodeClass"])
        .unwrap_or(&Value::Null)
}

/// Whether a node inventory JSON object shares host memory (`sharesHostMemory`, `host`, or `metal`).
pub fn shares_host_memory(inv: &Value) -> bool {
    let parsed = kindling_api::Inventory {
        shares_host_memory: inv["sharesHostMemory"].as_bool(),
        backend: inv["backend"].as_str().map(str::to_owned),
        ..Default::default()
    };
    kindling_api::shares_host_memory(&parsed)
}

fn resource(kind: &str) -> ApiResource {
    let (group, version) = match kind {
        "Deployment" | "DaemonSet" => ("apps", "v1"),
        "NetworkPolicy" => ("networking.k8s.io", "v1"),
        "RuntimeClass" => ("node.k8s.io", "v1"),
        k if k.starts_with("Kindling") => ("kindlingai.dev", "v1alpha1"),
        _ => ("", "v1"),
    };
    let gvk = GroupVersionKind::gvk(group, version, kind);
    if kind == "KindlingWeights" {
        ApiResource::from_gvk_with_plural(&gvk, "kindlingweights")
    } else {
        ApiResource::from_gvk(&gvk)
    }
}
fn scoped(kind: &str) -> bool {
    !matches!(
        kind,
        "Node" | "Namespace" | "KindlingNode" | "KindlingCluster" | "RuntimeClass"
    )
}

impl Context {
    fn api_with(client: &Client, ns: &str, kind: &str) -> Api<DynamicObject> {
        let ar = resource(kind);
        if scoped(kind) {
            Api::namespaced_with(client.clone(), ns, &ar)
        } else {
            Api::all_with(client.clone(), &ar)
        }
    }
    pub fn api(&self, kind: &str) -> Api<DynamicObject> {
        Self::api_with(&self.client, &self.ns, kind)
    }
    pub fn watch_api(&self, client: &Client, kind: &str) -> Api<DynamicObject> {
        Self::api_with(client, &self.ns, kind)
    }
    pub async fn list(&self, kind: &str) -> Result<Vec<Value>> {
        Self::items(self.api(kind), kind).await
    }
    async fn items(api: Api<DynamicObject>, kind: &str) -> Result<Vec<Value>> {
        let items = api.list(&ListParams::default()).await?;
        let ar = resource(kind);
        items
            .into_iter()
            .map(|o| {
                // List responses omit type metadata on individual items.
                let mut obj = serde_json::to_value(o)?;
                obj["kind"] = json!(kind);
                obj["apiVersion"] = json!(ar.api_version);
                Ok(obj)
            })
            .collect()
    }
    pub async fn all_pods(&self) -> Result<Vec<Value>> {
        Self::items(Api::all_with(self.client.clone(), &resource("Pod")), "Pod").await
    }
    pub async fn get(&self, kind: &str, id: &str) -> Result<Option<Value>> {
        Ok(self
            .api(kind)
            .get_opt(id)
            .await?
            .map(serde_json::to_value)
            .transpose()?)
    }
    /// Last non-empty log line from `container` in `pod` (bounded to 5 lines / 2 KiB / 2 s).
    /// Best-effort: returns `None` on RBAC, missing container, or transient API errors.
    pub async fn pod_log_tail(&self, pod: &str, container: &str) -> Option<String> {
        let api: Api<k8s_openapi::api::core::v1::Pod> =
            Api::namespaced(self.client.clone(), &self.ns);
        let params = kube::api::LogParams {
            container: Some(container.to_string()),
            tail_lines: Some(5),
            limit_bytes: Some(2048),
            ..Default::default()
        };
        let raw = tokio::time::timeout(std::time::Duration::from_secs(2), api.logs(pod, &params))
            .await
            .ok()?
            .ok()?;
        raw.lines()
            .rev()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .map(str::to_owned)
    }
    pub async fn apply(&self, owner: &Value, mut obj: Value) -> Result<()> {
        let kind = obj["kind"].as_str().context("missing kind")?.to_owned();
        let api = self.api(&kind);
        obj["apiVersion"] = json!(resource(&kind).api_version);
        if scoped(&kind) {
            obj["metadata"]["namespace"] = json!(self.ns);
        }
        obj["metadata"]["labels"][LABEL_MANAGED_BY] = json!(MANAGER_OPERATOR);
        obj["metadata"]["ownerReferences"] = json!([{"controller":true,"uid":owner["metadata"]["uid"],"apiVersion":owner["apiVersion"],"kind":owner["kind"],"name":name(owner)}]);
        let id = name(&obj);
        let params = PostParams {
            field_manager: Some(MANAGER_OPERATOR.into()),
            ..Default::default()
        };
        let Some(mut prev) = self.get(&kind, id).await? else {
            // Create atomically; SSA by name alone could adopt an unrelated object during a race.
            api.create(&params, &serde_json::from_value(obj)?).await?;
            return Ok(());
        };
        ensure!(owned(&prev, owner), "refusing to adopt {kind}/{id}");
        // Create owns fields as Update, so later SSA omissions can't prune them (e.g.
        // donate-only mounts). Replace fully rendered specs with the observed resourceVersion.
        if matches!(kind.as_str(), "Deployment" | "DaemonSet" | "KindlingModel") {
            prev["spec"] = obj["spec"].take();
            for key in ["labels", "annotations"] {
                if let Some(fields) = prev["metadata"][key].as_object_mut() {
                    fields.retain(|k, _| !k.starts_with("kindlingai.dev/"));
                }
                if let Some(fields) = obj["metadata"][key].as_object_mut() {
                    for (k, v) in fields {
                        prev["metadata"][key][k] = v.take();
                    }
                }
            }
            api.replace(name(&obj), &params, &serde_json::from_value(prev)?)
                .await?;
            return Ok(());
        }
        obj["metadata"]["uid"] = prev["metadata"]["uid"].clone();
        api.patch(
            name(&obj),
            &PatchParams::apply(MANAGER_OPERATOR).force(),
            &Patch::Apply(&obj),
        )
        .await?;
        Ok(())
    }
    pub async fn patch(&self, kind: &str, id: &str, patch: Value) -> Result<()> {
        self.api(kind)
            .patch(id, &PatchParams::default(), &Patch::Merge(patch))
            .await?;
        Ok(())
    }
    pub async fn status(&self, obj: &Value, status: Value) -> Result<()> {
        let kind = obj["kind"].as_str().context("missing status kind")?;
        let body = json!({"apiVersion":obj["apiVersion"],"kind":kind,"metadata":{"name":name(obj),"uid":obj["metadata"]["uid"]},"status":status});
        self.api(kind)
            .patch_status(
                name(obj),
                &PatchParams::apply(MANAGER_OPERATOR).force(),
                &Patch::Apply(body),
            )
            .await?;
        Ok(())
    }
    /// Records `status.donationDefault` under its own field manager, so the operator's other
    /// status writes cannot prune it, and succeeds only once the API server returns it. A CRD
    /// that drops the field fails here instead of letting the decision change on a later pass.
    /// The resourceVersion makes a concurrent writer a conflict, never an overwrite.
    pub async fn record_donation_default(
        &self,
        cluster: &Value,
        value: DonationDefault,
    ) -> Result<()> {
        let want = serde_json::to_value(value)?;
        let body = json!({
            "apiVersion": cluster["apiVersion"], "kind": "KindlingCluster",
            "metadata": {"name": name(cluster), "uid": cluster["metadata"]["uid"],
                         "resourceVersion": cluster["metadata"]["resourceVersion"]},
            "status": {"donationDefault": want},
        });
        let saved = self
            .api("KindlingCluster")
            .patch_status(
                name(cluster),
                &PatchParams::apply(MANAGER_DONATION_DEFAULT),
                &Patch::Apply(body),
            )
            .await?;
        let saved = serde_json::to_value(saved)?;
        ensure!(
            saved["status"]["donationDefault"] == want,
            "KindlingCluster status did not keep donationDefault; update the CRDs"
        );
        Ok(())
    }
    pub async fn delete(&self, kind: &str, id: &str, force: bool) -> Result<()> {
        let params = if force {
            DeleteParams::default().grace_period(0)
        } else {
            DeleteParams::default()
        };
        match self.api(kind).delete(id, &params).await {
            Ok(_) => Ok(()),
            Err(kube::Error::Api(e)) if e.code == 404 => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
    pub async fn secret(&self, id: &str, key: &str) -> Result<String> {
        let obj = self.get("Secret", id).await?.context("missing secret")?;
        Ok(String::from_utf8(
            STANDARD.decode(obj["data"][key].as_str().context("missing secret key")?)?,
        )?
        .trim()
        .to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_config_bounds_timeouts_without_touching_watch_config() {
        let watch = Config::new("https://kubernetes.default.svc".parse().unwrap());
        assert_eq!(watch.read_timeout, None);

        let req = request_config(watch.clone());
        assert_eq!(req.connect_timeout, Some(KUBE_CONNECT_TIMEOUT));
        assert_eq!(req.read_timeout, Some(KUBE_READ_TIMEOUT));
        assert_eq!(req.write_timeout, Some(KUBE_WRITE_TIMEOUT));
        assert!(req.reset_reader_on_write);
        assert_eq!(watch.read_timeout, None);
    }
}
