//! Cluster administrators choose the claims. Recipes and portal requests never name volumes.
use anyhow::{Context as _, Result, ensure};
use kindling_api::{
    LABEL_DEPLOYMENT_ID, LABEL_MANAGED_BY, LABEL_OWNER, MANAGED_BY_OPERATOR, OWNER_PORTAL, Workload,
};
use serde_json::{Value, json};

use crate::{Context, array, name, owned, portal::RESTORE_CLAIM_UID};
use futures::{StreamExt, TryStreamExt, stream};

const ID: &str = "kindlingai.dev/model-data";
const PVC: &str = "PersistentVolumeClaim";
const SEED: &str = "kindling-seed";
const SEED_CONFIG: &str = "kindlingai.dev/seed-config";

fn seed_request(seed: &Value) -> Result<Option<Value>> {
    if seed.is_null() {
        return Ok(None);
    }
    if let Some(name) = seed["claimName"].as_str() {
        ensure!(
            !name.is_empty()
                && seed["size"].is_null()
                && seed["storageClassName"].is_null()
                && seed["volumeName"].is_null(),
            "seed.claimName requires an existing claim and excludes provisioning fields"
        );
        return Ok(None);
    }
    let size = seed["size"]
        .as_str()
        .filter(|s| !s.is_empty())
        .context("set seed.size or seed.claimName")?;
    let mut spec =
        json!({"accessModes":["ReadWriteMany"],"resources":{"requests":{"storage":size}}});
    if let Some(volume) = seed["volumeName"].as_str() {
        ensure!(!volume.is_empty(), "empty seed.volumeName");
        spec["volumeName"] = json!(volume);
        spec["storageClassName"] = json!("");
    }
    if let Some(class) = seed["storageClassName"].as_str() {
        spec["storageClassName"] = json!(class);
    }
    Ok(Some(json!({"apiVersion":"v1","kind":PVC,"spec":spec,
        "metadata":{"name":SEED,"labels":{LABEL_MANAGED_BY:MANAGED_BY_OPERATOR},
            "annotations":{SEED_CONFIG:crate::hash(&spec)}}})))
}

fn check_seed(pvc: &Value, request: &Value) -> Result<()> {
    let meta = &pvc["metadata"];
    ensure!(
        meta["labels"][LABEL_MANAGED_BY] == MANAGED_BY_OPERATOR
            && array(&meta["ownerReferences"]).is_empty()
            && meta["annotations"][SEED_CONFIG] == request["metadata"]["annotations"][SEED_CONFIG],
        "refusing to adopt or reconfigure {SEED}; use claimName to select an existing seed"
    );
    ensure!(
        meta["deletionTimestamp"].is_null()
            && pvc["status"]["phase"] != "Lost"
            && pvc["spec"]["volumeMode"] != "Block"
            && array(&pvc["spec"]["accessModes"])
                .iter()
                .any(|m| m == "ReadWriteMany")
            && ["volumeName", "storageClassName"]
                .iter()
                .all(|k| request["spec"][k].is_null() || request["spec"][k] == pvc["spec"][k]),
        "seed claim {SEED} unavailable or incompatible"
    );
    Ok(())
}

pub async fn seed(ctx: &Context, seed: &mut Value) -> Result<()> {
    let Some(request) = seed_request(seed)? else {
        return Ok(());
    };
    if let Some(pvc) = ctx.get(PVC, SEED).await? {
        check_seed(&pvc, &request)?;
    } else {
        ctx.api(PVC)
            .create(&Default::default(), &serde_json::from_value(request)?)
            .await?;
    }
    seed["claimName"] = json!(SEED);
    Ok(())
}

/// Workloads that synthesize speech and so read uploaded reference voices.
pub fn reads_voices(model: &Value) -> bool {
    matches!(
        model["spec"]["workload"].as_str(),
        Some(Workload::SPEECH | Workload::LIVE)
    )
}

struct Claim {
    key: String,
    name: String,
    supplied: bool,
}

fn select(config: &Value, model: &Value) -> Result<Option<Claim>> {
    let spec = &model["spec"];
    if config["enabled"] != true || spec["replicas"] == 0 {
        return Ok(None);
    }
    // Stopping a portal deployment deletes its CR. Only the deployment ID survives a restart.
    let labels = &model["metadata"]["labels"];
    let key = if labels[LABEL_OWNER] == OWNER_PORTAL {
        format!(
            "portal-{}",
            labels[LABEL_DEPLOYMENT_ID]
                .as_str()
                .context("missing deployment ID")?
        )
    } else {
        format!(
            "model-{}",
            model["metadata"]["uid"]
                .as_str()
                .context("missing model UID")?
        )
    };
    let binding = &config["bindings"][&key];
    let supplied = binding.is_object();
    let name = if supplied {
        let claim = binding["existingClaim"]
            .as_str()
            .context("missing existingClaim")?;
        ensure!(
            !config["bindings"]
                .as_object()
                .into_iter()
                .flatten()
                .any(|(k, v)| k != &key && v["existingClaim"] == claim),
            "multiple model data bindings reference {claim}"
        );
        claim.to_owned()
    } else if array(&config["workloads"]).contains(&spec["workload"]) {
        format!("kindling-data-{key}")
    } else {
        return Ok(None);
    };
    ensure!(
        name.len() <= 253
            && name.split('.').all(|part| !part.is_empty()
                && !part.starts_with('-')
                && !part.ends_with('-')
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')),
        "invalid model data claim name"
    );
    ensure!(
        !reads_voices(model)
            || !array(&spec["env"])
                .iter()
                .any(|e| e["name"] == "TESSERA_VOICES_DIR"),
        "migrate existing voices and remove the TESSERA_VOICES_DIR override before enabling model data"
    );
    Ok(Some(Claim {
        key,
        name,
        supplied,
    }))
}

fn provision(cluster: &Value, config: &Value, claim: &Claim) -> Value {
    let mut pvc = json!({
        "apiVersion":"v1", "kind":PVC,
        "metadata":{"name":claim.name, "labels":{LABEL_MANAGED_BY:MANAGED_BY_OPERATOR,ID:claim.key}},
        "spec":{"accessModes":config["accessModes"], "resources":{"requests":{"storage":config["size"]}}}
    });
    if !config["storageClassName"].is_null() {
        pvc["spec"]["storageClassName"] = config["storageClassName"].clone();
    }
    if config["retentionPolicy"] == "DeleteWithCluster" {
        pvc["metadata"]["ownerReferences"] = json!([{"controller":true,"apiVersion":cluster["apiVersion"],
            "kind":"KindlingCluster","name":name(cluster),"uid":cluster["metadata"]["uid"]}]);
    }
    pvc
}

fn validate(pvc: &Value, cluster: &Value, model: &Value, claim: &Claim) -> Result<()> {
    let meta = &pvc["metadata"];
    ensure!(
        meta["deletionTimestamp"].is_null() && pvc["status"]["phase"] != "Lost",
        "claim {} is lost or terminating",
        claim.name
    );
    if !claim.supplied {
        ensure!(
            meta["labels"][LABEL_MANAGED_BY] == MANAGED_BY_OPERATOR
                && meta["labels"][ID] == claim.key
                && (array(&meta["ownerReferences"]).is_empty() || owned(pvc, cluster)),
            "refusing to adopt unrelated claim {}",
            claim.name
        );
    }
    let modes = array(&pvc["spec"]["accessModes"]);
    ensure!(
        pvc["spec"]["volumeMode"] != "Block",
        "claim {} needs a filesystem",
        claim.name
    );
    if !modes.iter().any(|m| m == "ReadWriteMany") {
        ensure!(
            modes.iter().any(|m| m == "ReadWriteOnce")
                && model["spec"]["replicas"] == 1
                && model["spec"]["ranks"] == 1,
            "claim {} needs ReadWriteMany for shared model data",
            claim.name
        );
    }
    Ok(())
}

fn restorable(pvc: &Value, cluster: &Value, key: &str) -> bool {
    let meta = &pvc["metadata"];
    meta["labels"][LABEL_MANAGED_BY] == MANAGED_BY_OPERATOR
        && meta["labels"][ID] == key
        && meta["uid"].as_str().is_some_and(|s| !s.is_empty())
        && meta["deletionTimestamp"].is_null()
        && (array(&meta["ownerReferences"]).is_empty() || owned(pvc, cluster))
        && pvc["spec"]["volumeMode"] != "Block"
        && pvc["status"]["phase"] == "Bound"
}

pub async fn retained(ctx: &Context, cluster: &Value, candidates: &Value) -> Result<Value> {
    let config = &cluster["spec"]["storage"]["modelData"];
    if config["enabled"] != true {
        return Ok(json!([]));
    }
    // Only GET derived names for this cluster's deleted deployments. No PVC list permission.
    let ids = array(candidates)
        .iter()
        .take(100)
        .filter_map(Value::as_str)
        .filter(|id| {
            id.len() == 12
                && id
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
        .collect::<std::collections::BTreeSet<_>>();
    let found = stream::iter(ids.into_iter().map(|id| async move {
        let key = format!("portal-{id}");
        if config["bindings"][&key].is_null()
            && let Some(pvc) = ctx.get(PVC, &format!("kindling-data-{key}")).await?
            && restorable(&pvc, cluster, &key)
        {
            return Ok(Some(
                json!({"deployment_id":id,"claim_uid":pvc["metadata"]["uid"]}),
            ));
        }
        Ok::<_, anyhow::Error>(None)
    }))
    .buffered(8)
    .try_filter_map(futures::future::ok)
    .try_collect()
    .await?;
    Ok(Value::Array(found))
}

pub async fn prepare(ctx: &Context, cluster: &Value, model: &mut Value) -> Result<()> {
    let config = &cluster["spec"]["storage"]["modelData"];
    let restore = &model["metadata"]["annotations"][RESTORE_CLAIM_UID];
    let Some(claim) = select(config, model)? else {
        ensure!(
            restore.is_null(),
            "restore requires managed model data for this workload"
        );
        return Ok(());
    };
    if let Some(pvc) = ctx.get(PVC, &claim.name).await? {
        validate(&pvc, cluster, model, &claim)?;
        ensure!(
            restore.is_null()
                || (!claim.supplied
                    && restorable(&pvc, cluster, &claim.key)
                    && pvc["metadata"]["uid"] == *restore),
            "retained model data changed or unavailable"
        );
    } else {
        ensure!(restore.is_null(), "retained model data is missing");
        ensure!(
            !claim.supplied,
            "existingClaim {} is missing in namespace {}",
            claim.name,
            ctx.ns
        );
        // Create only. Never patch a bound volume or give the short-lived model ownership.
        let pvc = provision(cluster, config, &claim);
        validate(&pvc, cluster, model, &claim)?;
        ctx.api(PVC)
            .create(&Default::default(), &serde_json::from_value(pvc)?)
            .await?;
    }
    // WaitForFirstConsumer storage classes bind only after a pod is scheduled.
    model["modelDataClaim"] = Value::String(claim.name);
    Ok(())
}

fn ha_storage_allows(config: &Value, model: &Value, existing_pvc: Option<&Value>) -> bool {
    let Ok(claim) = select(config, model) else {
        return false;
    };
    let Some(claim) = claim else {
        return true;
    };
    let modes = match existing_pvc {
        Some(pvc) => array(&pvc["spec"]["accessModes"]),
        None if claim.supplied => return false,
        None => array(&config["accessModes"]),
    };
    modes.iter().any(|m| m == "ReadWriteMany")
}

async fn ha_storage_ok_with<F, Fut>(cluster: &Value, model: &Value, get_pvc: F) -> Result<bool>
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = Result<Option<Value>>>,
{
    let config = &cluster["spec"]["storage"]["modelData"];
    let Ok(claim) = select(config, model) else {
        return Ok(false);
    };
    let Some(claim) = claim else {
        return Ok(true);
    };
    let existing = get_pvc(claim.name).await?;
    Ok(ha_storage_allows(config, model, existing.as_ref()))
}

/// Whether `model` mounts no model-data claim, or one with `ReadWriteMany` so two pods can
/// coexist during an HA rollout. Propagates Kubernetes read errors: an unreadable claim is
/// unknown, not ineligible.
pub async fn ha_storage_ok(ctx: &Context, cluster: &Value, model: &Value) -> Result<bool> {
    ha_storage_ok_with(
        cluster,
        model,
        |name| async move { ctx.get(PVC, &name).await },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use kindling_api::ModelDataSpec;

    #[test]
    fn seed_provisioning_is_explicit_and_retained() {
        assert!(seed_request(&Value::Null).unwrap().is_none());
        assert!(
            seed_request(&json!({"claimName":"existing"}))
                .unwrap()
                .is_none()
        );
        for invalid in [
            json!({}),
            json!({"claimName":""}),
            json!({"size":"1Gi","claimName":"existing"}),
        ] {
            assert!(seed_request(&invalid).is_err());
        }
        let request = seed_request(&json!({"size":"1Ti","storageClassName":"shared"}))
            .unwrap()
            .unwrap();
        assert_eq!(request["spec"]["storageClassName"], "shared");
        assert!(request["metadata"]["ownerReferences"].is_null());
        check_seed(&request, &request).unwrap();
        let mut other = request.clone();
        other["metadata"]["annotations"] = json!({});
        assert!(check_seed(&other, &request).is_err());
        let fixed = seed_request(&json!({"size":"1Ti","volumeName":"disk"}))
            .unwrap()
            .unwrap();
        assert_eq!(fixed["spec"]["storageClassName"], "");
        assert!(check_seed(&fixed, &request).is_err());
    }

    #[test]
    fn recovery_only_offers_bound_managed_data_for_the_same_id() {
        let mut pvc = provision(
            &Value::Null,
            &config(),
            &select(&config(), &model()).unwrap().unwrap(),
        );
        let key = "portal-abc123def456";
        pvc["metadata"]["uid"] = json!("volume-1");
        pvc["status"]["phase"] = json!("Bound");
        assert!(restorable(&pvc, &Value::Null, key));
        assert!(!restorable(&pvc, &Value::Null, "portal-other"));
        pvc["metadata"]["deletionTimestamp"] = json!("now");
        assert!(!restorable(&pvc, &Value::Null, key));
    }

    fn config() -> Value {
        serde_json::to_value(
            serde_json::from_value::<ModelDataSpec>(json!({"enabled":true})).unwrap(),
        )
        .unwrap()
    }
    fn model() -> Value {
        json!({"metadata":{"name":"reader","uid":"one","labels":{LABEL_OWNER:OWNER_PORTAL,LABEL_DEPLOYMENT_ID:"abc123def456"}},
            "spec":{"workload":"speech","replicas":1,"ranks":1}})
    }

    #[test]
    fn stop_start_reuses_data_but_reusing_a_name_does_not() {
        let mut m = model();
        let c = config();
        let claim = select(&c, &m).unwrap().unwrap();
        let pvc = provision(&Value::Null, &c, &claim);
        assert!(pvc["metadata"].get("ownerReferences").is_none());
        assert!(pvc["spec"].get("storageClassName").is_none());
        m["metadata"]["uid"] = json!("two");
        assert_eq!(select(&c, &m).unwrap().unwrap().name, claim.name);
        m["metadata"]["labels"][LABEL_DEPLOYMENT_ID] = json!("other");
        let other = select(&c, &m).unwrap().unwrap();
        assert_ne!(other.name, claim.name);
        assert!(validate(&pvc, &Value::Null, &m, &other).is_err());
        m["metadata"]["labels"] = json!({});
        let manual = select(&c, &m).unwrap().unwrap();
        assert_ne!(manual.name, other.name);
        m["metadata"]["uid"] = json!("three");
        assert_ne!(select(&c, &m).unwrap().unwrap().name, manual.name);
    }

    #[test]
    fn binding_is_explicit_and_isolated() {
        let mut m = model();
        let mut c = config();
        m["spec"]["workload"] = json!("llm");
        assert!(select(&c, &m).unwrap().is_none());
        c["bindings"]["portal-abc123def456"] = json!({"existingClaim":"assets"});
        let claim = select(&c, &m).unwrap().unwrap();
        assert!(claim.supplied);
        assert_eq!(claim.name, "assets");
        let pvc = json!({"spec":{"accessModes":["ReadWriteMany"]}});
        validate(&pvc, &Value::Null, &m, &claim).unwrap();
        c["bindings"]["model-duplicate"] = json!({"existingClaim":"assets"});
        assert!(select(&c, &m).is_err());
        c["bindings"]["portal-abc123def456"]["existingClaim"] = json!("../bad");
        assert!(select(&c, &m).is_err());
        m["spec"]["replicas"] = json!(0);
        assert!(select(&c, &m).unwrap().is_none());
    }

    #[test]
    fn shared_ranks_need_rwx_and_collection_is_opt_in() {
        let mut m = model();
        let mut c = config();
        let cluster = json!({"metadata":{"name":"default","uid":"cluster"},"apiVersion":"kindlingai.dev/v1alpha1"});
        let claim = select(&c, &m).unwrap().unwrap();
        c["retentionPolicy"] = json!("DeleteWithCluster");
        c["storageClassName"] = json!("shared");
        c["accessModes"] = json!(["ReadWriteOnce"]);
        let pvc = provision(&cluster, &c, &claim);
        assert!(owned(&pvc, &cluster));
        assert_eq!(pvc["spec"]["storageClassName"], "shared");
        validate(&pvc, &cluster, &m, &claim).unwrap();
        m["spec"]["ranks"] = json!(2);
        assert!(validate(&pvc, &cluster, &m, &claim).is_err());
        m["spec"]["ranks"] = json!(1);
        m["spec"]["replicas"] = json!(2);
        assert!(validate(&pvc, &cluster, &m, &claim).is_err());
        c["accessModes"] = json!(["ReadWriteMany"]);
        validate(&provision(&cluster, &c, &claim), &cluster, &m, &claim).unwrap();
        m["spec"]["env"] = json!([{"name":"TESSERA_VOICES_DIR","value":"/cache"}]);
        for workload in ["speech", "live"] {
            m["spec"]["workload"] = json!(workload);
            assert!(select(&c, &m).is_err());
        }
        assert!(select(&Value::Null, &m).unwrap().is_none());
    }

    #[test]
    fn live_models_get_a_claim_by_default() {
        let mut m = model();
        m["spec"]["workload"] = json!("live");
        let claim = select(&config(), &m).unwrap().unwrap();
        assert_eq!(claim.name, "kindling-data-portal-abc123def456");
    }

    #[test]
    fn ha_storage_requires_no_claim_or_read_write_many() {
        let mut m = model();
        let mut c = config();
        // No claim (disabled or workload not covered).
        assert!(ha_storage_allows(&Value::Null, &m, None));
        let mut llm = m.clone();
        llm["spec"]["workload"] = json!("llm");
        assert!(ha_storage_allows(&c, &llm, None));

        // Provisioned claim before creation uses config accessModes.
        assert!(ha_storage_allows(&c, &m, None));
        c["accessModes"] = json!(["ReadWriteOnce"]);
        assert!(!ha_storage_allows(&c, &m, None));

        // Existing PVC accessModes override config.
        let rwx = json!({"spec": {"accessModes": ["ReadWriteMany"]}});
        let rwo = json!({"spec": {"accessModes": ["ReadWriteOnce"]}});
        assert!(ha_storage_allows(&c, &m, Some(&rwx)));
        c["accessModes"] = json!(["ReadWriteMany"]);
        assert!(!ha_storage_allows(&c, &m, Some(&rwo)));

        // Supplied claim missing in cluster is not HA-safe; existing RWX is.
        c["bindings"]["portal-abc123def456"] = json!({"existingClaim": "shared-voices"});
        assert!(!ha_storage_allows(&c, &m, None));
        assert!(ha_storage_allows(&c, &m, Some(&rwx)));
        assert!(!ha_storage_allows(&c, &m, Some(&rwo)));
        m["spec"]["replicas"] = json!(0);
        assert!(ha_storage_allows(&c, &m, None));
    }

    #[tokio::test]
    async fn ha_storage_ok_propagates_pvc_read_errors() {
        let cluster = json!({"spec": {"storage": {"modelData": config()}}});
        let m = model();

        // A transient Kubernetes GET error must propagate instead of silently disabling HA.
        let err = ha_storage_ok_with(&cluster, &m, |_| async {
            Err(anyhow::anyhow!("apiserver timeout"))
        })
        .await;
        assert!(err.is_err());

        // Confirmed ReadWriteOnce returns Ok(false); confirmed ReadWriteMany returns Ok(true).
        let rwo = json!({"spec": {"accessModes": ["ReadWriteOnce"]}});
        assert!(
            !ha_storage_ok_with(&cluster, &m, |_| async { Ok(Some(rwo)) })
                .await
                .unwrap()
        );
        let rwx = json!({"spec": {"accessModes": ["ReadWriteMany"]}});
        assert!(
            ha_storage_ok_with(&cluster, &m, |_| async { Ok(Some(rwx)) })
                .await
                .unwrap()
        );

        // No model-data claim selected returns Ok(true) without calling get_pvc.
        let mut llm = m;
        llm["spec"]["workload"] = json!("llm");
        assert!(
            ha_storage_ok_with(&cluster, &llm, |_| async {
                Err(anyhow::anyhow!("must not be called"))
            })
            .await
            .unwrap()
        );
    }
}
