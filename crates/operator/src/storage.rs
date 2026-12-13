//! Cluster administrators choose the claims. Recipes and portal requests never name volumes.
use anyhow::{Context as _, Result, ensure};
use kindling_api::{
    LABEL_DEPLOYMENT_ID, LABEL_MANAGED_BY, LABEL_OWNER, MANAGED_BY_OPERATOR, OWNER_PORTAL,
};
use serde_json::{Value, json};

use crate::{Context, array, name, owned};

const ID: &str = "kindlingai.dev/model-data";
const PVC: &str = "PersistentVolumeClaim";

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
        spec["workload"] != "speech"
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

pub async fn prepare(ctx: &Context, cluster: &Value, model: &mut Value) -> Result<()> {
    let config = &cluster["spec"]["storage"]["modelData"];
    let Some(claim) = select(config, model)? else {
        return Ok(());
    };
    if let Some(pvc) = ctx.get(PVC, &claim.name).await? {
        validate(&pvc, cluster, model, &claim)?;
    } else {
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

#[cfg(test)]
mod tests {
    use super::*;
    use kindling_api::ModelDataSpec;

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
        assert!(select(&c, &m).is_err());
        assert!(select(&Value::Null, &m).unwrap().is_none());
    }
}
