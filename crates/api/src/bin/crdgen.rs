//! Writes the CRDs into the chart. Run from anywhere: `cargo run -p kindling-api --bin crdgen`.
//! With `--check`, writes nothing and fails when a committed file differs.
use kindling_api::{KindlingCluster, KindlingModel, KindlingNode, KindlingWeights};
use kube::CustomResourceExt;
use std::{fs, path::Path, process::ExitCode};

fn main() -> ExitCode {
    let check = std::env::args().any(|a| a == "--check");
    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../charts/kindling-operator/templates/crds");
    fs::create_dir_all(&dir).expect("create crds dir");
    let mut stale = false;
    for crd in [
        KindlingCluster::crd(),
        KindlingNode::crd(),
        KindlingWeights::crd(),
        KindlingModel::crd(),
    ] {
        let mut v = serde_json::to_value(&crd).expect("crd json");
        v["metadata"]["annotations"] = serde_json::json!({"helm.sh/resource-policy": "keep"});
        let body = format!(
            "{{{{- if .Values.crds.install }}}}\n{}{{{{- end }}}}\n",
            serde_yaml::to_string(&v).expect("crd yaml")
        );
        let path = dir.join(format!("{}.yaml", crd.spec.names.plural));
        if check {
            stale |= fs::read_to_string(&path).ok().as_deref() != Some(body.as_str());
        } else {
            fs::write(&path, body).expect("write crd");
        }
    }
    if stale {
        eprintln!("CRDs out of date: run `cargo run -p kindling-api --bin crdgen`");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
