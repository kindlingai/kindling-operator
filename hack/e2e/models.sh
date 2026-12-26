#!/usr/bin/env bash
# Phase 2 e2e: KindlingModel with the fake engine on the infra.sh cluster.
#
#   models.sh [test]   bring the cluster up if needed (infra.sh up), run the checks, delete the models
# See lib.sh for the environment variables.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
"$E2E_DIR/infra.sh" up
require_cluster
w1=${NODES[0]} w2=${NODES[1]} w3=${NODES[2]}

# The fake engine ignores the weights; the recipe only has to validate (pinned 40-hex commit).
model() { # <name> <served name> <ranks> <nodes as a YAML list of lists> <load ms>
  kc apply -f - <<YAML
apiVersion: kindlingai.dev/v1alpha1
kind: KindlingModel
metadata: {name: $1, namespace: $NS}
spec:
  recipe:
    toml: |
      name = "e2e-fake"
      [weights]
      hf = "kindlingai/e2e-fake@0123456789abcdef0123456789abcdef01234567"
  workload: ${6:-llm}
  servedModelName: $2
  replicas: 1
  ranks: $3
  placement: {mode: Manual, nodes: $4}
  env: [{name: FAKE_LOAD_MS, value: "$5"}]
YAML
}

# jq over a KindlingModel's status; prints nothing until the field exists.
mq() { k get kindlingmodel "$1" -o json | jq -r "$2"; }
pod_uid() { k get pod "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null; }

log "1. single-box model on $w1: loading, then running, served through its Service"
model e2e-single fake-single 1 "[[$w1]]" 30000 speech
wait_for 120 "e2e-single pod on $w1" "[[ \$(k get pod e2e-single-0-0 -o jsonpath='{.spec.nodeName}') == $w1 ]]"
wait_for 120 "e2e-single state loading" "[[ \$(mq e2e-single '.status.replicas[0].state') == loading ]]"
wait_for 300 "e2e-single state running" "[[ \$(mq e2e-single '.status.replicas[0].state') == running ]]"
# The operator probes the pod directly. Service endpoints follow kubelet readiness.
serves() {
  in_cluster wget -T 3 -qO- "http://$1.$NS.svc:8080/v1/models" | jq -e --arg id "$2" '.data[0].id == $id'
}
wait_for 60 "e2e-single Service serves fake-single" "serves e2e-single fake-single"
claim="kindling-data-model-$(mq e2e-single '.metadata.uid')"
[[ $(k get pvc "$claim" -o jsonpath='{.status.phase}') == Bound ]] || die "model data not bound"
k exec e2e-single-0-0 -- sh -ec 'test "$TESSERA_VOICES_DIR" = /model-data; echo saved > /model-data/asset'
old=$(pod_uid e2e-single-0-0)
k delete pod e2e-single-0-0 --wait=false >/dev/null
wait_for 180 "recreated pod sees saved model data" \
  "[[ \$(pod_uid e2e-single-0-0) != $old ]] && [[ \$(k exec e2e-single-0-0 -- cat /model-data/asset) == saved ]]"

log "2. two-rank model on $w2,$w3: hostNetwork pods, only the head serves"
model e2e-multi fake-multi 2 "[[$w2, $w3]]" 2000
wait_for 180 "both e2e-multi rank pods" "k get pod e2e-multi-0-0 e2e-multi-0-1"
for p in e2e-multi-0-0 e2e-multi-0-1; do
  [[ $(k get pod $p -o jsonpath='{.spec.hostNetwork}') == true ]] || die "$p is not hostNetwork"
done
[[ $(k get pod e2e-multi-0-0 -o jsonpath='{.metadata.labels.kindlingai\.dev/serving}') == true ]] || die "head is not labelled serving"
[[ -z $(k get pod e2e-multi-0-1 -o jsonpath='{.metadata.labels.kindlingai\.dev/serving}') ]] || die "follower is labelled serving"
wait_for 300 "e2e-multi running" "[[ \$(mq e2e-multi '.status.replicas[0].state') == running ]]"
wait_for 60 "e2e-multi Service serves fake-multi" "serves e2e-multi fake-multi"

log "3. deleting the follower restarts the whole replica"
head_uid=$(pod_uid e2e-multi-0-0) follower_uid=$(pod_uid e2e-multi-0-1)
k delete pod e2e-multi-0-1 --wait=false >/dev/null
wait_for 240 "both rank pods recreated" \
  "[[ \$(pod_uid e2e-multi-0-0) != '' && \$(pod_uid e2e-multi-0-0) != $head_uid && \$(pod_uid e2e-multi-0-1) != '' && \$(pod_uid e2e-multi-0-1) != $follower_uid ]]"
wait_for 60 "rank logs kept" "[[ -n \$(k get configmap e2e-multi-0-logs -o jsonpath='{.data.rank-0\\.log}') ]]"
wait_for 60 "attempts == 1" "[[ \$(mq e2e-multi '.status.replicas[0].attempts') == 1 ]]"
wait_for 300 "e2e-multi running again" "[[ \$(mq e2e-multi '.status.replicas[0].state') == running ]]"

log "4. an invalid model creates nothing"
model e2e-invalid fake-invalid 17 "[[$w1]]" 1000
wait_for 60 "invalid_recipe condition" \
  "[[ \$(mq e2e-invalid '.status.conditions[] | select(.type==\"Ready\") | .status + \"/\" + .reason') == False/invalid_recipe ]]"
[[ -z $(k get pods -o name | grep '^pod/e2e-invalid-' || true) ]] || die "invalid model created pods"

log "5. excluding the follower stops both ranks without stopping the single-box service"
wait_for 90 "recreated single-box model has finished loading" "serves e2e-single fake-single"
single_uid=$(pod_uid e2e-single-0-0)
kc patch kindlingcluster default --type=merge -p '{"spec":{"discovery":{"excludeSelector":{"matchLabels":{"kindlingai.dev/excluded":"true"}}}}}'
kc label node "$w3" kindlingai.dev/excluded=true --overwrite
wait_for 120 "worker excluded" "! kc get kindlingnode $w3"
wait_for 120 "both ranks stopped" "[[ -z \$(k get pod -l kindlingai.dev/model=e2e-multi -o name) ]]"
[[ $(pod_uid e2e-single-0-0) == "$single_uid" ]] || die "exclusion restarted the single-box model"
serves e2e-single fake-single || die "exclusion affected an unrelated service"

log "cleanup"
k delete kindlingmodel e2e-single e2e-multi e2e-invalid --wait=true >/dev/null
wait_for 120 "model pods gone" "[[ -z \$(k get pods -o name | grep -E '^pod/e2e-(single|multi|invalid)-' || true) ]]"
k get pvc "$claim" >/dev/null || die "model data not retained"
k delete pvc "$claim" >/dev/null

log "6. discover an advertised GPU, then opt in and withdraw consent"
kc label node "$w3" kindlingai.dev/e2e- kindlingai.dev/excluded-
kc patch node "$w3" --subresource=status --type=merge -p '{"status":{"capacity":{"nvidia.com/gpu":"1"}}}'
wait_for 90 "inventory without enrollment" \
  "kc get kindlingcluster default -o json | jq -e 'any(.status.discoveredNodes[]; .name == \"$w3\" and .joined == false)'"
[[ -z $(kc get kindlingnode "$w3" --ignore-not-found -o name) ]] || die "unexpected automatic enrollment"
kc patch kindlingcluster default --type=merge -p '{"spec":{"discovery":{"inferenceSelector":{"matchLabels":{"kindlingai.dev/consent":"true"}}}}}'
kc label node "$w3" kindlingai.dev/consent=true
wait_for 180 "discovered worker ready" \
  "kc get kindlingnode $w3 -o json | jq -e '.status.nodeClass == \"nvidia\" and any(.status.conditions[]; .type == \"Ready\" and .status == \"True\")'"
kc label node "$w3" kindlingai.dev/consent-
wait_for 120 "consent withdrawn" "! kc get kindlingnode $w3"
wait_for 120 "discovered agent removed" \
  "[[ -z \$(k get pods -l app.kubernetes.io/name=kindling-node-agent --field-selector spec.nodeName=$w3 -o name) ]]"
kc patch node "$w3" --subresource=status --type=merge -p '{"status":{"capacity":{"nvidia.com/gpu":null}}}'
kc patch kindlingcluster default --type=merge -p '{"spec":{"discovery":{"excludeSelector":null,"inferenceSelector":null}}}'
kc label node "$w3" kindlingai.dev/e2e=true
wait_for 180 "manual class restored" "kc wait kindlingnode/$w3 --for=condition=Ready --timeout=1s"
log "Phase 2 e2e passed"
