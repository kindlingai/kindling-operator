#!/usr/bin/env bash
# Phase 1 e2e: kind cluster, chart install, model-loader seed store, mentat mesh.
#
#   infra.sh up     create the cluster (idempotent), build/load images, install the chart
#   infra.sh test   run the Phase 1 checks against it (calls `up` first)
#   infra.sh restart restart the operator and wait for every KindlingNode to be Ready again
#   infra.sh all    up, test, down (on failure the cluster is kept for debugging)
#   infra.sh down   delete the cluster and its state
#   infra.sh env    print `export KUBECONFIG=...` for the isolated cluster
# See lib.sh for the environment variables.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

ready_nodes() {
  kc get kindlingnodes -o json | jq '[.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length'
}

cmd_up() {
  need kind kubectl helm docker jq
  mkdir -p "$RUN" "$NAS_DIR"
  if ! load_state; then
    CLUSTER=${E2E_CLUSTER:-kindling-e2e-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')}
    kind get clusters 2>/dev/null | grep -qx "$CLUSTER" && die "kind cluster $CLUSTER already exists and is not ours"
    echo "CLUSTER=$CLUSTER" >"$RUN/cluster.env"
  fi
  if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
    log "creating kind cluster $CLUSTER"
    render "$E2E_DIR/kind.yaml" >"$RUN/kind.yaml"
    kind create cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG" --config "$RUN/kind.yaml" --wait 180s
  fi
  require_cluster
  kind export kubeconfig --name "$CLUSTER" --kubeconfig "$KUBECONFIG" >/dev/null

  # The e2e node class (values below) selects exactly the workers.
  for n in "${NODES[@]}"; do kc label node "$n" kindlingai.dev/e2e=true --overwrite >/dev/null; done

  build_images
  load_images

  kc create namespace "$NS" --dry-run=client -o yaml | kc apply -f - >/dev/null
  render "$E2E_DIR/fixtures.yaml" | kc apply -f - >/dev/null
  k rollout status deploy/e2e-fixture --timeout=180s

  write_values
  # Work on a copy so `helm dependency build` never changes the checked-in chart.
  rm -rf "$RUN/chart" && cp -R "$CHART_SRC" "$RUN/chart"
  if ! helm dependency list "$RUN/chart" | awk 'NR > 1 && NF && $NF != "ok" {exit 1}'; then
    export HELM_REPOSITORY_CONFIG="$RUN/repositories.yaml" HELM_REPOSITORY_CACHE="$RUN/cache"
    helm repo add nvidia https://helm.ngc.nvidia.com/nvidia
    helm repo add nfs https://raw.githubusercontent.com/kubernetes-csi/csi-driver-nfs/master/charts
    helm dependency build --skip-refresh "$RUN/chart" >/dev/null
  fi
  log "helm install"
  helm --kubeconfig "$KUBECONFIG" upgrade --install kindling-operator "$RUN/chart" \
    --namespace "$NS" --create-namespace -f "$RUN/values.yaml" --wait --timeout 5m

  wait_for 300 "3 KindlingNodes Ready" "[[ \$(ready_nodes) == 3 ]]"
  log "cluster $CLUSTER is up; export KUBECONFIG=$KUBECONFIG"
}

# Mirrors the home-ops layout: one GPU-less node class, runtime GPU access (no device
# plugin), a NAS seed whose root only listens on loopback (so peers can only get bytes
# from the seed mount or each other), mentat on every node.
write_values() {
  cat >"$RUN/values.yaml" <<YAML
operator:
  image: $OPERATOR_IMAGE
crds: {install: true}
applyJob: {image: $KUBECTL_IMAGE}
networkPolicy:
  model:
    extraFrom:
      - podSelector: {matchLabels: {app: e2e-fixture}}
cluster:
  create: true
  failoverAfterSeconds: 20
  storage:
    modelData: {enabled: true, accessModes: [ReadWriteOnce]}
  nodeClasses:
    - name: e2e
      selector: {matchLabels: {kindlingai.dev/e2e: "true"}}
      gpu: {access: Runtime}
      storeHostPath: /var/lib/model-loader
      stateHostPath: /var/lib/kindling
      mentatAnnounceIfaces: "eth0=lan"
  modelStore:
    image: $MODEL_LOADER_IMAGE
    seed:
      size: 10Gi
      volumeName: e2e-models-nas
      mirror: All
      rootExtraArgs: ["--listen=127.0.0.1:7762"]
  mentat: {enabled: true, image: $MENTAT_IMAGE}
  engine: {image: $FAKE_ENGINE_IMAGE}
  nodeAgent: {image: $NODE_AGENT_IMAGE}
YAML
}

weights() { # <name> <fixture dir> <revision> <node>...
  local name=$1 dir=$2 rev=$3; shift 3
  local nodes; nodes=$(printf '"%s",' "$@"); nodes=${nodes%,}
  kc apply -f - <<YAML
apiVersion: kindlingai.dev/v1alpha1
kind: KindlingWeights
metadata: {name: $name, namespace: $NS}
spec:
  name: $name
  source: {http: {url: $FIXTURE_URL/$dir}}
  revision: $rev
  nodes: {names: [$nodes]}
YAML
}

loader_pods() { # name, uid, restartCount of node loaders (not the seed root)
  k get pods -l app.kubernetes.io/name=kindling-model-loader,kindlingai.dev/role=peer -o json | jq -c '[.items[]
    | {n: .metadata.name, uid: .metadata.uid, r: ([.status.containerStatuses[]?.restartCount] | add)}] | sort_by(.n)'
}

# Use the chart hook's field manager so switching modes removes the previous mode's fields.
set_seed() {
  kc get kindlingcluster default -o json |
    jq --argjson seed "$1" '{apiVersion,kind,metadata:{name:.metadata.name,labels:.metadata.labels},spec}
      | if $seed == null then del(.spec.modelStore.seed) else .spec.modelStore.seed = $seed end' |
    kc apply --server-side --field-manager=helm-kindling-operator -f -
}

cmd_restart() {
  require_cluster
  k rollout restart deploy/kindling-operator
  k rollout status deploy/kindling-operator --timeout=180s
  wait_for 300 "3 KindlingNodes Ready" "[[ \$(ready_nodes) == 3 ]]"
}

cmd_test() {
  cmd_up
  local w1=${NODES[0]} w2=${NODES[1]} w3=${NODES[2]}

  log "1. KindlingNodes carry inventory"
  for n in "${NODES[@]}"; do
    kc get kindlingnode "$n" -o json | jq -e '.status.nodeClass == "e2e" and (.status.inventory.backend | length > 0)' >/dev/null \
      || die "KindlingNode $n has no class/inventory"
  done

  log "2. seed proof precondition: root never Ready, so it serves no peer"
  [[ $(k get deploy kindling-model-loader-root -o jsonpath='{.status.readyReplicas}') =~ ^(0)?$ ]] \
    || die "root loader is Ready; --listen=127.0.0.1:7762 should keep it unreachable"

  log "3. weights on two workers become Ready from the seed/peers"
  weights e2e-a a e2e1 "$w1" "$w2"
  wait_for 300 "KindlingWeights e2e-a Ready" "k wait kindlingweights/e2e-a --for=condition=Ready --timeout=1s"
  local path; path=$(k get kindlingweights e2e-a -o jsonpath='{.status.path}')
  [[ -n $path ]] || die "e2e-a has no status.path"
  for n in "$w1" "$w2"; do
    for f in one two three; do
      docker exec "$n" test -s "/var/lib/model-loader/$path/$f.bin" || die "$f.bin missing on $n"
    done
  done
  docker exec "$w3" test -e "/var/lib/model-loader/$path" && die "$w3 holds e2e-a but was not targeted"
  [[ -s $NAS_DIR/$path/one.bin ]] || die "root did not mirror e2e-a to the seed ($NAS_DIR/$path)"

  log "4. mentat: every node sees two live peers"
  for n in "${NODES[@]}"; do
    wait_for 180 "mentat on $n sees 2 alive peers" \
      "[[ \$(docker exec $n curl -fsS http://$(node_ip "$n"):6380/status | jq '[.. | objects | select(.alive == true)] | length') -ge 2 ]]"
  done

  log "5. a second KindlingWeights restarts nothing"
  local before; before=$(loader_pods)
  weights e2e-b b e2e2 "$w3"
  wait_for 300 "KindlingWeights e2e-b Ready" "k wait kindlingweights/e2e-b --for=condition=Ready --timeout=1s"
  path=$(k get kindlingweights e2e-b -o jsonpath='{.status.path}')
  docker exec "$w3" test -s "/var/lib/model-loader/$path/one.bin" || die "e2e-b missing on $w3"
  [[ $(loader_pods) == "$before" ]] || die "loader pods restarted or changed: before=$before after=$(loader_pods)"

  log "GitOps can adopt the hook-created cluster without replacing it or changing its spec"
  local cluster
  cluster=$(kc get kindlingcluster default -o json)
  helm template kindling-operator "$RUN/chart" -n "$NS" -f "$RUN/values.yaml" \
    --set applyJob.enabled=false --show-only templates/cluster.yaml |
    kc apply --server-side --force-conflicts --field-manager=argocd-controller --dry-run=server -f - -o json |
    jq -se --argjson live "$cluster" 'length == 1 and (.[0] |
      .kind == "KindlingCluster" and .metadata.uid == $live.metadata.uid and .spec == $live.spec and
      .metadata.annotations["argocd.argoproj.io/sync-options"] == "ServerSideApply=true,Prune=false,Delete=false")' >/dev/null \
    || die "GitOps render did not retain the existing cluster and workload settings"

  log "6. disconnect the seed and fetch fresh weights directly"
  local uid
  uid=$(k get pvc kindling-seed -o jsonpath='{.metadata.uid}')
  set_seed null
  wait_for 120 "seed root removed" "! k get deployment kindling-model-loader-root"
  k rollout status ds -l app.kubernetes.io/name=kindling-model-loader,kindlingai.dev/role=peer --timeout=180s
  weights e2e-c c e2e3 "$w1"
  k wait kindlingweights/e2e-c --for=condition=Ready --timeout=300s
  path=$(k get kindlingweights e2e-c -o jsonpath='{.status.path}')
  docker exec "$w1" test -s "/var/lib/model-loader/$path/one.bin" || die "no direct download"
  [[ ! -e $NAS_DIR/$path/one.bin ]] || die "seed still active"

  log "7. attach the retained claim by name"
  set_seed '{"claimName":"kindling-seed"}'
  wait_for 120 "root restored" "k get deployment kindling-model-loader-root"
  k rollout status ds -l app.kubernetes.io/name=kindling-model-loader,kindlingai.dev/role=peer --timeout=180s
  k rollout status deploy/kindling-model-loader-root --timeout=180s
  [[ $(k get pvc kindling-seed -o jsonpath='{.metadata.uid}') == "$uid" ]] || die "seed replaced"
  log "8. replace a per-class loader without overlapping writers"
  local label=kindlingai.dev/loader-group peer old=kindling-model-loader-e2e
  peer=$(kc get node "$w1" -o json | jq -er --arg k "$label" '.metadata.labels[$k]')
  k scale deployment/kindling-operator --replicas=0
  k wait --for=delete pod -l app.kubernetes.io/name=kindling-operator --timeout=90s
  # Recreate the old immutable selector on a running three-worker store.
  k get ds "$peer" -o json | jq --arg key "$label" --arg name "$old" '
    .metadata |= {name:$name,labels,ownerReferences}
    | del(.status,.spec.template.spec.affinity)
    | (.metadata.labels,.spec.selector.matchLabels,.spec.template.metadata.labels,.spec.template.spec.nodeSelector)
        |= (del(.[$key]) | .["kindlingai.dev/node-class"]="e2e")' >"$RUN/legacy.json"
  k delete ds "$peer" --cascade=foreground --wait --timeout=90s
  kc label node "${NODES[@]}" "$label-"
  k create -f "$RUN/legacy.json"
  k rollout status "ds/$old" --timeout=180s
  k scale deployment/kindling-operator --replicas=1
  k wait --for=delete "ds/$old" --timeout=240s
  wait_for 120 "three shared loaders ready" \
    "k get ds '$peer' -o json | jq -e '.status.numberReady==3 and .status.desiredNumberScheduled==3'"
  [[ $(loader_pods | jq length) == 3 ]] || die "expected one loader per worker"
  log "Infra e2e passed"
}

cmd_down() {
  load_state || { log "nothing to delete"; return 0; }
  kind delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG" || true
  rm -rf "$NAS_DIR" || log "could not remove $NAS_DIR (root-owned files?); delete it manually"
  rm -f "$RUN/cluster.env" "$KUBECONFIG"
}

case ${1:-} in
  up) cmd_up ;;
  test) cmd_test ;;
  restart) cmd_restart ;;
  all) cmd_test && cmd_down ;;
  down) cmd_down ;;
  env) echo "export KUBECONFIG=$KUBECONFIG" ;;
  *) sed -n '2,10p' "${BASH_SOURCE[0]}"; exit 2 ;;
esac
