# Shared by infra.sh and models.sh (source, do not run).
#
# Isolation: one dedicated kind cluster named kindling-e2e-<random>, one kubeconfig file
# under .run/. Every kubectl/helm/kind call passes it explicitly, and KUBECONFIG is exported
# to the same file, so ~/.kube/config and other clusters/containers are never touched.
# Docker is used only for `docker build`/`image inspect` of the images below and for
# `docker exec` into this cluster's own node containers.
#
# Env (all optional):
#   E2E_CLUSTER      cluster name, only honoured when creating (default kindling-e2e-<6 hex>)
#   E2E_RUN_DIR      state dir (default hack/e2e/.run): cluster.env, kubeconfig, nas/, values.yaml
#   E2E_NAMESPACE    release namespace (default kindling-system)
#   E2E_PRELOADED    1 if images were imported directly into the kind nodes
#   E2E_CHART_DIR    chart directory to install (default: the checkout's chart); a pulled, untarred release chart tests the package
#   E2E_BUILD_CONTEXT  override each Dockerfile's build stage with CI's prebuilt Linux binaries
#   OPERATOR_IMAGE, NODE_AGENT_IMAGE, FAKE_ENGINE_IMAGE
#                    default kindling-{operator,node-agent,fake-engine}:e2e, built from
#                    images/operator.Dockerfile, hack/e2e/node-agent.Dockerfile, images/fake-engine.Dockerfile.
#                    When set, never built: prebuild them yourself (local images are kind-loaded).
#   MODEL_LOADER_IMAGE (ghcr.io/kindlingai/model-loader:0.3.2), MENTAT_IMAGE (ghcr.io/kindlingai/mentatd:0.29.0),
#   FIXTURE_IMAGE (nginx:1.27-alpine), KUBECTL_IMAGE (registry.k8s.io/kubectl:v1.34.9, the chart's apply Job)
#                    any image present in the local docker daemon is kind-loaded, others are pulled by the nodes.
set -euo pipefail

E2E_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$E2E_DIR/../.." && pwd)
RUN=${E2E_RUN_DIR:-$E2E_DIR/.run}
NS=${E2E_NAMESPACE:-kindling-system}
NAS_DIR=$RUN/nas
KUBECONFIG=$RUN/kubeconfig
export KUBECONFIG
CHART_SRC=${E2E_CHART_DIR:-$ROOT/charts/kindling-operator}

log() { printf '\033[1m[e2e]\033[0m %s\n' "$*" >&2; }
need() { for t in "$@"; do command -v "$t" >/dev/null || die "missing tool: $t"; done; }

kc() { kubectl --kubeconfig "$KUBECONFIG" "$@"; }
k() { kc -n "$NS" "$@"; }

load_state() {
  [[ -f $RUN/cluster.env ]] || return 1
  # shellcheck disable=SC1091
  source "$RUN/cluster.env"
}
require_cluster() {
  load_state || die "no cluster: run hack/e2e/infra.sh up"
  kind get kubeconfig --name "$CLUSTER" >/dev/null 2>&1 || die "kind cluster $CLUSTER is gone: run infra.sh down, then up"
  NODES=("$CLUSTER-worker" "$CLUSTER-worker2" "$CLUSTER-worker3")
}

diag() {
  [[ -f $KUBECONFIG ]] || return 0
  log "--- diagnostics (${CLUSTER:-none}) ---"
  { k get pods -o wide
    kc get kindlingcluster,kindlingnodes
    k get kindlingweights,kindlingmodels
    k logs deploy/kindling-operator --tail=80
  } 2>&1 | sed 's/^/  /' >&2 || true
}
die() { log "FAIL: $*"; diag || true; exit 1; }

# wait_for <seconds> <description> <shell expression>
wait_for() {
  local end=$((SECONDS + $1)) desc=$2 expr=$3
  until eval "$expr" >/dev/null 2>&1; do
    ((SECONDS < end)) || die "timeout (${1}s) waiting for $desc"
    sleep 2
  done
}

# Let Docker cache layers, not the mutable :e2e tags left by earlier checkouts.
img_default() { # <var> <default>: sets <var>_OURS=1 when the default is used
  local var=$1 def=$2
  if [[ -z ${!var:-} ]]; then printf -v "$var" %s "$def"; printf -v "${var}_OURS" 1; fi
}
img_default OPERATOR_IMAGE kindling-operator:e2e
img_default NODE_AGENT_IMAGE kindling-node-agent:e2e
img_default FAKE_ENGINE_IMAGE kindling-fake-engine:e2e
: "${MODEL_LOADER_IMAGE:=ghcr.io/kindlingai/model-loader:0.3.2}"
: "${MENTAT_IMAGE:=ghcr.io/kindlingai/mentatd:0.29.0}"
: "${FIXTURE_IMAGE:=nginx:1.27-alpine}"
: "${KUBECTL_IMAGE:=registry.k8s.io/kubectl:v1.34.9}"

have_image() { docker image inspect "$1" >/dev/null 2>&1; }
build_image() { # <image> <ours-flag> <docker build args...>
  local image=$1 ours=$2; shift 2
  [[ $ours == 1 ]] || return 0
  log "building $image"
  docker build ${E2E_BUILD_CONTEXT:+--build-context="build=$E2E_BUILD_CONTEXT"} -t "$image" "$@"
}
build_images() {
  build_image "$FAKE_ENGINE_IMAGE" "${FAKE_ENGINE_IMAGE_OURS:-0}" -f "$ROOT/images/fake-engine.Dockerfile" "$ROOT"
  build_image "$OPERATOR_IMAGE" "${OPERATOR_IMAGE_OURS:-0}" -f "$ROOT/images/operator.Dockerfile" "$ROOT"
  build_image "$NODE_AGENT_IMAGE" "${NODE_AGENT_IMAGE_OURS:-0}" -f "$E2E_DIR/node-agent.Dockerfile" \
    --build-arg "FAKE_ENGINE_IMAGE=$FAKE_ENGINE_IMAGE" "$ROOT"
}
load_images() {
  [[ ${E2E_PRELOADED:-0} != 1 ]] || return 0
  local i
  for i in "$OPERATOR_IMAGE" "$NODE_AGENT_IMAGE" "$FAKE_ENGINE_IMAGE" "$MODEL_LOADER_IMAGE" \
    "$MENTAT_IMAGE" "$FIXTURE_IMAGE" "$KUBECTL_IMAGE"; do
    if have_image "$i"; then
      log "kind load $i"
      kind load docker-image --name "$CLUSTER" "$i"
    fi
  done
}

render() { sed -e "s|@NS@|$NS|g" -e "s|@NAS_DIR@|$NAS_DIR|g" -e "s|@FIXTURE_IMAGE@|$FIXTURE_IMAGE|g" "$@"; }

# Fixture model endpoints, as seen from inside the cluster.
FIXTURE_URL=http://e2e-fixture.$NS.svc.cluster.local
# Run a command in the fixture pod (it has busybox wget) to reach cluster Services.
in_cluster() { k exec deploy/e2e-fixture -c nginx -- "$@"; }

node_ip() { kc get node "$1" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}'; }
