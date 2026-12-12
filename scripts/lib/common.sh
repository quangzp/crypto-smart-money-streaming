#!/usr/bin/env bash
# shellcheck disable=SC2034
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=../../infra/versions.env
source "$ROOT/infra/versions.env"

CLUSTER="smart-money"
NS="smart-money"
MON_NS="monitoring"
SPARK_OP_NS="spark-operator"
ENV_NAME="${ENV_NAME:-staging}"
REGISTRY="${REGISTRY:-localhost:5001}"

step() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
info() { printf '    %s\n' "$*"; }
warn() { printf '\033[1;33m[warn]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[error]\033[0m %s\n' "$*" >&2; exit 1; }

need() { command -v "$1" >/dev/null 2>&1 || die "thiếu công cụ '$1' (xem docs/design/deployment.md §Yêu cầu)"; }

img() { printf '%s/%s' "$REGISTRY" "$1"; }

PROD_REGISTRY_PLACEHOLDER="asia-southeast1-docker.pkg.dev/PROJECT_ID/smart-money"
render_registry() { sed "s|$PROD_REGISTRY_PLACEHOLDER|$REGISTRY|g"; }
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

helm_up() {
    local release="$1" chart="$2" version="$3" ns="$4" dir="$5"; shift 5
    local args=(-f "$ROOT/infra/helm/$dir/values.yaml")
    local env_values="$ROOT/infra/helm/$dir/values-$ENV_NAME.yaml"
    if [ -f "$env_values" ]; then
        args+=(-f "$(render_registry <"$env_values" >"$TMP_DIR/$dir-values-$ENV_NAME.yaml" && echo "$TMP_DIR/$dir-values-$ENV_NAME.yaml")")
    fi
    info "helm $release ($chart $version) → ns/$ns"
    local attempt
    for attempt in 1 2 3; do
        if helm upgrade --install "$release" "$chart" --version "$version" -n "$ns" --create-namespace \
            "${args[@]}" "$@" >/dev/null; then
            return 0
        fi
        warn "helm $release lỗi (lần $attempt/3) — thử lại sau $((attempt * 30))s"
        sleep $((attempt * 30))
    done
    die "helm $release thất bại sau 3 lần"
}

wait_rollout() {
    local ns="$1" res="$2" timeout="${3:-900s}"
    info "chờ $res (ns/$ns, tối đa $timeout)"
    kubectl rollout status "$res" -n "$ns" --timeout="$timeout" >/dev/null
}

wait_job() {
    local ns="$1" job="$2" timeout="${3:-900s}"
    info "chờ job/$job hoàn tất"
    if ! kubectl wait --for=condition=complete "job/$job" -n "$ns" --timeout="$timeout" >/dev/null; then
        kubectl logs "job/$job" -n "$ns" --all-containers --tail=50 >&2 || true
        die "job/$job không hoàn tất"
    fi
}

grafana_dashboards() {
    local f name
    for f in "$ROOT"/infra/grafana/dashboards/*.json; do
        name="dashboard-$(basename "$f" .json)"
        kubectl create configmap "$name" -n "$MON_NS" --from-file="$(basename "$f")=$f" \
            --dry-run=client -o yaml | kubectl label --local -f - grafana_dashboard=1 -o yaml | kubectl apply -f - >/dev/null
        info "grafana: $name"
    done
}
