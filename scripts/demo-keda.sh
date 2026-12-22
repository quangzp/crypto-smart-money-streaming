#!/usr/bin/env bash
source "$(dirname "$0")/lib/common.sh"
source "$ROOT/scripts/lib/secrets.sh"

PAGE_LIMIT="${PAGE_LIMIT:-2}"
REWIND="${REWIND:-all}"
INTERVAL="${INTERVAL:-5}"

usage() {
    cat <<EOF
./scripts/demo-keda.sh <lệnh>
  setup   build image platform (nếu thiếu), cài KEDA, áp poller + ScaledObject
  load    giả lập nguồn chậm (PAGE_LIMIT=$PAGE_LIMIT bản ghi/request) + kéo lùi cursor (REWIND=$REWIND)
  watch   theo dõi lag, số pod mong muốn và pod poller (Ctrl-C để thoát)
  reset   trả PAGE_LIMIT về mặc định (1000)
  dashboard  cài dashboard Grafana "KEDA autoscaling: poller" → http://localhost:30300/d/keda-poller
EOF
}

case "${1:-help}" in setup|load|watch|reset|dashboard) ;; *) usage; exit 0 ;; esac
need kubectl
ctx="$(kubectl config current-context)"
if [ "$1" = setup ]; then
    [[ "$ctx" == kind-* ]] || die "setup chỉ dành cho kind; trên EKS poller + KEDA đã cài sẵn qua aws.sh deploy (context: $ctx)"
fi

prom() {
    local q
    q="$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1]))' "$1")"
    kubectl get --raw "/api/v1/namespaces/$MON_NS/services/kube-prometheus-stack-prometheus:9090/proxy/api/v1/query?query=$q" 2>/dev/null |
        python3 -c 'import json, sys; r = json.load(sys.stdin)["data"]["result"]; print(round(float(r[0]["value"][1])) if r else "-")' 2>/dev/null ||
        printf -- '-'
}

poller_manifests() {
    kubectl kustomize "$ROOT/infra/k8s/overlays/$ENV_NAME" | render_registry |
        python3 -c '
import re, sys
docs = re.split(r"^---\n", sys.stdin.read(), flags=re.M)
keep = [d for d in docs if re.search(r"^metadata:\n(?:  .*\n)*?  name: poller$", d, re.M)]
print("---\n".join(keep), end="")'
}

redis_master() {
    kubectl exec -n "$NS" redis-node-0 -c sentinel -- sh -c \
        'redis-cli -p 26379 -a "$(cat "$REDIS_PASSWORD_FILE")" --no-auth-warning sentinel get-master-addr-by-name mymaster | head -1'
}

case "$1" in
setup)
    need docker
    need helm
    if curl -fsS -o /dev/null -H "Accept: application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.v2+json" \
        "http://$REGISTRY/v2/${IMG_PLATFORM%%:*}/manifests/${IMG_PLATFORM##*:}"; then
        info "$(img "$IMG_PLATFORM") đã có"
    else
        step "build $(img "$IMG_PLATFORM")"
        docker build -f "$ROOT/platform/Dockerfile" -t "$(img "$IMG_PLATFORM")" "$ROOT"
        docker push "$(img "$IMG_PLATFORM")" >/dev/null
    fi
    step "KEDA $CHART_KEDA → ns/keda"
    helm repo add kedacore https://kedacore.github.io/charts --force-update >/dev/null
    helm_up keda kedacore/keda "$CHART_KEDA" keda keda --wait --timeout 5m
    grafana_dashboards
    step "poller (Redis membership) + ScaledObject"
    poller_manifests | kubectl apply -n "$NS" -f -
    kubectl rollout status -n "$NS" statefulset/poller --timeout=5m
    kubectl get scaledobject,hpa -n "$NS"
    ;;
load)
    kubectl get scaledobject poller -n "$NS" >/dev/null 2>&1 || die "chưa có ScaledObject — chạy setup trước"
    step "giả lập nguồn bị giới hạn: $PAGE_LIMIT bản ghi mỗi request"
    kubectl set env -n "$NS" statefulset/poller PAGE_LIMIT="$PAGE_LIMIT" >/dev/null
    kubectl rollout status -n "$NS" statefulset/poller --timeout=5m
    step "kéo lùi cursor của mọi ví (REWIND=$REWIND block)"
    master="$(redis_master)"
    [ -n "$master" ] || die "không tìm được Redis master qua Sentinel"
    n="$(kubectl exec -n "$NS" redis-node-0 -c redis -- sh -c \
        'redis-cli -h "$1" -a "$(cat "$REDIS_PASSWORD_FILE")" --no-auth-warning EVAL "$2" 0 "$3"' _ "$master" \
        "local n = 0 for _, k in ipairs(redis.call('KEYS', 'poller:cursor:*')) do local v = tonumber(redis.call('GET', k)) or 0 local nv = 0 if ARGV[1] ~= 'all' then nv = math.max(0, v - tonumber(ARGV[1])) end redis.call('SET', k, nv) n = n + 1 end return n" \
        "$REWIND")"
    info "đã kéo lùi $n cursor trên $master"
    info "theo dõi: ./scripts/demo-keda.sh watch"
    ;;
watch)
    while true; do
        lag="$(prom 'max(poller_lag_blocks{namespace="smart-money"})')"
        rate="$(prom 'sum(rate(poller_records_total{namespace="smart-money"}[1m]))')"
        hpa="$(kubectl get hpa keda-hpa-poller -n "$NS" -o jsonpath='{.status.currentReplicas}/{.status.desiredReplicas}' 2>/dev/null || printf -- '-')"
        active="$(kubectl get scaledobject poller -n "$NS" -o jsonpath='{.status.conditions[?(@.type=="Active")].status}' 2>/dev/null || printf -- '-')"
        printf '\033[H\033[2J'
        printf '\033[1;36mKEDA demo — %s (làm mới mỗi %ss, Ctrl-C để thoát)\033[0m\n\n' "$(date '+%H:%M:%S')" "$INTERVAL"
        printf '  poller_lag_blocks (max)   %s   (ngưỡng 100 block/pod)\n' "$lag"
        printf '  bản ghi/giây              %s\n' "$rate"
        printf '  ScaledObject active       %s\n' "$active"
        printf '  pod hiện tại / mong muốn  %s   (min 2, max 6)\n\n' "$hpa"
        kubectl get pods -n "$NS" -l app.kubernetes.io/name=poller \
            -o custom-columns='POD:.metadata.name,STATUS:.status.phase,NODE:.spec.nodeName,START:.status.startTime' 2>/dev/null
        sleep "$INTERVAL"
    done
    ;;
dashboard)
    grafana_dashboards
    info "mở http://localhost:30300/d/keda-poller (./scripts/credentials.sh để xem mật khẩu Grafana)"
    ;;
reset)
    kubectl set env -n "$NS" statefulset/poller PAGE_LIMIT- >/dev/null
    kubectl rollout status -n "$NS" statefulset/poller --timeout=5m
    info "PAGE_LIMIT về mặc định; KEDA tự giảm về 2 pod sau ~5 phút ổn định + 1 pod mỗi 2 phút"
    ;;
esac
