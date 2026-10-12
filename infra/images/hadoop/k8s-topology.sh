#!/usr/bin/env bash
# Rack awareness cho HDFS trên Kubernetes (net.topology.script.file.name).
# NameNode gọi script với danh sách IP/hostname của DataNode; script tra K8s API:
#   pod (theo podIP hoặc tên pod) → node → nhãn topology.kubernetes.io/zone → in "/<zone>".
# Nhờ vậy 3 bản sao block nằm trên 3 zone khác nhau (staging: mỗi worker kind = 1 zone;
# prod GKE: zone thật). Lỗi bất kỳ → "/default-rack" (HDFS vẫn chạy, chỉ mất rack awareness).
set -uo pipefail

API="https://kubernetes.default.svc"
SA=/var/run/secrets/kubernetes.io/serviceaccount
NS="$(cat "$SA/namespace" 2>/dev/null || echo smart-money)"
TOKEN="$(cat "$SA/token" 2>/dev/null || true)"

kget() {
    curl -fsS --max-time 3 --cacert "$SA/ca.crt" -H "Authorization: Bearer $TOKEN" "$API$1"
}

resolve() {
    local host="$1" node zone
    if [[ "$host" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        node="$(kget "/api/v1/namespaces/$NS/pods?fieldSelector=status.podIP%3D$host" \
                | jq -r '.items[0].spec.nodeName // empty')"
    else
        node="$(kget "/api/v1/namespaces/$NS/pods/${host%%.*}" | jq -r '.spec.nodeName // empty')"
    fi
    [ -n "${node:-}" ] || { echo "/default-rack"; return; }
    zone="$(kget "/api/v1/nodes/$node" \
            | jq -r '.metadata.labels["topology.kubernetes.io/zone"] // empty')"
    echo "/${zone:-default-rack}"
}

for h in "$@"; do
    resolve "$h" 2>/dev/null || echo "/default-rack"
done
