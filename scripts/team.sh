#!/usr/bin/env bash
# Namespace thử nghiệm riêng cho từng thành viên: dev-<name> (đọc infra/team/members.yaml).
#   - ResourceQuota nhỏ: 1 người thử nghiệm không chiếm hết cluster của cả nhóm
#   - RoleBinding "edit" cho email của người đó (GKE map danh tính Google → user Kubernetes)
#   - namespace smart-money (bản chính) chỉ deploy qua cluster-up.sh / CI
#
#   ./scripts/team.sh            # tạo/cập nhật (idempotent)
#   ./scripts/team.sh --prune    # xóa namespace dev-* của người không còn trong members.yaml
source "$(dirname "$0")/lib/common.sh"
FILE="$ROOT/infra/team/members.yaml"
[ -f "$FILE" ] || die "chưa có $FILE — cp infra/team/members.example.yaml infra/team/members.yaml rồi điền tên/email"

# members.yaml có cấu trúc cố định (- name / email / role) → đọc bằng awk, không cần PyYAML
members="$(awk '
    function flush() { if (name != "") print name, email, (role == "" ? "developer" : role); name = email = role = "" }
    /^[[:space:]]*-[[:space:]]*name:/ { flush(); sub(/.*name:[[:space:]]*/, ""); name = $0; next }
    /^[[:space:]]*email:/ { sub(/.*email:[[:space:]]*/, ""); email = $0; next }
    /^[[:space:]]*role:/  { sub(/.*role:[[:space:]]*/, ""); role = $0; next }
    END { flush() }
' "$FILE" | sed 's/[\"#]//g')"
while read -r name _ _; do
    [ -z "$name" ] || [[ "$name" =~ ^[a-z0-9]([a-z0-9-]{0,40}[a-z0-9])?$ ]] || die "tên không hợp lệ '$name' (chỉ a-z 0-9 -)"
done <<<"$members"

step "namespace thành viên"
while read -r name email role; do
    [ -n "$name" ] || continue
    ns="dev-$name"
    k8s_role=edit; [ "$role" = viewer ] && k8s_role=view
    kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: $ns
  labels:
    app.kubernetes.io/part-of: smart-money-platform
    smart-money.io/owner: $name
    pod-security.kubernetes.io/enforce: baseline
---
apiVersion: v1
kind: ResourceQuota
metadata: { name: dev-quota, namespace: $ns }
spec:
  hard:
    requests.cpu: "1"
    requests.memory: 3Gi
    limits.cpu: "4"
    limits.memory: 6Gi
    pods: "15"
    persistentvolumeclaims: "3"
    requests.storage: 20Gi
    services.loadbalancers: "0"
    services.nodeports: "0"
---
apiVersion: v1
kind: LimitRange
metadata: { name: dev-defaults, namespace: $ns }
spec:
  limits:
    - type: Container
      defaultRequest: { cpu: 50m, memory: 128Mi }
      default: { cpu: 500m, memory: 512Mi }
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: { name: owner-$k8s_role, namespace: $ns }
roleRef: { apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: $k8s_role }
subjects:
  - { apiGroup: rbac.authorization.k8s.io, kind: User, name: "$email" }
EOF
    info "$ns  ← $name ($role)"
done <<<"$members"

if [ "${1:-}" = "--prune" ]; then
    keep="$(awk '{print "dev-"$1}' <<<"$members")"
    for ns in $(kubectl get ns -l smart-money.io/owner -o name | cut -d/ -f2); do
        grep -qx "$ns" <<<"$keep" || { kubectl delete ns "$ns" --wait=false >/dev/null; info "đã xóa $ns"; }
    done
fi
