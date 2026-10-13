#!/usr/bin/env bash
# Khung chung cho bài diễn tập lỗi (chaos drill). Mỗi drill:
#   1. precheck   — hệ thống khỏe trước khi tiêm lỗi (không khỏe → dừng, tránh kết luận sai)
#   2. inject     — tiêm đúng một lỗi, ghi mốc thời gian T0
#   3. observe    — đo thời gian tới khi hệ thống tự phục hồi (RTO) / dữ liệu mất (RPO)
#   4. verify     — kiểm bất biến: không mất / không trùng dữ liệu
#   5. recover    — trả cluster về trạng thái ban đầu
# Kết quả nối vào Doc/drills/results.md (bằng chứng cho Lessons Learned "Chịu lỗi").
source "$(dirname "${BASH_SOURCE[0]}")/../lib/common.sh"
source "$ROOT/scripts/lib/secrets.sh"

RESULTS="$ROOT/Doc/drills/results.md"
DRILL="${DRILL:-$(basename "$0" .sh)}"
T0=0
NOTES=()

now() { date +%s; }
kx() { kubectl exec -n "$NS" "$@"; }

drill_start() {
    step "DRILL $DRILL — $1"
    NOTES=()
    mkdir -p "$(dirname "$RESULTS")"
    [ -f "$RESULTS" ] || printf '# Kết quả diễn tập lỗi\n\n| Thời điểm | Môi trường | Drill | Kết quả | RTO (s) | Ghi chú |\n|---|---|---|---|---|---|\n' >"$RESULTS"
}

mark_t0() { T0="$(now)"; info "T0 = $(date -r "$T0" +%T 2>/dev/null || date -d "@$T0" +%T) — đã tiêm lỗi"; }
elapsed() { echo $(( $(now) - T0 )); }
note() { NOTES+=("$*"); info "$*"; }

# wait_until <timeout_s> <mô tả> <lệnh...> → in số giây kể từ T0 khi lệnh thành công
wait_until() {
    local timeout="$1" desc="$2"; shift 2
    local deadline=$(( $(now) + timeout ))
    while [ "$(now)" -lt "$deadline" ]; do
        if "$@" >/dev/null 2>&1; then
            note "$desc sau $(elapsed)s"
            return 0
        fi
        sleep 2
    done
    note "$desc: QUÁ HẠN ${timeout}s"
    return 1
}

drill_end() { # <PASS|FAIL> <rto>
    local result="$1" rto="${2:--}" joined
    joined="$(IFS='; '; echo "${NOTES[*]}")"
    printf '| %s | %s | %s | %s | %s | %s |\n' "$(date '+%Y-%m-%d %H:%M')" "$ENV_NAME" "$DRILL" "$result" "$rto" "$joined" >>"$RESULTS"
    if [ "$result" = PASS ]; then printf '  \033[32mPASS\033[0m %s (RTO %ss)\n' "$DRILL" "$rto"; else printf '  \033[31mFAIL\033[0m %s\n' "$DRILL"; exit 1; fi
}

# Xóa pod "cứng" — giống process chết đột ngột (không graceful shutdown)
kill_pod() { kubectl delete pod -n "$NS" "$1" --grace-period=0 --force >/dev/null 2>&1; }

pod_ready() { [ "$(kubectl get pod -n "$NS" "$1" -o jsonpath='{.status.containerStatuses[*].ready}' 2>/dev/null | tr ' ' '\n' | grep -c false)" = 0 ] && kubectl get pod -n "$NS" "$1" >/dev/null 2>&1; }
sts_ready() { local want; want="$(kubectl get sts -n "$NS" "$1" -o jsonpath='{.spec.replicas}')"; [ "$(kubectl get sts -n "$NS" "$1" -o jsonpath='{.status.readyReplicas}')" = "$want" ]; }

# Drill không áp dụng cho môi trường hiện tại (vd. phá dữ liệu thật trên prod) → ghi SKIP, không tính FAIL
drill_skip() { # <lý do>
    printf '| %s | %s | %s | SKIP | - | %s |\n' "$(date '+%Y-%m-%d %H:%M')" "$ENV_NAME" "$DRILL" "$1" >>"$RESULTS"
    printf '  \033[33mSKIP\033[0m %s — %s\n' "$DRILL" "$1"
    exit 0
}

# --- MinIO (lưu trữ chính lakehouse: StatefulSet minio, 4 pod × 1 drive, EC:2) -------------------
# mc chạy NGAY TRONG container minio (image bitnami có sẵn mc). Alias khai qua biến MC_HOST_<alias>,
# không ghi file cấu hình: d = Service minio:9000 (đường đi của client thật), l = localhost:9000 của
# chính pod (bỏ qua định tuyến Service). Tài khoản root (Secret minio-credentials) chỉ dùng cho
# drill/quản trị — Spark/Hive dùng user quyền tối thiểu lakehouse (Secret lakehouse-s3).
MINIO_STS=minio
MINIO_DATA_DIR="${MINIO_DATA_DIR:-/bitnami/minio/data}" # mountPath drive (drivesPerNode=1)
MC_ENV=()

minio_init() { # đọc khóa root một lần (gọi ở shell chính để cache, không trong $(...))
    [ "${#MC_ENV[@]}" -gt 0 ] && return 0
    local u p
    u="$(secret_value "$NS" minio-credentials root-user)"
    p="$(secret_value "$NS" minio-credentials root-password)"
    MC_ENV=("MC_CONFIG_DIR=/tmp/.mc-drill" "MC_HOST_d=http://$u:$p@minio:9000" "MC_HOST_l=http://$u:$p@localhost:9000")
}
mcx() { # <pod> <tham số mc...>
    local pod="$1"; shift
    minio_init
    kx "$pod" -c minio -- env "${MC_ENV[@]}" mc --no-color "$@"
}
mcsh() { # <pod> <đoạn bash> — chạy script có dùng mc (alias d/l sẵn) trong pod
    minio_init
    kx "$1" -c minio -- env "${MC_ENV[@]}" bash -c "$2"
}
minio_pick() { # in tên 1 pod MinIO đang Ready (ưu tiên số nhỏ)
    local i
    for i in 0 1 2 3; do
        if [ "$(kubectl get pod -n "$NS" "minio-$i" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = True ]; then
            echo "minio-$i"; return 0
        fi
    done
    return 1
}
minio_drives_online() { # số drive online theo `mc admin info` (góc nhìn cả cluster)
    local p; p="$(minio_pick)" || { echo 0; return; }
    mcx "$p" admin info l --json 2>/dev/null | grep -oE '"onlineDisks":[0-9]+' | head -1 | cut -d: -f2
}
minio_healing() { local p; p="$(minio_pick)" || return 1; mcx "$p" admin info l --json 2>/dev/null | grep -q '"healing":true'; }
minio_healthy() { sts_ready "$MINIO_STS" && [ "$(minio_drives_online)" = 4 ]; }
