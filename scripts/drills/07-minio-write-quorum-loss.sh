#!/usr/bin/env bash
# MinIO mất WRITE QUORUM: 2/4 pod chết cùng lúc. EC:2 trên 4 drive → còn 2 drive = đủ ĐỌC (read quorum
# 2) nhưng KHÔNG đủ GHI (write quorum 3). Cặp với drill 02 (Kafka): hệ thống chọn NHẤT QUÁN — từ chối
# ghi thay vì ghi thiếu shard rồi có thể mất.
# Kỳ vọng:
#   - trong lúc mất quorum: đọc object cũ OK · ghi bị từ chối · stream smart-money-stream không commit
#     được batch (lỗi S3A → retry / operator chạy lại driver)
#   - khi 2 pod trở lại: stream RUNNING, đọc tiếp từ checkpoint trên MinIO, đuổi kịp Kafka và KHÔNG
#     mất/không trùng: mỗi batchId trong cửa sổ sự cố có đúng 1 commit Delta ở bronze/transfers và tổng
#     numOutputRows = số bản ghi Kafka theo offset trong checkpoint (bronze không lọc/dedup → phải bằng)
# Giữ 2 pod chết đủ OUTAGE giây: scale StatefulSet về 2 rồi xóa cứng minio-2, minio-3 (STS không tạo lại);
# trap luôn trả replicas=4 kể cả khi script dừng giữa chừng.
source "$(dirname "$0")/lib.sh"
OUTAGE="${OUTAGE:-120}"
APP=smart-money-stream
CK=lakehouse/checkpoints/stream/bronze          # checkpoint query bronze (CHECKPOINT_ROOT/stream/bronze)
DLOG=lakehouse/lake/bronze/transfers/_delta_log # bảng chỉ có 1 writer: query bronze của stream
P="lakehouse/_drill/quorum-$(now)"
drill_start "mất 2/4 pod MinIO — đọc OK, ghi bị từ chối, stream phục hồi không mất/không trùng"
minio_init
trap 'kubectl scale sts "$MINIO_STS" -n "$NS" --replicas=4 >/dev/null 2>&1; rm -rf "$TMP_DIR"' EXIT

app_state() { kubectl get sparkapplication "$APP" -n "$NS" -o jsonpath='{.status.applicationState.state}' 2>/dev/null; }
app_running() { [ "$(app_state)" = RUNNING ]; }
last_batch() { # batchId lớn nhất đã commit trong checkpoint
    mcx minio-0 ls "l/$CK/commits/" 2>/dev/null | awk '{print $NF}' | grep -E '^[0-9]+$' | sort -n | tail -1
}
offsets_sum() { # <batchId> → tổng end-offset Kafka của batch (dòng 3 file offsets/<id>)
    mcx minio-0 cat "l/$CK/offsets/$1" 2>/dev/null | sed -n 3p | grep -oE '"[0-9]+":[0-9]+' | awk -F: '{s+=$2} END {print s+0}'
}
kafka_end() {
    kx kafka-controller-0 -c kafka -- kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic transfers.v1 --time -1 2>/dev/null \
        | awk -F: '{s+=$3} END {print s+0}'
}
caught_up() { local b; b="$(last_batch)"; [ -n "$b" ] && [ "$(offsets_sum "$b")" -ge "$1" ]; }
probe_read() { mcx minio-0 cat "l/$P/r" 2>/dev/null | grep -qx drill-read; }
probe_write() { mcsh minio-0 "echo w | timeout 20 mc pipe l/$P/w-\$(date +%s) >/dev/null 2>&1"; }
delta_window() { # <b0> <b1> → "<số batch> <số batch commit >1 lần> <tổng numOutputRows>" cho epochId ∈ (b0, b1]
    mcsh minio-0 "for f in \$(mc ls l/$DLOG/ | awk '{print \$NF}' | grep -E '^[0-9]{20}[.]json\$' | sort | tail -n $(( $2 - $1 + 30 ))); do
        mc cat l/$DLOG/\$f; echo; done" 2>/dev/null \
        | awk -v lo="$1" -v hi="$2" '/"commitInfo"/ {
            e = -1; r = 0
            if (match($0, /"epochId":"[0-9]+"/)) { s = substr($0, RSTART, RLENGTH); gsub(/[^0-9]/, "", s); e = s + 0 }
            if (match($0, /"numOutputRows":"[0-9]+"/)) { s = substr($0, RSTART, RLENGTH); gsub(/[^0-9]/, "", s); r = s + 0 }
            if (e > lo && e <= hi) { n[e]++; rows += r }
          } END { b = 0; d = 0; for (k in n) { b++; if (n[k] > 1) d++ }; printf "%d %d %d\n", b, d, rows }'
}

app_running || die "precheck: $APP không RUNNING"
minio_healthy || die "precheck: MinIO chưa đủ 4/4 pod Ready + 4 drive online"
mcsh minio-0 "echo drill-read | mc pipe l/$P/r >/dev/null" || die "precheck: không ghi được object thăm dò"
b0="$(last_batch)"
[ -n "$b0" ] || die "precheck: chưa có batch nào trong checkpoint $CK"
off0="$(offsets_sum "$b0")"
drv0="$(kubectl get pod -n "$NS" "$APP-driver" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
info "batch bronze đã commit gần nhất: $b0 (offset Kafka Σ=$off0) — giết minio-2, minio-3 trong ${OUTAGE}s"

mark_t0
kubectl scale sts "$MINIO_STS" -n "$NS" --replicas=2 >/dev/null
kill_pod minio-2 || true
kill_pod minio-3 || true
sleep 5
if probe_read; then note "đọc OK khi còn 2/4 drive"; read_ok=1; else note "đọc LỖI khi còn 2/4 drive"; read_ok=0; fi
if probe_write; then
    note "ghi VẪN thành công khi còn 2/4 drive → sai kỳ vọng (EC/quorum cấu hình sai?)"; rejected=0
else
    note "ghi bị TỪ CHỐI khi còn 2/4 drive (thiếu write quorum 3)"; rejected=1
fi
left=$(( OUTAGE - $(elapsed) ))
[ "$left" -gt 0 ] && sleep "$left"
note "sau ${OUTAGE}s mất quorum: stream=$(app_state), batch commit $b0 → $(last_batch)"

step "trả lại minio-2, minio-3"
kubectl scale sts "$MINIO_STS" -n "$NS" --replicas=4 >/dev/null
wait_until 300 "MinIO 4/4 pod Ready, 4 drive online" minio_healthy
wait_until 120 "ghi lại được" probe_write
target="$(kafka_end)"
wait_until 600 "stream RUNNING" app_running
wait_until 900 "stream đuổi kịp Kafka (offset checkpoint ≥ end offset lúc MinIO hồi phục)" caught_up "$target" || true
rto="$(elapsed)"

b1="$(last_batch)"
kafka_n=$(( $(offsets_sum "$b1") - off0 ))
read -r nb dup rows < <(delta_window "$b0" "$b1")
drv1="$(kubectl get pod -n "$NS" "$APP-driver" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
[ "$drv0" != "$drv1" ] && restarted="có" || restarted="không"
note "batch $b0→$b1: Kafka $kafka_n bản ghi · Delta $nb/$(( b1 - b0 )) commit, trùng $dup, $rows dòng · driver chạy lại: $restarted"
mcx minio-0 rm -r --force --versions "d/$P" >/dev/null 2>&1 || true
[ "$read_ok$rejected" = 11 ] && [ "$b1" -gt "$b0" ] && [ "$nb" = $(( b1 - b0 )) ] && [ "$dup" = 0 ] && [ "$rows" = "$kafka_n" ] \
    && drill_end PASS "$rto" || drill_end FAIL "$rto"
