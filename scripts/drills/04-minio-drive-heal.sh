#!/usr/bin/env bash
# MinIO: HỎNG HẲN 1 drive (= thay ổ đĩa mới, trống) — xóa PVC + pod của 1 node MinIO, StatefulSet tạo
# lại pod với PVC mới rỗng. Cách thực tế và an toàn nhất: không đụng tay vào file của MinIO đang chạy.
# Kỳ vọng: trong lúc drive trống vẫn đọc đúng checksum (EC:2 dựng lại từ 3 drive còn lại);
# `mc admin heal -r` (cùng heal nền tự động khi gặp drive mới) dựng lại shard lên drive mới — drive mới
# có đủ xl.meta của mọi object diễn tập; object trong lakehouse đọc được hết, không object nào biến mất.
# CHỈ chạy trên staging (phá dữ liệu 1 drive thật); prod cần ALLOW_PROD=1.
source "$(dirname "$0")/lib.sh"
VICTIM="${VICTIM:-minio-3}"
N="${N:-40}"
RUN="$(now)"
P="lakehouse/_drill/heal-$RUN"
drill_start "xóa trắng drive của $VICTIM → mc admin heal"
[ "$ENV_NAME" = staging ] || [ "${ALLOW_PROD:-0}" = 1 ] || drill_skip "phá PVC thật — chỉ chạy staging (ALLOW_PROD=1 để ép)"
minio_init

minio_healthy || die "precheck: MinIO chưa đủ 4/4 pod Ready + 4 drive online"
client=minio-0; [ "$VICTIM" = minio-0 ] && client=minio-1
pvc="$(kubectl get pod -n "$NS" "$VICTIM" -o jsonpath='{.spec.volumes[?(@.persistentVolumeClaim)].persistentVolumeClaim.claimName}' | awk '{print $1}')"
[ -n "$pvc" ] || die "precheck: không tìm thấy PVC của $VICTIM"
pvc_uid="$(kubectl get pvc -n "$NS" "$pvc" -o jsonpath='{.metadata.uid}')"

step "ghi $N object 256 KB ngẫu nhiên vào $P (từ $client)"
mcsh "$client" "set -e; rm -rf /tmp/heal; mkdir -p /tmp/heal; cd /tmp/heal
    for i in \$(seq 1 $N); do head -c 262144 /dev/urandom > f\$i; done
    md5sum f* | sort -k2 > /tmp/heal.md5
    mc cp --quiet --recursive /tmp/heal/ d/$P/ >/dev/null" || die "precheck: không ghi được object diễn tập"

# Danh sách object trước sự cố: lake/ (Delta chỉ thêm file/phiên bản mới, không xóa file khi không
# VACUUM) + prefix diễn tập — sau heal phải còn đủ. checkpoints/ và warehouse/ tự dọn file cũ → bỏ qua.
snapshot() { { mcx "$client" find d/lakehouse/lake 2>/dev/null || true; mcx "$client" find "d/$P" 2>/dev/null || true; } | sort; }
snapshot >"$TMP_DIR/before.txt"
n_before="$(wc -l <"$TMP_DIR/before.txt" | tr -d ' ')"
info "$n_before object trong lake/ + prefix diễn tập"

checksum_ok() {
    mcsh "$client" "for i in \$(seq 1 $N); do echo \"\$(mc cat d/$P/f\$i | md5sum | cut -d' ' -f1)  f\$i\"; done | sort -k2 | diff -q - /tmp/heal.md5 >/dev/null"
}
pvc_replaced() { [ "$(kubectl get pvc -n "$NS" "$pvc" -o jsonpath='{.metadata.uid}' 2>/dev/null)" != "$pvc_uid" ]; }
healed_full() { # drive mới có đủ xl.meta (metadata + shard) của mọi object diễn tập?
    [ "$(kx "$VICTIM" -c minio -- find "$MINIO_DATA_DIR/lakehouse/_drill/heal-$RUN" -name xl.meta 2>/dev/null | wc -l | tr -d ' ')" = "$N" ]
}
heal_idle() { ! minio_healing; }

mark_t0
kubectl delete pvc -n "$NS" "$pvc" --wait=false >/dev/null
kill_pod "$VICTIM"
if checksum_ok; then note "đọc $N object khi mất drive $VICTIM: checksum KHỚP"; readable=1; else note "đọc LỖI khi mất drive $VICTIM"; readable=0; fi
wait_until 180 "PVC cũ $pvc bị xóa hẳn" pvc_replaced
# Pod tạo lại lúc PVC cũ còn Terminating sẽ kẹt Pending → xóa lần nữa để StatefulSet tạo PVC mới rồi pod
kill_pod "$VICTIM" || true
wait_until 300 "$VICTIM Ready với PVC mới (drive trống)" pod_ready "$VICTIM"
wait_until 300 "4 drive online" minio_healthy

step "mc admin heal -r lakehouse"
mcx "$client" admin heal -r l/lakehouse 2>&1 | tail -3 | while read -r line; do info "$line"; done || true
if wait_until 600 "drive mới có đủ $N xl.meta của object diễn tập" healed_full; then healed=1; else healed=0; fi
wait_until 600 "không còn drive đang healing" heal_idle || true
rto="$(elapsed)"

checksum_ok && sum_ok=1 || sum_ok=0
snapshot >"$TMP_DIR/after.txt"
missing="$(comm -23 "$TMP_DIR/before.txt" "$TMP_DIR/after.txt" | wc -l | tr -d ' ')"
# Đọc toàn bộ object gold (nhỏ) để chắc mọi object đọc được sau khi heal
if mcsh "$client" "mc find d/lakehouse/lake/gold 2>/dev/null | xargs -r -n 50 mc cat >/dev/null"; then gold_ok=1; else gold_ok=0; fi
note "sau heal: checksum khớp=$sum_ok · object trước=$n_before, mất=$missing · đọc hết lake/gold=$gold_ok"
mcx "$client" rm -r --force --versions "d/$P" >/dev/null 2>&1 || true
[ "$readable$healed$sum_ok$missing$gold_ok" = 11101 ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
