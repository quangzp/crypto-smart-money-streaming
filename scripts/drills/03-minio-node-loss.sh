#!/usr/bin/env bash
# MinIO (distributed 4 pod × 1 drive, EC:2): giết 1 pod trong lúc client ghi object mỗi giây.
# Kỳ vọng: còn 3/4 drive ≥ write quorum (3) → đọc + ghi tiếp tục (vài lần lỗi/chậm nếu request đang đi
# vào đúng pod bị giết; mc tự retry); pod quay lại tự heal phần object ghi trong lúc vắng mặt;
# MỌI object đã ghi thành công đều đọc lại đúng nội dung.
# RTO = tới khi 4/4 pod Ready và `mc admin info` báo 4 drive online.
source "$(dirname "$0")/lib.sh"
drill_start "mất 1/4 pod MinIO giữa lúc ghi object mỗi giây"
minio_init

minio_healthy || die "precheck: MinIO chưa đủ 4/4 pod Ready + 4 drive online"
v=$(( RANDOM % 4 ))
victim="minio-$v"
client="minio-$(( (v + 1) % 4 ))"
P="lakehouse/_drill/node-loss-$(now)"
info "giết $victim · client ghi qua Service minio:9000 từ pod $client → $P"

# Writer: 90 lần × (ghi 1 object, nghỉ 1s); ghi lại số thứ tự các lần được ack
mcsh "$client" "ok=0; fail=0; : > /tmp/drill-ok.txt
    for i in \$(seq 1 90); do
      if echo drill-\$i | timeout 15 mc pipe d/$P/f\$i >/dev/null 2>&1; then ok=\$((ok+1)); echo \$i >> /tmp/drill-ok.txt; else fail=\$((fail+1)); fi
      sleep 1
    done; echo \"\$ok \$fail\" > /tmp/drill-wr.txt" &
WRITER=$!
sleep 10
mark_t0
kill_pod "$victim"
sleep 3
if mcx "$client" cat "d/$P/f1" 2>/dev/null | grep -qx drill-1; then
    note "đọc object cũ OK khi mất $victim"; read_ok=1
else
    note "đọc object cũ LỖI khi mất $victim"; read_ok=0
fi
wait_until 300 "$victim Ready lại" pod_ready "$victim"
wait_until 300 "4/4 pod Ready, 4 drive online" minio_healthy
rto="$(elapsed)"
wait "$WRITER" || true

read -r ok fail < <(kx "$client" -c minio -- cat /tmp/drill-wr.txt)
bad="$(mcsh "$client" "bad=0; for i in \$(cat /tmp/drill-ok.txt); do mc cat d/$P/f\$i 2>/dev/null | grep -qx drill-\$i || bad=\$((bad+1)); done; echo \$bad")"
note "ghi thành công $ok, lỗi $fail (cửa sổ mất pod) · object đã ack đọc lại sai/thiếu = $bad"
mcx "$client" rm -r --force --versions "d/$P" >/dev/null 2>&1 || true
[ "$read_ok" = 1 ] && [ "${ok:-0}" -gt 0 ] && [ "$bad" = 0 ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
