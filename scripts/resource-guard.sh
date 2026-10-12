#!/usr/bin/env bash
# Watchdog bảo vệ máy host khi chạy cụm staging trên laptop.
# Bài học 06/10/2026: Docker 20 GB + app sẵn có → macOS swap 45 GB → ổ đĩa còn 179 MB, Docker lỗi I/O.
# Script kiểm tra mỗi INTERVAL giây; khi đĩa trống < MIN_FREE_GB thì DỪNG các node kind
# (giải phóng RAM → swap co lại) thay vì để máy hết đĩa.
#
#   ./scripts/resource-guard.sh &            # chạy nền trong lúc cluster-up / load test
#   MIN_FREE_GB=15 ./scripts/resource-guard.sh
set -uo pipefail

MIN_FREE_GB="${MIN_FREE_GB:-10}"
INTERVAL="${INTERVAL:-20}"
CLUSTER="${CLUSTER:-smart-money}"

free_gb() { df -k / | awk 'NR==2 {printf "%d", $4 / 1048576}'; }
swap_gb() { sysctl -n vm.swapusage 2>/dev/null | awk '{gsub("M","",$6); printf "%.1f", $6 / 1024}'; }

echo "[guard] theo dõi: dừng cụm '$CLUSTER' khi đĩa trống < ${MIN_FREE_GB} GB (mỗi ${INTERVAL}s)"
while true; do
    f="$(free_gb)"
    if [ "$f" -lt "$MIN_FREE_GB" ]; then
        echo "[guard] $(date +%T) ĐĨA CÒN ${f} GB (swap $(swap_gb) GB) → dừng node kind"
        docker stop $(docker ps --format '{{.Names}}' | grep "^${CLUSTER}-") >/dev/null 2>&1
        echo "[guard] đã dừng. Khởi động lại: docker start \$(docker ps -a --format '{{.Names}}' | grep ^${CLUSTER}-)"
        exit 2
    fi
    sleep "$INTERVAL"
done
