#!/usr/bin/env bash
# Chạy toàn bộ drill theo thứ tự (mỗi drill tự chờ hệ thống hồi phục trước khi kết thúc).
#   ./scripts/drills/run-all.sh                 # tất cả
#   ./scripts/drills/run-all.sh 03 05 09        # chỉ các drill chọn
#   ENV_NAME=prod ./scripts/drills/run-all.sh   # trên GKE (drill 08 dừng VM thật; 04 phá PVC → SKIP)
# Kết quả: Doc/drills/results.md
set -uo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
sel=("$@")
pass=0; fail=0
for f in "$DIR"/[0-9][0-9]-*.sh; do
    id="$(basename "$f" | cut -c1-2)"
    if [ "${#sel[@]}" -gt 0 ] && [[ ! " ${sel[*]} " =~ " $id " ]]; then continue; fi
    if bash "$f"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi
    sleep 15 # cho metric/ISR ổn định giữa 2 drill
done
printf '\nDrill: %d PASS · %d FAIL — chi tiết: Doc/drills/results.md\n' "$pass" "$fail"
[ "$fail" = 0 ]
