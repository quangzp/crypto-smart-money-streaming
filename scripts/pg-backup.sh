#!/usr/bin/env bash
# Sao lưu / khôi phục Postgres của luồng Batching (GĐ5, Doc/DR.md §Postgres).
#
#   scripts/pg-backup.sh dump                       # → data/backups/pg/smart_money-<UTC>.dump
#   scripts/pg-backup.sh restore <file.dump>        # DROP + tạo lại các đối tượng có trong bản dump
#   KEEP=14 scripts/pg-backup.sh prune              # giữ 14 bản mới nhất
#
# Postgres giữ trạng thái KHÔNG dựng lại được từ lake: con trỏ ingest (ingest_streams/ingest_ranges),
# bronze_loads, quality/ledger (data_checks, reconcile_runs, gold_publish). Kho phục vụ (alerts,
# netflow…) dựng lại được bằng `python -m smbatch.gold.publish`. Chạy `dump` mỗi ngày (cron / DAG) ⇒
# RPO con trỏ ≤ 24h; con trỏ cũ chỉ làm ingest lại dải đã có (raw ghi đè cùng khoá — idempotent).
#
# Postgres chạy trong compose (container `postgres`); DB khác: đặt PG_CONTAINER / PG_USER / PG_DB.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CONTAINER="${PG_CONTAINER:-postgres}"
USER_="${PG_USER:-smart_money}"
DB="${PG_DB:-smart_money}"
DIR="${BACKUP_DIR:-$ROOT/data/backups/pg}"
mkdir -p "$DIR"

case "${1:-}" in
    dump)
        out="$DIR/${DB}-$(date -u +%Y%m%dT%H%M%SZ).dump"
        start=$(date +%s)
        docker exec "$CONTAINER" pg_dump -U "$USER_" -d "$DB" -Fc > "$out.part"
        mv "$out.part" "$out"   # file chỉ xuất hiện khi dump xong — không có bản dở dang
        echo "[pg-backup] $out ($(du -h "$out" | cut -f1), $(( $(date +%s) - start ))s)"
        ;;
    restore)
        file="${2:?cần đường dẫn file .dump}"
        start=$(date +%s)
        docker exec -i "$CONTAINER" pg_restore -U "$USER_" -d "$DB" --clean --if-exists \
            --no-owner < "$file"
        echo "[pg-backup] đã khôi phục $file ($(( $(date +%s) - start ))s)"
        echo "[pg-backup] tiếp: python -m smbatch.gold.publish && python -m smbatch.verify check"
        ;;
    prune)
        ls -1t "$DIR"/*.dump 2>/dev/null | tail -n +"$(( ${KEEP:-14} + 1 ))" | xargs -r rm -v
        ;;
    *)
        sed -n '2,12p' "$0"; exit 2
        ;;
esac
