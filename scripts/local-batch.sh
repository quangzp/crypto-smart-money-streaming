#!/usr/bin/env bash
# Một chu kỳ luồng Batching ở local — cùng thứ tự với DAG smart_money_batch (smbatch.pipeline.STEPS).
# Dừng ở bước lỗi đầu tiên; chạy tiếp bằng --from <bước>. Mọi bước idempotent nên chạy lại an toàn.
#
#   scripts/local-batch.sh                      # cả chu kỳ
#   scripts/local-batch.sh --from gold          # chạy tiếp từ gold
#   scripts/local-batch.sh --retries 2 --with-parity
#
# Cần stack nền đã chạy (docker-compose.dev.yml: minio/postgres, + cassandra cho finalize/verify).
# HOST=1: chạy bằng Python trên máy (venv có smbatch[spark]) thay vì container spark-job.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
if [ "${HOST:-0}" = 1 ]; then
    cd "$ROOT/batch"
    exec "${PYTHON:-python}" -m smbatch.pipeline run "$@"
fi
exec docker compose -f docker-compose.dev.yml -f batch/compose.batch.yml --profile jobs \
    run --rm spark-job -m smbatch.pipeline run "$@"
