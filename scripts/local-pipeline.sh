#!/usr/bin/env bash
# Chạy TOÀN BỘ pipeline big data trên laptop với dữ liệu Etherscan đã crawl (không cần K8s):
#   SQLite (crawl) → replay qua quality gate → Spark Structured Streaming (bronze, alert, cửa sổ)
#   → Spark batch (silver, restate chỉ số, ví) → analytics (MLlib, GraphFrames) → API đọc lớp gold
#
#   ./scripts/local-pipeline.sh                       # simulator/real.db → ~/.cache/smart-money
#   DB="simulator/real.db simulator/real_cex.db" ./scripts/local-pipeline.sh   # gộp nhiều DB crawl
#   DB=simulator/simulator.db WORK=/tmp/sm ./scripts/local-pipeline.sh
#   SERVE=0 ./scripts/local-pipeline.sh               # chỉ tính, không chạy API
#
# Yêu cầu: Java 17 (brew install openjdk@17), Python 3.12 với: pip install -e "platform[spark,serve,ingest]"
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DB="${DB:-$ROOT/simulator/real.db}"
WORK="${WORK:-$HOME/.cache/smart-money}"
PY="${PYTHON:-python3}"
export JAVA_HOME="${JAVA_HOME:-$(/usr/libexec/java_home -v 17 2>/dev/null || echo /opt/homebrew/opt/openjdk@17)}"
export PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY"
export PYSPARK_SUBMIT_ARGS="--master local[${CORES:-4}] --driver-memory ${DRIVER_MEMORY:-6g} \
  --packages io.delta:delta-spark_2.12:3.3.2,io.graphframes:graphframes-spark3_2.12:0.9.3 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.warehouse.dir=$WORK/warehouse --conf spark.sql.session.timeZone=UTC \
  --conf spark.ui.showConsoleProgress=false pyspark-shell"
export SOURCE=files INPUT_DIR="$WORK/in" SINK=none LAKE_ROOT="$WORK/lake" CHECKPOINT_ROOT="$WORK/checkpoints"
export AVAILABLE_NOW=1 SHUFFLE_PARTITIONS="${CORES:-4}"
cd "$ROOT/platform/src"

step() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
DB_ARGS=()
for d in $DB; do
    [ -f "$d" ] || { echo "không có $d — crawl trước: python -m simulator.backfill.cli …"; exit 1; }
    DB_ARGS+=(--db "$d")
done
"$JAVA_HOME/bin/java" -version >/dev/null 2>&1 || { echo "thiếu Java 17 (JAVA_HOME=$JAVA_HOME)"; exit 1; }

step "1/4 replay $DB → $INPUT_DIR (quality gate + giá Binance)"
"$PY" -m smplatform.ingest.replay "${DB_ARGS[@]}" --out "$INPUT_DIR"
rm -rf "$LAKE_ROOT" "$CHECKPOINT_ROOT" "$WORK/warehouse"  # tính lại từ đầu (batch layer = nguồn sự thật)

step "2/4 speed layer — Spark Structured Streaming (availableNow)"
"$PY" -m smplatform.stream.job
step "3/4 batch layer — restate chỉ số, hồ sơ ví"
"$PY" -m smplatform.batch.daily
step "4/4 analytics — tương quan, KMeans, PageRank, motif dump nhiều bước"
"$PY" -m smplatform.batch.analytics

du -sh "$LAKE_ROOT"/* 2>/dev/null | sed 's/^/    /'
if [ "${SERVE:-1}" = 1 ]; then
    step "API + dashboard: http://localhost:${PORT:-8080}"
    exec "$PY" -m smplatform.serve --lake "$LAKE_ROOT" --port "${PORT:-8080}"
fi
