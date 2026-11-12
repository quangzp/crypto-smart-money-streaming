#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DB="${DB:-$( [ -f "$ROOT/simulator/real.db" ] && echo "$ROOT/simulator/real.db" || echo "$ROOT/real.db" )}"
WORK="${WORK:-$HOME/.cache/smart-money}"
PY="${PYTHON:-python3}"
if [ -z "${JAVA_HOME:-}" ]; then
    if [ -x /usr/libexec/java_home ]; then JAVA_HOME="$(/usr/libexec/java_home -v 17)"
    elif command -v java >/dev/null; then JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"
    else JAVA_HOME=/opt/homebrew/opt/openjdk@17; fi
fi
export JAVA_HOME
export PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY"
export PYSPARK_SUBMIT_ARGS="--master local[${CORES:-4}] --driver-memory ${DRIVER_MEMORY:-6g} \
  --packages io.delta:delta-spark_2.12:3.3.2,io.graphframes:graphframes-spark3_2.12:0.9.3 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.warehouse.dir=$WORK/warehouse --conf spark.sql.session.timeZone=UTC \
  --conf spark.ui.showConsoleProgress=false pyspark-shell"
export SOURCE=files INPUT_DIR="$WORK/in" SINK=none LAKE_ROOT="$WORK/lake" CHECKPOINT_ROOT="$WORK/checkpoints"
export AVAILABLE_NOW=1 SHUFFLE_PARTITIONS="${CORES:-4}"
DB_ARGS=()
for d in $DB; do
    case "$d" in /*) ;; *) d="$PWD/$d" ;; esac
    [ -f "$d" ] || { echo "không có $d — crawl trước: python -m simulator.backfill.cli …"; exit 1; }
    DB_ARGS+=(--db "$d")
done
cd "$ROOT/platform/src"

step() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }

"$JAVA_HOME/bin/java" -version >/dev/null 2>&1 || { echo "thiếu Java 17 (JAVA_HOME=$JAVA_HOME)"; exit 1; }

if [ "${FROM:-replay}" = replay ]; then
    step "1/4 replay $DB → $INPUT_DIR (quality gate + giá Binance)"
    "$PY" -m smplatform.ingestion.replay "${DB_ARGS[@]}" --out "$INPUT_DIR"
    rm -rf "$LAKE_ROOT" "$CHECKPOINT_ROOT" "$WORK/warehouse"

    step "2/4 pipeline Delta — bronze → silver → gold (Structured Streaming, availableNow)"
    "$PY" -m smplatform.processing.streaming.pipeline
else
    # FROM=lake: giữ bronze, tính lại silver/gold bằng chính pipeline streaming (REBUILD).
    rm -rf "$WORK/warehouse" "$CHECKPOINT_ROOT/graphframes"
    step "2/4 pipeline Delta — tính lại silver/gold từ bronze (REBUILD)"
    REBUILD=1 "$PY" -m smplatform.processing.streaming.pipeline
fi
step "3/4 batch — ví nạp sàn, hồ sơ ví, HHI, pivot, bucketing"
"$PY" -m smplatform.processing.batch.wallets
step "4/4 analytics — tương quan, KMeans, PageRank, motif dump nhiều bước"
"$PY" -m smplatform.processing.batch.analytics

du -sh "$LAKE_ROOT"/* 2>/dev/null | sed 's/^/    /'
if [ "${SERVE:-1}" = 1 ]; then
    step "API + dashboard: http://localhost:${PORT:-8080}"
    exec "$PY" -m smplatform.serving --lake "$LAKE_ROOT" --port "${PORT:-8080}"
fi
