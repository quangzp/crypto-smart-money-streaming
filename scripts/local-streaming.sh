#!/usr/bin/env bash
# Pipeline streaming thật trên máy local (khác local-pipeline.sh chỉ chạy batch từ file):
#   real.db → simulator (Data API, 100x) → poller + market-poller → Kafka
#     → Spark Structured Streaming (15s/lô, chạy mãi) → Cassandra + Delta → dashboard
#     → Alert relay (Spark CDF) → alerts.v1 → Discord Notifier (bot webhook/REST API)
#
# Dùng:  scripts/local-streaming.sh up | down | status | logs <tên> | reset
#   tên: simulator poller market-poller stream dashboard relay notifier discord
# Biến:  DB=real.db  SPEED=100 (block/giây)  START_AT=min|max|<block>|-N  PORT=8088
#        CORES=4  DRIVER_MEMORY=2g  TRIGGER="15 seconds"  MARKET_DAYS=120
#        DISCORD_ENABLED=true  NOTIFICATION_DRY_RUN=false  DISCORD_BOT_TOKEN=...  DISCORD_CHANNEL_ID=...
# Telegram: TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID trong .env → notifier tự chạy
# Discord: điền các biến trên vào .env ở gốc repo (dạng KEY=value); biến export trong shell được ưu tiên.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

# Không đặt trong hàm: `declare -x` từ `export -p` sẽ thành biến local và mất giá trị của shell.
if [ -f "$ROOT/.env" ]; then
    if grep -q '^[[:space:]]*\$env:' "$ROOT/.env"; then
        echo "$ROOT/.env đang dùng cú pháp PowerShell (\$env:KEY=...) — đổi sang KEY=value" >&2
        exit 1
    fi
    shell_exports="$(export -p)"
    set -a
    source <(sed 's/\r$//' "$ROOT/.env")
    set +a
    eval "$shell_exports"
    unset shell_exports
fi

WORK="${WORK:-$HOME/.cache/smart-money/streaming}"
PY="${PYTHON:-$ROOT/.venv/bin/python}"
[ -x "$PY" ] || PY=python3
DB="${DB:-$ROOT/real.db}"
case "$DB" in /*) ;; *) DB="$PWD/$DB" ;; esac
PORT="${PORT:-8088}"
CORES="${CORES:-4}"
COMPOSE=(docker compose -f "$ROOT/docker-compose.dev.yml" --profile streaming)
LOGS="$WORK/logs" PIDS="$WORK/pids"
SERVICES=(simulator poller market-poller stream dashboard relay notifier discord)

step() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
warn() { printf '\033[1;33m%s\033[0m\n' "$*"; }

java_home() {
    if [ -n "${JAVA_HOME:-}" ]; then echo "$JAVA_HOME"; return; fi
    if [ -x /usr/libexec/java_home ]; then /usr/libexec/java_home -v 17; return; fi
    local java
    java="$(command -v java)" || { echo "thiếu Java 17+ (đặt JAVA_HOME)" >&2; exit 1; }
    dirname "$(dirname "$(readlink -f "$java")")"
}

alive() { [ -f "$PIDS/$1.pid" ] && kill -0 "$(cat "$PIDS/$1.pid")" 2>/dev/null; }

# setsid → mỗi dịch vụ là một process group; down giết cả JVM con của pyspark.
launch() {
    local name=$1; shift
    if alive "$name"; then echo "    $name đang chạy (pid $(cat "$PIDS/$name.pid"))"; return; fi
    setsid "$@" >"$LOGS/$name.log" 2>&1 < /dev/null &
    echo $! >"$PIDS/$name.pid"
    echo "    $name pid $! → $LOGS/$name.log"
}

wait_http() {
    local url=$1 name=$2 tries=${3:-60}
    for _ in $(seq "$tries"); do
        "$PY" -c "import httpx,sys; sys.exit(httpx.get('$url', timeout=2).status_code >= 400)" \
            2>/dev/null && return 0
        alive "$name" || { warn "$name đã thoát — xem $LOGS/$name.log"; tail -20 "$LOGS/$name.log"; return 1; }
        sleep 2
    done
    warn "$name chưa phản hồi $url — xem $LOGS/$name.log"; return 1
}

check_deps() {
    "$PY" -c "import confluent_kafka, cassandra.cluster, redis, pyspark, uvicorn, fastapi, httpx" 2>/dev/null || {
        echo "thiếu thư viện Python cho $PY — cài:"
        echo "  uv pip install --python $PY -e '$ROOT/platform[ingest,serve,spark,notify]' -e '$ROOT/simulator'"
        exit 1
    }
    [ -f "$DB" ] || { echo "không có $DB — crawl trước: python -m simulator.backfill.cli …"; exit 1; }
}

spark_submit_args() {
    local sv
    sv="$("$PY" -c 'import pyspark; print(pyspark.__version__)')"
    echo "--master local[$CORES] --driver-memory ${DRIVER_MEMORY:-2g} \
  --packages io.delta:delta-spark_2.12:3.3.2,org.apache.spark:spark-sql-kafka-0-10_2.12:$sv,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider \
  --conf spark.cassandra.connection.host=localhost --conf spark.cassandra.connection.localDC=dc1 \
  --conf spark.sql.warehouse.dir=$WORK/warehouse --conf spark.sql.session.timeZone=UTC \
  --conf spark.ui.showConsoleProgress=false pyspark-shell"
}

up() {
    check_deps
    mkdir -p "$LOGS" "$PIDS"
    local jh
    jh="$(java_home)"

    step "1/8 Kafka + Cassandra + Redis (docker compose, profile streaming)"
    "${COMPOSE[@]}" up -d --wait kafka cassandra redis
    "${COMPOSE[@]}" run --rm -T kafka-init | tail -1
    "${COMPOSE[@]}" run --rm -T cassandra-init | tail -1

    step "2/8 simulator: $(basename "$DB") ở ${SPEED:-100} block/giây → :8000 (control :8001)"
    launch simulator env PYTHONPATH="$ROOT/simulator/src" SIM_DB_PATH="$DB" \
        SIM_SPEED="${SPEED:-100}" SIM_START_AT="${START_AT:-min}" \
        SIM_SEED_FILE="$ROOT/config/seed_addresses.yaml" "$PY" -m simulator.server
    wait_http http://localhost:8000/v1/head simulator || exit 1

    local common=(env PYTHONPATH="$ROOT/platform/src" KAFKA_BOOTSTRAP=localhost:9092)
    step "3/8 poller → transfers.v1 / transfers.v1.dlq (cursor trong Redis :6380)"
    launch poller "${common[@]}" DATA_API_URL=http://localhost:8000 REDIS_URL=redis://localhost:6380/0 \
        POLL_INTERVAL_S="${POLL_INTERVAL_S:-5}" METRICS_PORT=9108 "$PY" -m smplatform.ingestion.poller

    step "4/8 market-poller → market.v1 (Binance, backfill ${MARKET_DAYS:-120} ngày)"
    launch market-poller "${common[@]}" BACKFILL_DAYS="${MARKET_DAYS:-120}" \
        "$PY" -m smplatform.ingestion.market_poller

    step "5/8 Spark Structured Streaming (trigger ${TRIGGER:-15 seconds}) → Cassandra + Delta"
    launch stream "${common[@]}" JAVA_HOME="$jh" PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
        PYSPARK_SUBMIT_ARGS="$(spark_submit_args)" SINK=cassandra \
        LAKE_ROOT="$WORK/lake" CHECKPOINT_ROOT="$WORK/checkpoints" SHUFFLE_PARTITIONS="$CORES" \
        TRIGGER="${TRIGGER:-15 seconds}" "$PY" -m smplatform.processing.streaming.pipeline

    step "6/8 API + dashboard (đọc Cassandra): http://localhost:$PORT"
    launch dashboard env PYTHONPATH="$ROOT/platform/src" CASSANDRA_HOSTS=localhost CASSANDRA_USER= \
        "$PY" -m smplatform.serving --port "$PORT"
    wait_http "http://localhost:$PORT/api/v1/health" dashboard 30 || true

    if [ -n "${TELEGRAM_BOT_TOKEN:-}" ] && [ -n "${TELEGRAM_CHAT_ID:-}" ]; then
        step "+ telegram-notifier: alerts.v1 → Telegram (mức ≥ ${TELEGRAM_MIN_SEVERITY:-HIGH})"
        launch notifier "${common[@]}" REDIS_URL=redis://localhost:6380/1 \
            "$PY" -m smplatform.notification.telegram
    else
        warn "bỏ qua telegram-notifier: chưa có TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID trong $ROOT/.env"
    fi

    step "7/8 Spark Alert Relay (Delta CDF → Kafka alerts.v1)"
    launch relay "${common[@]}" JAVA_HOME="$jh" PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
        PYSPARK_SUBMIT_ARGS="$(spark_submit_args)" \
        LAKE_ROOT="$WORK/lake" CHECKPOINT_ROOT="$WORK/checkpoints" \
        SOURCE_MODE=replay DATASET_ID="${NOTIFICATION_DATASET_ID:-local-replay}" \
        BOOTSTRAP_FROM_START="${BOOTSTRAP_FROM_START:-1}" \
        "$PY" -m smplatform.processing.streaming.alert_relay

    local delivery_mode=dry-run
    case "${NOTIFICATION_DRY_RUN:-true}" in false|0|no) delivery_mode=send ;; esac
    step "8/8 Discord Notifier (alerts.v1 → Discord / DLQ, chế độ $delivery_mode)"
    [ "$delivery_mode" = send ] || warn "chỉ mô phỏng, chưa gửi Discord: đặt NOTIFICATION_DRY_RUN=false trong $ROOT/.env"
    launch discord "${common[@]}" \
        NOTIFICATION_MODE=replay NOTIFICATION_DATASET_ID="${NOTIFICATION_DATASET_ID:-local-replay}" \
        KAFKA_ALERT_CONSUMER_GROUP="local-replay-$delivery_mode" \
        NOTIFICATION_LEDGER_PATH="$WORK/notifier-replay-$delivery_mode.sqlite3" \
        "$PY" -m smplatform.notifications run

    echo
    echo "Xem tiến độ: $0 status   ·   log Spark: $0 logs stream   ·   dừng: $0 down"
}

down() {
    step "dừng tiến trình"
    for name in "${SERVICES[@]}"; do
        if alive "$name"; then
            kill -TERM -- "-$(cat "$PIDS/$name.pid")" 2>/dev/null || true
            echo "    $name đã dừng"
        fi
        rm -f "$PIDS/$name.pid"
    done
    step "dừng container (giữ volume: dữ liệu Kafka/Cassandra/Redis còn nguyên)"
    "${COMPOSE[@]}" stop
}

reset() {
    down
    step "xoá volume + checkpoint + lake → lần up sau phát lại từ đầu"
    "${COMPOSE[@]}" down -v
    rm -rf "$WORK"
}

topic_offsets() {
    docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
        --topic "$1" 2>/dev/null | awk -F: '{s+=$3} END {print s+0}'
}

status() {
    step "tiến trình"
    for name in "${SERVICES[@]}"; do
        if alive "$name"; then printf '    %-14s chạy (pid %s)\n' "$name" "$(cat "$PIDS/$name.pid")"
        else printf '    %-14s \033[31mdừng\033[0m\n' "$name"; fi
    done
    step "simulator"
    "$PY" -c "import httpx; s=httpx.get('http://localhost:8001/control/status',timeout=2).json(); \
print(f\"    head {s['head_block']:,} / {s['max_block']:,}  ({100*(s['head_block']-s['min_block'])/max(1,s['max_block']-s['min_block']):.1f}%)  speed {s['speed']:g}x\")" \
        2>/dev/null || echo "    không truy cập được"
    step "Kafka — tổng bản ghi trên topic"
    for t in transfers.v1 transfers.v1.dlq market.v1 alerts.v1 alerts.discord.dlq.v1; do
        printf '    %-24s %s\n' "$t" "$(topic_offsets "$t")"
    done
    step "Spark — lô gần nhất từng query (lag = offset Kafka chưa đọc)"
    if [ -f "$LOGS/stream.log" ]; then
        grep -o 'query=.*' "$LOGS/stream.log" | awk '{q[$1]=$0} END {for (k in q) print "    " q[k]}' | sort
    fi
    step "Cassandra — số dòng"
    for t in alerts metric_points wallet_transfers entity_dump_totals; do
        printf '    %-18s %s\n' "$t" "$(docker exec cassandra cqlsh -e "SELECT count(*) FROM smart_money.$t" 2>/dev/null \
            | awk 'NR==4 {print $1}')"
    done
    if [ -f "$WORK/notifier_ledger.sqlite3" ]; then
        step "Notifier Ledger — số bản ghi theo trạng thái"
        "$PY" -c "import sqlite3; conn=sqlite3.connect('$WORK/notifier_ledger.sqlite3'); \
print('\n'.join(f'    {r[0]:-14s} {r[1]}' for r in conn.execute('SELECT status, count(*) FROM delivery_ledger GROUP BY status')))" 2>/dev/null || true
    fi
}

case "${1:-}" in
    up) up ;;
    telegram-test)
        PYTHONPATH="$ROOT/platform/src" "$PY" -m smplatform.notification.telegram --test ;;
    down) down ;;
    reset) reset ;;
    status) status ;;
    logs) tail -n "${LINES:-50}" -f "$LOGS/${2:?tên dịch vụ: ${SERVICES[*]}}.log" ;;
    *) sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
