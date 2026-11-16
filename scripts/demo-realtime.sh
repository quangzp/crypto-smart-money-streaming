#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/lib/common.sh"

INTERVAL="${INTERVAL:-10}"

metrics() {
    local pod="$1" port="$2" pattern="$3"
    kubectl -n "$NS" exec "$pod" -- python3 -c "
import re, urllib.request
for l in urllib.request.urlopen('http://localhost:$port/metrics', timeout=5).read().decode().splitlines():
    if re.match(r'$pattern', l): print(l)
" 2>/dev/null || true
}

value() { awk -v k="$1" 'index($0, k) == 1 { printf "%.0f", $NF; found = 1 } END { if (!found) printf "-" }'; }

kafka_end() {
    kubectl -n "$NS" exec kafka-controller-0 -c kafka -- bash -c \
        "unset JMX_PORT; /opt/bitnami/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1 2>/dev/null" |
        awk -F: '{ s += $3 } END { printf "%d", s }'
}

api_as_of() {
    kubectl -n "$NS" exec deploy/metrics-api -- python3 -c "
import json, urllib.request, datetime
d = json.load(urllib.request.urlopen('http://localhost:8080/api/v1/assets/eth/summary', timeout=5))
print(datetime.datetime.fromtimestamp(d['as_of'], datetime.timezone.utc).strftime('%Y-%m-%d %H:%M UTC'))
" 2>/dev/null || printf -- '-'
}

rpc_pod="$(kubectl -n "$NS" get pod -l app.kubernetes.io/name=rpc-ingester -o jsonpath='{.items[0].metadata.name}')"
driver="smart-money-stream-driver"

while true; do
    rpc="$(metrics "$rpc_pod" 9109 'rpc_(last_block|records_total)')"
    stream="$(metrics "$driver" 9110 '(stream_(input_rows_total|kafka_lag_offsets|last_activity)|pipeline_(new_transactions|alerts)_total)')"
    now="$(date +%s)"
    silver_age="$(printf '%s\n' "$stream" | awk -v n="$now" -F' ' '/stream_last_activity_timestamp_seconds\{query="silver_gold"\}/ { printf "%ds", n - $NF }')"

    printf '\033[H\033[2J'
    printf '\033[1;36mLuồng real-time — %s (làm mới mỗi %ss, Ctrl-C để thoát)\033[0m\n\n' "$(date '+%H:%M:%S')" "$INTERVAL"
    printf '1. Infura → rpc-ingester\n'
    printf '     block gần nhất        %s\n' "$(printf '%s\n' "$rpc" | value 'rpc_last_block')"
    printf '     giao dịch đã đẩy      %s\n' "$(printf '%s\n' "$rpc" | value 'rpc_records_total{result="valid"}')"
    printf '2. Kafka\n'
    printf '     transfers.v1 offset   %s\n' "$(kafka_end transfers.v1)"
    printf '     market.v1 offset      %s\n' "$(kafka_end market.v1)"
    printf '3. Spark → bronze (Delta)\n'
    printf '     dòng đã đọc           %s\n' "$(printf '%s\n' "$stream" | value 'stream_input_rows_total{query="bronze"}')"
    printf '     lag Kafka             %s\n' "$(printf '%s\n' "$stream" | value 'stream_kafka_lag_offsets{query="bronze"}')"
    printf '4. Spark → silver → gold (MERGE)\n'
    printf '     giao dịch mới silver  %s\n' "$(printf '%s\n' "$stream" | value 'pipeline_new_transactions_total')"
    printf '     cảnh báo đã ghi       %s\n' "$(printf '%s\n' "$stream" | value 'pipeline_alerts_total')"
    printf '     hoạt động cuối        %s trước\n' "${silver_age:--}"
    printf '5. Cassandra → Metrics API\n'
    printf '     dữ liệu mới nhất      %s\n' "$(api_as_of)"
    printf '\nDashboard: kubectl -n %s port-forward svc/metrics-api 8080:80 → http://localhost:8080\n' "$NS"
    sleep "$INTERVAL"
done
