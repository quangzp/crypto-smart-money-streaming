#!/usr/bin/env bash
source "$(dirname "$0")/lib/common.sh"
source "$ROOT/scripts/lib/secrets.sh"

FAILS=0
pass() { printf '  \033[32mPASS\033[0m %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; FAILS=$((FAILS + 1)); }
kx() { kubectl exec -n "$NS" "$@" 2>/dev/null; }

step "Kafka — 3 broker, RF=3, ISR đủ, produce/consume"
desc="$(kx kafka-controller-0 -c kafka -- env -u JMX_PORT kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic transfers.v1)"
parts="$(echo "$desc" | grep -c 'Partition:')"
full_isr="$(echo "$desc" | grep 'Partition:' | awk -F'Isr: ' '{print $2}' | awk -F, 'NF==3' | wc -l | tr -d ' ')"
[ "$parts" = 12 ] && [ "$full_isr" = 12 ] && pass "transfers.v1: 12 partition, ISR=3 cho cả 12" || fail "transfers.v1 partitions=$parts full_isr=$full_isr"
msg="smoke-$(date +%s)"
kx kafka-controller-1 -c kafka -- env -u JMX_PORT bash -c "echo $msg | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic infra.smoke.v1 --producer-property acks=all" \
    && kx kafka-controller-2 -c kafka -- env -u JMX_PORT kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic infra.smoke.v1 --from-beginning --timeout-ms 20000 | grep -q "$msg" \
    && pass "produce (broker 1, acks=all) → consume (broker 2)" || fail "Kafka produce/consume"

step "MinIO — lakehouse distributed 4 node (EC:2), versioning, quyền tối thiểu"
ready="$(kubectl get statefulset minio -n "$NS" -o jsonpath='{.status.readyReplicas}')"
[ "$ready" = 4 ] && pass "minio 4/4 pod Ready" || fail "minio ready=$ready"
ru="$(secret_value "$NS" minio-credentials root-user)"; rp="$(secret_value "$NS" minio-credentials root-password)"
lk="$(secret_value "$NS" lakehouse-s3 access-key)"; ls_="$(secret_value "$NS" lakehouse-s3 secret-key)"
MC="kx minio-0 -c minio -- env MC_CONFIG_DIR=/tmp/.mc"
$MC mc alias set root http://minio:9000 "$ru" "$rp" >/dev/null && $MC mc alias set lh http://minio:9000 "$lk" "$ls_" >/dev/null
drives="$($MC mc admin info root --json | grep -o '"state":"ok"' | wc -l | tr -d ' ')"
[ "${drives:-0}" -ge 4 ] && pass "$drives drive online" || fail "drive online=$drives"
$MC mc version info root/lakehouse | grep -q enabled && pass "bucket lakehouse: versioning bật" || fail "lakehouse versioning"
key="smoke/$(date +%s).bin"
$MC bash -c "head -c 1048576 /dev/urandom > /tmp/s && mc cp -q /tmp/s lh/lakehouse/$key >/dev/null && mc cat lh/lakehouse/$key | cmp -s - /tmp/s" \
    && pass "user lakehouse ghi + đọc lại 1 MiB khớp (s3://lakehouse/$key)" || fail "ghi/đọc lakehouse"
$MC bash -c "echo x | mc pipe lh/cassandra-backup/smoke.txt" >/dev/null 2>&1 \
    && fail "user lakehouse ghi được cassandra-backup (policy quá rộng)" || pass "user lakehouse bị từ chối ngoài bucket lakehouse"
$MC mc rm -q --versions --force "root/lakehouse/$key" >/dev/null 2>&1 || true

step "Cassandra — 3 node UN, keyspace RF=3"
st="$(kx cassandra-0 -c cassandra -- nodetool status)"
un="$(echo "$st" | grep -c '^UN')"
[ "$un" = 3 ] && pass "3 node Up/Normal" || fail "UN=$un"
cpw="$(secret_value "$NS" cassandra-credentials cassandra-password)"
ks="$(kx cassandra-0 -c cassandra -- cqlsh -u cassandra -p "$cpw" -e "DESCRIBE KEYSPACE smart_money" | head -3)"
echo "$ks" | grep -q "'dc1': '3'" && pass "smart_money: NetworkTopologyStrategy dc1=3" || fail "keyspace: $ks"

step "Redis — Sentinel"
rpw="$(secret_value "$NS" redis-credentials redis-password)"
master="$(kx redis-node-0 -c sentinel -- redis-cli -p 26379 -a "$rpw" --no-auth-warning sentinel get-master-addr-by-name mymaster | head -1)"
[ -n "$master" ] && pass "master hiện tại: $master" || fail "sentinel không trả master"
nrep="$(kx redis-node-0 -c sentinel -- redis-cli -p 26379 -a "$rpw" --no-auth-warning sentinel replicas mymaster | grep -c '^name$')"
[ "$nrep" = 2 ] && pass "2 replica được Sentinel theo dõi" || fail "replicas=$nrep"

step "Postgres metadata + Hive Metastore"
ready="$(kubectl get deploy hive-metastore -n "$NS" -o jsonpath='{.status.readyReplicas}')"
[ "$ready" = 2 ] && pass "hive-metastore 2/2 Ready" || fail "hive-metastore ready=$ready"

step "Monitoring — target Prometheus"
# Hỏi qua API server: image Prometheus mới không có sh/wget
q() {
    local expr="$1"
    expr="${expr//\{/%7B}"; expr="${expr//\}/%7D}"; expr="${expr//\"/%22}"
    MSYS_NO_PATHCONV=1 kubectl get --raw "/api/v1/namespaces/$MON_NS/services/kube-prometheus-stack-prometheus:9090/proxy/api/v1/query?query=$expr" 2>/dev/null
}
up1="$(q 'count(up==1)' | sed -E 's/.*"value":\[[^,]+,"([0-9]+)".*/\1/')"
up0="$(q 'count(up==0)' | sed -E 's/.*"value":\[[^,]+,"([0-9]+)".*/\1/;s/.*"result":\[\].*/0/')"
[ "${up0:-0}" = 0 ] && pass "$up1 target UP, 0 DOWN" || fail "$up1 UP / $up0 DOWN"
for m in minio_cluster_drive_online kafka_consumergroup_lag cassandra_ redis_up; do
    n="$(q "count({__name__=~\"$m.*\"})" | sed -E 's/.*"value":\[[^,]+,"([0-9]+)".*/\1/;s/.*"result":\[\].*/0/')"
    [ "${n:-0}" -gt 0 ] 2>/dev/null && pass "metric $m* có dữ liệu ($n series)" || warn "metric $m* chưa có (có thể chưa có consumer group)"
done

step "Ứng dụng ETH dashboard — simulator → poller → Kafka → stream → Cassandra → API"
api_health="$(kx deploy/metrics-api -c api -- python -c 'import urllib.request;print(urllib.request.urlopen("http://localhost:8080/api/v1/health").read().decode())')"
echo "$api_health" | grep -q '"status":"ok"' && pass "metrics-api health: $api_health" || fail "metrics-api health"
ready="$(kubectl get deploy metrics-api -n "$NS" -o jsonpath='{.status.readyReplicas}')"
[ "${ready:-0}" -ge 3 ] && pass "metrics-api $ready replica Ready (sau Service, HPA 3–6)" || fail "metrics-api ready=$ready"
state="$(kubectl get sparkapplication smart-money-stream -n "$NS" -o jsonpath='{.status.applicationState.state}')"
[ "$state" = RUNNING ] && pass "SparkApplication smart-money-stream RUNNING" || fail "stream state=${state:-?}"
rows="$(kx cassandra-0 -c cassandra -- cqlsh --request-timeout=60 -u cassandra -p "$cpw" -e "SELECT count(*) FROM smart_money.metric_points;" | awk 'NR==4 {print $1}' || true)"
[ "${rows:-0}" -gt 0 ] && pass "Cassandra metric_points: $rows điểm" || warn "metric_points chưa có dữ liệu (stream mới chạy?)"
produced="$(kx kafka-controller-0 -c kafka -- env -u JMX_PORT kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic transfers.v1 --time -1 | awk -F: '{s+=$3} END {print s+0}')"
[ "${produced:-0}" -gt 0 ] && pass "transfers.v1: $produced bản ghi từ poller" || fail "transfers.v1 trống — xem log poller"

if [ "${SKIP_SPARK:-0}" != 1 ]; then
    step "Spark — job tích hợp (Delta trên MinIO/S3A, Hive bucketing, Kafka, Cassandra, MLlib, GraphFrames)"
    run="$(date +%s)"
    kubectl create configmap spark-smoke -n "$NS" --from-file="$ROOT/infra/k8s/smoke/spark_smoke.py" \
        --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    sed -e "s|__SPARK_IMAGE__|$(img "$IMG_SPARK")|" -e "s|__RUN_ID__|$run|g" \
        "$ROOT/infra/k8s/smoke/spark-smoke.yaml" | kubectl apply -f - >/dev/null
    app="infra-smoke-$run"
    for _ in $(seq 1 90); do
        state="$(kubectl get sparkapplication "$app" -n "$NS" -o jsonpath='{.status.applicationState.state}' 2>/dev/null)"
        case "$state" in COMPLETED|FAILED|SUBMISSION_FAILED|FAILING) break ;; esac
        sleep 10
    done
    kubectl logs "$app-driver" -n "$NS" 2>/dev/null | grep '\[smoke\]' | sed 's/^/    /'
    [ "$state" = COMPLETED ] && pass "SparkApplication $app COMPLETED" || fail "SparkApplication $app: ${state:-timeout}"
fi

if [ "${SKIP_AIRFLOW:-0}" != 1 ]; then
    step "Airflow — DAG infra_smoke_spark_pi (KubernetesExecutor → SparkApplication)"
    SCH="deploy/airflow-scheduler"
    kx "$SCH" -c scheduler -- airflow dags unpause infra_smoke_spark_pi >/dev/null
    kx "$SCH" -c scheduler -- airflow dags trigger infra_smoke_spark_pi --logical-date "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >/dev/null
    for _ in $(seq 1 60); do
        st="$(kx "$SCH" -c scheduler -- airflow dags list-runs infra_smoke_spark_pi -o plain | awk '$1=="infra_smoke_spark_pi"{print $3; exit}')"
        case "$st" in success|failed) break ;; esac
        sleep 10
    done
    [ "$st" = success ] && pass "DAG run success" || fail "DAG run: ${st:-timeout}"
fi

step "Kết quả"
if [ "$FAILS" = 0 ]; then printf '  \033[32mTẤT CẢ ĐẠT\033[0m\n'; else printf '  \033[31m%s mục FAIL\033[0m\n' "$FAILS"; exit 1; fi
