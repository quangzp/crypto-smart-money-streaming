#!/usr/bin/env bash
# Kiểm tra hạ tầng sau cluster-up: mỗi thành phần HA + một job Spark tích hợp + DAG Airflow.
#   ./scripts/smoke-test.sh            # tất cả
#   SKIP_SPARK=1 SKIP_AIRFLOW=1 ./scripts/smoke-test.sh
# Thoát mã ≠ 0 nếu có mục FAIL.
source "$(dirname "$0")/lib/common.sh"
source "$ROOT/scripts/lib/secrets.sh"

FAILS=0
pass() { printf '  \033[32mPASS\033[0m %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; FAILS=$((FAILS + 1)); }
kx() { kubectl exec -n "$NS" "$@" 2>/dev/null; }

step "Kafka — 3 broker, RF=3, ISR đủ, produce/consume"
desc="$(kx kafka-controller-0 -c kafka -- kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic transfers.v1)"
parts="$(echo "$desc" | grep -c 'Partition:')"
full_isr="$(echo "$desc" | grep 'Partition:' | awk -F'Isr: ' '{print $2}' | awk -F, 'NF==3' | wc -l | tr -d ' ')"
[ "$parts" = 12 ] && [ "$full_isr" = 12 ] && pass "transfers.v1: 12 partition, ISR=3 cho cả 12" || fail "transfers.v1 partitions=$parts full_isr=$full_isr"
msg="smoke-$(date +%s)"
kx kafka-controller-1 -c kafka -- bash -c "echo $msg | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic infra.smoke.v1 --producer-property acks=all" \
    && kx kafka-controller-2 -c kafka -- kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic infra.smoke.v1 --from-beginning --timeout-ms 20000 | grep -q "$msg" \
    && pass "produce (broker 1, acks=all) → consume (broker 2)" || fail "Kafka produce/consume"

step "HDFS — NameNode HA, 3 DataNode, rack awareness"
NN="kx hdfs-namenode-0 -c namenode --"
states="$($NN hdfs haadmin -getAllServiceState)"
echo "$states" | sed 's/^/    /'
[ "$(echo "$states" | grep -c active)" = 1 ] && [ "$(echo "$states" | grep -c standby)" = 1 ] && pass "1 active + 1 standby" || fail "trạng thái HA"
live="$($NN hdfs dfsadmin -report -live | grep -c '^Name:')"
[ "$live" = 3 ] && pass "3 DataNode live" || fail "DataNode live=$live"
racks="$($NN hdfs dfsadmin -printTopology | grep -c '^Rack:')"
[ "$racks" = 3 ] && pass "rack awareness: 3 rack (zone-a/b/c)" || fail "rack=$racks (script topology?)"
$NN bash -c 'head -c 1048576 /dev/urandom > /tmp/s && HADOOP_USER_NAME=spark hdfs dfs -put -f /tmp/s /tmp/smoke-blk' >/dev/null
fsck="$($NN hdfs fsck /tmp/smoke-blk -files -blocks -racks)"
echo "$fsck" | grep -q "HEALTHY" && echo "$fsck" | grep -q "Live_repl=3" && pass "file mới: 3 bản sao, HEALTHY" || fail "fsck: $(echo "$fsck" | grep -E 'Status|repl' | head -2)"

step "ZooKeeper — quorum 3 node"
modes="$(for i in 0 1 2; do kx "zookeeper-$i" -- bash -c 'echo srvr | nc localhost 2181' | grep Mode; done)"
echo "$modes" | sed 's/^/    /'
[ "$(echo "$modes" | grep -c leader)" = 1 ] && [ "$(echo "$modes" | grep -c follower)" = 2 ] && pass "1 leader + 2 follower" || fail "ZK modes"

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
PROM="$(kubectl get pod -n "$MON_NS" -l app.kubernetes.io/name=prometheus -o name | head -1)"
q() { kubectl exec -n "$MON_NS" "$PROM" -c prometheus -- wget -qO- "http://localhost:9090/api/v1/query?query=$1" 2>/dev/null; }
up1="$(q 'count(up==1)' | sed -E 's/.*"value":\[[^,]+,"([0-9]+)".*/\1/')"
up0="$(q 'count(up==0)' | sed -E 's/.*"value":\[[^,]+,"([0-9]+)".*/\1/;s/.*"result":\[\].*/0/')"
[ "${up0:-0}" = 0 ] && pass "$up1 target UP, 0 DOWN" || fail "$up1 UP / $up0 DOWN"
for m in hadoop_namenode_ha_state kafka_consumergroup_lag cassandra_ redis_up; do
    n="$(q "count({__name__=~\"$m.*\"})" | sed -E 's/.*"value":\[[^,]+,"([0-9]+)".*/\1/;s/.*"result":\[\].*/0/')"
    [ "${n:-0}" -gt 0 ] 2>/dev/null && pass "metric $m* có dữ liệu ($n series)" || warn "metric $m* chưa có (có thể chưa có consumer group)"
done

if [ "${SKIP_SPARK:-0}" != 1 ]; then
    step "Spark — job tích hợp (Delta/HDFS, Hive bucketing, Kafka, Cassandra, MLlib, GraphFrames)"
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
    kx "$SCH" -c scheduler -- airflow dags trigger infra_smoke_spark_pi >/dev/null
    for _ in $(seq 1 60); do
        st="$(kx "$SCH" -c scheduler -- airflow dags list-runs infra_smoke_spark_pi -o plain | awk 'NR==2{print $3}')"
        case "$st" in success|failed) break ;; esac
        sleep 10
    done
    [ "$st" = success ] && pass "DAG run success" || fail "DAG run: ${st:-timeout}"
fi

step "Kết quả"
if [ "$FAILS" = 0 ]; then printf '  \033[32mTẤT CẢ ĐẠT\033[0m\n'; else printf '  \033[31m%s mục FAIL\033[0m\n' "$FAILS"; exit 1; fi
