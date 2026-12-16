#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
drill_start "Cassandra mất 1 rồi 2 node — QUORUM vs ONE"
PW="$(secret_value "$NS" cassandra-credentials cassandra-password)"

cql() {
    # QUORUM bị từ chối là kết quả mong đợi ở pha 2: không để set -e thoát script
    kx "$1" -c cassandra -- cqlsh -u cassandra -p "$PW" --request-timeout=10 -e "CONSISTENCY $2; $3" 2>&1 || true
}
cql cassandra-0 QUORUM "CREATE TABLE IF NOT EXISTS smart_money.drill_kv (k text PRIMARY KEY, v text);" >/dev/null
cql cassandra-0 QUORUM "INSERT INTO smart_money.drill_kv (k, v) VALUES ('before', 'ok');" | grep -qi error && die "precheck: ghi QUORUM lỗi"

mark_t0
kill_pod cassandra-2
sleep 10
p1="$(cql cassandra-0 QUORUM "INSERT INTO smart_money.drill_kv (k, v) VALUES ('one-down', 'ok'); SELECT v FROM smart_money.drill_kv WHERE k='before';")"
echo "$p1" | grep -qiE 'error|unavailable' && { note "pha 1: QUORUM LỖI khi mất 1 node"; ok1=0; } || { note "pha 1: QUORUM đọc+ghi OK khi mất 1/3 node"; ok1=1; }

kill_pod cassandra-1
sleep 10
p2q="$(cql cassandra-0 QUORUM "SELECT v FROM smart_money.drill_kv WHERE k='before';")"
p2o="$(cql cassandra-0 ONE "SELECT v FROM smart_money.drill_kv WHERE k='before';")"
echo "$p2q" | grep -qiE 'unavailable|error' && q_rejected=1 || q_rejected=0
echo "$p2o" | grep -q ' ok' && one_ok=1 || one_ok=0
note "pha 2 (mất 2/3): QUORUM bị từ chối=$q_rejected, ONE đọc được=$one_ok"

wait_until 600 "cassandra-1 Ready" pod_ready cassandra-1
wait_until 600 "cassandra-2 Ready" pod_ready cassandra-2
wait_until 300 "nodetool: 3 node UN" bash -c "[ \"\$(kubectl exec -n $NS cassandra-0 -c cassandra -- nodetool status | grep -c '^UN')\" = 3 ]"
rto="$(elapsed)"
[ "$ok1$q_rejected$one_ok" = 111 ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
