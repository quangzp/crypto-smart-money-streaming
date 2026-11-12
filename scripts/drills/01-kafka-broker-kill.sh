#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
TOPIC=infra.drill.v1
N="${N:-30000}"
drill_start "kill broker leader giữa lúc ghi ${N} bản ghi"

offsets() {
    kx kafka-controller-0 -c kafka -- env -u JMX_PORT kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$TOPIC" --time -1 2>/dev/null \
        | awk -F: '{s+=$3} END {print s+0}'
}
isr_full() { [ "$(kx kafka-controller-0 -c kafka -- env -u JMX_PORT kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions --topic "$TOPIC" 2>/dev/null | grep -c Partition)" = 0 ]; }

isr_full || die "precheck: $TOPIC đang thiếu ISR — hệ thống chưa khỏe"
before="$(offsets)"
leader="$(kx kafka-controller-0 -c kafka -- env -u JMX_PORT kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic "$TOPIC" | awk '/Partition: 0/ {for(i=1;i<=NF;i++) if($i=="Leader:") print $(i+1)}')"
victim="kafka-controller-$leader"
producer="kafka-controller-$(( (leader + 1) % 3 ))"
info "leader partition 0 = broker $leader → giết $victim · producer chạy trên $producer"

kx "$producer" -c kafka -- env -u JMX_PORT bash -c "kafka-producer-perf-test.sh --topic $TOPIC --num-records $N --record-size 200 --throughput 1500 \
    --producer-props bootstrap.servers=kafka:9092 acks=all enable.idempotence=true retries=2147483647 delivery.timeout.ms=120000 \
    > /tmp/drill-perf.log 2>&1" &
PROD_PID=$!
sleep 5
mark_t0
kill_pod "$victim"
wait_until 60 "leader partition 0 chuyển khỏi broker $leader" bash -c \
    "kubectl exec -n $NS $producer -c kafka -- env -u JMX_PORT kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $TOPIC | grep 'Partition: 0' | grep -vq 'Leader: $leader'"
wait "$PROD_PID" || true
sent="$(kx "$producer" -c kafka -- env -u JMX_PORT tail -1 /tmp/drill-perf.log | awk '{print $1}')"
errors="$(kx "$producer" -c kafka -- env -u JMX_PORT grep -c -i 'error\|exception' /tmp/drill-perf.log || true)"
wait_until 300 "$victim Ready lại" pod_ready "$victim"
wait_until 300 "ISR đủ 3 cho mọi partition" isr_full
rto="$(elapsed)"
after="$(offsets)"
delta=$(( after - before ))
note "producer báo gửi $sent bản ghi, lỗi log=$errors · offset tăng $delta"
[ "$delta" -ge "$N" ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
