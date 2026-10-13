#!/usr/bin/env bash
# Kafka: mất 2/3 broker cùng lúc. Với min.insync.replicas=2 + acks=all, Kafka phải TỪ CHỐI ghi
# (NotEnoughReplicas) thay vì nhận ghi rồi có thể mất — minh họa lựa chọn CP (nhất quán > sẵn sàng).
# Kỳ vọng: trong lúc mất quorum producer bị từ chối; khi broker trở lại, ghi bình thường, không mất
# bản ghi nào đã được ack.
source "$(dirname "$0")/lib.sh"
TOPIC=infra.drill.v1
drill_start "mất 2/3 broker — kiểm hành vi CP (từ chối ghi)"

probe() { # ghi 1 bản ghi acks=all, timeout ngắn → 0 nếu được ack
    kx kafka-controller-0 -c kafka -- bash -c "echo probe-\$(date +%s%N) | kafka-console-producer.sh --bootstrap-server localhost:9092 \
        --topic $TOPIC --producer-property acks=all --producer-property delivery.timeout.ms=8000 \
        --producer-property request.timeout.ms=4000 --producer-property linger.ms=0 2>&1 | grep -qiE 'error|exception' && exit 1 || exit 0"
}

probe || die "precheck: chưa ghi được khi đủ 3 broker"
mark_t0
kill_pod kafka-controller-1
kill_pod kafka-controller-2
sleep 3
if probe; then
    note "ghi VẪN thành công khi chỉ còn 1 broker → cấu hình min ISR sai?"
    rejected=0
else
    note "ghi bị TỪ CHỐI khi chỉ còn 1/3 broker (đúng hành vi CP)"
    rejected=1
fi
wait_until 300 "kafka-controller-1 Ready" pod_ready kafka-controller-1
wait_until 300 "kafka-controller-2 Ready" pod_ready kafka-controller-2
wait_until 120 "ghi lại được (acks=all)" probe
rto="$(elapsed)"
[ "$rejected" = 1 ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
