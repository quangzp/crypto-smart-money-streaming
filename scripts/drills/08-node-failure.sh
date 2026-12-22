#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
ZONE_LABEL=topology.kubernetes.io/zone
drill_start "mất nguyên 1 node/zone"
minio_init
CPW="$(secret_value "$NS" cassandra-credentials cassandra-password)"
RPW="$(secret_value "$NS" redis-credentials redis-password)"

node="$(kubectl get pods -n "$NS" -l app.kubernetes.io/name=minio -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' \
    | sort | uniq -c | awk '$1 == 1 {print $2; exit}')"
[ -n "$node" ] || die "precheck: không có node nào chứa đúng 1 pod MinIO"
zone="$(kubectl get node "$node" -o jsonpath="{.metadata.labels['topology\.kubernetes\.io/zone']}")"
info "nạn nhân: node $node (zone $zone)"
kubectl get pods -n "$NS" -o wide --field-selector "spec.nodeName=$node" --no-headers | awk '{print "      - " $1}'

on_other() { kubectl get pods -n "$NS" -l "$1" -o jsonpath="{range .items[?(@.spec.nodeName!=\"$node\")]}{.metadata.name}{\"\\n\"}{end}" | head -1; }
K="$(on_other app.kubernetes.io/name=kafka)"; C="$(on_other app.kubernetes.io/name=cassandra)"
R="$(on_other app.kubernetes.io/name=redis)"; M="$(on_other app.kubernetes.io/name=minio)"
P="lakehouse/_drill/node-$(now)"
mcsh "$M" "head -c 8388608 /dev/urandom > /tmp/n.bin; md5sum /tmp/n.bin | cut -d' ' -f1 > /tmp/n.md5; mc cp --quiet /tmp/n.bin d/$P/n.bin >/dev/null" \
    || die "precheck: MinIO ghi lỗi"

mark_t0
if [ "$ENV_NAME" = staging ]; then
    docker stop "$node" >/dev/null
else
    # EKS: tắt máy EC2 của node; tạm dừng ASG thay máy "hỏng" để bật lại đúng máy này
    region="${AWS_REGION:-ap-southeast-2}"
    inst="$(kubectl get node "$node" -o jsonpath="{.spec.providerID}")"; inst="${inst##*/}"
    asg="$(aws autoscaling describe-auto-scaling-instances --region "$region" --instance-ids "$inst" --query "AutoScalingInstances[0].AutoScalingGroupName" --output text)"
    aws autoscaling suspend-processes --region "$region" --auto-scaling-group-name "$asg" --scaling-processes HealthCheck ReplaceUnhealthy
    aws ec2 stop-instances --region "$region" --instance-ids "$inst" >/dev/null
fi
wait_until 180 "node $node NotReady" bash -c "kubectl get node $node --no-headers | grep -q NotReady"
sleep 20

checks=0
kx "$K" -c kafka -- env -u JMX_PORT bash -c "echo node-drill | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic infra.drill.v1 --producer-property acks=all --producer-property delivery.timeout.ms=30000 2>&1 | grep -qiE 'error|exception' && exit 1 || exit 0" \
    && { note "Kafka ghi acks=all OK"; checks=$((checks+1)); } || note "Kafka ghi LỖI"
mcsh "$M" "mc cat d/$P/n.bin | md5sum | cut -d' ' -f1 | diff -q - /tmp/n.md5 >/dev/null && echo ok | timeout 30 mc pipe d/$P/during >/dev/null" \
    && { note "MinIO đọc (checksum khớp) + ghi OK với 3/4 drive"; checks=$((checks+1)); } || note "MinIO đọc/ghi LỖI"
kx "$C" -c cassandra -- cqlsh -u cassandra -p "$CPW" --request-timeout=15 -e "CONSISTENCY QUORUM; SELECT now() FROM system.local;" 2>&1 | grep -qiE 'error|unavailable' \
    && note "Cassandra QUORUM LỖI" || { note "Cassandra QUORUM OK"; checks=$((checks+1)); }
wait_until 120 "Redis có master khả dụng" bash -c "m=\$(kubectl exec -n $NS $R -c sentinel -- redis-cli -p 26379 -a '$RPW' --no-auth-warning sentinel get-master-addr-by-name mymaster | head -1); kubectl exec -n $NS $R -c redis -- redis-cli -h \"\$m\" -a '$RPW' --no-auth-warning set drill:node ok | grep -q OK" \
    && checks=$((checks+1))

step "khôi phục node"
if [ "$ENV_NAME" = staging ]; then docker start "$node" >/dev/null; else
    aws ec2 start-instances --region "$region" --instance-ids "$inst" >/dev/null
    aws ec2 wait instance-running --region "$region" --instance-ids "$inst"
    aws autoscaling resume-processes --region "$region" --auto-scaling-group-name "$asg" --scaling-processes HealthCheck ReplaceUnhealthy
fi
wait_until 300 "node $node Ready" bash -c "kubectl get node $node --no-headers | grep -qw Ready"
for s in kafka-controller cassandra minio redis-node; do
    wait_until 900 "statefulset $s đủ Ready" sts_ready "$s"
done
rto="$(elapsed)"
mcx "$M" rm -r --force --versions "d/$P" >/dev/null 2>&1 || true
note "$checks/4 dịch vụ vẫn phục vụ khi mất zone $zone"
[ "$checks" = 4 ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
