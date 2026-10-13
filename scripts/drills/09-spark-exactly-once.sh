#!/usr/bin/env bash
# Structured Streaming: giết DRIVER giữa chừng (kill -9 tương đương) khi đang đọc Kafka → Delta trên MinIO (S3A).
# Kỳ vọng: spark-operator chạy lại driver, job tiếp tục từ checkpoint; kết quả cuối có đúng N bản
# ghi, N id phân biệt → không mất, không trùng (exactly-once — chính xác là "effectively-once":
# Kafka source replay được + checkpoint offset trên MinIO + Delta sink idempotent theo batchId).
source "$(dirname "$0")/lib.sh"
N="${N:-20000}"
RUN="$(now)"
APP="drill-eo-$RUN"
drill_start "giết driver Spark Streaming — kiểm không mất/không trùng ($N bản ghi)"

step "ghi $N bản ghi id duy nhất vào infra.drill.eo.v1 (key=$RUN)"
kx kafka-controller-0 -c kafka -- bash -c "seq 1 $N | sed 's/^/$RUN:/' | kafka-console-producer.sh --bootstrap-server localhost:9092 \
    --topic infra.drill.eo.v1 --property parse.key=true --property key.separator=: --producer-property acks=all >/dev/null"

kubectl create configmap spark-drill -n "$NS" --from-file="$ROOT/infra/k8s/drills/spark_exactly_once.py" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
sed -e "s|__SPARK_IMAGE__|$(img "$IMG_SPARK")|" -e "s|__RUN__|$RUN|g" -e "s|__N__|$N|g" \
    "$ROOT/infra/k8s/drills/spark-exactly-once.yaml" | kubectl apply -f - >/dev/null

batches() { kubectl logs "$APP-driver" -n "$NS" 2>/dev/null | grep -c '^\[drill\] batch=' || true; }
wait_until 600 "driver chạy và xử lý ≥ 5 batch" bash -c "[ \$(kubectl logs $APP-driver -n $NS 2>/dev/null | grep -c '^\[drill\] batch=') -ge 5 ]" \
    || die "job không chạy — kubectl describe sparkapplication $APP -n $NS"
info "đã xử lý $(batches) batch — giết driver"
mark_t0
kill_pod "$APP-driver"
wait_until 300 "operator chạy lại driver mới (đọc checkpoint)" bash -c \
    "kubectl get pod $APP-driver -n $NS -o jsonpath='{.status.phase}' 2>/dev/null | grep -q Running && [ \$(kubectl logs $APP-driver -n $NS 2>/dev/null | grep -c '^\[drill\] batch=') -ge 1 ]"
rto="$(elapsed)"
wait_until 900 "job hoàn tất" bash -c "kubectl logs $APP-driver -n $NS 2>/dev/null | grep -q 'DRILL RESULT'"
res="$(kubectl logs "$APP-driver" -n "$NS" | grep 'DRILL RESULT')"
note "$res · lần chạy lại: $(kubectl get sparkapplication "$APP" -n "$NS" -o jsonpath='{.status.executionAttempts}')"
total="$(echo "$res" | sed -E 's/.*total=([0-9]+).*/\1/')"; distinct="$(echo "$res" | sed -E 's/.*distinct=([0-9]+).*/\1/')"
kubectl delete sparkapplication "$APP" -n "$NS" >/dev/null 2>&1 || true
[ "$total" = "$N" ] && [ "$distinct" = "$N" ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
