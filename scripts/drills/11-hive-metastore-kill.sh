#!/usr/bin/env bash
# Hive Metastore (stateless, 2 replica sau 1 Service): giết 1 pod.
# Kỳ vọng: Service vẫn còn ≥1 endpoint, Thrift :9083 trả lời liên tục; Deployment tạo lại pod.
source "$(dirname "$0")/lib.sh"
drill_start "giết 1/2 Hive Metastore"
# thăm dò TCP từ 1 pod client ổn định (bash /dev/tcp — không cần nc trong image)
probe() { kx kafka-controller-0 -c kafka -- timeout 3 bash -c 'exec 3<>/dev/tcp/hive-metastore/9083'; }
probe || die "precheck: hive-metastore:9083 không trả lời"
victim="$(kubectl get pods -n "$NS" -l app.kubernetes.io/name=hive-metastore -o jsonpath='{.items[0].metadata.name}')"
mark_t0
kill_pod "$victim"
fails=0
for _ in $(seq 1 15); do probe || fails=$((fails + 1)); sleep 2; done
note "15 lần thăm dò Thrift trong 30s đầu: $fails lần lỗi"
wait_until 300 "hive-metastore 2/2 Ready" bash -c "[ \"\$(kubectl get deploy hive-metastore -n $NS -o jsonpath='{.status.readyReplicas}')\" = 2 ]"
rto="$(elapsed)"
[ "$fails" -le 1 ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
