#!/usr/bin/env bash
# Lỗi do CON NGƯỜI trên lakehouse: erasure coding (hay replication) KHÔNG cứu được — lệnh ghi đè/xóa
# được áp lên mọi shard. Hai lớp khôi phục point-in-time (thay cho HDFS snapshot trước đây):
#   Pha A — job lỗi GHI ĐÈ cả bảng gold bằng dữ liệu rác → Delta time travel:
#           RESTORE TABLE delta.`s3a://…` TO VERSION AS OF n
#   Pha B — xóa nhầm CẢ thư mục bảng bằng mc (mất luôn _delta_log, Delta hết đường lùi) → MinIO object
#           versioning: `mc undo` gỡ delete marker, mọi object về đúng phiên bản trước khi xóa
# Bảng diễn tập riêng lake/gold/_drill_restore_<run> (không đụng bảng thật; bảng thật khôi phục y hệt).
# Kỳ vọng: số dòng + tổng kiểm sum(id) sau mỗi pha = trước sự cố. RPO = 0 trong cửa sổ giữ phiên bản
# (Delta log 30 ngày · ILM bucket lakehouse giữ bản cũ 7 ngày). RTO đo cho pha B (khôi phục bằng mc).
source "$(dirname "$0")/lib.sh"
RUN="$(now)"
T="lakehouse/lake/gold/_drill_restore_$RUN"
URI="s3a://$T"
drill_start "ghi đè + xóa nhầm bảng gold → Delta RESTORE + MinIO versioning"
minio_init
minio_healthy || die "precheck: MinIO chưa đủ 4/4 pod Ready + 4 drive online"
M="$(minio_pick)"

cat >"$TMP_DIR/lakehouse_restore.py" <<'PY'
"""Drill 10 — bảng Delta trên MinIO (S3A). Tham số: <pha: incident|verify> <đường dẫn s3a>."""
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

phase, path = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.appName(f"drill-restore-{phase}").getOrCreate()


def rows(a, b):
    return (spark.range(a, b).withColumn("netflow_usd", F.col("id") * 1.5)
            .withColumn("day", F.expr("date_add(DATE'2025-01-01', CAST(id % 30 AS INT))")))


def stats():
    r = spark.read.format("delta").load(path).agg(F.count("*").alias("n"), F.sum("id").alias("s")).first()
    return r["n"], r["s"] or 0


if phase == "incident":
    rows(0, 10000).write.format("delta").mode("overwrite").partitionBy("day").save(path)  # v0
    rows(10000, 15000).write.format("delta").mode("append").partitionBy("day").save(path)  # v1 = trạng thái tốt
    good_n, good_s = stats()
    good_v = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"]
    rows(0, 3).write.format("delta").mode("overwrite").partitionBy("day").save(path)  # SỰ CỐ: ghi đè rác
    bad_n, _ = stats()
    t = time.time()
    spark.sql(f"RESTORE TABLE delta.`{path}` TO VERSION AS OF {good_v}")
    took = time.time() - t
    n, s = stats()
    print(f"DRILL RESULT phase=incident good={good_n} good_sum={good_s} bad={bad_n} "
          f"restored={n} restored_sum={s} version={good_v} restore_s={took:.1f}", flush=True)
else:
    n, s = stats()
    print(f"DRILL RESULT phase=verify rows={n} sum={s}", flush=True)
spark.stop()
PY
kubectl create configmap spark-drill-restore -n "$NS" --from-file="$TMP_DIR/lakehouse_restore.py" --dry-run=client -o yaml | kubectl apply -f - >/dev/null

manifest() { # <tên app> <pha> — SparkApplication ngắn, S3A bằng user quyền tối thiểu lakehouse
    cat <<YAML
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: $1
  namespace: $NS
  labels: { smart-money.io/purpose: drill }
spec:
  type: Python
  pythonVersion: "3"
  mode: cluster
  image: $(img "$IMG_SPARK")
  imagePullPolicy: IfNotPresent
  mainApplicationFile: local:///opt/drill/lakehouse_restore.py
  arguments: ["$2", "$URI"]
  sparkVersion: 3.5.9
  restartPolicy: { type: Never }
  sparkConf:
    spark.sql.extensions: io.delta.sql.DeltaSparkSessionExtension
    spark.sql.catalog.spark_catalog: org.apache.spark.sql.delta.catalog.DeltaCatalog
    spark.hadoop.fs.s3a.endpoint: http://minio.$NS.svc.cluster.local:9000
    spark.hadoop.fs.s3a.path.style.access: "true"
    spark.hadoop.fs.s3a.connection.ssl.enabled: "false"
    spark.hadoop.fs.s3a.aws.credentials.provider: com.amazonaws.auth.EnvironmentVariableCredentialsProvider
    spark.sql.shuffle.partitions: "4"
  volumes:
    - name: drill
      configMap: { name: spark-drill-restore }
  driver:
    cores: 1
    coreRequest: 200m
    memory: 768m
    serviceAccount: spark
    priorityClassName: smart-money-batch
    volumeMounts:
      - { name: drill, mountPath: /opt/drill }
    env:
      - name: AWS_ACCESS_KEY_ID
        valueFrom: { secretKeyRef: { name: lakehouse-s3, key: access-key } }
      - name: AWS_SECRET_ACCESS_KEY
        valueFrom: { secretKeyRef: { name: lakehouse-s3, key: secret-key } }
  executor:
    instances: 1
    cores: 1
    coreRequest: 200m
    memory: 768m
    priorityClassName: smart-money-batch
    env:
      - name: AWS_ACCESS_KEY_ID
        valueFrom: { secretKeyRef: { name: lakehouse-s3, key: access-key } }
      - name: AWS_SECRET_ACCESS_KEY
        valueFrom: { secretKeyRef: { name: lakehouse-s3, key: secret-key } }
YAML
}
sa_finished() {
    case "$(kubectl get sparkapplication "$1" -n "$NS" -o jsonpath='{.status.applicationState.state}' 2>/dev/null)" in
        COMPLETED | FAILED | SUBMISSION_FAILED) return 0 ;;
        *) return 1 ;;
    esac
}
RES=""
spark_run() { # <pha> → RES = dòng "DRILL RESULT" của driver (rỗng nếu job lỗi)
    local app="drill-restore-$RUN-$1"
    RES=""
    manifest "$app" "$1" | kubectl apply -f - >/dev/null
    if wait_until 900 "Spark pha $1 kết thúc" sa_finished "$app"; then
        RES="$(kubectl logs "$app-driver" -n "$NS" 2>/dev/null | grep 'DRILL RESULT' | tail -1 || true)"
    fi
    [ -n "$RES" ] || warn "job lỗi — kubectl describe sparkapplication $app -n $NS (giữ lại để xem)"
    [ -z "$RES" ] || kubectl delete sparkapplication "$app" -n "$NS" >/dev/null 2>&1 || true
}
field() { echo "$RES" | sed -nE "s/.* $1=([0-9.]+).*/\1/p"; }
listing() { mcx "$M" ls -r "d/$T/" 2>/dev/null | sort || true; }
cleanup() {
    mcx "$M" rm -r --force --versions "d/$T" >/dev/null 2>&1 || true
    kubectl delete configmap spark-drill-restore -n "$NS" >/dev/null 2>&1 || true
}

step "pha A — ghi bảng, job lỗi ghi đè, RESTORE TO VERSION AS OF"
spark_run incident
if [ -z "$RES" ]; then note "pha A: job Spark lỗi"; cleanup; drill_end FAIL -; fi
good="$(field good)"; good_sum="$(field good_sum)"
note "pha A: tốt=$good dòng → ghi đè còn $(field bad) → RESTORE v$(field version) trong $(field restore_s)s → $(field restored) dòng"
[ "$(field restored)" = "$good" ] && [ "$(field restored_sum)" = "$good_sum" ] && [ "$(field bad)" != "$good" ] && a_ok=1 || a_ok=0

step "pha B — xóa nhầm cả thư mục bảng (mc rm, không --versions → delete marker)"
listing >"$TMP_DIR/before.txt"
n_obj="$(wc -l <"$TMP_DIR/before.txt" | tr -d ' ')"
mark_t0
mcx "$M" rm -r --force "d/$T" >/dev/null || true
gone="$(listing | wc -l | tr -d ' ')"
note "pha B: xóa $n_obj object (kể cả _delta_log) → còn $gone object hiện hành"
mcx "$M" undo -r --force --action DELETE "d/$T" >/dev/null || true
listing >"$TMP_DIR/after.txt"
rto="$(elapsed)"
diff -q "$TMP_DIR/before.txt" "$TMP_DIR/after.txt" >/dev/null && same=1 || same=0
note "mc undo sau ${rto}s: danh sách object (tên, kích thước, thời điểm phiên bản) giống hệt trước khi xóa=$same"
spark_run verify
note "pha B: Spark đọc lại $(field rows) dòng, sum=$(field sum) (trước sự cố $good / $good_sum)"
[ "$gone" = 0 ] && [ "$same" = 1 ] && [ "$(field rows)" = "$good" ] && [ "$(field sum)" = "$good_sum" ] && b_ok=1 || b_ok=0

cleanup
[ "$a_ok$b_ok" = 11 ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
