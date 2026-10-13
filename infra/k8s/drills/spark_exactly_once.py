"""Drill exactly-once: Kafka → Structured Streaming → Delta (MinIO S3A), giết driver giữa chừng.

Producer ghi N bản ghi có id duy nhất vào infra.drill.eo.v1. Job đọc theo micro-batch nhỏ
(maxOffsetsPerTrigger) để chạy lâu, ghi Delta qua checkpoint. Driver bị giết → spark-operator chạy
lại (restartPolicy OnFailure) → job đọc checkpoint, tiếp tục từ offset đã commit.

Bất biến kiểm cuối: count == N và countDistinct(id) == N → không mất, không trùng.
Job tự dừng khi đã thấy đủ N id và in "DRILL RESULT total=... distinct=...".
"""

import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

N = int(os.environ["DRILL_N"])
RUN = os.environ["DRILL_RUN"]
TABLE = f"s3a://lakehouse/tmp/drill/eo-{RUN}/delta"
CKPT = f"s3a://lakehouse/checkpoints/drill-eo-{RUN}"

spark = SparkSession.builder.appName(f"drill-exactly-once-{RUN}").getOrCreate()

stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka.smart-money.svc.cluster.local:9092")
    .option("subscribe", "infra.drill.eo.v1")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 500)  # batch nhỏ → nhiều batch → có cửa sổ để giết driver
    .load()
    .where(F.col("key").cast("string") == RUN)
    .select(F.col("value").cast("string").alias("id"), "partition", "offset")
)

query = (
    # Delta sink idempotent theo (queryId, batchId) → exactly-once khi chạy lại từ checkpoint
    stream.writeStream.format("delta")
    .option("checkpointLocation", CKPT)
    .outputMode("append")
    .trigger(processingTime="2 seconds")
    .start(TABLE)
)

while query.isActive:
    time.sleep(5)
    progress = query.lastProgress
    if progress:
        print(f"[drill] batch={progress['batchId']} rows={progress['numInputRows']}", flush=True)
    try:
        seen = spark.read.format("delta").load(TABLE).select("id").distinct().count()
    except Exception:  # bảng chưa có commit đầu tiên
        seen = 0
    if seen >= N:
        query.stop()

df = spark.read.format("delta").load(TABLE)
total, distinct = df.count(), df.select("id").distinct().count()
print(f"DRILL RESULT total={total} distinct={distinct} expected={N}", flush=True)
spark.stop()
