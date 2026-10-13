"""Smoke test tích hợp cho runtime Spark trên cluster (chạy qua spark-operator).

Kiểm từng mối nối mà job nghiệp vụ sẽ dùng:
  1. Delta Lake trên MinIO qua S3A (ghi partition + time travel)
  2. Bảng Parquet bucketed qua Hive Metastore (Delta không hỗ trợ bucketBy)
  3. Kafka (ghi + đọc batch topic infra.smoke.v1)
  4. Cassandra (Spark Cassandra Connector catalog: tạo bảng, ghi, đọc lại)
  5. MLlib (KMeans) + pandas UDF (Arrow) trên Python 3.12
  6. GraphFrames (connectedComponents, cần checkpoint dir trên MinIO)
In "SMOKE OK" ở cuối nếu tất cả đạt; lỗi bất kỳ → exception → SparkApplication FAILED.
"""

import os

import pandas as pd
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Mật khẩu Cassandra từ Secret (env) → SparkConf lúc tạo context; Spark tự che (redact) trong UI
spark = (
    SparkSession.builder.appName("infra-smoke")
    .config("spark.cassandra.auth.password", os.environ["SPARK_CASSANDRA_PW"])
    .enableHiveSupport()
    .getOrCreate()
)
sc = spark.sparkContext
run_id = os.environ.get("SMOKE_RUN_ID", "manual")
base = f"s3a://lakehouse/tmp/smoke/{run_id}"


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[smoke] {'PASS' if ok else 'FAIL'} {name} {detail}", flush=True)
    if not ok:
        raise SystemExit(f"smoke failed: {name}")


# 1. Delta trên MinIO (S3A) + time travel
df = spark.range(0, 1000).withColumn("date", F.lit("2026-10-11"))
path = f"{base}/delta"
df.write.format("delta").mode("overwrite").partitionBy("date").save(path)
df.limit(10).write.format("delta").mode("overwrite").save(path)
v0 = spark.read.format("delta").option("versionAsOf", 0).load(path).count()
v1 = spark.read.format("delta").load(path).count()
check("delta+s3a+time-travel", v0 == 1000 and v1 == 10, f"v0={v0} v1={v1}")

# 2. Bảng bucketed qua Hive Metastore
spark.sql("CREATE DATABASE IF NOT EXISTS smoke")
spark.sql("DROP TABLE IF EXISTS smoke.bucketed")
df.write.format("parquet").bucketBy(4, "id").sortBy("id").saveAsTable("smoke.bucketed")
desc = {r.col_name: r.data_type for r in spark.sql("DESCRIBE EXTENDED smoke.bucketed").collect()}
buckets = desc.get("Num Buckets")
check("hive-metastore+bucketing", buckets == "4", f"buckets={buckets}")

# 3. Kafka
bootstrap = "kafka.smart-money.svc.cluster.local:9092"
msg = f"smoke-{run_id}"
(
    spark.createDataFrame([(run_id, msg)], "key string, value string")
    .write.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("topic", "infra.smoke.v1")
    .save()
)
got = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("subscribe", "infra.smoke.v1")
    .option("startingOffsets", "earliest")
    .load()
    .where(F.col("value").cast("string") == msg)
    .count()
)
check("kafka produce+consume", got >= 1, f"found={got}")

# 4. Cassandra (catalog của connector, keyspace smart_money RF=3)
spark.conf.set("spark.sql.catalog.cass", "com.datastax.spark.connector.datasource.CassandraCatalog")
spark.sql(
    "CREATE TABLE IF NOT EXISTS cass.smart_money.smoke_test (id BIGINT, run STRING) "
    "USING cassandra PARTITIONED BY (id)"
)
spark.range(0, 100).withColumn("run", F.lit(run_id)).writeTo("cass.smart_money.smoke_test").append()
n = spark.table("cass.smart_money.smoke_test").where(F.col("run") == run_id).count()
check("cassandra write+read", n == 100, f"rows={n}")

# 5. MLlib + pandas UDF
rows = [(float(i % 3), float(i % 3) + 0.1) for i in range(60)]
pts = spark.createDataFrame(rows, "x double, y double")
vec = VectorAssembler(inputCols=["x", "y"], outputCol="features").transform(pts)
model = KMeans(k=3, seed=1).fit(vec)
check("mllib kmeans", len(model.clusterCenters()) == 3)


@F.pandas_udf("double")
def plus_one(s: pd.Series) -> pd.Series:
    return s + 1


total = pts.select(plus_one("x").alias("v")).agg(F.sum("v")).first()[0]
check("pandas udf (arrow)", abs(total - 120.0) < 1e-6, f"sum={total}")

# 6. GraphFrames
from graphframes import GraphFrame  # noqa: E402

sc.setCheckpointDir(f"{base}/gf-checkpoint")
v = spark.createDataFrame([("a",), ("b",), ("c",), ("d",)], ["id"])
e = spark.createDataFrame([("a", "b"), ("b", "c")], ["src", "dst"])
comps = GraphFrame(v, e).connectedComponents().select("component").distinct().count()
check("graphframes connectedComponents", comps == 2, f"components={comps}")

print("SMOKE OK", flush=True)
spark.stop()
