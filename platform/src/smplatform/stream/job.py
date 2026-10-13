"""SPEED LAYER — Spark Structured Streaming: Kafka → Delta (MinIO, S3A) + Cassandra.

Một ứng dụng, nhiều query (mỗi query = 1 checkpoint riêng, phục hồi độc lập):

- bronze      (append)   → Delta /lake/bronze/transfers — bất biến, KHÔNG dedup (batch sửa sai)
- alerts      (append)   → Cassandra alerts + Delta gold — dedup (watermark), FUND_MM→CEX ≥ $1M
- flows_1h    (update)   → Cassandra metric_points 1h — cửa sổ tumbling 1 giờ, watermark 2 giờ
- netflow_10m (update)   → Cassandra metric_points 1m — cửa sổ TRƯỢT 10 phút / bước 1 phút
- dump_totals (complete) → Cassandra entity_dump_totals — tổng xả theo thực thể (bảng nhỏ)
- wallet_legs (append)   → Cassandra wallet_transfers — 2 dòng / transfer cho Wallet Check
- market      (append)   → Cassandra + Delta bronze — giá/funding/OI từ topic market.v1

Exactly-once (đúng tên: effectively-once): Kafka offset nằm trong checkpoint (MinIO); sink
idempotent — Cassandra upsert theo PRIMARY KEY, Delta ghi kèm ``txnAppId/txnVersion`` =
(query, batchId) nên một micro-batch chạy lại sau sự cố không tạo bản ghi trùng.

Chạy (spark-operator): ``mainApplicationFile: local:///opt/app/smplatform/stream/job.py``
Local thử nghiệm: ``SOURCE=files INPUT_DIR=/tmp/in SINK=none LAKE_ROOT=/tmp/lake python job.py``
"""

from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smplatform.sparkjobs.common import (
    CHECKPOINTS,
    KAFKA,
    LAKE,
    MARKET_SCHEMA,
    alert_rule,
    enrich,
    flow_legs,
    labels_df,
    parse_transfers,
    severity,
    spark_session,
    to_metric_points,
    write_cassandra,
)

log = logging.getLogger("stream")
SINK = os.environ.get("SINK", "cassandra")  # cassandra | none (local test)
WATERMARK = os.environ.get("WATERMARK", "2 hours")
MAX_OFFSETS = os.environ.get(
    "MAX_OFFSETS_PER_TRIGGER", "20000"
)  # backpressure: trần mỗi micro-batch
TRIGGER = os.environ.get("TRIGGER", "15 seconds")


def source(spark: SparkSession, topic: str) -> DataFrame:
    if os.environ.get("SOURCE") == "files":  # test local: thư mục JSON lines giả lập Kafka value
        raw = spark.readStream.schema("value string").text(
            os.path.join(os.environ["INPUT_DIR"], topic)
        )
        return raw.select(
            F.col("value"),
            F.lit(0).alias("partition"),
            F.lit(0).cast("long").alias("offset"),
            F.current_timestamp().alias("timestamp"),
        )
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )


def delta_append(
    df: DataFrame, path: str, query: str, batch_id: int, partition: str | None = None
) -> None:
    w = (
        df.write.format("delta")
        .mode("append")
        .option("txnAppId", query)
        .option("txnVersion", batch_id)
    )
    if partition:
        w = w.partitionBy(partition)
    w.save(path)


def cassandra(df: DataFrame, table: str) -> None:
    if SINK == "cassandra":
        write_cassandra(df, table)


def start(spark: SparkSession) -> list:
    labels = labels_df(spark)
    transfers = parse_transfers(source(spark, "transfers.v1"))
    queries = []

    def q(name: str, writer):
        writer = writer.option("checkpointLocation", f"{CHECKPOINTS}/stream/{name}").queryName(name)
        # AVAILABLE_NOW=1: xử lý hết dữ liệu đang có rồi dừng (catch-up / test); mặc
        # định chạy liên tục
        if os.environ.get("AVAILABLE_NOW") == "1":
            return writer.trigger(availableNow=True)
        return writer.trigger(processingTime=TRIGGER)

    # 1. bronze — append, bất biến (giữ cả bản trùng/đến trễ: batch layer là nơi sửa sai)
    queries.append(
        q(
            "bronze", transfers.writeStream.format("delta").outputMode("append").partitionBy("date")
        ).start(f"{LAKE}/bronze/transfers")
    )

    # dedup theo khóa tự nhiên trong cửa sổ watermark (state store) → loại bản trùng do poller
    clean = enrich(
        transfers.withWatermark("ts", WATERMARK).dropDuplicates(["tx_hash", "log_index"]), labels
    )

    # 2. alerts — append
    def write_alerts(batch: DataFrame, batch_id: int) -> None:
        a = batch.where(alert_rule()).select(
            F.to_date("ts").alias("day"),
            "ts",
            "tx_hash",
            "log_index",
            F.col("token_symbol").alias("token"),
            "from_address",
            "from_entity",
            "to_address",
            "to_entity",
            F.col("amount_d").alias("amount"),
            "value_usd",
            severity().alias("severity"),
        )
        cassandra(a, "alerts")
        delta_append(a, f"{LAKE}/gold/alerts_stream", "alerts", batch_id)

    queries.append(
        q("alerts", clean.writeStream.outputMode("append").foreachBatch(write_alerts)).start()
    )

    # 3. flows theo giờ — update (chỉ cửa sổ thay đổi được ghi lại → upsert)
    legs = flow_legs(clean)
    hourly = (
        legs.withWatermark("ts", WATERMARK)
        .groupBy(F.window("ts", "1 hour"), "metric", "entity")
        .agg(F.sum("v").alias("value"))
        .select("metric", "entity", F.col("window.start").alias("ts"), "value")
    )

    def write_hourly(batch: DataFrame, _batch_id: int) -> None:
        batch.persist()
        cassandra(to_metric_points(batch, "1h"), "metric_points")
        cassandra(batch.select("metric", "entity").distinct(), "metric_entities")
        batch.unpersist()

    queries.append(
        q("flows_1h", hourly.writeStream.outputMode("update").foreachBatch(write_hourly)).start()
    )

    # 4. NetFlow cửa sổ trượt 10 phút / bước 1 phút theo sàn (BUSINESS.md bài toán 2)
    sliding = (
        legs.where(F.col("metric") == "exchange_netflow")
        .withWatermark("ts", "30 minutes")
        .groupBy(F.window("ts", "10 minutes", "1 minute"), "entity")
        .agg(F.sum("v").alias("value"))
        .select(
            F.lit("exchange_netflow_10m").alias("metric"),
            "entity",
            F.col("window.start").alias("ts"),
            "value",
        )
    )
    queries.append(
        q(
            "netflow_10m",
            sliding.writeStream.outputMode("update").foreachBatch(
                lambda b, _i: cassandra(to_metric_points(b, "1m"), "metric_points")
            ),
        ).start()
    )

    # 5. tổng xả theo thực thể — COMPLETE (cả bảng kết quả được phát lại mỗi batch; bảng nhỏ)
    totals = (
        clean.where(alert_rule())
        .groupBy(F.col("from_entity").alias("entity"))
        .agg(F.count("*").alias("alerts"), F.sum("value_usd").alias("value_usd"))
        .withColumn("updated_at", F.current_timestamp())
    )
    queries.append(
        q(
            "dump_totals",
            totals.writeStream.outputMode("complete").foreachBatch(
                lambda b, _i: cassandra(b, "entity_dump_totals")
            ),
        ).start()
    )

    # 6. hai phía của mỗi transfer cho Wallet Check
    def side(df: DataFrame, me: str, other: str, direction: str) -> DataFrame:
        o = "to" if other == "to_address" else "from"
        return df.select(
            F.col(me).alias("address"),
            F.date_format("ts", "yyyy-MM").alias("month"),
            "ts",
            "tx_hash",
            "log_index",
            F.lit(direction).alias("direction"),
            F.col(other).alias("counterparty"),
            F.col(f"{o}_entity").alias("counterparty_entity"),
            F.col(f"{o}_type").alias("counterparty_type"),
            F.col("token_symbol").alias("token"),
            F.col("amount_d").alias("amount"),
            "value_usd",
        )

    wallet = side(clean, "from_address", "to_address", "out").unionByName(
        side(clean, "to_address", "from_address", "in")
    )
    queries.append(
        q(
            "wallet_legs",
            wallet.writeStream.outputMode("append").foreachBatch(
                lambda b, _i: cassandra(b, "wallet_transfers")
            ),
        ).start()
    )

    # 7. dữ liệu thị trường
    market = source(spark, "market.v1").select(
        F.from_json(F.col("value").cast("string"), MARKET_SCHEMA).alias("m")
    )
    market = (
        market.select("m.*")
        .where(F.col("symbol") == "ETHUSDT")
        .withColumn("ts", F.col("ts").cast("timestamp"))
    )

    def write_market(batch: DataFrame, batch_id: int) -> None:
        hourly_ts = F.date_trunc("hour", F.col("ts"))
        pts = batch.select("metric", F.lit("all").alias("entity"), hourly_ts.alias("ts"), "value")
        cassandra(to_metric_points(pts, "1h"), "metric_points")
        delta_append(
            batch.withColumn("date", F.to_date("ts")),
            f"{LAKE}/bronze/market",
            "market",
            batch_id,
            "date",
        )

    queries.append(
        q("market", market.writeStream.outputMode("append").foreachBatch(write_market)).start()
    )
    return queries


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    spark = spark_session("smart-money-stream")
    spark.conf.set(
        "spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "12")
    )  # = số partition Kafka
    queries = start(spark)
    log.info("đã khởi động %d query: %s", len(queries), [x.name for x in queries])
    if os.environ.get("AVAILABLE_NOW") == "1":
        for query in queries:
            query.awaitTermination()
        return
    # 1 query chết → cả app thoát → operator restart, đọc lại checkpoint
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
