from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from smplatform.processing.common.io import spark_session, to_metric_points, write_cassandra
from smplatform.processing.common.labels import enrich, labels_with_deposits
from smplatform.processing.common.rules import alert_rule, flow_legs, severity
from smplatform.processing.common.schemas import MARKET_SCHEMA, parse_transfers
from smplatform.processing.common.settings import CHECKPOINTS, KAFKA, LAKE

log = logging.getLogger("stream")
SINK = os.environ.get("SINK", "cassandra")
WATERMARK = os.environ.get("WATERMARK", "2 hours")
NETFLOW_WATERMARK = os.environ.get("NETFLOW_WATERMARK", "30 minutes")
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER", "20000")
TRIGGER = os.environ.get("TRIGGER", "15 seconds")


def source(spark: SparkSession, topic: str) -> DataFrame:
    if os.environ.get("SOURCE") == "files":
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
    labels = labels_with_deposits(spark)
    transfers = parse_transfers(source(spark, "transfers.v1"))
    queries = []

    def q(name: str, writer):
        writer = writer.option("checkpointLocation", f"{CHECKPOINTS}/stream/{name}").queryName(name)
        if os.environ.get("AVAILABLE_NOW") == "1":
            return writer.trigger(availableNow=True)
        return writer.trigger(processingTime=TRIGGER)

    queries.append(
        q(
            "bronze", transfers.writeStream.format("delta").outputMode("append").partitionBy("date")
        ).start(f"{LAKE}/bronze/transfers")
    )

    # Một nhánh chỉ được đặt watermark một lần (Spark 3.5 cấm định nghĩa lại từ lô thứ 2),
    # nên netflow 10 phút — cần watermark ngắn hơn — dựng từ nhánh riêng.
    def deduped(watermark: str) -> DataFrame:
        return enrich(
            transfers.withWatermark("ts", watermark).dropDuplicatesWithinWatermark(
                ["tx_hash", "log_index"]
            ),
            labels,
        )

    clean = deduped(WATERMARK)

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

    legs = flow_legs(clean)
    hourly = (
        legs.groupBy(F.window("ts", "1 hour"), "metric", "entity")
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

    sliding = (
        flow_legs(deduped(NETFLOW_WATERMARK))
        .where(F.col("metric") == "exchange_netflow")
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


class LagListener(StreamingQueryListener):
    """Log mỗi micro-batch: số bản ghi đọc vào và consumer lag (offset Kafka chưa đọc)."""

    def onQueryStarted(self, event) -> None:
        pass

    def onQueryProgress(self, event) -> None:
        p = event.progress
        lag = [int(s.metrics.get("maxOffsetsBehindLatest", 0)) for s in p.sources if s.metrics]
        log.info(
            "query=%s batch=%d rows=%d rows/s=%.0f lag=%s",
            p.name,
            p.batchId,
            p.numInputRows,
            p.processedRowsPerSecond or 0,
            max(lag) if lag else "-",
        )

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        if event.exception:
            log.error("query %s dừng: %s", event.id, event.exception)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = spark_session("smart-money-stream")
    spark.conf.set("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "12"))
    if os.environ.get("SOURCE") != "files":
        spark.streams.addListener(LagListener())
    queries = start(spark)
    log.info("đã khởi động %d query: %s", len(queries), [x.name for x in queries])
    if os.environ.get("AVAILABLE_NOW") == "1":
        for query in queries:
            query.awaitTermination()
        return
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
