from __future__ import annotations

import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from smplatform.infra.config import load_baselines
from smplatform.processing.common import gold
from smplatform.processing.common.io import (
    delete_path,
    delta_append,
    spark_session,
    table_exists,
    to_metric_points,
    write_cassandra,
)
from smplatform.processing.common.labels import enrich, labels_with_deposits
from smplatform.processing.common.rules import exact_sum, flow_legs
from smplatform.processing.common.schemas import MARKET_SCHEMA, parse_transfers
from smplatform.processing.common.settings import (
    BRONZE,
    BRONZE_MARKET,
    CHECKPOINTS,
    GOLD_ALERTS,
    GOLD_METRICS_1D,
    GOLD_METRICS_1H,
    KAFKA,
    SILVER,
)
from smplatform.processing.streaming import fast_alerts, metrics

log = logging.getLogger("pipeline")
SINK = os.environ.get("SINK", "cassandra")
NETFLOW_WATERMARK = os.environ.get("NETFLOW_WATERMARK", "30 minutes")
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER", "20000")
TRIGGER = os.environ.get("TRIGGER", "15 seconds")
AVAILABLE_NOW = os.environ.get("AVAILABLE_NOW") == "1"
REBUILD = os.environ.get("REBUILD") == "1"
COMPACT_EVERY = int(os.environ.get("COMPACT_EVERY", "240"))
VACUUM_RETAIN_HOURS = int(os.environ.get("VACUUM_RETAIN_HOURS", "168"))
OWNED_TABLES = [BRONZE, BRONZE_MARKET, SILVER, GOLD_METRICS_1H, GOLD_METRICS_1D, GOLD_ALERTS]


def source(spark: SparkSession, topic: str, starting_offsets: str = "earliest") -> DataFrame:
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
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )


def cassandra(df: DataFrame, table: str) -> None:
    if SINK == "cassandra":
        write_cassandra(df, table)


def _query(name: str, writer, trigger: str = TRIGGER):
    SparkSession.getActiveSession().sparkContext.setLocalProperty("spark.scheduler.pool", name)
    writer = writer.option("checkpointLocation", f"{CHECKPOINTS}/stream/{name}").queryName(name)
    if AVAILABLE_NOW:
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=trigger)


def ensure_bronze(spark: SparkSession) -> None:
    if table_exists(spark, BRONZE):
        return
    empty = spark.createDataFrame(
        [], "value binary, partition int, offset long, timestamp timestamp"
    )
    schema = parse_transfers(empty).schema
    spark.createDataFrame([], schema).write.format("delta").partitionBy("date").save(BRONZE)


def netflow_10m(
    transfers: DataFrame, labels: DataFrame, watermark: str = NETFLOW_WATERMARK
) -> DataFrame:
    """Netflow sàn trượt 10 phút / bước 1 phút trên luồng (provisional).

    Bản trùng (cùng ``tx_hash:log_index``, kể cả ở hai lô khác nhau) bị loại trong watermark.
    Bản ghi trễ hơn watermark bị **bỏ** ở đây (đếm qua ``stream_late_rows_dropped_total``) — gold
    theo ngày (``refresh_metrics``, tính lại từ silver) và luồng Batching vẫn tính đủ (D9).
    """
    return (
        flow_legs(
            enrich(
                transfers.withWatermark("ts", watermark).dropDuplicatesWithinWatermark(gold.KEY),
                labels,
            )
        )
        .where(F.col("metric") == "exchange_netflow")
        .groupBy(F.window("ts", "10 minutes", "1 minute"), "entity")
        .agg(exact_sum(F.col("v")).alias("value"))
        .select(
            F.lit("exchange_netflow_10m").alias("metric"),
            "entity",
            F.col("window.start").alias("ts"),
            "value",
        )
    )


def start_ingest(spark: SparkSession) -> list:
    # Bỏ bản ghi thử của lab trước bronze/netflow_10m; fast_alerts đọc luồng riêng vẫn giữ.
    transfers = parse_transfers(source(spark, "transfers.v1")).where(
        F.col("source").isNull() | (F.col("source") != "lab")
    )
    queries = [
        _query(
            "bronze", transfers.writeStream.format("delta").outputMode("append").partitionBy("date")
        ).start(BRONZE)
    ]

    sliding = netflow_10m(transfers, labels_with_deposits(spark))
    queries.append(
        _query(
            "netflow_10m",
            sliding.writeStream.outputMode("update").foreachBatch(
                lambda b, _i: cassandra(to_metric_points(b, "1m"), "metric_points")
            ),
        ).start()
    )

    market = (
        source(spark, "market.v1")
        .select(F.from_json(F.col("value").cast("string"), MARKET_SCHEMA).alias("m"))
        .select("m.*")
        .where(F.col("symbol") == "ETHUSDT")
        .withColumn("ts", F.col("ts").cast("timestamp"))
    )

    def write_market(batch: DataFrame, batch_id: int) -> None:
        pts = batch.select(
            "metric", F.lit("all").alias("entity"), F.date_trunc("hour", "ts").alias("ts"), "value"
        )
        cassandra(to_metric_points(pts, "1h"), "metric_points")
        delta_append(
            batch.withColumn("date", F.to_date("ts")), BRONZE_MARKET, "market", batch_id, "date"
        )

    queries.append(
        _query("market", market.writeStream.outputMode("append").foreachBatch(write_market)).start()
    )
    if fast_alerts.ENABLED and not AVAILABLE_NOW and os.environ.get("SOURCE") != "files":
        queries.append(start_fast_alerts(spark))
    return queries


def start_fast_alerts(spark: SparkSession):
    """Query riêng, đọc ``transfers.v1`` từ offset mới nhất ở lần chạy đầu (checkpoint giữ tiếp
    các lần sau): cảnh báo nhanh chỉ có nghĩa với giao dịch mới, lịch sử đã có ở gold."""
    live = parse_transfers(source(spark, "transfers.v1", starting_offsets="latest"))
    candidates = fast_alerts.alert_candidates(live, labels_with_deposits(spark))
    return _query(
        "fast_alerts",
        candidates.writeStream.outputMode("append").foreachBatch(
            fast_alerts.publish_batch(spark, KAFKA)
        ),
        trigger=fast_alerts.TRIGGER,
    ).start()


def start_refine(spark: SparkSession):
    baselines = load_baselines()
    state = {"batches": 0, "vacuumed_at": time.monotonic(), "resumed": True}

    def process(batch: DataFrame, batch_id: int) -> None:
        with metrics.SILVER_GOLD_SECONDS.time():
            try:
                resumed = state.pop("resumed", False)
                cleaned = gold.clean(batch).localCheckpoint(eager=True)
                new = gold.new_rows(spark, cleaned, SILVER).localCheckpoint(eager=True)
                affected = cleaned if resumed else new
                if not affected.isEmpty():
                    publish(affected, new, batch_id)
                maintain()
            except Exception:
                metrics.BATCH_ERRORS.inc()
                raise

    def publish(affected: DataFrame, new: DataFrame, batch_id: int) -> None:
        if not new.isEmpty():
            delta_append(new, SILVER, "silver", batch_id, "date")
        labels = labels_with_deposits(spark)
        dates = [r.date for r in affected.select("date").distinct().collect()]
        day0 = gold.refresh_metrics(
            spark,
            SILVER,
            dates,
            lambda df: enrich(df, labels),
            baselines,
            (GOLD_METRICS_1H, GOLD_METRICS_1D),
        )
        enriched = enrich(affected, labels).cache()
        alerts = gold.alert_rows(enriched).cache()
        gold.merge_alerts(spark, GOLD_ALERTS, alerts)
        if SINK == "cassandra":
            for path, interval in ((GOLD_METRICS_1H, "1h"), (GOLD_METRICS_1D, "1d")):
                pts = gold.changed_points(spark, path, day0)
                write_cassandra(to_metric_points(pts, interval), "metric_points")
                write_cassandra(pts.select("metric", "entity").distinct(), "metric_entities")
            write_cassandra(alerts, "alerts")
            write_cassandra(
                gold.dump_totals(spark.read.format("delta").load(GOLD_ALERTS)), "entity_dump_totals"
            )
            write_cassandra(gold.wallet_legs(enriched), "wallet_transfers")
        n_new, n_alerts = new.count(), alerts.count()
        if n_new > 0:
            metrics.NEW_TRANSACTIONS.inc(n_new)
        metrics.RECOMPUTED_DAYS.inc(len(dates))
        if n_alerts > 0:
            metrics.ALERTS.inc(n_alerts)
        log.info(
            "lô %d: %d giao dịch mới, %d ngày được tính lại, %d cảnh báo",
            batch_id,
            n_new,
            len(dates),
            n_alerts,
        )
        alerts.unpersist()
        enriched.unpersist()

    def maintain() -> None:
        if AVAILABLE_NOW:
            return
        state["batches"] += 1
        if COMPACT_EVERY and state["batches"] % COMPACT_EVERY == 0:
            gold.compact(spark, OWNED_TABLES)
            log.info("đã OPTIMIZE %d bảng", len(OWNED_TABLES))
        if time.monotonic() - state["vacuumed_at"] > 24 * 3600:
            gold.vacuum(spark, OWNED_TABLES, VACUUM_RETAIN_HOURS)
            state["vacuumed_at"] = time.monotonic()

    # Giao dịch giả của scale_spark chỉ để tạo tải: qua bronze/netflow, không vào silver/gold
    bronze = (
        spark.readStream.format("delta")
        .load(BRONZE)
        .where(F.col("source").isNull() | (F.col("source") != "synthetic"))
    )
    return _query("silver_gold", bronze.writeStream.foreachBatch(process)).start()


def rebuild(spark: SparkSession) -> None:
    for path in (SILVER, GOLD_METRICS_1H, GOLD_METRICS_1D, GOLD_ALERTS):
        delete_path(spark, path)
    delete_path(spark, f"{CHECKPOINTS}/stream/silver_gold")
    log.info("REBUILD: đã xoá silver/gold và checkpoint — xử lý lại từ bronze")


class LagListener(StreamingQueryListener):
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
        pass


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = spark_session("smart-money-pipeline")
    spark.conf.set("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "12"))
    if os.environ.get("SOURCE") != "files":
        spark.streams.addListener(LagListener())
        spark.streams.addListener(metrics.MetricsListener())
        metrics.serve()
    if REBUILD:
        rebuild(spark)
    ensure_bronze(spark)
    gold.enable_cdf(spark, GOLD_ALERTS)
    ingest = start_ingest(spark)
    if AVAILABLE_NOW:
        for q in ingest:
            q.awaitTermination()
        start_refine(spark).awaitTermination()
        return
    refine = start_refine(spark)
    log.info("đã khởi động %d query: %s", len(ingest) + 1, [q.name for q in [*ingest, refine]])
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
