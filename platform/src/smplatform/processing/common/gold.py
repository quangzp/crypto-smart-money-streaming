from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from smplatform.processing.common.io import table_exists
from smplatform.processing.common.rules import alert_rule, exact_sum, flow_legs, severity

KEY = ["tx_hash", "log_index"]
POINT_KEY = "t.metric = s.metric AND t.entity = s.entity AND t.ts = s.ts"


def clean(batch: DataFrame) -> DataFrame:
    w = Window.partitionBy(*KEY).orderBy("ingest_ts")
    return (
        batch.where(F.col("tx_hash").isNotNull() & (F.col("amount_d") > 0))
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .drop("_rn")
    )


def new_rows(spark: SparkSession, batch: DataFrame, silver_path: str) -> DataFrame:
    if not table_exists(spark, silver_path):
        return batch
    dates = [r.date for r in batch.select("date").distinct().collect()]
    existing = (
        spark.read.format("delta").load(silver_path).where(F.col("date").isin(dates)).select(*KEY)
    )
    return batch.join(existing, KEY, "left_anti")


def flows(enriched: DataFrame) -> tuple[DataFrame, DataFrame]:
    legs = flow_legs(enriched)
    hourly = legs.groupBy("metric", "entity", F.date_trunc("hour", "ts").alias("ts")).agg(
        exact_sum(F.col("v")).alias("value")
    )
    daily = legs.groupBy("metric", "entity", F.date_trunc("day", "ts").alias("ts")).agg(
        exact_sum(F.col("v")).alias("value")
    )
    return hourly, daily


def whale_ratio(enriched: DataFrame) -> DataFrame:
    inflow = (
        flow_legs(enriched)
        .where(F.col("metric") == "exchange_inflow")
        .withColumn("ts", F.date_trunc("day", "ts"))
    )
    w = Window.partitionBy("entity", "ts").orderBy(F.col("v").desc())
    return (
        inflow.withColumn("rn", F.row_number().over(w))
        .groupBy("entity", "ts")
        .agg(
            (exact_sum(F.when(F.col("rn") <= 10, F.col("v"))) / exact_sum(F.col("v"))).alias(
                "value"
            )
        )
        .select(F.lit("exchange_whale_ratio").alias("metric"), "entity", "ts", "value")
    )


def reserve(netflow: DataFrame, baselines: dict[str, float]) -> DataFrame:
    total = sum(baselines.values())
    base = (
        F.create_map(
            *[x for k, v in {**baselines, "all": total}.items() for x in (F.lit(k), F.lit(v))]
        )
        if baselines
        else F.create_map(F.lit("all"), F.lit(0.0))
    )
    w = (
        Window.partitionBy("entity")
        .orderBy("ts")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return netflow.where(F.col("metric") == "exchange_netflow").select(
        F.lit("exchange_reserve").alias("metric"),
        "entity",
        "ts",
        (F.sum("value").over(w) + F.coalesce(base[F.col("entity")], F.lit(0.0))).alias("value"),
    )


def merge_points(spark: SparkSession, path: str, df: DataFrame) -> None:
    df = df.select("metric", "entity", "ts", F.col("value").cast("double").alias("value"))
    if not table_exists(spark, path):
        df.write.format("delta").mode("append").save(path)
        return
    from delta.tables import DeltaTable

    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(df.alias("s"), POINT_KEY)
        .whenMatchedUpdate(set={"value": "s.value"})
        .whenNotMatchedInsertAll()
        .execute()
    )


def refresh_metrics(
    spark: SparkSession,
    silver_path: str,
    dates: list[dt.date],
    enrich_fn,
    baselines: dict[str, float],
    paths: tuple[str, str],
) -> dt.date:
    path_1h, path_1d = paths
    day0 = min(dates)
    silver = spark.read.format("delta").load(silver_path).where(F.col("date").isin(dates))
    enriched = enrich_fn(silver).cache()
    hourly, daily = flows(enriched)
    merge_points(spark, path_1h, hourly)
    merge_points(spark, path_1d, daily.unionByName(whale_ratio(enriched)))
    enriched.unpersist()

    since = F.lit(str(day0)).cast("timestamp")
    for path in (path_1h, path_1d):
        netflow = spark.read.format("delta").load(path).where(F.col("metric") == "exchange_netflow")
        merge_points(spark, path, reserve(netflow, baselines).where(F.col("ts") >= since))
    return day0


def changed_points(spark: SparkSession, path: str, day0: dt.date) -> DataFrame:
    return (
        spark.read.format("delta")
        .load(path)
        .where(F.col("ts") >= F.lit(str(day0)).cast("timestamp"))
    )


def alert_rows(enriched: DataFrame) -> DataFrame:
    return enriched.where(alert_rule()).select(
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


def enable_cdf(spark: SparkSession, path: str) -> None:
    """Ensure Delta Change Data Feed (CDF) is enabled on the table."""
    if not table_exists(spark, path):
        return
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES delta.`{path}`").collect()}
    if props.get("delta.enableChangeDataFeed") != "true":
        spark.sql(
            f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )


def merge_alerts(spark: SparkSession, path: str, alerts: DataFrame) -> None:
    if not table_exists(spark, path):
        (
            alerts.write.format("delta")
            .option("delta.enableChangeDataFeed", "true")
            .mode("append")
            .save(path)
        )
        return
    from delta.tables import DeltaTable

    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(alerts.alias("s"), "t.tx_hash = s.tx_hash AND t.log_index = s.log_index")
        .whenNotMatchedInsertAll()
        .execute()
    )


def reconcile_alerts(
    spark: SparkSession,
    silver_path: str,
    gold_alerts_path: str,
    labels_df: DataFrame,
    start_date: dt.date | None = None,
    end_date: dt.date | None = None,
    dry_run: bool = True,
) -> int:
    """Find and optionally backfill any alerts present in Silver that are missing in Gold."""
    from smplatform.processing.common.labels import enrich

    if not table_exists(spark, silver_path):
        return 0
    df = spark.read.format("delta").load(silver_path)
    if start_date:
        df = df.where(F.col("date") >= F.lit(str(start_date)).cast("date"))
    if end_date:
        df = df.where(F.col("date") <= F.lit(str(end_date)).cast("date"))
    enriched = enrich(df, labels_df)
    candidate_alerts = alert_rows(enriched)
    if not table_exists(spark, gold_alerts_path):
        missing = candidate_alerts
    else:
        existing = spark.read.format("delta").load(gold_alerts_path).select(*KEY)
        missing = candidate_alerts.join(existing, KEY, "left_anti")
    count = missing.count()
    if not dry_run and count > 0:
        merge_alerts(spark, gold_alerts_path, missing)
    return count


def dump_totals(alerts: DataFrame) -> DataFrame:
    return (
        alerts.groupBy(F.col("from_entity").alias("entity"))
        .agg(F.count("*").alias("alerts"), exact_sum(F.col("value_usd")).alias("value_usd"))
        .withColumn("updated_at", F.current_timestamp())
    )


def wallet_legs(enriched: DataFrame) -> DataFrame:
    def side(me: str, other: str, direction: str) -> DataFrame:
        o = "to" if other == "to_address" else "from"
        return enriched.select(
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

    return side("from_address", "to_address", "out").unionByName(
        side("to_address", "from_address", "in")
    )


def compact(spark: SparkSession, paths: list[str]) -> None:
    from delta.tables import DeltaTable

    for path in paths:
        if table_exists(spark, path):
            DeltaTable.forPath(spark, path).optimize().executeCompaction()


def vacuum(spark: SparkSession, paths: list[str], retain_hours: int) -> None:
    from delta.tables import DeltaTable

    for path in paths:
        if table_exists(spark, path):
            DeltaTable.forPath(spark, path).vacuum(retain_hours)
