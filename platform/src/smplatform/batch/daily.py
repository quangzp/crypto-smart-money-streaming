"""BATCH LAYER — tính lại (restate) toàn bộ chỉ số từ bronze: nguồn sự thật cuối cùng của Lambda.

Speed layer có thể sai tạm thời (dữ liệu đến trễ quá watermark bị bỏ khỏi cửa sổ, bản ghi trùng
ngoài cửa sổ dedup). Job này đọc LẠI toàn bộ bronze bất biến và ghi đè số chính thức:

1. bronze → silver: dedup ``row_number() over (partition by tx_hash, log_index order by ingest_ts)``
   + lọc hợp lệ → Delta partition theo ``date`` + bảng Parquet BUCKETED (16 bucket theo
   from_address)
   qua Hive Metastore (Delta không hỗ trợ bucketBy) — join theo ví sau đó không cần shuffle
2. flows 1h/1d (cùng ``flow_legs`` với stream)
3. Exchange Reserve = cumulative sum (window ``rowsBetween(unboundedPreceding, currentRow)``) + số
dư nền
4. Whale Ratio = top-10 khoản nạp / tổng nạp mỗi ngày (window ``row_number`` theo ngày)
5. HHI (Herfindahl) độ tập trung dòng nạp — pandas UDAF (hàm tổng hợp tùy biến)
6. Pivot netflow ngày × sàn (pivot) + unpivot lại bằng ``stack`` để kiểm tra
7. Hồ sơ ví, dòng tiền ví theo ngày, top-20 đối tác (window rank)

Chạy hằng ngày bởi Airflow (DAG ``smart_money_daily``); ``--full`` = tính lại từ đầu.
"""

from __future__ import annotations

import logging
import os

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from smplatform.metrics.core import load_baselines
from smplatform.sparkjobs.common import (
    LAKE,
    alert_rule,
    enrich,
    flow_legs,
    labels_df,
    severity,
    spark_session,
    to_metric_points,
    write_cassandra,
)

log = logging.getLogger("batch")
SINK = os.environ.get("SINK", "cassandra")


def build_silver(spark: SparkSession) -> DataFrame:
    bronze = spark.read.format("delta").load(f"{LAKE}/bronze/transfers")
    w = Window.partitionBy("tx_hash", "log_index").orderBy("ingest_ts")
    silver = (
        bronze.where(F.col("tx_hash").isNotNull() & (F.col("amount_d") > 0))
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .drop("_rn")
    )
    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy(
        "date"
    ).save(f"{LAKE}/silver/transfers")
    silver = spark.read.format("delta").load(f"{LAKE}/silver/transfers")
    if os.environ.get("HIVE_BUCKETING", "1") == "1":
        spark.sql("CREATE DATABASE IF NOT EXISTS smart_money")
        (
            silver.write.mode("overwrite")
            .format("parquet")
            .bucketBy(16, "from_address")
            .sortBy("from_address")
            .saveAsTable("smart_money.transfers_by_sender")
        )
    return silver


def hourly_daily_flows(enriched: DataFrame) -> tuple[DataFrame, DataFrame]:
    legs = flow_legs(enriched).cache()  # dùng 2 lần (1h, 1d) → cache tránh tính lại explode
    hourly = legs.groupBy("metric", "entity", F.date_trunc("hour", "ts").alias("ts")).agg(
        F.sum("v").alias("value")
    )
    daily = legs.groupBy("metric", "entity", F.date_trunc("day", "ts").alias("ts")).agg(
        F.sum("v").alias("value")
    )
    return hourly, daily


def reserve(flows: DataFrame, baselines: dict[str, float]) -> DataFrame:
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
    return (
        flows.where(F.col("metric") == "exchange_netflow")
        .withColumn("value", F.sum("value").over(w) + F.coalesce(base[F.col("entity")], F.lit(0.0)))
        .withColumn("metric", F.lit("exchange_reserve"))
    )


def whale_ratio(enriched: DataFrame) -> DataFrame:
    inflow = (
        flow_legs(enriched)
        .where(F.col("metric") == "exchange_inflow")
        .withColumn("ts", F.date_trunc("day", "ts"))
    )
    w = Window.partitionBy("entity", "ts").orderBy(F.col("v").desc())
    ranked = inflow.withColumn("rn", F.row_number().over(w))
    return (
        ranked.groupBy("entity", "ts")
        .agg((F.sum(F.when(F.col("rn") <= 10, F.col("v"))) / F.sum("v")).alias("value"))
        .withColumn("metric", F.lit("exchange_whale_ratio"))
    )


@F.pandas_udf(
    T.DoubleType()
)  # kiểu object (không phải chuỗi DDL) → định nghĩa được trước khi có SparkSession
def hhi(amounts: pd.Series) -> float:
    """UDAF: chỉ số Herfindahl–Hirschman = Σ(tỷ trọng²) — 1 = một ví chiếm toàn bộ dòng nạp."""
    total = amounts.sum()
    return float(((amounts / total) ** 2).sum()) if total else 0.0


def inflow_concentration(enriched: DataFrame) -> DataFrame:
    deposits = enriched.where(
        (F.col("token_symbol") == "ETH")
        & (F.col("to_type") == "CEX")
        & (F.col("from_entity") != F.col("to_entity"))
    )
    per_wallet = deposits.groupBy(F.date_trunc("day", "ts").alias("ts"), "from_address").agg(
        F.sum("amount_d").alias("a")
    )
    return (
        per_wallet.groupBy("ts")
        .agg(hhi("a").alias("value"))
        .select(
            F.lit("exchange_inflow_hhi").alias("metric"),
            F.lit("all").alias("entity"),
            "ts",
            "value",
        )
    )


def netflow_pivot(daily: DataFrame) -> DataFrame:
    """Pivot: mỗi sàn thành một cột (ma trận ngày × sàn) — dùng cho báo cáo / biểu đồ chồng."""
    ex = daily.where((F.col("metric") == "exchange_netflow") & (F.col("entity") != "all"))
    names = sorted(r.entity for r in ex.select("entity").distinct().collect())
    pivot = ex.groupBy("ts").pivot("entity", names).agg(F.first("value")).fillna(0.0).orderBy("ts")
    # Unpivot ngược lại bằng stack → phải ra đúng số dòng gốc (kiểm tra tính đúng của pivot)
    stack = (
        f"stack({len(names)}, " + ", ".join(f"'{n}', `{n}`" for n in names) + ") as (entity, value)"
    )
    back = pivot.select("ts", F.expr(stack)).where("value != 0")
    log.info(
        "pivot %d sàn · unpivot %d dòng / gốc %d dòng",
        len(names),
        back.count(),
        ex.where("value != 0").count(),
    )
    return pivot


def wallets(enriched: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame]:
    out_leg = enriched.select(
        F.col("from_address").alias("address"),
        F.lit("out").alias("dir"),
        F.col("to_address").alias("cp"),
        F.col("to_entity").alias("cp_entity"),
        F.col("to_type").alias("cp_type"),
        "ts",
        "token_symbol",
        "amount_d",
        "value_usd",
    )
    in_leg = enriched.select(
        F.col("to_address").alias("address"),
        F.lit("in").alias("dir"),
        F.col("from_address").alias("cp"),
        F.col("from_entity").alias("cp_entity"),
        F.col("from_type").alias("cp_type"),
        "ts",
        "token_symbol",
        "amount_d",
        "value_usd",
    )
    legs = out_leg.unionByName(in_leg).cache()

    by_token = legs.groupBy("address", "dir", "token_symbol").agg(F.sum("amount_d").alias("amt"))
    maps = by_token.groupBy("address").agg(
        F.map_from_entries(
            F.collect_list(F.when(F.col("dir") == "in", F.struct("token_symbol", "amt")))
        ).alias("in_amount"),
        F.map_from_entries(
            F.collect_list(F.when(F.col("dir") == "out", F.struct("token_symbol", "amt")))
        ).alias("out_amount"),
    )
    profile = (
        legs.groupBy("address")
        .agg(
            F.min("ts").alias("first_seen"),
            F.max("ts").alias("last_seen"),
            F.count("*").alias("tx_count"),
            F.sum(F.when(F.col("dir") == "in", F.col("value_usd")).otherwise(0)).alias("in_usd"),
            F.sum(F.when(F.col("dir") == "out", F.col("value_usd")).otherwise(0)).alias("out_usd"),
        )
        .join(maps, "address")  # cùng khóa, 2 phía đều lớn → sort-merge join
        .withColumn("updated_at", F.current_timestamp())
    )
    daily = legs.groupBy("address", F.to_date("ts").alias("day")).agg(
        F.sum(F.when(F.col("dir") == "in", F.col("value_usd")).otherwise(0)).alias("in_usd"),
        F.sum(F.when(F.col("dir") == "out", F.col("value_usd")).otherwise(0)).alias("out_usd"),
        F.sum(
            F.when(
                (F.col("dir") == "in") & (F.col("token_symbol") == "ETH"), F.col("amount_d")
            ).otherwise(0)
        ).alias("in_eth"),
        F.sum(
            F.when(
                (F.col("dir") == "out") & (F.col("token_symbol") == "ETH"), F.col("amount_d")
            ).otherwise(0)
        ).alias("out_eth"),
    )
    cp = legs.groupBy("address", "cp", "cp_entity", "cp_type").agg(
        F.count("*").alias("tx_count"), F.sum("value_usd").alias("volume_usd")
    )
    top = (
        cp.withColumn(
            "rank",
            F.row_number().over(Window.partitionBy("address").orderBy(F.col("volume_usd").desc())),
        )
        .where("rank <= 20")
        .select(
            "address",
            "rank",
            F.col("cp").alias("counterparty"),
            F.col("cp_entity").alias("entity_name"),
            F.col("cp_type").alias("entity_type"),
            "tx_count",
            "volume_usd",
        )
    )
    # giao dịch gần đây cho trang Wallet Check — giới hạn 50/ví, chỉ ví có nhãn + 5.000 ví lớn nhất
    # (ví lạ khối lượng nhỏ hàng trăm nghìn địa chỉ: không cần phục vụ ở lớp gold)
    volume = legs.groupBy("address").agg(F.sum("value_usd").alias("vol"))
    keep = volume.orderBy(F.col("vol").desc()).limit(5000).select("address")
    w_recent = Window.partitionBy("address").orderBy(F.col("ts").desc())
    recent = (
        legs.join(F.broadcast(keep), "address")
        .withColumn("rn", F.row_number().over(w_recent))
        .where("rn <= 50")
        .select(
            "address",
            "ts",
            F.col("dir").alias("direction"),
            F.col("cp").alias("counterparty"),
            F.col("cp_entity").alias("counterparty_entity"),
            F.col("cp_type").alias("counterparty_type"),
            F.col("token_symbol").alias("token"),
            F.col("amount_d").alias("amount"),
            "value_usd",
        )
    )
    return profile, daily, top, recent


def run(spark: SparkSession) -> dict:
    labels = labels_df(spark)
    silver = build_silver(spark)
    enriched = enrich(silver, labels).cache()
    baselines = load_baselines()

    hourly, daily = hourly_daily_flows(enriched)
    points_1h = hourly.unionByName(
        reserve(hourly, baselines).select("metric", "entity", "ts", "value")
    )
    points_1d = (
        daily.unionByName(reserve(daily, baselines).select("metric", "entity", "ts", "value"))
        .unionByName(whale_ratio(enriched).select("metric", "entity", "ts", "value"))
        .unionByName(inflow_concentration(enriched))
    )
    alerts = enriched.where(alert_rule()).select(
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
    profile, wallet_daily, counterparties, recent = wallets(enriched)
    labels_join = labels.select("address", "entity_name", "entity_type")
    profile = profile.join(F.broadcast(labels_join), "address", "left").fillna(
        {"entity_name": "", "entity_type": "UNKNOWN"}
    )

    # gold (cold, lịch sử đầy đủ) — Delta
    gold = {
        "metrics_1h": points_1h,
        "metrics_1d": points_1d,
        "alerts": alerts,
        "wallet_profile": profile,
        "wallet_daily": wallet_daily,
        "wallet_counterparties": counterparties,
        "wallet_recent": recent,
    }
    for name, df in gold.items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            f"{LAKE}/gold/{name}"
        )
    netflow_pivot(daily).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(f"{LAKE}/gold/netflow_by_exchange_pivot")

    # serving (hot) — Cassandra: GHI ĐÈ số tạm của speed layer bằng số chính thức
    if SINK == "cassandra":
        write_cassandra(to_metric_points(points_1h, "1h"), "metric_points")
        write_cassandra(to_metric_points(points_1d, "1d"), "metric_points")
        write_cassandra(points_1d.select("metric", "entity").distinct(), "metric_entities")
        write_cassandra(alerts, "alerts")
        write_cassandra(profile, "wallet_profile")
        write_cassandra(wallet_daily, "wallet_daily")
        write_cassandra(counterparties, "wallet_counterparties")

    stats = {
        "silver": silver.count(),
        "points_1h": points_1h.count(),
        "points_1d": points_1d.count(),
        "alerts": alerts.count(),
        "wallets": profile.count(),
    }
    log.info("batch xong: %s", stats)
    return stats


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    spark = spark_session("smart-money-daily")
    spark.conf.set(
        "spark.sql.adaptive.enabled", "true"
    )  # AQE: gộp partition nhỏ sau shuffle, xử lý skew
    print(run(spark))


if __name__ == "__main__":
    main()
