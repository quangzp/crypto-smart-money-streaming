from __future__ import annotations

import logging
import os

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from smplatform.processing.common.io import spark_session, to_metric_points, write_cassandra
from smplatform.processing.common.labels import enrich, infer_deposits, labels_df
from smplatform.processing.common.rules import exchange_inflow_cond
from smplatform.processing.common.settings import GOLD_METRICS_1D, LAKE, SILVER

log = logging.getLogger("wallets")
SINK = os.environ.get("SINK", "cassandra")


@F.pandas_udf(T.DoubleType())
def hhi(amounts: pd.Series) -> float:
    total = amounts.sum()
    return float(((amounts / total) ** 2).sum()) if total else 0.0


def inflow_concentration(enriched: DataFrame) -> DataFrame:
    deposits = enriched.where((F.col("token_symbol") == "ETH") & exchange_inflow_cond())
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
    ex = daily.where((F.col("metric") == "exchange_netflow") & (F.col("entity") != "all"))
    names = sorted(r.entity for r in ex.select("entity").distinct().collect())
    pivot = ex.groupBy("ts").pivot("entity", names).agg(F.first("value")).fillna(0.0).orderBy("ts")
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


def wallets(enriched: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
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
        .join(maps, "address")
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


def bucket_by_sender(spark: SparkSession, silver: DataFrame) -> None:
    if os.environ.get("HIVE_BUCKETING", "1") != "1":
        return
    spark.sql("CREATE DATABASE IF NOT EXISTS smart_money")
    (
        silver.write.mode("overwrite")
        .format("parquet")
        .bucketBy(16, "from_address")
        .sortBy("from_address")
        .saveAsTable("smart_money.transfers_by_sender")
    )


def overwrite(df: DataFrame, name: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        f"{LAKE}/gold/{name}"
    )


def run(spark: SparkSession) -> dict:
    silver = spark.read.format("delta").load(SILVER)
    deposits = infer_deposits(silver, labels_df(spark)).cache()
    overwrite(deposits, "deposit_addresses")
    labels = labels_df(spark).unionByName(deposits.select("address", "entity_name", "entity_type"))
    enriched = enrich(silver, labels).cache()

    profile, wallet_daily, counterparties, recent = wallets(enriched)
    labels_join = labels.select("address", "entity_name", "entity_type")
    profile = profile.join(F.broadcast(labels_join), "address", "left").fillna(
        {"entity_name": "", "entity_type": "UNKNOWN"}
    )
    hhi_points = inflow_concentration(enriched)
    daily = spark.read.format("delta").load(GOLD_METRICS_1D)

    outputs = {
        "wallet_profile": profile,
        "wallet_daily": wallet_daily,
        "wallet_counterparties": counterparties,
        "wallet_recent": recent,
        "inflow_hhi": hhi_points,
        "netflow_by_exchange_pivot": netflow_pivot(daily),
    }
    for name, df in outputs.items():
        overwrite(df, name)
    bucket_by_sender(spark, silver)

    if SINK == "cassandra":
        write_cassandra(profile, "wallet_profile")
        write_cassandra(wallet_daily, "wallet_daily")
        write_cassandra(counterparties, "wallet_counterparties")
        write_cassandra(to_metric_points(hhi_points, "1d"), "metric_points")

    stats = {
        "silver": silver.count(),
        "deposit_addresses": deposits.count(),
        "wallets": profile.count(),
    }
    log.info("batch ví xong: %s", stats)
    return stats


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    spark = spark_session("smart-money-wallets")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    print(run(spark))


if __name__ == "__main__":
    main()
