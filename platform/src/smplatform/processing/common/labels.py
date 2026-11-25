from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smplatform.core.flows import (
    CEX_DEPOSIT,
    DEPOSIT_MIN_USD,
    DEPOSIT_SHARE,
    DEPOSIT_TAG,
)
from smplatform.infra.config import load_registry
from smplatform.processing.common.io import table_exists
from smplatform.processing.common.rules import exact_sum
from smplatform.processing.common.settings import LAKE


def labels_df(spark: SparkSession) -> DataFrame:
    reg = load_registry()
    rows = [(a, reg.get(a).entity_name, reg.get(a).entity_type) for a in reg.addresses()]
    return spark.createDataFrame(rows, "address string, entity_name string, entity_type string")


def infer_deposits(silver: DataFrame, labels: DataFrame) -> DataFrame:
    known = labels.select(F.col("address").alias("from_address"))
    cex = labels.where("entity_type = 'CEX'").select(
        F.col("address").alias("to_address"), F.col("entity_name").alias("cex")
    )
    per = (
        silver.join(F.broadcast(known), "from_address", "left_anti")
        .join(F.broadcast(cex), "to_address", "left")
        .groupBy("from_address")
        .agg(
            exact_sum(F.col("value_usd")).alias("out_total"),
            exact_sum(F.when(F.col("cex").isNotNull(), F.col("value_usd"))).alias("to_cex"),
            F.countDistinct("cex").alias("n_cex"),
            F.first("cex", ignorenulls=True).alias("entity_name"),
        )
    )
    return per.where(
        (F.col("n_cex") == 1)
        & (F.col("to_cex") >= DEPOSIT_MIN_USD)
        & (F.col("to_cex") >= DEPOSIT_SHARE * F.col("out_total"))
    ).select(
        F.col("from_address").alias("address"),
        "entity_name",
        F.lit(CEX_DEPOSIT).alias("entity_type"),
        F.lit(DEPOSIT_TAG).alias("source_tag"),
        "to_cex",
    )


def labels_with_deposits(spark: SparkSession) -> DataFrame:
    labels = labels_df(spark)
    path = f"{LAKE}/gold/deposit_addresses"
    if not table_exists(spark, path):
        return labels
    deposits = spark.read.format("delta").load(path)
    return labels.unionByName(deposits.select("address", "entity_name", "entity_type"))


def enrich(df: DataFrame, labels: DataFrame) -> DataFrame:
    f = labels.select(
        F.col("address").alias("_fa"),
        F.col("entity_name").alias("from_entity"),
        F.col("entity_type").alias("from_type"),
    )
    t = labels.select(
        F.col("address").alias("_ta"),
        F.col("entity_name").alias("to_entity"),
        F.col("entity_type").alias("to_type"),
    )
    return (
        df.join(F.broadcast(f), df.from_address == f._fa, "left")
        .join(F.broadcast(t), df.to_address == t._ta, "left")
        .drop("_fa", "_ta")
        .fillna({"from_entity": "", "to_entity": "", "from_type": "UNKNOWN", "to_type": "UNKNOWN"})
    )
