from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

TRANSFER_SCHEMA = T.StructType(
    [
        T.StructField("schema_version", T.StringType()),
        T.StructField("tx_hash", T.StringType()),
        T.StructField("log_index", T.IntegerType()),
        T.StructField("block_number", T.LongType()),
        T.StructField("block_time", T.LongType()),
        T.StructField("from_address", T.StringType()),
        T.StructField("to_address", T.StringType()),
        T.StructField("token_symbol", T.StringType()),
        T.StructField("token_address", T.StringType()),
        T.StructField("amount", T.StringType()),
        T.StructField("amount_raw", T.StringType()),
        T.StructField("price_usd", T.DoubleType()),
        T.StructField("value_usd", T.DoubleType()),
        T.StructField("source", T.StringType()),
    ]
)


MARKET_SCHEMA = T.StructType(
    [
        T.StructField("metric", T.StringType()),
        T.StructField("ts", T.LongType()),
        T.StructField("value", T.DoubleType()),
        T.StructField("symbol", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("interval", T.StringType()),
    ]
)


def parse_transfers(kafka_df: DataFrame) -> DataFrame:
    parsed = kafka_df.select(
        F.from_json(F.col("value").cast("string"), TRANSFER_SCHEMA).alias("t"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("ingest_ts"),
    )
    return (
        parsed.select("t.*", "kafka_partition", "kafka_offset", "ingest_ts")
        .withColumn("ts", F.col("block_time").cast("timestamp"))
        .withColumn("date", F.to_date("ts"))
        .withColumn("amount_d", F.col("amount").cast("double"))
    )
