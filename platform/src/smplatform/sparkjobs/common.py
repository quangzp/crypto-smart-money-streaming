"""Biểu thức Spark dùng chung cho stream (speed layer) và batch (batch layer).

Cùng định nghĩa với ``smplatform.metrics.core`` (reference Python) → kiểm chéo được 3 đường tính.
"""

from __future__ import annotations

import os

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from smplatform.labels import load_registry
from smplatform.metrics.core import ALERT_THRESHOLD_USD, CRITICAL_USD

LAKE = os.environ.get("LAKE_ROOT", "s3a://lakehouse/lake")  # MinIO (S3A)
CHECKPOINTS = os.environ.get("CHECKPOINT_ROOT", "s3a://lakehouse/checkpoints")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka.smart-money.svc.cluster.local:9092")
KEYSPACE = os.environ.get("CASSANDRA_KEYSPACE", "smart_money")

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


def labels_df(spark: SparkSession) -> DataFrame:
    """Label Registry (~170 dòng) → DataFrame nhỏ để BROADCAST join (tránh shuffle bảng transfer
    lớn).
    """
    reg = load_registry()
    rows = [(a, reg.get(a).entity_name, reg.get(a).entity_type) for a in reg.addresses()]
    return spark.createDataFrame(rows, "address string, entity_name string, entity_type string")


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


def is_internal() -> Column:
    return (F.col("from_entity") == F.col("to_entity")) & (F.col("from_entity") != "")


def alert_rule(threshold: float = ALERT_THRESHOLD_USD) -> Column:
    return (
        (F.col("from_type") == "FUND_MM")
        & (F.col("to_type") == "CEX")
        & (F.col("value_usd") >= threshold)
        & (F.col("from_entity") != F.col("to_entity"))
    )


def severity() -> Column:
    return F.when(F.col("value_usd") >= CRITICAL_USD, "CRITICAL").otherwise("HIGH")


def flow_legs(df: DataFrame) -> DataFrame:
    """1 transfer → các "chân" (metric, entity, value); thêm bản sao entity='all' để có tổng.

    Cùng quy tắc với metrics.core.compute_points (loại chuyển nội bộ cùng thực thể).
    """
    ext = ~is_internal()
    amt = F.col("amount_d")

    def leg(cond: Column, metric: str, entity: Column, value: Column) -> Column:
        return F.when(
            cond, F.struct(F.lit(metric).alias("metric"), entity.alias("entity"), value.alias("v"))
        )

    legs = F.array(
        leg(ext & (F.col("to_type") == "CEX"), "exchange_inflow", F.col("to_entity"), amt),
        leg(ext & (F.col("from_type") == "CEX"), "exchange_outflow", F.col("from_entity"), amt),
        leg(ext & (F.col("to_type") == "CEX"), "exchange_netflow", F.col("to_entity"), amt),
        leg(ext & (F.col("from_type") == "CEX"), "exchange_netflow", F.col("from_entity"), -amt),
        leg(ext & (F.col("to_type") == "FUND_MM"), "fund_inflow", F.col("to_entity"), amt),
        leg(ext & (F.col("from_type") == "FUND_MM"), "fund_outflow", F.col("from_entity"), amt),
        leg(ext & (F.col("to_type") == "FUND_MM"), "fund_netflow", F.col("to_entity"), amt),
        leg(ext & (F.col("from_type") == "FUND_MM"), "fund_netflow", F.col("from_entity"), -amt),
        leg(
            (F.col("from_type") == "FUND_MM") & (F.col("to_type") == "CEX") & ~is_internal(),
            "fund_to_exchange",
            F.col("from_entity"),
            amt,
        ),
        leg(alert_rule(), "whale_alerts", F.lit("all"), F.lit(1.0)),
    )
    exploded = (
        df.where(F.col("token_symbol") == "ETH")
        .select("ts", F.explode(legs).alias("leg"))
        .where(F.col("leg").isNotNull())
    )
    return exploded.select(
        "ts",
        F.col("leg.metric").alias("metric"),
        F.explode(F.array_distinct(F.array(F.col("leg.entity"), F.lit("all")))).alias("entity"),
        F.col("leg.v").alias("v"),
    )


def bucket_col(interval: str, ts: Column) -> Column:
    fmt = {"1d": "yyyy", "1h": "yyyy-MM"}.get(interval, "yyyy-MM-dd")
    return F.date_format(ts, fmt)


def to_metric_points(df: DataFrame, interval: str) -> DataFrame:
    """(metric, entity, ts, value) → hàng của bảng Cassandra metric_points."""
    return df.select(
        "metric",
        "entity",
        F.lit(interval).alias("interval"),
        bucket_col(interval, F.col("ts")).alias("bucket"),
        "ts",
        F.col("value").cast("double").alias("value"),
    )


def write_cassandra(df: DataFrame, table: str) -> None:
    """Upsert (Cassandra ghi theo PRIMARY KEY → ghi lại cùng batch là idempotent)."""
    df.write.format("org.apache.spark.sql.cassandra").options(table=table, keyspace=KEYSPACE).mode(
        "append"
    ).save()


def spark_session(app: str) -> SparkSession:
    builder = SparkSession.builder.appName(app)
    if os.environ.get("CASSANDRA_PASSWORD"):
        builder = builder.config("spark.cassandra.auth.password", os.environ["CASSANDRA_PASSWORD"])
    return builder.getOrCreate()
