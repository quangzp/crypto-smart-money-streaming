from __future__ import annotations

import os

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from smplatform.processing.common.settings import KEYSPACE


def bucket_col(interval: str, ts: Column) -> Column:
    fmt = {"1d": "yyyy", "1h": "yyyy-MM"}.get(interval, "yyyy-MM-dd")
    return F.date_format(ts, fmt)


def to_metric_points(df: DataFrame, interval: str) -> DataFrame:
    return df.select(
        "metric",
        "entity",
        F.lit(interval).alias("interval"),
        bucket_col(interval, F.col("ts")).alias("bucket"),
        "ts",
        F.col("value").cast("double").alias("value"),
    )


def write_cassandra(df: DataFrame, table: str) -> None:
    df.write.format("org.apache.spark.sql.cassandra").options(table=table, keyspace=KEYSPACE).mode(
        "append"
    ).save()


def spark_session(app: str) -> SparkSession:
    builder = SparkSession.builder.appName(app)
    if os.environ.get("CASSANDRA_PASSWORD"):
        builder = builder.config("spark.cassandra.auth.password", os.environ["CASSANDRA_PASSWORD"])
    return builder.getOrCreate()


def table_exists(spark: SparkSession, path: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def delete_path(spark: SparkSession, path: str) -> None:
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).delete(p, True)


def delta_append(
    df: DataFrame, path: str, app_id: str, version: int, partition: str | None = None
) -> None:
    w = df.write.format("delta").mode("append").option("txnAppId", app_id)
    w = w.option("txnVersion", version)
    if partition:
        w = w.partitionBy(partition)
    w.save(path)
