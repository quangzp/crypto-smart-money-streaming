"""``g_baseline`` — ngưỡng động z-score (T3.3b, AD10, ``gold.md`` §1B.2).

Dân số: transfer FUND_MM → CEX (khác entity) trong ``baseline.window_days`` ngày gần nhất tính tới
``block_time`` lớn nhất của silver (event-time — không dùng đồng hồ máy). Với mỗi (entity,
giờ-trong-ngày UTC): gộp tổng ``value_usd`` theo **từng ngày** (các ô ngày-giờ có dữ liệu), rồi lấy
``median_usd`` và ``mad_usd`` (median của |tổng − median|) trên các ngày đó; ``sample_days`` là số
ngày có dữ liệu — dưới ``baseline.min_sample_days`` thì ``rules.baseline.apply_z_score`` không phát
z-score. Median/MAD chính xác (``percentile``), không xấp xỉ.

Bảng ghi **nguyên khối** (overwrite một version Delta) và **chỉ ghi khi nội dung đổi** — stream nạp
lại theo version Delta (T3.1) không bị đánh thức thừa. Giới hạn đã biết: baseline *hiện hành* áp
cho mọi alert của lần chạy (chưa as-of theo thời điểm alert) và ô ngày-giờ của chính alert nằm trong
dân số; đối soát as-of thuộc T3.3c.

Chạy riêng:
    python -m smbatch.baseline.job --silver-uri data/lake/batch/silver/transfers \
        --gold-uri data/lake/batch/gold
(``batch.gold.job`` tự làm mới baseline sau registry, trước khi tính alert.)
"""

from __future__ import annotations

import argparse
import os
import sys

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smbatch.envfile import load_env_file
from smbatch.rules.baseline import SECONDS_PER_DAY, day_index, hour_of_day
from smbatch.rules.schema import G_BASELINE_SCHEMA, GoldConfig, load_config
from smbatch.rules.transform import exact_sum_usd
from smbatch.spark import to_spark_uri

BASELINE_TABLE = "baseline"
COLUMNS = tuple(f.name for f in G_BASELINE_SCHEMA.fields)


def baseline_uri(gold_uri: str) -> str:
    return f"{gold_uri.rstrip('/')}/{BASELINE_TABLE}"


def compute_baseline(enriched_df: DataFrame, config: GoldConfig) -> DataFrame:
    """Enriched silver → ``g_baseline`` theo ``G_BASELINE_SCHEMA`` (rỗng nếu chưa có dữ liệu)."""
    through = enriched_df.agg(F.max("block_time")).first()[0]
    if through is None:
        return enriched_df.sparkSession.createDataFrame([], G_BASELINE_SCHEMA)
    start = int(through) - config.baseline_window_days * SECONDS_PER_DAY
    hourly = (
        enriched_df.filter(
            (F.col("from_entity_type") == F.lit("FUND_MM"))
            & (F.col("to_entity_type") == F.lit("CEX"))
            & (F.col("from_entity_key") != F.col("to_entity_key"))
            & (F.col("block_time") > F.lit(start))
        )
        .groupBy(
            F.col("from_entity_key").alias("entity_key"),
            day_index(F.col("block_time")).alias("day"),
            hour_of_day(F.col("block_time")).alias("hour_of_day"),
        )
        .agg(exact_sum_usd(F.col("value_usd")).alias("hourly_usd"))
    )
    keys = ["entity_key", "hour_of_day"]
    medians = hourly.groupBy(*keys).agg(
        F.expr("percentile(hourly_usd, 0.5)").alias("median_usd"),
        F.count(F.lit(1)).alias("sample_days"),
    )
    mads = (
        hourly.join(medians, keys)
        .withColumn("abs_dev", F.abs(F.col("hourly_usd") - F.col("median_usd")))
        .groupBy(*keys)
        .agg(F.expr("percentile(abs_dev, 0.5)").alias("mad_usd"))
    )
    return (
        medians.join(mads, keys)
        .withColumn("window_days", F.lit(config.baseline_window_days).cast("long"))
        .withColumn("computed_through_ts", F.lit(int(through)).cast("long"))
        .select(*COLUMNS)
    )


def _history(spark: SparkSession, uri: str) -> list[tuple]:
    if not DeltaTable.isDeltaTable(spark, uri):
        return []
    rows = spark.read.format("delta").load(uri).select(*COLUMNS).collect()
    return sorted(tuple(r) for r in rows)


def refresh_baseline(
    spark: SparkSession, enriched_df: DataFrame, gold_uri: str, config: GoldConfig
) -> tuple[DataFrame, dict[str, int]]:
    """Tính lại ``g_baseline``, ghi nguyên khối nếu đổi; trả về (bảng baseline, thống kê)."""
    computed = compute_baseline(enriched_df, config)
    rows = sorted(tuple(r) for r in computed.select(*COLUMNS).collect())
    table = spark.createDataFrame(rows, G_BASELINE_SCHEMA)
    uri = to_spark_uri(baseline_uri(gold_uri))
    changed = _history(spark, uri) != rows
    if changed:
        table.write.format("delta").mode("overwrite").save(uri)
    stats = {
        "baseline_cells": len(rows),
        "baseline_measurable": sum(
            r[4] >= config.baseline_min_sample_days and r[3] > 0 for r in rows
        ),
        "baseline_written": int(changed),
    }
    print(f"[baseline] {stats}", flush=True)
    return table, stats


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="smbatch.baseline.job", description="Baseline z-score (median/MAD)"
    )
    parser.add_argument(
        "--silver-uri", default=os.environ.get("SILVER_URI", "data/lake/batch/silver/transfers")
    )
    parser.add_argument("--gold-uri", default=os.environ.get("GOLD_URI", "data/lake/batch/gold"))
    parser.add_argument("--registry", default=os.environ.get("SEED_ADDRESSES"))
    parser.add_argument("--manual-labels", default=os.environ.get("MANUAL_LABELS"))
    parser.add_argument("--config", default=os.environ.get("GOLD_CONFIG"))
    return parser


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    args = build_parser().parse_args(argv)
    from smbatch.registry.job import refresh_registry
    from smbatch.rules.transform import enrich
    from smbatch.spark import build_spark_session

    spark = build_spark_session("sm-baseline")
    try:
        config = load_config(args.config)
        silver_df = spark.read.format("delta").load(to_spark_uri(args.silver_uri))
        registry, _ = refresh_registry(
            spark, silver_df, args.gold_uri, config, args.registry, args.manual_labels
        )
        refresh_baseline(spark, enrich(silver_df, registry), args.gold_uri, config)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
