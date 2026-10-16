"""Z-score theo baseline per entity × giờ-trong-ngày (T3.3b, ``gold.md`` §1B.2).

Dùng chung cho hai luồng.

``g_baseline`` (batch ghi, ``batch/baseline``) giữ median/MAD tổng USD FUND_MM → CEX mỗi giờ của
từng entity. ``apply_z_score`` thêm cột ``z_score`` cho alert:

    z = (value_usd − median_usd) / (1.4826 · mad_usd)

``1.4826`` đưa MAD về cùng thang độ lệch chuẩn (với phân phối chuẩn). ``z_score`` là null khi không
có baseline cho (entity, giờ), khi ``sample_days`` dưới ngưỡng tối thiểu, hoặc khi ``mad_usd = 0``
(không đo được độ phân tán) — khi đó severity chỉ theo băng tuyệt đối (AD8-2). Luồng Real-time
(T3.1) nạp cùng bảng và gọi cùng hàm này nên ``provisional`` và ``final`` tính bằng một công thức.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from smplatform.rules.schema import GoldConfig

MAD_TO_SIGMA = 1.4826
SECONDS_PER_DAY = 86_400
SECONDS_PER_HOUR = 3_600


def hour_of_day(ts: Column) -> Column:
    """Giờ UTC 0–23 của epoch giây — không phụ thuộc múi giờ của Spark session."""
    return F.floor((ts % SECONDS_PER_DAY) / SECONDS_PER_HOUR).cast("long")


def day_index(ts: Column) -> Column:
    """Số ngày UTC kể từ epoch (khóa nhóm theo ngày)."""
    return F.floor(ts / SECONDS_PER_DAY).cast("long")


def apply_z_score(df: DataFrame, baseline: DataFrame | None, config: GoldConfig) -> DataFrame:
    """Thêm cột ``z_score`` (double, nullable) vào ``df``.

    ``df`` cần ``from_entity_key``, ``block_time``, ``value_usd``.

    ``baseline`` là ``g_baseline`` (nhỏ ⇒ broadcast); ``None`` ⇒ ``z_score`` toàn null.
    """
    if baseline is None:
        return df.withColumn("z_score", F.lit(None).cast("double"))
    base = F.broadcast(
        baseline.select(
            F.col("entity_key").alias("_b_entity"),
            F.col("hour_of_day").alias("_b_hour"),
            F.col("median_usd").alias("_b_median"),
            F.col("mad_usd").alias("_b_mad"),
            F.col("sample_days").alias("_b_days"),
        )
    )
    joined = df.join(
        base,
        (F.col("from_entity_key") == F.col("_b_entity"))
        & (hour_of_day(F.col("block_time")) == F.col("_b_hour")),
        "left",
    )
    measurable = (F.col("_b_days") >= F.lit(config.baseline_min_sample_days)) & (
        F.col("_b_mad") > F.lit(0.0)
    )
    z = F.when(
        measurable,
        (F.col("value_usd") - F.col("_b_median")) / (F.lit(MAD_TO_SIGMA) * F.col("_b_mad")),
    )
    return joined.withColumn("z_score", z.cast("double")).drop(
        "_b_entity", "_b_hour", "_b_median", "_b_mad", "_b_days"
    )
