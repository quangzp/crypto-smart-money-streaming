"""Rút lại trong gold (T3.3c, ``gold.md`` §2.3) — đổi trạng thái, không xóa dòng.

Dòng ``final`` của lần chạy trước không còn trong kết quả mới ⇒ giữ nguyên giá trị cũ, đổi
``signal_state = 'retracted'`` + ``retract_reason``; gold job MERGE chung với kết quả mới. Dòng
``retracted`` xuất hiện lại ở lần sau ⇒ kết quả mới (``final``) ghi đè. Dòng đã ``retracted``
mà vẫn vắng thì không đụng (giữ lý do lần đầu).

Lý do của alert lấy từ chính giao dịch trong dữ liệu mới (đã enrich as-of), theo thứ tự rule xét:
``source_missing`` (không còn trong silver) → ``label_changed`` (phía gửi không còn FUND_MM) →
``same_entity`` → ``not_cex_destination`` → ``price_revised`` (dưới ngưỡng vì giá đổi) →
``below_threshold`` (dưới ngưỡng, giá không đổi — ngưỡng trong config đổi). Cửa sổ netflow vắng
nghĩa là entity không còn giao dịch nào trong cửa sổ đó ⇒ ``no_transactions``.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _retracted(missing: DataFrame, reason, columns: list[str]) -> DataFrame:
    return (
        missing.withColumn("signal_state", F.lit("retracted"))
        .withColumn("retract_reason", reason)
        .select(*columns)
    )


def retract_alerts(previous: DataFrame, alerts: DataFrame, enriched: DataFrame) -> DataFrame:
    """Alert ``final`` cũ vắng trong ``alerts`` mới → dòng ``retracted`` kèm lý do."""
    missing = previous.filter(F.col("signal_state") == "final").join(
        alerts.select("alert_id"), "alert_id", "left_anti"
    )
    now = enriched.select(
        F.concat_ws(":", F.col("tx_hash"), F.col("log_index")).alias("alert_id"),
        F.lit(True).alias("now_present"),
        F.col("from_entity_type").alias("now_from_type"),
        F.col("from_entity_key").alias("now_from_key"),
        F.col("to_entity_type").alias("now_to_type"),
        F.col("to_entity_key").alias("now_to_key"),
        F.col("price_usd").alias("now_price_usd"),
    )
    joined = missing.join(now, "alert_id", "left")
    reason = (
        F.when(F.col("now_present").isNull(), F.lit("source_missing"))
        .when(
            F.col("now_from_type").isNull() | (F.col("now_from_type") != F.lit("FUND_MM")),
            F.lit("label_changed"),
        )
        .when(F.col("now_from_key") == F.col("now_to_key"), F.lit("same_entity"))
        .when(
            F.col("now_to_type").isNull() | (F.col("now_to_type") != F.lit("CEX")),
            F.lit("not_cex_destination"),
        )
        .when(F.col("now_price_usd") != F.col("price_usd"), F.lit("price_revised"))
        .otherwise(F.lit("below_threshold"))
    )
    return _retracted(joined, reason, alerts.columns)


def retract_windows(previous: DataFrame, windows: DataFrame, keys: list[str]) -> DataFrame:
    """Cửa sổ netflow ``final`` cũ vắng trong kết quả mới → ``retracted`` / ``no_transactions``."""
    missing = previous.filter(F.col("signal_state") == "final").join(
        windows.select(*keys), keys, "left_anti"
    )
    return _retracted(missing, F.lit("no_transactions"), windows.columns)
