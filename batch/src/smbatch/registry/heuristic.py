"""Heuristic deposit address (T3.3a, AD10 — ``gold.md`` §1B.1).

Ví **không nhãn**, đã nhận tiền từ bên ngoài, rồi chuyển tiếp vào hot wallet của **một** sàn
≥ N lần trong T giờ ⇒ nhãn ``CEX`` với ``entity_key`` của sàn đó (deposit address, đúng định nghĩa
"Hot/Deposit Wallets" ở ``BUSINESS.md`` §2.1). ``valid_from_ts`` = ``block_time`` của lần chuyển
tiếp thứ N trong cửa sổ đầu tiên đạt ngưỡng — trước thời điểm đó giao dịch tới ví này chưa được
coi là nạp sàn (event-time, không nhìn trước).

N, T đọc từ ``config/gold.yaml`` (``registry.deposit_min_forwards``, ``deposit_window_hours``).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from smplatform.rules.schema import GoldConfig

DEPOSIT_COLUMNS = (
    "address",
    "entity_key",
    "entity_name",
    "entity_type",
    "label_source",
    "confidence",
    "valid_from_ts",
    "forwards",
)


def deposit_labels(silver_df: DataFrame, base_labels: DataFrame, config: GoldConfig) -> DataFrame:
    """Silver + nhãn gốc (seed / nhãn tay: ``address, entity_key, entity_name, entity_type``) →
    DataFrame deposit address theo ``DEPOSIT_COLUMNS``.

    - Hot wallet = nhãn gốc ``entity_type = CEX`` (không dùng deposit đã suy ra — tránh lan chuỗi).
    - Chỉ xét ví gửi **chưa có nhãn gốc**; ví đạt ngưỡng ở hơn một sàn bị bỏ (không rõ sàn).
    - Phải có ít nhất một giao dịch **nhận** trước ``valid_from_ts`` ("nhận từ bên ngoài").
    - ``confidence = min(1, số lần chuyển tiếp / 2N)``.
    """
    n = config.deposit_min_forwards
    hot = base_labels.filter(F.col("entity_type") == "CEX").select(
        F.col("address").alias("hot_address"), "entity_key"
    )
    forwards = (
        silver_df.join(F.broadcast(hot), F.col("to_address") == F.col("hot_address"))
        .join(
            F.broadcast(base_labels.select(F.col("address").alias("labelled"))),
            F.col("from_address") == F.col("labelled"),
            "left_anti",
        )
        .select(F.col("from_address").alias("address"), "entity_key", "block_time")
    )
    in_window = (
        Window.partitionBy("address", "entity_key")
        .orderBy("block_time")
        .rangeBetween(-config.deposit_window_seconds, 0)
    )
    qualified = (
        forwards.withColumn("n_in_window", F.count(F.lit(1)).over(in_window))
        .groupBy("address", "entity_key")
        .agg(
            F.min(F.when(F.col("n_in_window") >= n, F.col("block_time"))).alias("valid_from_ts"),
            F.count(F.lit(1)).alias("forwards"),
        )
        .filter(F.col("valid_from_ts").isNotNull())
    )
    one_exchange = (
        qualified.groupBy("address")
        .agg(F.count(F.lit(1)).alias("n_exchanges"))
        .filter(F.col("n_exchanges") == 1)
        .select("address")
    )
    inbound = silver_df.select(
        F.col("to_address").alias("in_address"), F.col("block_time").alias("in_time")
    )
    received_before = qualified.join(one_exchange, "address").join(
        inbound,
        (F.col("address") == F.col("in_address")) & (F.col("in_time") <= F.col("valid_from_ts")),
        "left_semi",
    )
    return received_before.select(
        "address",
        "entity_key",
        F.concat(F.col("entity_key"), F.lit(" deposit")).alias("entity_name"),
        F.lit("CEX").alias("entity_type"),
        F.lit("deposit_heuristic").alias("label_source"),
        F.least(F.lit(1.0), F.col("forwards") / F.lit(2.0 * n)).alias("confidence"),
        "valid_from_ts",
        "forwards",
    )
