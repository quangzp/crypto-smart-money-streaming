"""Schema + parse/validation của job silver (T2.3).

Transfer v1 (JSON trên Kafka ``transfers.v1``) → DataFrame silver. Parse bằng
``from_json`` PERMISSIVE kèm ``_corrupt_record``; validation cấu trúc bằng SQL
expression (phiên bản nhẹ của contract pydantic — hợp đồng sâu nằm ở quality
gate của poller, stream chỉ tự vệ trước record hỏng).

Row sai → bảng quarantine (``payload`` + ``reason``) — tương đương DLQ ở tầng
stream. Row đúng → silver (Delta, partition ``date``) kèm ``dedup_key`` dùng
cho idempotent sink (AD2).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

ADDRESS_PATTERN = r"^0x[0-9a-f]{40}$"
TX_HASH_PATTERN = r"^0x[0-9a-f]{64}$"
DECIMAL_DIGITS_PATTERN = r"^[0-9]+$"
TOKEN_WHITELIST = ("ETH", "USDT", "USDC", "WBTC")
SOURCES = ("etherscan", "rpc", "synthetic", "replay")
SCHEMA_VERSION = "v1"

TRANSFER_V1_JSON_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), False),
        StructField("tx_hash", StringType(), False),
        StructField("log_index", LongType(), False),
        StructField("block_number", LongType(), False),
        StructField("block_time", LongType(), False),
        StructField("from_address", StringType(), False),
        StructField("to_address", StringType(), True),
        StructField("token_symbol", StringType(), False),
        StructField("token_address", StringType(), True),
        StructField("amount", StringType(), False),
        StructField("amount_raw", StringType(), False),
        StructField("price_usd", DoubleType(), False),
        StructField("value_usd", DoubleType(), False),
        StructField("source", StringType(), False),
        StructField("_corrupt_record", StringType(), True),
    ]
)

SILVER_SCHEMA = StructType(
    [
        StructField("dedup_key", StringType(), False),
        StructField("schema_version", StringType(), False),
        StructField("tx_hash", StringType(), False),
        StructField("log_index", LongType(), False),
        StructField("block_number", LongType(), False),
        StructField("block_time", LongType(), False),
        StructField("from_address", StringType(), False),
        StructField("to_address", StringType(), True),
        StructField("token_symbol", StringType(), False),
        StructField("token_address", StringType(), True),
        StructField("amount", DecimalType(38, 18), False),
        StructField("amount_raw", StringType(), False),
        StructField("price_usd", DoubleType(), False),
        StructField("value_usd", DoubleType(), False),
        StructField("source", StringType(), False),
        StructField("date", StringType(), False),
    ]
)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("quarantine_key", StringType(), False),
        StructField("reason", StringType(), False),
        StructField("payload", StringType(), False),
    ]
)

_REQUIRED_FIELDS = (
    "schema_version",
    "tx_hash",
    "log_index",
    "block_number",
    "block_time",
    "from_address",
    "token_symbol",
    "amount",
    "amount_raw",
    "price_usd",
    "value_usd",
    "source",
)

# from_json bỏ qua field thừa (khác pydantic extra=forbid) → kiểm bằng số key
# top-level của payload; 14 = số field Transfer v1 (không tính _corrupt_record).
TRANSFER_V1_FIELD_COUNT = len(TRANSFER_V1_JSON_SCHEMA.fields) - 1
_JSON_KEYS_MAP = MapType(StringType(), StringType())


def _validation_rules() -> list[tuple[str, Column]]:
    """(reason, điều kiện LOẠI) — thứ tự = độ ưu tiên khi gán reason."""
    amount = F.col("amount").cast(DecimalType(38, 18))
    key_count = F.size(F.from_json(F.col("raw_payload"), _JSON_KEYS_MAP))
    missing = F.lit(False)
    for field_name in _REQUIRED_FIELDS:
        missing = missing | F.col(field_name).isNull()
    return [
        ("invalid_json_or_schema", F.col("_corrupt_record").isNotNull()),
        ("missing_required_field", missing),
        ("unexpected_field", key_count != F.lit(TRANSFER_V1_FIELD_COUNT)),
        ("wrong_schema_version", F.col("schema_version") != F.lit(SCHEMA_VERSION)),
        ("unknown_token_symbol", ~F.col("token_symbol").isin(list(TOKEN_WHITELIST))),
        ("unknown_source", ~F.col("source").isin(list(SOURCES))),
        ("bad_tx_hash", ~F.col("tx_hash").rlike(TX_HASH_PATTERN)),
        ("bad_from_address", ~F.col("from_address").rlike(ADDRESS_PATTERN)),
        (
            "bad_to_address",
            F.col("to_address").isNotNull() & ~F.col("to_address").rlike(ADDRESS_PATTERN),
        ),
        (
            "bad_token_address",
            F.col("token_address").isNotNull() & ~F.col("token_address").rlike(ADDRESS_PATTERN),
        ),
        ("bad_amount", amount.isNull()),
        ("bad_amount_raw", ~F.col("amount_raw").rlike(DECIMAL_DIGITS_PATTERN)),
        ("amount_must_be_positive", amount <= F.lit(0)),
        ("negative_price", F.col("price_usd") < F.lit(0.0)),
        ("negative_value_usd", F.col("value_usd") < F.lit(0.0)),
        (
            "token_address_mismatch",
            ((F.col("token_symbol") == F.lit("ETH")) & F.col("token_address").isNotNull())
            | ((F.col("token_symbol") != F.lit("ETH")) & F.col("token_address").isNull()),
        ),
    ]


def parse_json(batch_df: DataFrame, payload_col: str = "payload") -> DataFrame:
    """Batch DataFrame có cột payload (JSON string) → row v1 + giữ payload gốc."""
    return batch_df.select(
        F.col(payload_col).alias("raw_payload"),
        F.from_json(
            F.col(payload_col),
            TRANSFER_V1_JSON_SCHEMA,
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ).alias("t"),
    ).select("raw_payload", "t.*")


def _reject_reason() -> Column:
    # dựng ngược để rule đầu danh sách nằm ngoài cùng = ưu tiên cao nhất
    case = F.lit(None).cast(StringType())
    for reason, condition in reversed(_validation_rules()):
        case = F.when(condition, F.lit(reason)).otherwise(case)
    return case


def classify(parsed_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """DataFrame đã parse qua ``parse_json`` → (silver_df, quarantine_df).

    silver_df đủ SILVER_SCHEMA (dedup_key = ``tx_hash:log_index``, date từ
    block_time UTC); quarantine_df đủ QUARANTINE_SCHEMA (payload gốc + reason).
    """
    amount = F.col("amount").cast(DecimalType(38, 18))
    flagged = parsed_df.withColumn("reason", _reject_reason())
    valid = (
        flagged.filter(F.col("reason").isNull())
        .withColumn("dedup_key", F.concat_ws(":", F.col("tx_hash"), F.col("log_index")))
        .withColumn("amount", amount)
        .withColumn("date", F.substring(F.from_unixtime(F.col("block_time")), 1, 10))
        .select(*[f.name for f in SILVER_SCHEMA.fields])
    )
    invalid = flagged.filter(F.col("reason").isNotNull()).select(
        F.sha2(F.coalesce(F.col("_corrupt_record"), F.col("raw_payload")), 256).alias(
            "quarantine_key"
        ),
        F.col("reason"),
        F.coalesce(F.col("_corrupt_record"), F.col("raw_payload")).alias("payload"),
    )
    return valid, invalid
