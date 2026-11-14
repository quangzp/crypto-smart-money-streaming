"""Bộ luật chất lượng dùng chung (2026-10-16): bản ghi gốc Data API v3 → silver / quarantine.

Một bộ luật duy nhất cho cả hai luồng: **luồng Batching** (job silver đọc bronze — bronze giữ mọi
bản ghi, không lọc) và **luồng Real-time** (job stream đọc Kafka — listener chỉ chuyển tiếp, không
kiểm tra). Không còn quality gate ở bước thu thập.

- ``parse_raw``: cột ``payload`` (JSON một transfer như Data API trả về — 10 field) → cột typed,
  PERMISSIVE + ``_corrupt_record``.
- ``classify``: gán lý do loại theo thứ tự ưu tiên (luật đầu danh sách thắng), tính ``amount``
  chính xác (decimal), join giá ngày (``prices_daily``) → (silver đúng ``SILVER_SCHEMA`` — Transfer
  v1 + ``dedup_key`` + ``date``, quarantine). Không có giá ⇒ quarantine ``missing_price``: sửa bảng
  giá rồi dựng lại silver là bắt lại được (trước đây ra ``value_usd = 0``).

Ngữ nghĩa giá khớp ``ingest/prices.py::PriceTable`` (để kết quả trùng bản cũ): giá theo ngày UTC
của ``block_time``; ngày nằm ngoài bảng ⇒ stablecoin = 1.0, token khác lấy giá gần nhất (sau ngày
cuối: giá ngày cuối; trước ngày đầu: giá ngày đầu).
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
STABLECOINS = ("USDT", "USDC")
MAX_DECIMALS = 18  # amount lưu decimal(38,18): token whitelist có decimals ≤ 18
SILVER_SCHEMA_VERSION = "v1"
SILVER_SOURCE = "rpc"

RAW_FIELDS = (
    "tx_hash",
    "log_index",
    "block_number",
    "block_time",
    "from_address",
    "to_address",
    "token_symbol",
    "token_address",
    "amount_raw",
    "decimals",
)
RAW_JSON_SCHEMA = StructType(
    [
        StructField("tx_hash", StringType(), True),
        StructField("log_index", LongType(), True),
        StructField("block_number", LongType(), True),
        StructField("block_time", LongType(), True),
        StructField("from_address", StringType(), True),
        StructField("to_address", StringType(), True),
        StructField("token_symbol", StringType(), True),
        StructField("token_address", StringType(), True),
        StructField("amount_raw", StringType(), True),
        StructField("decimals", LongType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)
_REQUIRED = (
    "tx_hash",
    "log_index",
    "block_number",
    "block_time",
    "from_address",
    "token_symbol",
    "amount_raw",
    "decimals",
)
_JSON_KEYS_MAP = MapType(StringType(), StringType())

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
PRICES_SCHEMA = "token_symbol string, date string, price_usd double"


def parse_raw(df: DataFrame, payload_col: str = "payload") -> DataFrame:
    """Cột payload (JSON một transfer) → cột typed + giữ payload gốc (``raw_payload``)."""
    return df.select(
        F.col(payload_col).alias("raw_payload"),
        F.from_json(
            F.col(payload_col),
            RAW_JSON_SCHEMA,
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ).alias("t"),
    ).select("raw_payload", "t.*")


def _amount() -> Column:
    """``amount_raw / 10^decimals`` chính xác: chèn dấu thập phân rồi cast decimal(38,18)."""
    # lpad của Spark CẮT chuỗi dài hơn độ dài đích ⇒ chỉ đệm tới max(len, decimals + 1)
    padded = "lpad(amount_raw, greatest(length(amount_raw), cast(decimals as int) + 1), '0')"
    cut = f"length({padded}) - cast(decimals as int)"
    text = F.when(F.col("decimals") == 0, F.col("amount_raw")).otherwise(
        F.expr(f"concat(substring({padded}, 1, {cut}), '.', substring({padded}, {cut} + 1))")
    )
    return text.cast(DecimalType(38, 18))


def _rules() -> list[tuple[str, Column]]:
    """(lý do, điều kiện LOẠI) — thứ tự = độ ưu tiên khi gán lý do."""
    missing = F.lit(False)
    for name in _REQUIRED:
        missing = missing | F.col(name).isNull()
    key_count = F.size(F.from_json(F.col("raw_payload"), _JSON_KEYS_MAP))
    amount = F.col("amount")
    return [
        ("invalid_json_or_schema", F.col("_corrupt_record").isNotNull()),
        ("missing_required_field", missing),
        ("unexpected_field", key_count != F.lit(len(RAW_FIELDS))),
        ("unknown_token_symbol", ~F.col("token_symbol").isin(list(TOKEN_WHITELIST))),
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
        ("bad_amount_raw", ~F.col("amount_raw").rlike(DECIMAL_DIGITS_PATTERN)),
        ("bad_decimals", (F.col("decimals") < 0) | (F.col("decimals") > MAX_DECIMALS)),
        ("bad_amount", amount.isNull()),
        ("amount_must_be_positive", amount <= F.lit(0)),
        (
            "token_address_mismatch",
            ((F.col("token_symbol") == F.lit("ETH")) & F.col("token_address").isNotNull())
            | ((F.col("token_symbol") != F.lit("ETH")) & F.col("token_address").isNull()),
        ),
    ]


def _reject_reason() -> Column:
    case = F.lit(None).cast(StringType())
    for reason, condition in reversed(_rules()):
        case = F.when(condition, F.lit(reason)).otherwise(case)
    return case


def _quarantine(df: DataFrame) -> DataFrame:
    payload = F.coalesce(F.col("_corrupt_record"), F.col("raw_payload"))
    return df.select(
        F.sha2(payload, 256).alias("quarantine_key"), F.col("reason"), payload.alias("payload")
    )


def price_lookup(df: DataFrame, prices: DataFrame) -> DataFrame:
    """Thêm ``price_usd`` theo (token, ngày UTC); ngoài bảng: stablecoin 1.0, khác giá gần nhất."""
    exact = prices.select(
        F.col("token_symbol").alias("p_token"),
        F.col("date").alias("p_date"),
        F.col("price_usd").alias("p_exact"),
    )
    bounds = prices.groupBy(F.col("token_symbol").alias("b_token")).agg(
        F.min("date").alias("b_first"),
        F.max("date").alias("b_last"),
        F.min_by("price_usd", "date").alias("b_first_price"),
        F.max_by("price_usd", "date").alias("b_last_price"),
    )
    joined = df.join(
        F.broadcast(exact),
        (F.col("token_symbol") == F.col("p_token")) & (F.col("date") == F.col("p_date")),
        "left",
    ).join(F.broadcast(bounds), F.col("token_symbol") == F.col("b_token"), "left")
    price = F.coalesce(
        F.col("p_exact"),
        F.when(F.col("token_symbol").isin(list(STABLECOINS)), F.lit(1.0)),
        F.when(F.col("date") > F.col("b_last"), F.col("b_last_price")),
        F.when(F.col("date") < F.col("b_first"), F.col("b_first_price")),
    )
    return joined.withColumn("price_usd", price).drop(
        "p_token",
        "p_date",
        "p_exact",
        "b_token",
        "b_first",
        "b_last",
        "b_first_price",
        "b_last_price",
    )


def classify(parsed: DataFrame, prices: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Đã ``parse_raw`` → (silver theo ``SILVER_SCHEMA``, quarantine theo ``QUARANTINE_SCHEMA``)."""
    flagged = (
        parsed.withColumn("amount", _amount())
        .withColumn("reason", _reject_reason())
        .withColumn("date", F.substring(F.from_unixtime(F.col("block_time")), 1, 10))
    )
    structurally_ok = flagged.filter(F.col("reason").isNull())
    priced = price_lookup(structurally_ok, prices)
    has_price = priced.filter(F.col("price_usd").isNotNull())
    no_price = priced.filter(F.col("price_usd").isNull()).withColumn(
        "reason", F.lit("missing_price")
    )
    silver = (
        has_price.withColumn("dedup_key", F.concat_ws(":", F.col("tx_hash"), F.col("log_index")))
        .withColumn("schema_version", F.lit(SILVER_SCHEMA_VERSION))
        .withColumn("source", F.lit(SILVER_SOURCE))
        .withColumn("value_usd", F.col("amount").cast(DoubleType()) * F.col("price_usd"))
        .select(*[f.name for f in SILVER_SCHEMA.fields])
    )
    quarantine = _quarantine(flagged.filter(F.col("reason").isNotNull())).unionByName(
        _quarantine(no_price)
    )
    return silver, quarantine
