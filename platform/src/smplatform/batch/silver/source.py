"""Nguồn của job silver: bronze Delta (đường chính xác, AD9) hoặc SyntheticSource.

**Silver suy ra từ bronze** (T3.0d phần b): Spark đọc bronze tăng dần (``readStream`` Delta,
bronze là append-only nên mỗi commit mới = các file mới), nên dựng lại silver = xóa
checkpoint + silver rồi chạy lại trên bronze — không cần Kafka.

Cả hai nguồn trả về DataFrame cột ``payload`` (JSON string Transfer v1) để pipeline
``parse_json → classify → write_batch`` dùng lại nguyên vẹn. Bronze → payload giữ **đủ 14
field kể cả null** (``ignoreNullFields=false``): luật ``unexpected_field`` đếm số key của
payload nên bỏ field null sẽ làm đếm sai.

SyntheticSource = file-stream đọc thư mục JSON (mỗi file một payload) — dùng cho test
kill -9 và dev end-to-end không cần bronze.

Backpressure (AD7): ``max_files_per_trigger`` → ``maxFilesPerTrigger`` (cả hai nguồn).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smplatform.spark import to_spark_uri

DELTA_FORMAT = "delta"
SYNTHETIC_FORMAT = "synthetic"

# 14 field Transfer v1 (không gồm cột phân vùng ``date`` của bronze)
TRANSFER_V1_COLUMNS = (
    "schema_version",
    "tx_hash",
    "log_index",
    "block_number",
    "block_time",
    "from_address",
    "to_address",
    "token_symbol",
    "token_address",
    "amount",
    "amount_raw",
    "price_usd",
    "value_usd",
    "source",
)


@dataclass(frozen=True)
class StreamSourceConfig:
    format: str = DELTA_FORMAT  # "delta" (bronze) | "synthetic"
    uri: str = ""  # delta: URI bảng bronze; synthetic: thư mục JSON
    max_files_per_trigger: int | None = None

    def __post_init__(self) -> None:
        if self.format not in (DELTA_FORMAT, SYNTHETIC_FORMAT):
            raise ValueError(f"source format không hỗ trợ: {self.format!r}")
        if not self.uri:
            raise ValueError("source uri là bắt buộc (bảng bronze hoặc thư mục)")


def bronze_payload(bronze_df: DataFrame) -> DataFrame:
    """Dòng bronze → cột ``payload`` JSON Transfer v1 (đủ 14 field, null giữ nguyên)."""
    row = F.struct(
        *[
            F.col(name).cast("string").alias(name) if name == "amount" else F.col(name)
            for name in TRANSFER_V1_COLUMNS
        ]
    )
    return bronze_df.select(F.to_json(row, {"ignoreNullFields": "false"}).alias("payload"))


def build_source(spark: SparkSession, config: StreamSourceConfig) -> DataFrame:
    """Tạo streaming DataFrame cột ``payload`` (JSON string) theo config nguồn."""
    reader = spark.readStream
    if config.max_files_per_trigger is not None:
        reader = reader.option("maxFilesPerTrigger", str(config.max_files_per_trigger))
    if config.format == DELTA_FORMAT:
        return bronze_payload(reader.format("delta").load(to_spark_uri(config.uri)))
    return (
        reader.format("text")
        .load(config.uri)
        .select(F.col("value").cast("string").alias("payload"))
    )
