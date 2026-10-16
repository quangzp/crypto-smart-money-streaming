"""Nguồn của job silver: bronze v2 Delta (luồng Batching, AD9) hoặc SyntheticSource.

**Silver suy ra từ bronze** (T3.0d phần b): Spark đọc bronze tăng dần (``readStream`` Delta,
bronze là append-only nên mỗi commit mới = các file mới), nên dựng lại silver = xóa
checkpoint + silver rồi chạy lại trên bronze — không cần Kafka.

Bronze v2 giữ nguyên JSON của từng transfer (cột ``payload``, bản ghi gốc Data API — kể cả bản
hỏng), nên nguồn chỉ chọn cột này; ``rules.quality.parse_raw`` + ``classify`` lo phần kiểm tra
và gắn giá. Cùng cột ``payload`` này là đầu vào của job stream Real-time (message Kafka).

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


@dataclass(frozen=True)
class StreamSourceConfig:
    format: str = DELTA_FORMAT  # "delta" (bronze v2) | "synthetic"
    uri: str = ""  # delta: URI bảng bronze; synthetic: thư mục JSON
    max_files_per_trigger: int | None = None

    def __post_init__(self) -> None:
        if self.format not in (DELTA_FORMAT, SYNTHETIC_FORMAT):
            raise ValueError(f"source format không hỗ trợ: {self.format!r}")
        if not self.uri:
            raise ValueError("source uri là bắt buộc (bảng bronze hoặc thư mục)")


def build_source(spark: SparkSession, config: StreamSourceConfig) -> DataFrame:
    """Tạo streaming DataFrame cột ``payload`` (JSON string) theo config nguồn."""
    reader = spark.readStream
    if config.max_files_per_trigger is not None:
        reader = reader.option("maxFilesPerTrigger", str(config.max_files_per_trigger))
    if config.format == DELTA_FORMAT:
        return reader.format("delta").load(to_spark_uri(config.uri)).select("payload")
    return (
        reader.format("text")
        .load(config.uri)
        .select(F.col("value").cast("string").alias("payload"))
    )
