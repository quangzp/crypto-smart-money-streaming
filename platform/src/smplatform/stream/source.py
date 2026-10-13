"""Nguồn stream (T2.3): Kafka ``transfers.v1`` (production) hoặc SyntheticSource.

SyntheticSource = file-stream đọc thư mục JSON (mỗi file một payload) — dùng
cho test kill -9 và dev end-to-end không cần broker. Cả hai nguồn trả về
DataFrame cột ``payload`` (JSON string) để pipeline parse/ghi như nhau.

Backpressure (AD7): ``max_offsets_per_trigger`` → ``maxOffsetsPerTrigger``
(Kafka); SyntheticSource map sang ``maxFilesPerTrigger``.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smplatform.ingest.sink import TOPIC_TRANSFERS

KAFKA_FORMAT = "kafka"
SYNTHETIC_FORMAT = "synthetic"


@dataclass(frozen=True)
class StreamSourceConfig:
    format: str = KAFKA_FORMAT  # "kafka" | "synthetic"
    uri: str = ""  # kafka: bootstrap servers; synthetic: thư mục JSON
    topic: str = TOPIC_TRANSFERS
    starting_offsets: str = "earliest"
    max_offsets_per_trigger: int | None = None
    fail_on_data_loss: bool = True

    def __post_init__(self) -> None:
        if self.format not in (KAFKA_FORMAT, SYNTHETIC_FORMAT):
            raise ValueError(f"source format không hỗ trợ: {self.format!r}")
        if not self.uri:
            raise ValueError("source uri là bắt buộc (bootstrap hoặc thư mục)")


def build_source(spark: SparkSession, config: StreamSourceConfig) -> DataFrame:
    """Tạo streaming DataFrame cột ``payload`` (JSON string) theo config nguồn."""
    reader = spark.readStream
    if config.format == KAFKA_FORMAT:
        kafka = (
            reader.format(KAFKA_FORMAT)
            .option("kafka.bootstrap.servers", config.uri)
            .option("subscribe", config.topic)
            .option("startingOffsets", config.starting_offsets)
            .option("failOnDataLoss", "true" if config.fail_on_data_loss else "false")
        )
        if config.max_offsets_per_trigger is not None:
            kafka = kafka.option("maxOffsetsPerTrigger", str(config.max_offsets_per_trigger))
        return kafka.load().select(F.col("value").cast("string").alias("payload"))
    files = reader.format("text")
    if config.max_offsets_per_trigger is not None:
        files = files.option("maxFilesPerTrigger", str(config.max_offsets_per_trigger))
    return files.load(config.uri).select(F.col("value").cast("string").alias("payload"))
