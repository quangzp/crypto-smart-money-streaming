"""Silver job entrypoint — đường chính xác: bronze → làm sạch + dedup → silver Delta.

Nguồn là **bronze Delta** (đọc tăng dần, AD9); xóa checkpoint + silver rồi chạy lại là dựng
lại silver identical từ bronze, không cần Kafka. Bản hỏng → quarantine.

Chạy:
    python -m smplatform.batch.silver.job --source-uri s3://bronze/transfers \
        --silver-uri s3://silver/transfers --available-now

Cấu hình qua CLI hoặc env (12-factor): ``BRONZE_URI`` (hoặc ``STREAM_SOURCE_URI``),
``STREAM_SOURCE_FORMAT`` (``delta`` | ``synthetic``), ``SILVER_URI``,
``STREAM_CHECKPOINT_URI``, ``STREAM_QUARANTINE_URI``, ``MAX_FILES_PER_TRIGGER``,
``STREAM_TRIGGER_INTERVAL``, ``STREAM_AVAILABLE_NOW``.

Spark session + jars Delta + MinIO: ``smplatform.spark``.
"""

from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from smplatform.batch.silver.sink import make_batch_writer
from smplatform.batch.silver.source import DELTA_FORMAT, SYNTHETIC_FORMAT, StreamSourceConfig
from smplatform.spark import build_spark_session, to_spark_uri

DEFAULT_SILVER_URI = "data/silver/transfers"
DEFAULT_CHECKPOINT_URI = "data/checkpoints/stream-silver"
DEFAULT_QUARANTINE_URI = "data/silver/quarantine"


def run_stream_job(
    spark: SparkSession,
    source: StreamSourceConfig,
    silver_uri: str,
    checkpoint_uri: str,
    quarantine_uri: str,
    trigger_interval: str | None = None,
    available_now: bool = False,
) -> StreamingQuery:
    """Dựng và chạy streaming query; trả về StreamingQuery đã start."""
    from smplatform.batch.silver.source import build_source

    writer = make_batch_writer(spark, to_spark_uri(silver_uri), to_spark_uri(quarantine_uri))
    query = (
        build_source(spark, source)
        .writeStream.outputMode("append")
        .foreachBatch(writer)
        .option("checkpointLocation", to_spark_uri(checkpoint_uri))
    )
    if available_now:
        query = query.trigger(availableNow=True)
    elif trigger_interval:
        query = query.trigger(processingTime=trigger_interval)
    print(
        f"[stream] source={source.format} uri={source.uri} silver={silver_uri} "
        f"checkpoint={checkpoint_uri} quarantine={quarantine_uri} "
        f"available_now={available_now} trigger={trigger_interval or 'asap'}",
        flush=True,
    )
    started = query.start()
    started.awaitTermination()
    return started


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="smplatform.batch.silver.job",
        description="Bronze → silver (Spark Structured Streaming)",
    )
    parser.add_argument(
        "--source-format",
        default=os.environ.get("STREAM_SOURCE_FORMAT", DELTA_FORMAT),
        choices=[DELTA_FORMAT, SYNTHETIC_FORMAT],
    )
    parser.add_argument(
        "--source-uri",
        default=os.environ.get("STREAM_SOURCE_URI") or os.environ.get("BRONZE_URI", ""),
        help="bảng bronze (delta) hoặc thư mục JSON (synthetic)",
    )
    parser.add_argument("--silver-uri", default=os.environ.get("SILVER_URI", DEFAULT_SILVER_URI))
    parser.add_argument(
        "--checkpoint-uri",
        default=os.environ.get("STREAM_CHECKPOINT_URI", DEFAULT_CHECKPOINT_URI),
    )
    parser.add_argument(
        "--quarantine-uri",
        default=os.environ.get("STREAM_QUARANTINE_URI", DEFAULT_QUARANTINE_URI),
    )
    parser.add_argument(
        "--max-files-per-trigger",
        type=int,
        default=int(os.environ["MAX_FILES_PER_TRIGGER"])
        if os.environ.get("MAX_FILES_PER_TRIGGER")
        else None,
    )
    parser.add_argument("--trigger-interval", default=os.environ.get("STREAM_TRIGGER_INTERVAL"))
    parser.add_argument(
        "--available-now",
        action="store_true",
        default=os.environ.get("STREAM_AVAILABLE_NOW", "").lower() in ("1", "true"),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    source = StreamSourceConfig(
        format=args.source_format,
        uri=args.source_uri,
        max_files_per_trigger=args.max_files_per_trigger,
    )
    spark = build_spark_session("sm-stream-silver")
    try:
        run_stream_job(
            spark,
            source,
            args.silver_uri,
            args.checkpoint_uri,
            args.quarantine_uri,
            trigger_interval=args.trigger_interval,
            available_now=args.available_now,
        )
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
