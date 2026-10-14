"""Stream job entrypoint (T2.3): Kafka ``transfers.v1`` → silver Delta.

Chạy:
    python -m smplatform.stream.job --source-format kafka \
        --source-uri broker:9092 --silver-uri s3a://bronze/../silver ...

Cấu hình qua CLI hoặc env (12-factor, cùng phong cách poller):
``KAFKA_BOOTSTRAP``, ``STREAM_SOURCE_FORMAT``, ``STREAM_SOURCE_URI``,
``SILVER_URI``, ``STREAM_CHECKPOINT_URI``, ``STREAM_QUARANTINE_URI``,
``MAX_OFFSETS_PER_TRIGGER``, ``STREAM_TRIGGER_INTERVAL``.

Spark session: Delta 3.x (extension + DeltaCatalog), timezone UTC (bắt buộc
cho ``date``/event-time determinism). Jars Delta: ``SPARK_DELTA_JARS`` (đường
dẫn local — không cần mạng) hoặc ``configure_spark_with_delta_pip`` (CI);
``SPARK_EXTRA_PACKAGES`` (Kafka, hadoop-aws) áp dụng ở cả hai trường hợp.
Checkpoint có thể là ``s3a://`` (MinIO): đặt ``MINIO_ENDPOINT`` để tự gắn
fs.s3a.* ; URI ``s3://`` được chuẩn hóa thành ``s3a://``.
"""

from __future__ import annotations

import argparse
import glob
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from smplatform.ingest.sink import TOPIC_TRANSFERS
from smplatform.stream.silver import make_batch_writer
from smplatform.stream.source import KAFKA_FORMAT, SYNTHETIC_FORMAT, StreamSourceConfig

DEFAULT_SILVER_URI = "data/silver/transfers"
DEFAULT_CHECKPOINT_URI = "data/checkpoints/stream-silver"
DEFAULT_QUARANTINE_URI = "data/silver/quarantine"

DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"


def local_delta_jars() -> str | None:
    """Jars Delta local từ ``SPARK_DELTA_JARS`` (file/dir, phân tách pathsep) — None nếu trống."""
    raw = os.environ.get("SPARK_DELTA_JARS", "")
    if not raw:
        return None
    paths: list[str] = []
    for chunk in raw.split(os.pathsep):
        if not chunk:
            continue
        if os.path.isdir(chunk):
            paths.extend(sorted(glob.glob(os.path.join(chunk, "*.jar"))))
        elif os.path.exists(chunk):
            paths.append(chunk)
    return os.pathsep.join(paths) if paths else None


def extra_packages() -> list[str]:
    """Maven coordinates từ ``SPARK_EXTRA_PACKAGES`` (phân tách dấu phẩy) — Kafka, hadoop-aws."""
    raw = os.environ.get("SPARK_EXTRA_PACKAGES", "")
    return [pkg.strip() for pkg in raw.split(",") if pkg.strip()]


def configure_jars(builder: SparkSession.Builder) -> SparkSession.Builder:
    """Gắn jar Delta + extra packages vào builder.

    - ``SPARK_DELTA_JARS`` đặt (Windows dev, không mạng): Delta qua classpath local;
      extra packages (nếu có) vẫn resolve qua ``spark.jars.packages`` — trước đây bị
      bỏ qua, job đọc Kafka/MinIO thiếu connector.
    - Không đặt (CI/cluster): ``configure_spark_with_delta_pip`` gộp Delta + extra packages.
    """
    extra = extra_packages()
    jars = local_delta_jars()
    if jars:
        builder = builder.config("spark.driver.extraClassPath", jars)
        builder = builder.config("spark.executor.extraClassPath", jars)
        if extra:
            builder = builder.config("spark.jars.packages", ",".join(extra))
        return builder
    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder, extra_packages=extra or None)


def to_spark_uri(uri: str) -> str:
    """Spark dùng scheme ``s3a://`` cho S3/MinIO (delta-rs dùng ``s3://``)."""
    if uri.startswith("s3://"):
        return "s3a://" + uri[len("s3://") :]
    return uri


def apply_minio_conf(builder: SparkSession.Builder) -> SparkSession.Builder:
    """Gắn fs.s3a.* từ env MinIO (đặt ``MINIO_ENDPOINT``); không có → builder nguyên trạng."""
    endpoint = os.environ.get("MINIO_ENDPOINT")
    if not endpoint:
        return builder
    allow_http = os.environ.get("MINIO_ALLOW_HTTP", "true").lower() == "true"
    creds = (
        (
            "spark.hadoop.fs.s3a.access.key",
            os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        ),
        (
            "spark.hadoop.fs.s3a.secret.key",
            os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        ),
        ("spark.hadoop.fs.s3a.endpoint", endpoint),
        ("spark.hadoop.fs.s3a.path.style.access", "true"),
        ("spark.hadoop.fs.s3a.connection.ssl.enabled", "false" if allow_http else "true"),
    )
    for key, value in creds:
        builder = builder.config(key, value)
    return builder


def build_spark_session(app_name: str = "sm-stream-silver") -> SparkSession:
    # python worker của JVM phải đúng interpreter đang chạy (Windows hay dính
    # stub "python" của Microsoft Store trên PATH)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", DELTA_EXTENSION)
        .config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)
        .config(
            "spark.sql.shuffle.partitions",
            os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"),
        )
        .config("spark.ui.enabled", os.environ.get("SPARK_UI_ENABLED", "false"))
        .config("spark.log.level", os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    )
    builder = apply_minio_conf(builder)
    return configure_jars(builder).getOrCreate()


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
    from smplatform.stream.source import build_source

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
        prog="smplatform.stream.job", description="Spark Structured Streaming → silver"
    )
    parser.add_argument(
        "--source-format",
        default=os.environ.get("STREAM_SOURCE_FORMAT", KAFKA_FORMAT),
        choices=[KAFKA_FORMAT, SYNTHETIC_FORMAT],
    )
    parser.add_argument(
        "--source-uri",
        default=os.environ.get("STREAM_SOURCE_URI") or os.environ.get("KAFKA_BOOTSTRAP", ""),
    )
    parser.add_argument("--topic", default=os.environ.get("STREAM_TOPIC", TOPIC_TRANSFERS))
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
        "--max-offsets-per-trigger",
        type=int,
        default=int(os.environ["MAX_OFFSETS_PER_TRIGGER"])
        if os.environ.get("MAX_OFFSETS_PER_TRIGGER")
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
        topic=args.topic,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
    )
    spark = build_spark_session()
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
