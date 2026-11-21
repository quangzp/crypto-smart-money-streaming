"""Silver job entrypoint — luồng Batching: bronze v2 → kiểm tra + gắn giá + dedup → silver Delta.

Nguồn là **bronze v2 Delta** (đọc tăng dần, AD9; giữ mọi bản ghi, không lọc). Job áp bộ luật
``rules.quality`` (13 luật + ``missing_price``), join bảng giá ``prices_daily`` để tính
``value_usd``; bản hỏng/không có giá → quarantine. Xóa checkpoint + silver rồi chạy lại là dựng
lại silver identical từ bronze, không cần Kafka. Sửa giá ⇒ chạy lại price job rồi dựng lại silver.

Chạy:
    python -m smbatch.silver.job --source-uri s3://lakehouse/lake/batch/bronze/transfers \
        --prices-uri s3://lakehouse/lake/batch/gold/prices_daily \
        --silver-uri s3://lakehouse/lake/batch/silver/transfers --available-now

Cấu hình qua CLI hoặc env (12-factor): ``BRONZE_URI`` (hoặc ``STREAM_SOURCE_URI``),
``STREAM_SOURCE_FORMAT`` (``delta`` | ``synthetic``), ``PRICES_URI``, ``SILVER_URI``,
``STREAM_CHECKPOINT_URI``, ``STREAM_QUARANTINE_URI``, ``MAX_FILES_PER_TRIGGER``,
``STREAM_TRIGGER_INTERVAL``, ``STREAM_AVAILABLE_NOW``, ``STREAM_QUALITY_URI``.

Cổng chất lượng (D6): mỗi lượt ghi một dòng ``quality_runs`` (``rules.quality_gate``). Silver vẫn
thoát 0 (silver đúng, chỉ là nguồn có vấn đề); bước ``gate`` và chính job gold đọc dòng mới nhất và
từ chối chạy khi ``BLOCKED``. Giữ khoá ghi bảng silver suốt lượt (D7, ``smbatch.lakelock``).

Spark session + jars Delta + MinIO: ``smbatch.spark``.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from smbatch.envfile import load_env_file
from smbatch.ingest.bronze import storage_options_from_env
from smbatch.lakelock import run_exclusive
from smbatch.rules.quality import PRICES_SCHEMA
from smbatch.rules.quality_gate import (
    DEFAULT_QUALITY_URI,
    RunTotals,
    is_open,
    latest,
    record_run,
)
from smbatch.rules.quarantine_monitor import QuarantineThresholds, evaluate_quarantine
from smbatch.rules.schema import DEFAULT_CONFIG_PATH, load_config
from smbatch.silver.sink import make_batch_writer
from smbatch.silver.source import DELTA_FORMAT, SYNTHETIC_FORMAT, StreamSourceConfig
from smbatch.spark import build_spark_session, to_spark_uri

DEFAULT_SILVER_URI = "data/lake/batch/silver/transfers"
DEFAULT_CHECKPOINT_URI = "data/checkpoints/batch/silver"
DEFAULT_QUARANTINE_URI = "data/lake/batch/silver/quarantine"
DEFAULT_PRICES_URI = "data/lake/batch/gold/prices_daily"


def load_prices(spark: SparkSession, prices_uri: str) -> DataFrame:
    """Đọc bảng ``prices_daily`` một lần khi job khởi động (nhỏ: token × ngày) về driver.

    Trả về DataFrame cục bộ (không cache theo đường dẫn) nên chạy lại trong cùng Spark session vẫn
    thấy giá mới sau khi sửa bảng giá.
    """
    rows = (
        spark.read.format("delta")
        .load(to_spark_uri(prices_uri))
        .select("token_symbol", "date", "price_usd")
        .collect()
    )
    return spark.createDataFrame([tuple(r) for r in rows], PRICES_SCHEMA)


def run_stream_job(
    spark: SparkSession,
    source: StreamSourceConfig,
    silver_uri: str,
    checkpoint_uri: str,
    quarantine_uri: str,
    prices_uri: str = DEFAULT_PRICES_URI,
    trigger_interval: str | None = None,
    available_now: bool = False,
    thresholds: QuarantineThresholds | None = None,
    totals: RunTotals | None = None,
) -> StreamingQuery:
    """Dựng và chạy streaming query; trả về StreamingQuery đã start."""
    from smbatch.silver.source import build_source

    writer = make_batch_writer(
        spark,
        to_spark_uri(silver_uri),
        to_spark_uri(quarantine_uri),
        load_prices(spark, prices_uri),
        thresholds,
        totals,
    )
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
        f"checkpoint={checkpoint_uri} quarantine={quarantine_uri} prices={prices_uri} "
        f"available_now={available_now} trigger={trigger_interval or 'asap'}",
        flush=True,
    )
    started = query.start()
    started.awaitTermination()
    return started


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="smbatch.silver.job",
        description="Bronze v2 → silver (Spark Structured Streaming)",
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
        "--prices-uri",
        default=os.environ.get("PRICES_URI", DEFAULT_PRICES_URI),
        help="bảng prices_daily (chạy batch.prices.job trước)",
    )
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
    parser.add_argument(
        "--quality-uri",
        default=os.environ.get("STREAM_QUALITY_URI", DEFAULT_QUALITY_URI),
        help="bảng quality_runs của cổng chất lượng (D6)",
    )
    parser.add_argument("--trigger-interval", default=os.environ.get("STREAM_TRIGGER_INTERVAL"))
    parser.add_argument(
        "--available-now",
        action="store_true",
        default=os.environ.get("STREAM_AVAILABLE_NOW", "").lower() in ("1", "true"),
    )
    parser.add_argument(
        "--config",
        default=os.environ.get("GOLD_CONFIG"),
        help="config/gold.yaml — ngưỡng giám sát quarantine + dữ liệu muộn (mục quality)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    args = build_parser().parse_args(argv)
    source = StreamSourceConfig(
        format=args.source_format,
        uri=args.source_uri,
        max_files_per_trigger=args.max_files_per_trigger,
    )
    # giám sát chỉ cảnh báo: thiếu config/gold.yaml (chạy ngoài repo root) ⇒ dùng ngưỡng mặc định
    config_path = Path(args.config or DEFAULT_CONFIG_PATH)
    thresholds = (
        load_config(config_path).quarantine_thresholds
        if config_path.exists()
        else QuarantineThresholds()
    )

    def job() -> int:
        totals = RunTotals()
        spark = build_spark_session("sm-stream-silver")
        try:
            run_stream_job(
                spark,
                source,
                args.silver_uri,
                args.checkpoint_uri,
                args.quarantine_uri,
                prices_uri=args.prices_uri,
                trigger_interval=args.trigger_interval,
                available_now=args.available_now,
                thresholds=thresholds,
                totals=totals,
            )
        finally:
            spark.stop()
        return close_quality_run(args.quality_uri, totals, thresholds)

    return run_exclusive([args.silver_uri, args.quarantine_uri, args.quality_uri], job)


def close_quality_run(quality_uri: str, totals: RunTotals, thresholds: QuarantineThresholds) -> int:
    """Ghi kết quả lượt vào ``quality_runs`` và in trạng thái cổng (D6). Luôn trả 0.

    Cổng xét dòng **mới nhất**, không chỉ lượt này: chạy lại không có dữ liệu mới vẫn bị chặn
    cho tới khi có người ``gate --accept-quarantine`` hoặc silver được dựng lại sạch. Silver
    không tự thoát lỗi: retry silver (lỗi tạm thời) và chặn gold (lỗi dữ liệu) là hai việc khác.
    """
    options = storage_options_from_env()
    alerts = evaluate_quarantine(totals.rows, dict(totals.by_reason), thresholds)
    record_run(quality_uri, totals, alerts, options)
    current = latest(quality_uri, options)
    if is_open(current):
        status = current["status"] if current else "EMPTY"
        print(f"[quality-gate] {status} rows={totals.rows} by_reason={dict(totals.by_reason)}")
        return 0
    print(
        f"[quality-gate] BLOCKED — gold sẽ không chạy. Lỗi: {current['alerts']}. Sửa nguồn rồi"
        " dựng lại silver, hoặc: python -m smbatch.verify gate --accept-quarantine --note '...'",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
