from __future__ import annotations

import json
import logging
import os
import time

from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pyspark.sql.streaming import StreamingQueryListener

log = logging.getLogger("pipeline")

INPUT_ROWS = Counter("stream_input_rows_total", "Số dòng đã đọc", ["query"])
BATCHES = Counter("stream_batches_total", "Số micro-batch đã chạy", ["query"])
ROWS_PER_SEC = Gauge("stream_processed_rows_per_second", "Tốc độ xử lý", ["query"])
KAFKA_LAG = Gauge("stream_kafka_lag_offsets", "Offset còn lại so với đầu Kafka", ["query"])
BATCH_SECONDS = Histogram(
    "stream_batch_duration_seconds",
    "Thời gian chạy một micro-batch",
    ["query"],
    buckets=(1, 2, 5, 10, 15, 30, 60, 120, 300),
)
LAST_ACTIVITY = Gauge(
    "stream_last_activity_timestamp_seconds", "Lần cuối query báo hoạt động", ["query"]
)
OFFSETS_SKIPPED = Counter(
    "stream_offsets_skipped_total",
    "Offset Kafka bị bỏ qua (hết retention, failOnDataLoss=false) — Batching sẽ bù",
    ["query", "topic"],
)
LATE_ROWS_DROPPED = Counter(
    "stream_late_rows_dropped_total",
    "Dòng trễ quá watermark bị bỏ ở phép gộp có trạng thái",
    ["query"],
)
QUERY_UP = Gauge("stream_query_up", "1 nếu query đang chạy", ["query"])
QUERY_FAILURES = Counter("stream_query_failures_total", "Số lần query dừng vì lỗi", ["query"])
NEW_TRANSACTIONS = Counter("pipeline_new_transactions_total", "Giao dịch mới vào silver")
RECOMPUTED_DAYS = Counter("pipeline_recomputed_days_total", "Ngày gold được tính lại")
ALERTS = Counter("pipeline_alerts_total", "Cảnh báo mới ghi ra")
BATCH_ERRORS = Counter("pipeline_batch_errors_total", "Lô silver/gold bị lỗi")
SILVER_GOLD_SECONDS = Histogram(
    "pipeline_silver_gold_batch_seconds",
    "Thời gian một lô silver/gold (gồm MERGE và ghi Cassandra)",
    buckets=(1, 2, 5, 10, 20, 30, 60, 120, 300),
)


def _offsets(raw) -> dict[str, dict[str, int]] | None:
    """``{"topic": {"0": 123}}`` (chuỗi JSON trong progress) → dict; không phải Kafka ⇒ None."""
    if not raw:
        return None
    try:
        doc = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return None
    if not isinstance(doc, dict) or not all(isinstance(v, dict) for v in doc.values()):
        return None
    return {topic: {p: int(o) for p, o in parts.items()} for topic, parts in doc.items()}


def skipped_offsets(start, end, rows: int) -> tuple[int, dict[str, list[tuple[str, int, int]]]]:
    """Số offset của lô không thành dòng đọc được (D4) + dải offset của lô theo topic.

    Producer idempotent không transaction (``ingestion.adapters.sink``) ⇒ offset liên tiếp, một
    offset = một bản ghi. Lô đọc ``[start, end)`` mà ra ít dòng hơn ⇒ phần còn lại đã bị Kafka xoá
    (quá retention) trước khi stream đọc tới và ``failOnDataLoss=false`` lặng lẽ nhảy qua.
    """
    begin, finish = _offsets(start), _offsets(end)
    if begin is None or finish is None:
        return 0, {}
    expected, ranges = 0, {}
    for topic, parts in finish.items():
        for part, hi in parts.items():
            lo = begin.get(topic, {}).get(part)
            if lo is None or hi < lo:  # partition mới / topic tạo lại: không so được
                continue
            expected += hi - lo
            ranges.setdefault(topic, []).append((part, lo, hi))
    return max(0, expected - rows), ranges


def record_data_loss(p) -> int:
    """Đếm offset bị bỏ và dòng trễ bị loại của một ``StreamingQueryProgress``; trả số offset bỏ."""
    total = 0
    for source in p.sources or []:
        skipped, ranges = skipped_offsets(source.startOffset, source.endOffset, source.numInputRows)
        if skipped:
            total += skipped
            OFFSETS_SKIPPED.labels(p.name, ",".join(sorted(ranges))).inc(skipped)
            log.error(
                "query %s lô %d: %d offset Kafka bị bỏ (quá retention) trong dải %s — dữ liệu này "
                "chỉ còn ở luồng Batching",
                p.name,
                p.batchId,
                skipped,
                ranges,
            )
    for op in getattr(p, "stateOperators", None) or []:
        dropped = getattr(op, "numRowsDroppedByWatermark", 0) or 0
        if dropped:
            LATE_ROWS_DROPPED.labels(p.name).inc(dropped)
    return total


class MetricsListener(StreamingQueryListener):
    def __init__(self) -> None:
        super().__init__()
        self._names: dict[str, str] = {}

    def onQueryStarted(self, event) -> None:
        self._names[str(event.id)] = event.name
        QUERY_UP.labels(event.name).set(1)
        LAST_ACTIVITY.labels(event.name).set(time.time())

    def onQueryProgress(self, event) -> None:
        p = event.progress
        INPUT_ROWS.labels(p.name).inc(p.numInputRows)
        BATCHES.labels(p.name).inc()
        ROWS_PER_SEC.labels(p.name).set(p.processedRowsPerSecond or 0)
        LAST_ACTIVITY.labels(p.name).set(time.time())
        total = (p.durationMs or {}).get("triggerExecution")
        if total is not None:
            BATCH_SECONDS.labels(p.name).observe(total / 1000)
        lag = [int(s.metrics.get("maxOffsetsBehindLatest", 0)) for s in p.sources if s.metrics]
        if lag:
            KAFKA_LAG.labels(p.name).set(max(lag))
        record_data_loss(p)

    def onQueryIdle(self, event) -> None:
        name = self._names.get(str(event.id))
        if name:
            LAST_ACTIVITY.labels(name).set(time.time())

    def onQueryTerminated(self, event) -> None:
        name = self._names.pop(str(event.id), None)
        if name:
            QUERY_UP.labels(name).set(0)
        if event.exception:
            QUERY_FAILURES.labels(name or "unknown").inc()
            log.error("query %s dừng: %s", name or event.id, event.exception)


def serve() -> None:
    start_http_server(int(os.environ.get("METRICS_PORT", "9110")))
