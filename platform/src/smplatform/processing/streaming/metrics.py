from __future__ import annotations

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
