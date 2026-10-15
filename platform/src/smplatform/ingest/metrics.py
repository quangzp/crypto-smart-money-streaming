"""Prometheus metrics của batch ingest (T3.0b) — ``sm_ingest_*``.

Server HTTP chỉ mở khi env ``INGEST_METRICS_PORT`` được đặt (kube-prometheus-stack scrape
qua PodMonitor ở T4.8). Metric:

- ``sm_ingest_rejected_total{reason}``  — bản ghi gate loại (bỏ + log); ``contract_creation``
  đếm riêng (vẫn ghi bronze)
- ``sm_ingest_bronze_rows_total`` · ``sm_ingest_pages_total`` · ``sm_ingest_ranges_done_total``
- ``sm_ingest_range_retries_total``     — dải làm lại do lease hết hạn
- ``sm_ingest_api_errors_total{kind}``  — nguồn ngoài lỗi (retry/circuit)
- ``sm_ingest_range_duration_seconds``  — thời lượng xử lý một dải
- ``sm_ingest_head_block`` · ``sm_ingest_committed_block`` · ``sm_ingest_backlog_blocks``
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server


class IngestMetrics:
    """Metrics của batch ingest (T3.0b) — ``sm_ingest_*``; registry riêng để test độc lập.

    ``rejected_total{reason}`` đếm mọi bản ghi gate không cho vào luồng nghiệp vụ,
    contract creation tách thành reason riêng (vẫn ghi bronze — không phải lỗi schema).
    ``backlog_blocks`` = (head − N) − con trỏ đã chốt: tín hiệu scale cho HPA (T3.5).
    """

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self.rejected = Counter(
            "sm_ingest_rejected",
            "Ban ghi bi quality gate loai (bo + log) theo ly do",
            labelnames=("reason",),
            registry=self.registry,
        )
        self.bronze_rows = Counter(
            "sm_ingest_bronze_rows", "Dong ghi vao bronze", registry=self.registry
        )
        self.pages = Counter(
            "sm_ingest_pages", "Trang /v3/transfers da keo", registry=self.registry
        )
        self.ranges_done = Counter(
            "sm_ingest_ranges_done", "Dai block da chot", registry=self.registry
        )
        self.range_retries = Counter(
            "sm_ingest_range_retries", "Dai block lam lai (lease het han)", registry=self.registry
        )
        self.api_errors = Counter(
            "sm_ingest_api_errors",
            "Loi goi Data API (retry/circuit breaker)",
            labelnames=("kind",),
            registry=self.registry,
        )
        self.range_duration = Histogram(
            "sm_ingest_range_duration_seconds", "Thoi luong xu ly 1 dai", registry=self.registry
        )
        self.head_block = Gauge("sm_ingest_head_block", "Head cua nguon", registry=self.registry)
        self.committed_block = Gauge(
            "sm_ingest_committed_block", "Con tro da chot lien tuc", registry=self.registry
        )
        self.backlog_blocks = Gauge(
            "sm_ingest_backlog_blocks",
            "(head - N) - con tro da chot: tin hieu scale",
            registry=self.registry,
        )

    def observe_rejected(self, reason: str) -> None:
        # chỉ lấy loại lý do ("invalid: <chi tiết>" → "invalid"): cardinality không nổ theo
        # nội dung lỗi; chi tiết nằm ở log
        self.rejected.labels(reason=reason.split(":", 1)[0]).inc()

    def observe_api_error(self, kind: str) -> None:
        self.api_errors.labels(kind=kind).inc()


def start_metrics_server(port: int, metrics: IngestMetrics) -> None:
    """Mở HTTP ``/metrics``; gọi 1 lần lúc worker khởi động."""
    start_http_server(port, registry=metrics.registry)
