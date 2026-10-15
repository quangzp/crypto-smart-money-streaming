"""Prometheus metrics của poller (T2.5).

Counters/gauges bọc quanh ``SinkStats``/``PassStats`` có sẵn — không đụng logic
poller. Server HTTP chỉ mở khi env ``POLLER_METRICS_PORT`` được đặt
(production: 9100, kube-prometheus-stack scrape qua PodMonitor).

Metric:
- ``sm_poller_transfers_produced_total``    — produce vào ``transfers.v1``
- ``sm_poller_transfers_quarantined_total`` — hợp lệ nhưng ngoài nghiệp vụ (bỏ, vẫn vào bronze)
- ``sm_poller_transfers_rejected_total``    — sai schema/quality gate (bỏ)
- ``sm_poller_gate_rejected_total{reason}`` — breakdown lý do gate loại
- ``sm_poller_api_errors_total{kind}``      — nguồn ngoài lỗi (retry/circuit)
- ``sm_poller_pass_duration_seconds``       — thời lượng 1 pass poll
- ``sm_poller_head_block``                  — head của nguồn (Data API v1)
- ``sm_poller_watermark_block{address}``    — watermark per address; lag = head - watermark
"""

from __future__ import annotations

import sqlite3
from typing import TYPE_CHECKING

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server

if TYPE_CHECKING:
    from smplatform.ingest.poller import PassStats


class PollerMetrics:
    """Metrics của 1 poller instance; registry riêng để test độc lập."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self.produced = Counter(
            "sm_poller_transfers_produced",
            "Transfers produced vao transfers.v1",
            registry=self.registry,
        )
        self.quarantined = Counter(
            "sm_poller_transfers_quarantined",
            "Transfers hop le nhung ngoai nghiep vu (bo, van vao bronze)",
            registry=self.registry,
        )
        self.rejected = Counter(
            "sm_poller_transfers_rejected",
            "Transfers bi tu choi boi quality gate (bo)",
            registry=self.registry,
        )
        self.gate_rejected = Counter(
            "sm_poller_gate_rejected",
            "Ban ghi bi quality gate loai theo ly do",
            labelnames=("reason",),
            registry=self.registry,
        )
        self.api_errors = Counter(
            "sm_poller_api_errors",
            "Loi goi Data API (retry/circuit breaker)",
            labelnames=("kind",),
            registry=self.registry,
        )
        self.pass_duration = Histogram(
            "sm_poller_pass_duration_seconds",
            "Thoi luong 1 pass poll",
            registry=self.registry,
        )
        self.head_block = Gauge(
            "sm_poller_head_block",
            "Head block hien tai cua nguoi (Data API v1)",
            registry=self.registry,
        )
        self.watermark = Gauge(
            "sm_poller_watermark_block",
            "Watermark per address; lag = head - watermark",
            labelnames=("address",),
            registry=self.registry,
        )
        self._last = {"produced": 0, "quarantined": 0, "rejected": 0}

    def observe_pass(self, stats: PassStats, duration_sec: float) -> None:
        """SinkStats là tổng lũy tiến: counter tăng theo delta giữa 2 pass."""
        self._bump(self.produced, stats.sink.produced, "produced")
        self._bump(self.quarantined, stats.sink.quarantined, "quarantined")
        self._bump(self.rejected, stats.sink.rejected, "rejected")
        self.pass_duration.observe(duration_sec)
        self.head_block.set(stats.head_block)

    def observe_rejected(self, reason: str) -> None:
        # label chỉ lấy loại lý do ("invalid: <chi tiết>" → "invalid") để cardinality
        # không nổ theo nội dung lỗi; chi tiết nằm ở log
        self.gate_rejected.labels(reason=reason.split(":", 1)[0]).inc()

    def observe_api_error(self, kind: str) -> None:
        self.api_errors.labels(kind=kind).inc()

    def sync_watermarks(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("SELECT address, next_block FROM poll_progress").fetchall()
        for row in rows:
            self.watermark.labels(address=str(row["address"])).set(int(row["next_block"]))

    def _bump(self, counter: Counter, total: int, key: str) -> None:
        delta = max(0, total - self._last[key])
        counter.inc(delta)
        self._last[key] = total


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


def start_metrics_server(port: int, metrics: PollerMetrics | IngestMetrics) -> None:
    """Mở HTTP ``/metrics``; gọi 1 lần lúc poller khởi động."""
    start_http_server(port, registry=metrics.registry)
