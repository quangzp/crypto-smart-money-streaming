from __future__ import annotations

import logging

log = logging.getLogger("notifications.metrics")

try:
    from prometheus_client import Counter, Gauge, Histogram, start_http_server

    HAVE_PROMETHEUS = True
except ImportError:
    HAVE_PROMETHEUS = False


class _DummyMetric:
    def inc(self, *args, **kwargs):
        pass

    def dec(self, *args, **kwargs):
        pass

    def set(self, *args, **kwargs):
        pass

    def observe(self, *args, **kwargs):
        pass

    def labels(self, *args, **kwargs):
        return self


if HAVE_PROMETHEUS:
    NOTIFICATIONS_RECEIVED = Counter(
        "notifications_received_total", "Total alerts received from Kafka", ["source_mode"]
    )
    NOTIFICATIONS_SENT = Counter(
        "notifications_sent_total", "Total alerts successfully sent to Discord", ["severity"]
    )
    NOTIFICATIONS_SKIPPED = Counter(
        "notifications_skipped_total", "Total alerts skipped by policy", ["reason"]
    )
    NOTIFICATIONS_DEDUPED = Counter(
        "notifications_deduplicated_total", "Total duplicate alerts ignored"
    )
    NOTIFICATIONS_RETRIED = Counter(
        "notifications_retried_total", "Total alert dispatch retries", ["status_code"]
    )
    NOTIFICATIONS_DEAD = Counter(
        "notifications_dead_total", "Total alert dispatches marked dead/DLQ", ["reason"]
    )
    NOTIFICATIONS_UNCERTAIN = Counter(
        "notifications_uncertain_total", "Total dispatches in uncertain state"
    )
    NOTIFICATIONS_PENDING = Gauge(
        "notifications_pending_count", "Current pending alerts in ledger"
    )
    DELIVERY_LATENCY = Histogram(
        "notifications_delivery_latency_seconds", "Latency from detection to Discord send"
    )
    RATE_LIMIT_WAIT = Counter(
        "notifications_rate_limit_wait_seconds_total", "Total seconds waited due to 429 rate limit"
    )
else:
    NOTIFICATIONS_RECEIVED = _DummyMetric()
    NOTIFICATIONS_SENT = _DummyMetric()
    NOTIFICATIONS_SKIPPED = _DummyMetric()
    NOTIFICATIONS_DEDUPED = _DummyMetric()
    NOTIFICATIONS_RETRIED = _DummyMetric()
    NOTIFICATIONS_DEAD = _DummyMetric()
    NOTIFICATIONS_UNCERTAIN = _DummyMetric()
    NOTIFICATIONS_PENDING = _DummyMetric()
    DELIVERY_LATENCY = _DummyMetric()
    RATE_LIMIT_WAIT = _DummyMetric()


def start_metrics_server(port: int) -> None:
    if HAVE_PROMETHEUS:
        try:
            start_http_server(port)
            log.info("Prometheus metrics server started on port %d", port)
        except Exception as exc:
            log.warning("Không thể mở Prometheus metrics server trên port %d: %s", port, exc)
