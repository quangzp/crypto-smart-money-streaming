"""Prometheus metrics của batch ingest (T3.0b): nhãn lý do gate loại, lỗi API, gauge tiến độ."""

from __future__ import annotations

from prometheus_client import generate_latest

from smplatform.ingest.metrics import IngestMetrics


def _text(metrics: IngestMetrics) -> str:
    return generate_latest(metrics.registry).decode("utf-8")


def test_rejected_and_api_errors_carry_reason_labels() -> None:
    metrics = IngestMetrics()
    metrics.observe_rejected("contract_creation")
    metrics.observe_rejected("contract_creation")
    metrics.observe_rejected("invalid: 'amount_raw'")
    metrics.observe_rejected("invalid: tx_hash sai pattern")
    metrics.observe_api_error("ConnectionError")
    text = _text(metrics)
    assert 'sm_ingest_rejected_total{reason="contract_creation"} 2.0' in text
    # chi tiết lỗi không vào label (cardinality)
    assert 'sm_ingest_rejected_total{reason="invalid"} 2.0' in text
    assert 'sm_ingest_api_errors_total{kind="ConnectionError"} 1.0' in text


def test_progress_gauges_and_counters_start_at_zero() -> None:
    metrics = IngestMetrics()
    metrics.head_block.set(1009)
    metrics.committed_block.set(1007)
    metrics.backlog_blocks.set(2)
    metrics.pages.inc(3)
    metrics.ranges_done.inc()
    metrics.range_retries.inc()
    metrics.range_duration.observe(0.5)
    text = _text(metrics)
    for line in (
        "sm_ingest_head_block 1009.0",
        "sm_ingest_committed_block 1007.0",
        "sm_ingest_backlog_blocks 2.0",
        "sm_ingest_pages_total 3.0",
        "sm_ingest_ranges_done_total 1.0",
        "sm_ingest_range_retries_total 1.0",
        "sm_ingest_range_duration_seconds_count 1.0",
    ):
        assert line in text, line
