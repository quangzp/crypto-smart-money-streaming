"""T2.5 — Prometheus metrics của poller: delta counters, nhãn lý do gate loại, watermark gauge."""

from __future__ import annotations

from prometheus_client import generate_latest

from smplatform.ingest.metrics import PollerMetrics
from smplatform.ingest.poller import PassStats
from smplatform.ingest.sink import SinkStats
from smplatform.ingest.state import connect, set_watermark


def _text(metrics: PollerMetrics) -> str:
    return generate_latest(metrics.registry).decode("utf-8")


def test_pass_counters_track_sink_totals_as_deltas() -> None:
    metrics = PollerMetrics()
    metrics.observe_pass(
        PassStats(head_block=100, sink=SinkStats(produced=3, quarantined=1, rejected=2)), 0.5
    )
    text = _text(metrics)
    assert "sm_poller_transfers_produced_total 3.0" in text
    assert "sm_poller_transfers_quarantined_total 1.0" in text
    assert "sm_poller_transfers_rejected_total 2.0" in text
    assert "sm_poller_head_block 100.0" in text
    assert "sm_poller_pass_duration_seconds_count 1.0" in text

    metrics.observe_pass(
        PassStats(head_block=150, sink=SinkStats(produced=7, quarantined=1, rejected=3)), 0.25
    )
    text = _text(metrics)
    assert "sm_poller_transfers_produced_total 7.0" in text
    assert "sm_poller_transfers_quarantined_total 1.0" in text
    assert "sm_poller_transfers_rejected_total 3.0" in text
    assert "sm_poller_head_block 150.0" in text
    assert "sm_poller_pass_duration_seconds_count 2.0" in text


def test_gate_rejected_and_api_errors_carry_reason_labels() -> None:
    metrics = PollerMetrics()
    metrics.observe_rejected("contract_creation")
    metrics.observe_rejected("contract_creation")
    metrics.observe_rejected("invalid: 'amount_raw'")
    metrics.observe_rejected("invalid: tx_hash sai pattern")
    metrics.observe_api_error("ConnectionError")
    text = _text(metrics)
    assert 'sm_poller_gate_rejected_total{reason="contract_creation"} 2.0' in text
    # chi tiết lỗi không vào label (cardinality)
    assert 'sm_poller_gate_rejected_total{reason="invalid"} 2.0' in text
    assert 'sm_poller_api_errors_total{kind="ConnectionError"} 1.0' in text


def test_watermark_gauges_read_state_store(tmp_path) -> None:
    conn = connect(tmp_path / "state.db")
    set_watermark(conn, "0xabc0000000000000000000000000000000000000", 12345)
    metrics = PollerMetrics()
    metrics.sync_watermarks(conn)
    text = _text(metrics)
    assert 'sm_poller_watermark_block{address="0xabc0000000000000000000000000000000000000"}' in text
    assert " 12345.0" in text
