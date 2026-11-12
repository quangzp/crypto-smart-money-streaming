"""T2.4 AC: "GE bắt được fixture lỗi" — suite gold phải đỏ khi data sai.

Chạy thuần pandas (không JVM): build row hợp lệ + các biến thể phá rule,
assert ``result.success`` đúng kỳ vọng cho từng bảng gold.
"""

from __future__ import annotations

import pandas as pd
import pytest

from smplatform.batch.gold.validation import validate_gold_tables


def _alert_row(**overrides) -> dict:
    row = {
        "alert_id": "0xabc:0",
        "tx_hash": "0xabc",
        "log_index": 0,
        "block_time": 240_000_000,
        "date": "2026-09-26",
        "from_address": "0xf584f8728b874a6a5c7a8d4d387c9aae9172d621",
        "from_entity_key": "Jump Trading",
        "from_entity_name": "Jump Trading",
        "from_entity_type": "FUND_MM",
        "to_address": "0x28c6c06298d514db089934071355e5743bf21d60",
        "to_entity_key": "Binance",
        "to_entity_name": "Binance",
        "to_entity_type": "CEX",
        "token_symbol": "USDT",
        "amount": 5_000_000.0,
        "amount_raw": "5000000000000",
        "price_usd": 1.0,
        "value_usd": 5_000_000.0,
        "threshold_usd": 1_000_000.0,
        "severity": "CRITICAL",
        "z_score": None,
        "detection_rule": "static_threshold",
        "signal_state": "final",
        "retract_reason": None,
        "label_version": 1,
    }
    row.update(overrides)
    return row


def _netflow_row(**overrides) -> dict:
    row = {
        "entity_key": "Jump Trading",
        "entity_type": "FUND_MM",
        "window_start_ts": 240_000_000,
        "window_minutes": 10,
        "inflow_usd": 2_000_000.0,
        "outflow_usd": 500_000.0,
        "netflow_usd": 1_500_000.0,
        "tx_in_count": 1,
        "tx_out_count": 1,
        "signal_state": "final",
        "retract_reason": None,
    }
    row.update(overrides)
    return row


def _netflow_token_row(**overrides) -> dict:
    row = _netflow_row(token_symbol="USDT")
    row.update(overrides)
    return row


def test_suite_passes_on_valid_gold():
    results = validate_gold_tables(
        pd.DataFrame([_alert_row()]),
        pd.DataFrame([_netflow_row()]),
        pd.DataFrame([_netflow_token_row()]),
    )
    assert all(result.success for result in results.values()), {
        name: [(r.expectation_config.type, r.success) for r in result.results]
        for name, result in results.items()
        if not result.success
    }


@pytest.mark.parametrize(
    "broken_row",
    [
        _alert_row(severity="EXTREME"),  # enum sai
        _alert_row(severity="HIGH", value_usd=500_000.0),  # dưới ngưỡng rule
        _alert_row(to_entity_key="Jump Trading", from_entity_key="Jump Trading"),  # nội bộ
    ],
    ids=["bad_severity", "below_threshold", "internal_transfer"],
)
def test_alert_suite_catches_broken_rows(broken_row):
    results = validate_gold_tables(
        pd.DataFrame([broken_row]),
        pd.DataFrame([_netflow_row()]),
        pd.DataFrame([_netflow_token_row()]),
    )
    assert results["g_alerts"].success is False


def test_suite_accepts_retracted_rows_with_reason():
    """T3.3c: gold giữ dòng bị rút lại (``retracted`` + lý do) cạnh dòng ``final``."""
    results = validate_gold_tables(
        pd.DataFrame(
            [
                _alert_row(),
                _alert_row(
                    alert_id="0xdef:1",
                    signal_state="retracted",
                    retract_reason="below_threshold",
                ),
            ]
        ),
        pd.DataFrame(
            [
                _netflow_row(),
                _netflow_row(
                    window_start_ts=240_000_060,
                    signal_state="retracted",
                    retract_reason="no_transactions",
                ),
            ]
        ),
        pd.DataFrame([_netflow_token_row()]),
    )
    assert all(result.success for result in results.values())


@pytest.mark.parametrize(
    "broken_row",
    [
        _alert_row(signal_state="provisional"),  # gold không có provisional
        _alert_row(signal_state="retracted"),  # rút lại mà không có lý do
        _alert_row(retract_reason="below_threshold"),  # final mà có lý do rút
        _alert_row(signal_state="retracted", retract_reason="bored"),  # lý do lạ
    ],
    ids=["provisional_in_gold", "retracted_without_reason", "final_with_reason", "bad_reason"],
)
def test_alert_suite_catches_bad_signal_lifecycle(broken_row):
    results = validate_gold_tables(
        pd.DataFrame([broken_row]),
        pd.DataFrame([_netflow_row()]),
        pd.DataFrame([_netflow_token_row()]),
    )
    assert results["g_alerts"].success is False


def test_netflow_suite_catches_retracted_without_reason():
    results = validate_gold_tables(
        pd.DataFrame([_alert_row()]),
        pd.DataFrame([_netflow_row(signal_state="retracted")]),
        pd.DataFrame([_netflow_token_row()]),
    )
    assert results["g_netflow"].success is False


def test_netflow_suite_catches_math_error():
    bad = _netflow_row(netflow_usd=999.0)  # lệch inflow − outflow
    results = validate_gold_tables(
        pd.DataFrame([_alert_row()]),
        pd.DataFrame([bad]),
        pd.DataFrame([_netflow_token_row()]),
    )
    assert results["g_netflow"].success is False


def test_by_token_suite_catches_unknown_token():
    bad = _netflow_token_row(token_symbol="SHIB")
    results = validate_gold_tables(
        pd.DataFrame([_alert_row()]),
        pd.DataFrame([_netflow_row()]),
        pd.DataFrame([bad]),
    )
    assert results["g_netflow_by_token"].success is False


def _baseline_row(**overrides) -> dict:
    row = {
        "entity_key": "Jump Trading",
        "hour_of_day": 10,
        "median_usd": 1_200_000.0,
        "mad_usd": 300_000.0,
        "sample_days": 12,
        "window_days": 60,
        "computed_through_ts": 240_000_000,
    }
    row.update(overrides)
    return row


def _validate_with_baseline(rows: list[dict]):
    return validate_gold_tables(
        pd.DataFrame([_alert_row()]),
        pd.DataFrame([_netflow_row()]),
        pd.DataFrame([_netflow_token_row()]),
        pd.DataFrame(rows),
    )["g_baseline"]


def test_baseline_suite_passes_on_valid_rows():
    assert _validate_with_baseline([_baseline_row(), _baseline_row(hour_of_day=11)]).success


@pytest.mark.parametrize(
    "rows",
    [
        [_baseline_row(), _baseline_row()],  # trùng PK (entity, giờ)
        [_baseline_row(hour_of_day=24)],  # giờ ngoài 0–23
        [_baseline_row(mad_usd=-1.0)],  # MAD âm
        [_baseline_row(sample_days=0)],  # không có ngày nào
    ],
    ids=["duplicate_key", "bad_hour", "negative_mad", "zero_sample_days"],
)
def test_baseline_suite_catches_broken_rows(rows):
    assert _validate_with_baseline(rows).success is False
