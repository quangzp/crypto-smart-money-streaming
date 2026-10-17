"""Giám sát quarantine + dữ liệu muộn (T3.4): ngưỡng thuần Python và sink thật trên Spark local.

AC: tỉ lệ quarantine theo lý do khớp số bản ghi lỗi; vượt ngưỡng → cảnh báo; late-data wave vào
đúng ngày event-time và được đếm là muộn.
"""

from __future__ import annotations

import json
from pathlib import Path

from deltalake import DeltaTable

from smplatform.batch.silver.sink import report_batch, write_batch
from smplatform.rules.quality import PRICES_SCHEMA, classify, parse_raw
from smplatform.rules.quarantine_monitor import (
    QuarantineThresholds,
    evaluate_quarantine,
    late_cutoff,
)
from smplatform.rules.schema import load_config

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_raw"
CONFIG = Path(__file__).parents[2] / "config" / "gold.yaml"
DAY = 86_400
STRICT = QuarantineThresholds(max_ratio=0.2, max_reason_ratio=0.1, min_records=1)


def _fixture(kind: str, name: str) -> dict:
    return json.loads((FIXTURES / kind / name).read_text(encoding="utf-8"))


def test_no_alert_below_thresholds():
    assert evaluate_quarantine(990, {"bad_amount": 10}, QuarantineThresholds()) == []


def test_total_and_reason_ratio_alerts():
    alerts = evaluate_quarantine(70, {"unexpected_field": 25, "missing_price": 5}, STRICT)
    kinds = {(a.kind, a.reason) for a in alerts}
    assert ("quarantine_ratio", None) in kinds
    assert ("quarantine_reason_ratio", "unexpected_field") in kinds
    assert ("quarantine_reason_ratio", "missing_price") not in kinds  # 5% <= 10%
    total = next(a for a in alerts if a.kind == "quarantine_ratio")
    assert total.ratio == 0.3
    assert total.detail == {"unexpected_field": 25, "missing_price": 5}


def test_small_batch_is_ignored():
    th = QuarantineThresholds(min_records=100)
    assert evaluate_quarantine(1, {"bad_amount": 9}, th) == []


def test_late_cutoff():
    th = QuarantineThresholds(allowed_lateness_seconds=3600)
    assert late_cutoff(None, th) is None
    assert late_cutoff(10_000, th) == 6_400


def test_config_exposes_quality_thresholds():
    th = load_config(CONFIG).quarantine_thresholds
    assert th.max_ratio > th.max_reason_ratio > 0
    assert th.allowed_lateness_seconds == 24 * 3600


def _frames(spark, raws: list[dict]):
    prices = spark.createDataFrame(
        [("ETH", "2024-09-25", 2600.0), ("ETH", "2024-09-20", 2600.0)], PRICES_SCHEMA
    )
    payloads = spark.createDataFrame([(json.dumps(r),) for r in raws], "payload string")
    return classify(parse_raw(payloads), prices)


def _eth(tx: str, block_time: int) -> dict:
    row = _fixture("valid", "eth_native_transfer.json")
    row["tx_hash"] = "0x" + tx * 64
    row["block_time"] = block_time
    return row


def test_report_batch_quarantine_by_reason_matches_bad_records(spark, tmp_path):
    raws = [_eth("a", 1_727_222_400), _eth("b", 1_727_222_401)]
    raws.append(_fixture("invalid", "zero_amount.json"))
    raws.append(_fixture("invalid", "uppercase_tx_hash.json"))
    silver_df, quarantine_df = _frames(spark, raws)
    quality = report_batch(spark, silver_df, quarantine_df, str(tmp_path / "silver"), STRICT)

    assert quality.rows == 2
    assert quality.quarantined == 2
    assert quality.by_reason == {"amount_must_be_positive": 1, "bad_tx_hash": 1}
    assert {a.kind for a in quality.alerts} >= {"quarantine_ratio"}
    assert quality.late_rows == 0  # silver chưa tồn tại


def test_late_data_wave_lands_in_event_time_partition(spark, tmp_path):
    silver_uri, quarantine_uri = str(tmp_path / "silver"), str(tmp_path / "quarantine")
    now = 1_727_265_600  # 2024-09-25 12:00 UTC (giá chỉ có cho 09-20 và 09-25)
    th = QuarantineThresholds(min_records=1, allowed_lateness_seconds=DAY)

    on_time = _frames(spark, [_eth("a", now)])
    write_batch(spark, *on_time, silver_uri, quarantine_uri)

    # late-data wave: ba ngày trước (> 24h so với max), một bản chỉ trễ 1h (không tính là muộn)
    wave = _frames(
        spark, [_eth("b", now - 5 * DAY), _eth("c", now - 5 * DAY + 60), _eth("d", now - 3600)]
    )
    quality = report_batch(spark, *wave, silver_uri, th)
    assert quality.late_rows == 2
    assert quality.late_dates == ["2024-09-20"]

    write_batch(spark, *wave, silver_uri, quarantine_uri)
    rows = DeltaTable(silver_uri).to_pyarrow_dataset().to_table().to_pylist()
    assert {r["date"] for r in rows} == {"2024-09-25", "2024-09-20"}
    assert len(rows) == 4
