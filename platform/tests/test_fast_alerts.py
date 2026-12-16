import datetime as dt
import json

import pytest

from smplatform.core.alert_event import compute_alert_id
from smplatform.processing.streaming import fast_alerts

TX = "0x" + "d" * 64
NOW = dt.datetime(2026, 12, 16, 12, 0, 30, tzinfo=dt.UTC)


def row(**over):
    base = {
        "tx_hash": TX.upper().replace("0X", "0x"),
        "log_index": 3,
        "block_time": int(dt.datetime(2026, 12, 16, 12, 0, 0, tzinfo=dt.UTC).timestamp()),
        "token_symbol": "ETH",
        "amount_d": 1500.25,
        "value_usd": 4_500_000.5,
        "from_address": "0x" + "A1" * 20,
        "from_entity": "Wintermute",
        "to_address": "0x" + "B1" * 20,
        "to_entity": "Binance",
        "source": "rpc",
    }
    base.update(over)
    return base


def test_event_dict_matches_gold_alert_id_so_notifier_dedups():
    ev = fast_alerts.event_dict(row(), NOW)
    # Cùng alert_id với bản relay đẩy từ gold ⇒ ledger notifier coi là một, không gửi trùng.
    assert ev["alert_id"] == compute_alert_id(1, TX, 3, "whale_to_exchange")
    assert ev["event_time"] == "2026-12-16T12:00:00+00:00"
    assert ev["detected_at"] == "2026-12-16T12:00:30+00:00"
    assert ev["from_address"] == "0x" + "a1" * 20
    assert ev["amount"] == "1500.250000" and ev["value_usd"] == "4500000.50"
    assert ev["severity"] == "HIGH"


def test_only_rpc_source_is_live():
    assert fast_alerts.event_dict(row(), NOW)["source_mode"] == "live"
    sim = fast_alerts.event_dict(row(source="replay"), NOW)
    # Simulator / replay không bao giờ lọt lên kênh live (notifier lọc theo source_mode).
    assert sim["source_mode"] == "replay" and sim["dataset_id"] == "replay-stream"


def test_critical_band():
    assert fast_alerts.event_dict(row(value_usd=6_000_000.0), NOW)["severity"] == "CRITICAL"


def test_kafka_records_validate_contract():
    [(key, value)] = fast_alerts.kafka_records([row()], NOW)
    assert key == json.loads(value)["alert_id"]
    with pytest.raises(ValueError):
        fast_alerts.kafka_records([row(tx_hash="0xbad")], NOW)


# --- Spark: luật lọc --------------------------------------------------------------------------

from conftest import BINANCE_HOT, RETAIL, T0, WINTERMUTE, build_test_spark  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    s = build_test_spark()
    yield s
    s.stop()


def transfers(spark, items):
    data = [
        (
            "0x" + f"{n:064x}",
            li,
            T0 + 60 * n,
            src,
            dst,
            "ETH",
            float(amt),
            usd,
            "rpc",
            dt.datetime.fromtimestamp(T0 + 60 * n, dt.UTC),
            dt.datetime(2026, 1, 1),
        )
        for n, li, src, dst, amt, usd in items
    ]
    return spark.createDataFrame(
        data,
        "tx_hash string, log_index int, block_time long, from_address string, "
        "to_address string, token_symbol string, amount_d double, value_usd double, "
        "source string, ts timestamp, ingest_ts timestamp",
    )


def test_alert_candidates_filters_rule_threshold_and_duplicates(spark):
    labels = spark.createDataFrame(
        [(BINANCE_HOT, "Binance", "CEX"), (WINTERMUTE, "Wintermute", "FUND_MM")],
        "address string, entity_name string, entity_type string",
    )
    df = transfers(
        spark,
        [
            (1, 0, WINTERMUTE, BINANCE_HOT, 100.0, 300_000.0),  # đạt
            (1, 0, WINTERMUTE, BINANCE_HOT, 100.0, 300_000.0),  # bản trùng
            (2, 0, WINTERMUTE, BINANCE_HOT, 10.0, 30_000.0),  # dưới ngưỡng
            (3, 0, RETAIL, BINANCE_HOT, 500.0, 1_500_000.0),  # không phải quỹ
            (4, 0, WINTERMUTE, RETAIL, 500.0, 1_500_000.0),  # không vào sàn
            (5, 0, WINTERMUTE, BINANCE_HOT, 0.0, 0.0),  # amount 0
        ],
    )
    out = fast_alerts.alert_candidates(df, labels, threshold=100_000.0).collect()
    assert [(r.tx_hash, r.from_entity, r.to_entity) for r in out] == [
        ("0x" + f"{1:064x}", "Wintermute", "Binance")
    ]


def test_demo_rule_is_labelled_in_event():
    ev = fast_alerts.event_dict(row(from_entity=""), NOW, rule="any_to_exchange")
    assert ev["rule_version"] == "v1-demo-any_to_exchange"
    assert "luật demo" in ev["dataset_id"] and ev["source_mode"] == "live"
    assert ev["from_entity"] is None  # formatter in "Không rõ"
    assert fast_alerts.event_dict(row(), NOW)["dataset_id"] == "ethereum-mainnet"


def test_demo_rule_filters_exchange_senders(spark):
    labels = spark.createDataFrame(
        [(BINANCE_HOT, "Binance", "CEX"), (WINTERMUTE, "Wintermute", "FUND_MM")],
        "address string, entity_name string, entity_type string",
    )
    df = transfers(
        spark,
        [
            (1, 0, RETAIL, BINANCE_HOT, 10.0, 30_000.0),  # ví lạ → sàn: đạt ở luật demo
            (2, 0, BINANCE_HOT, BINANCE_HOT, 10.0, 30_000.0),  # sàn tự chuyển: bỏ
            (3, 0, RETAIL, WINTERMUTE, 10.0, 30_000.0),  # không vào sàn: bỏ
            (4, 0, RETAIL, BINANCE_HOT, 1.0, 3_000.0),  # dưới ngưỡng
        ],
    )
    out = fast_alerts.alert_candidates(df, labels, threshold=10_000.0, rule="any_to_exchange")
    assert [r.tx_hash for r in out.collect()] == ["0x" + f"{1:064x}"]
    with pytest.raises(ValueError):
        fast_alerts.alert_candidates(df, labels, rule="bogus")
