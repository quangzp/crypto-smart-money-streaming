import datetime as dt

from smplatform.processing.streaming.alert_relay import row_to_event_dict, row_to_kafka_record


def test_row_to_event_dict_and_kafka_record():
    now = dt.datetime(2026, 11, 1, 12, 0, 0)
    tx = "0x" + "d" * 64
    row = {
        "tx_hash": tx,
        "log_index": 2,
        "ts": now,
        "_commit_timestamp": now,
        "_commit_version": 42,
        "from_address": "0x" + "1" * 40,
        "from_entity": "Jump Trading",
        "to_address": "0x" + "2" * 40,
        "to_entity": "Binance",
        "token": "ETH",
        "amount": 1500.25,
        "value_usd": 4500000.5,
        "severity": "HIGH",
    }
    event_dict = row_to_event_dict(row)
    assert event_dict["alert_id"] != ""
    assert event_dict["source_commit_version"] == 42
    assert event_dict["amount"] == "1500.250000"
    assert event_dict["value_usd"] == "4500000.50"

    key, val_json = row_to_kafka_record(row)
    assert key == event_dict["alert_id"]
    assert "Jump Trading" in val_json
    assert "whale_to_exchange" in val_json
