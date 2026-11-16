import pytest
from smplatform.core.alert_event import AlertEventV1, compute_alert_id, compute_delivery_key


def test_alert_event_valid():
    tx = "0x" + "a" * 64
    event = AlertEventV1(
        tx_hash=tx,
        log_index=1,
        event_time="2026-11-01T00:00:00Z",
        detected_at="2026-11-01T00:01:00Z",
        from_address="0x" + "1" * 40,
        from_entity="Wintermute",
        to_address="0x" + "2" * 40,
        to_entity="Binance",
        token="ETH",
        amount="2500.5",
        value_usd="7500000.0",
        severity="HIGH",
        source_mode="live",
    )
    expected_id = compute_alert_id(1, tx, 1, "whale_to_exchange")
    assert event.alert_id == expected_id
    assert event.delivery_key("prod", "123456") == f"prod:123456:{expected_id}"
    assert event.schema_version == 1


def test_alert_event_negative_index_allowed():
    # Native transfers might use sentinel e.g. -1
    tx = "0x" + "b" * 64
    event = AlertEventV1(
        tx_hash=tx,
        log_index=-1,
        event_time="2026-11-01T00:00:00Z",
        detected_at="2026-11-01T00:01:00Z",
        from_address="0x" + "1" * 40,
        to_address="0x" + "2" * 40,
        token="ETH",
        amount="1000",
        value_usd="3000000",
        severity="HIGH",
    )
    assert event.log_index == -1
    assert event.alert_id == compute_alert_id(1, tx, -1, "whale_to_exchange")


def test_alert_event_invalid_tx():
    with pytest.raises(ValueError, match="tx_hash không hợp lệ"):
        AlertEventV1(
            tx_hash="not_a_valid_tx",
            log_index=0,
            event_time="2026-11-01T00:00:00Z",
            detected_at="2026-11-01T00:01:00Z",
            from_address="0x1111",
            to_address="0x2222",
            token="ETH",
            amount="100",
            value_usd="300000",
            severity="HIGH",
        )


def test_alert_event_negative_or_nan_values():
    tx = "0x" + "c" * 64
    with pytest.raises(ValueError, match="Số lượng/giá trị phải là số hữu hạn không âm"):
        AlertEventV1(
            tx_hash=tx,
            log_index=0,
            event_time="2026-11-01T00:00:00Z",
            detected_at="2026-11-01T00:01:00Z",
            from_address="0x" + "1" * 40,
            to_address="0x" + "2" * 40,
            token="ETH",
            amount="-10",
            value_usd="1000000",
            severity="HIGH",
        )

    with pytest.raises(ValueError):
        AlertEventV1(
            tx_hash=tx,
            log_index=0,
            event_time="2026-11-01T00:00:00Z",
            detected_at="2026-11-01T00:01:00Z",
            from_address="0x" + "1" * 40,
            to_address="0x" + "2" * 40,
            token="ETH",
            amount="NaN",
            value_usd="1000000",
            severity="HIGH",
        )
