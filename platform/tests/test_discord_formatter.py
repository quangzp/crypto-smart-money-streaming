from smplatform.core.alert_event import AlertEventV1
from smplatform.notifications.config import NotificationConfig
from smplatform.notifications.formatter import (
    COLOR_CRITICAL,
    COLOR_HIGH,
    format_discord_message,
)


def test_formatter_embed_structure():
    event = AlertEventV1(
        tx_hash="0x" + "a" * 64,
        log_index=1,
        event_time="2026-11-01T10:00:00Z",
        detected_at="2026-11-01T10:00:15Z",
        from_address="0x" + "1" * 40,
        from_entity="Wintermute",
        to_address="0x" + "2" * 40,
        to_entity="Binance",
        token="ETH",
        amount="2500",
        value_usd="7500000",
        severity="HIGH",
        source_mode="live",
    )
    config = NotificationConfig(
        environment="dev",
        discord_channel_id="123456789",
        dashboard_public_url="https://dashboard.example.com",
    )

    payload, nonce = format_discord_message(event, config)
    assert len(nonce) <= 25
    assert payload["allowed_mentions"] == {"parse": []}
    assert payload["enforce_nonce"] is True

    embeds = payload["embeds"]
    assert len(embeds) == 1
    embed = embeds[0]
    assert embed["color"] == COLOR_HIGH
    assert "Wintermute" in str(embed["fields"])
    assert "Binance" in str(embed["fields"])
    assert "7,500,000.00" in str(embed["fields"])
    assert "https://dashboard.example.com/alerts/" in str(embed["fields"])
    assert "ID: " in embed["footer"]["text"]
    assert "LIVE" in embed["footer"]["text"]


def test_formatter_critical_color():
    event = AlertEventV1(
        tx_hash="0x" + "b" * 64,
        log_index=0,
        event_time="2026-11-01T10:00:00Z",
        detected_at="2026-11-01T10:00:15Z",
        from_address="0x" + "1" * 40,
        to_address="0x" + "2" * 40,
        token="ETH",
        amount="5000",
        value_usd="15000000",
        severity="CRITICAL",
        source_mode="demo",
    )
    config = NotificationConfig()
    payload, nonce = format_discord_message(event, config)
    embed = payload["embeds"][0]
    assert embed["color"] == COLOR_CRITICAL
    assert "DEMO" in embed["footer"]["text"]


def test_formatter_demo_rule_description():
    event = AlertEventV1(
        tx_hash="0x" + "c" * 64,
        log_index=0,
        rule_version="v1-demo-any_to_exchange",
        event_time="2026-11-01T10:00:00Z",
        detected_at="2026-11-01T10:00:15Z",
        from_address="0x" + "1" * 40,
        to_address="0x" + "2" * 40,
        to_entity="Binance",
        token="ETH",
        amount="300",
        value_usd="600000",
        severity="HIGH",
        source_mode="live",
    )
    payload, _ = format_discord_message(event, NotificationConfig())
    assert payload["embeds"][0]["description"] == (
        "Phát hiện ví lớn chuyển tài sản lên sàn giao dịch.\n"
        "*(Lưu ý: Nạp tài sản lên sàn, không đồng nghĩa giao dịch đã được bán ngay)*"
    )
