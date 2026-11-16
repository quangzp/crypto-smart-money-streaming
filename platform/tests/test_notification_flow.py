import datetime as dt
from unittest.mock import MagicMock

import httpx

from smplatform.notifications.config import NotificationConfig
from smplatform.notifications.consumer import AlertConsumer
from smplatform.notifications.discord_client import DiscordClient
from smplatform.notifications.ledger import DeliveryLedger
from smplatform.notifications.worker import NotificationWorker
from smplatform.processing.streaming import alert_relay


def test_gold_row_to_discord_and_restart_dedup(tmp_path):
    """Cross-module flow; Kafka and Discord transports are simulated, not external."""
    key, payload = alert_relay.row_to_kafka_record(
        {
            "tx_hash": "0x" + "d" * 64,
            "log_index": 2,
            "ts": dt.datetime(2020, 1, 1),
            "_commit_timestamp": dt.datetime.now(dt.UTC),
            "_commit_version": 4,
            "from_address": "0x" + "1" * 40,
            "to_address": "0x" + "2" * 40,
            "from_entity": "Wintermute",
            "to_entity": "Binance",
            "token": "ETH",
            "amount": 1500,
            "value_usd": 4500000,
            "severity": "HIGH",
            "source_mode": "replay",
        }
    )
    config = NotificationConfig(
        notification_mode="replay",
        notification_dry_run=False,
        discord_enabled=True,
        discord_channel_id="123",
        discord_bot_token="test-only",
    )
    path = str(tmp_path / "ledger.sqlite3")
    requests = []

    def handle(request):
        requests.append(request)
        assert request.url.path == "/api/v10/channels/123/messages"
        return httpx.Response(200, json={"id": "message-1"})

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        for _ in range(2):
            ledger = DeliveryLedger(path)
            kafka = MagicMock()
            message = MagicMock()
            message.error.return_value = None
            message.value.return_value = payload.encode()
            kafka.poll.return_value = message
            consumer = AlertConsumer(config, ledger, kafka_consumer=kafka)
            assert consumer.poll_and_process() == 1
            kafka.commit.assert_called_once_with(message, asynchronous=False)
            worker = NotificationWorker(
                config,
                ledger=ledger,
                consumer=consumer,
                discord_client=DiscordClient("test-only", client=client),
            )
            worker.dispatch_batch()
        assert len(requests) == 1
        # Verify persistence using the model's canonical delivery key.
        from smplatform.core.alert_event import AlertEventV1

        event = AlertEventV1.model_validate_json(payload)
        records = ledger.get_record(event.delivery_key(config.environment, "123"))
        assert records.status == "sent"
        assert records.discord_message_id == "message-1"


def test_cli_disabled_send_exits_before_worker(monkeypatch):
    from smplatform.notifications import __main__ as cli

    worker = MagicMock()
    monkeypatch.setattr(cli, "NotificationWorker", worker)
    assert cli.cmd_run(NotificationConfig(discord_enabled=False, notification_dry_run=False)) == 1
    worker.assert_not_called()


def test_bootstrap_persists_boundary_and_uses_remote_filesystem(monkeypatch):
    spark = MagicMock()
    fs = spark._jvm.org.apache.hadoop.fs.Path.return_value.getFileSystem.return_value
    fs.exists.side_effect = [False, False]
    latest = MagicMock(return_value=42)
    monkeypatch.setattr(alert_relay, "BOOTSTRAP_FROM_START", False)
    monkeypatch.setattr(alert_relay, "get_latest_commit_version", latest)
    assert alert_relay.bootstrap_boundary(spark, "s3a://lake/checkpoint", "gold") == 42
    fs.create.return_value.writeUTF.assert_called_once_with("42")
    # Restart before Spark's checkpoint was created still keeps the original cutoff.
    fs.exists.side_effect = [True]
    fs.open.return_value.readUTF.return_value = "42"
    latest.reset_mock()
    assert alert_relay.bootstrap_boundary(spark, "s3a://lake/checkpoint", "gold") == 42
    latest.assert_not_called()
