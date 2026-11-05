import datetime as dt
import json
import httpx

from smplatform.core.alert_event import AlertEventV1
from smplatform.notifications.config import NotificationConfig
from smplatform.notifications.consumer import AlertConsumer
from smplatform.notifications.discord_client import DiscordClient
from smplatform.notifications.ledger import DeliveryLedger
from smplatform.notifications.worker import NotificationWorker


def create_sample_event(tx_id: int = 1, usd: str = "3000000") -> AlertEventV1:
    tx = "0x" + f"{tx_id:064x}"
    return AlertEventV1(
        tx_hash=tx,
        log_index=0,
        event_time=dt.datetime.now(dt.UTC).isoformat(),
        detected_at=dt.datetime.now(dt.UTC).isoformat(),
        from_address="0x" + "1" * 40,
        from_entity="Wintermute",
        to_address="0x" + "2" * 40,
        to_entity="Binance",
        token="ETH",
        amount="1000",
        value_usd=usd,
        severity="HIGH",
        source_mode="live",
    )


def test_consumer_deduplication(tmp_path):
    ledger = DeliveryLedger(str(tmp_path / "ledger.sqlite3"))
    config = NotificationConfig(
        notification_mode="live",
        discord_channel_id="ch_1",
        discord_min_usd=1000000.0,
    )
    consumer = AlertConsumer(config=config, ledger=ledger)

    event = create_sample_event(1)
    raw_json = event.model_dump_json()

    # Ingest 10 times
    for _ in range(10):
        consumer.process_raw_message(raw_json)

    # Only 1 record in ledger
    records = ledger.claim_pending_records(limit=20)
    assert len(records) == 1
    assert records[0].alert_id == event.alert_id


def test_worker_dry_run_dispatch(tmp_path):
    ledger = DeliveryLedger(str(tmp_path / "ledger.sqlite3"))
    config = NotificationConfig(
        notification_mode="live",
        notification_dry_run=True,
        discord_channel_id="ch_1",
    )
    worker = NotificationWorker(config=config, ledger=ledger)

    event = create_sample_event(2)
    key = event.delivery_key(config.environment, config.discord_channel_id)
    ledger.record_event(key, event.alert_id, event.model_dump_json(), "pending")

    dispatched = worker.dispatch_batch(batch_size=5)
    assert dispatched == 1

    rec = ledger.get_record(key)
    assert rec.status == "sent"
    assert rec.discord_message_id.startswith("dry_run_")


def test_worker_retry_on_server_error(tmp_path):
    ledger = DeliveryLedger(str(tmp_path / "ledger.sqlite3"))
    config = NotificationConfig(
        notification_mode="live",
        notification_dry_run=False,
        discord_channel_id="ch_1",
        discord_bot_token="test_token",
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="Internal Server Error")

    mock_client = httpx.Client(transport=httpx.MockTransport(handler))
    discord = DiscordClient(bot_token="test_token", client=mock_client)

    worker = NotificationWorker(
        config=config, ledger=ledger, discord_client=discord
    )

    event = create_sample_event(3)
    key = event.delivery_key(config.environment, config.discord_channel_id)
    ledger.record_event(key, event.alert_id, event.model_dump_json(), "pending")

    worker.dispatch_batch(batch_size=5)
    rec = ledger.get_record(key)
    assert rec.status == "retry"
    assert rec.attempts == 1
    assert rec.next_attempt_at is not None


def test_worker_dead_on_max_retries(tmp_path):
    ledger = DeliveryLedger(str(tmp_path / "ledger.sqlite3"))
    config = NotificationConfig(
        notification_mode="live",
        notification_dry_run=False,
        discord_channel_id="ch_1",
        discord_bot_token="test_token",
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="Internal Server Error")

    mock_client = httpx.Client(transport=httpx.MockTransport(handler))
    discord = DiscordClient(bot_token="test_token", client=mock_client)

    worker = NotificationWorker(
        config=config, ledger=ledger, discord_client=discord
    )

    event = create_sample_event(4)
    key = event.delivery_key(config.environment, config.discord_channel_id)
    ledger.record_event(key, event.alert_id, event.model_dump_json(), "pending")

    # Simulate already had 7 attempts
    with ledger._get_connection() as conn:
        conn.execute("UPDATE delivery_ledger SET attempts = 7 WHERE delivery_key = ?", (key,))

    worker.dispatch_batch(batch_size=5)
    rec = ledger.get_record(key)
    assert rec.status == "dead"
    assert "max_retries_exceeded" in rec.last_error

    # DLQ outbox has the record
    dlq_list = ledger.get_uncommitted_dlq(limit=10)
    assert len(dlq_list) == 1
    assert dlq_list[0].delivery_key == key
