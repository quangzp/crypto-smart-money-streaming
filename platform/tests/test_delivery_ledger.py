import datetime as dt

from smplatform.notifications.ledger import DeliveryLedger


def test_ledger_record_and_deduplicate(tmp_path):
    db_file = str(tmp_path / "ledger.sqlite3")
    ledger = DeliveryLedger(db_file)

    key = "dev:channel_1:alert_100"
    is_new, status = ledger.record_event(key, "alert_100", '{"test": 1}', "pending")
    assert is_new is True
    assert status == "pending"

    # Second insert with same key should be detected as duplicate
    is_new2, status2 = ledger.record_event(key, "alert_100", '{"test": 1}', "pending")
    assert is_new2 is False
    assert status2 == "pending"


def test_ledger_claim_and_transitions(tmp_path):
    db_file = str(tmp_path / "ledger.sqlite3")
    ledger = DeliveryLedger(db_file)

    key = "dev:channel_1:alert_101"
    ledger.record_event(key, "alert_101", '{"val": 100}', "pending")

    pending = ledger.claim_pending_records(limit=10)
    assert len(pending) == 1
    assert pending[0].delivery_key == key

    # Mark sending
    ledger.mark_sending(key, "nonce123")
    rec = ledger.get_record(key)
    assert rec.status == "sending"
    assert rec.attempts == 1
    assert rec.nonce == "nonce123"

    # Mark sent
    ledger.mark_sent(key, "discord_msg_999")
    rec = ledger.get_record(key)
    assert rec.status == "sent"
    assert rec.discord_message_id == "discord_msg_999"

    # Should no longer be pending
    assert len(ledger.claim_pending_records(limit=10)) == 0


def test_ledger_retry_and_dead_with_dlq(tmp_path):
    db_file = str(tmp_path / "ledger.sqlite3")
    ledger = DeliveryLedger(db_file)

    key = "dev:channel_1:alert_102"
    ledger.record_event(key, "alert_102", '{"val": 200}', "pending")

    # Mark retry with future time
    future_time = dt.datetime.now(dt.UTC) + dt.timedelta(minutes=5)
    ledger.mark_retry(key, future_time, "Rate limit")

    # Should not be claimable right now
    assert len(ledger.claim_pending_records(limit=10)) == 0

    # But claimable at future time
    assert (
        len(ledger.claim_pending_records(limit=10, now=future_time + dt.timedelta(seconds=1))) == 1
    )

    # Mark dead -> writes into dlq_outbox atomically
    ledger.mark_dead(key, "max_retries_exceeded", "HTTP 500")
    rec = ledger.get_record(key)
    assert rec.status == "dead"
    assert "max_retries_exceeded" in rec.last_error

    dlq_entries = ledger.get_uncommitted_dlq(limit=10)
    assert len(dlq_entries) == 1
    assert dlq_entries[0].delivery_key == key
    assert dlq_entries[0].reason == "max_retries_exceeded"

    # Mark published
    ledger.mark_dlq_published(dlq_entries[0].id)
    assert len(ledger.get_uncommitted_dlq(limit=10)) == 0


def test_ledger_counts(tmp_path):
    db_file = str(tmp_path / "ledger.sqlite3")
    ledger = DeliveryLedger(db_file)

    ledger.record_event("k1", "a1", "{}", "pending")
    ledger.record_event("k2", "a2", "{}", "skipped", skip_reason="stale")
    ledger.record_event("k3", "a3", "{}", "pending")
    ledger.mark_sent("k3", "m3")

    counts = ledger.count_by_status()
    assert counts.get("pending") == 1
    assert counts.get("skipped") == 1
    assert counts.get("sent") == 1
