from __future__ import annotations

import contextlib
import datetime as dt
import json
import logging
import random
import threading
import time
from typing import Any

from smplatform.core.alert_event import AlertEventV1
from smplatform.notifications.config import NotificationConfig
from smplatform.notifications.consumer import AlertConsumer
from smplatform.notifications.discord_client import DiscordClient
from smplatform.notifications.formatter import format_discord_message
from smplatform.notifications.ledger import DeliveryLedger, LedgerRecord
from smplatform.notifications.metrics import (
    DELIVERY_LATENCY,
    NOTIFICATIONS_DEAD,
    NOTIFICATIONS_PENDING,
    NOTIFICATIONS_RETRIED,
    NOTIFICATIONS_SENT,
    NOTIFICATIONS_SKIPPED,
    NOTIFICATIONS_UNCERTAIN,
    RATE_LIMIT_WAIT,
)
from smplatform.notifications.policy import evaluate_policy

log = logging.getLogger("notifications.worker")


class NotificationWorker:
    def __init__(
        self,
        config: NotificationConfig,
        ledger: DeliveryLedger | None = None,
        discord_client: DiscordClient | None = None,
        consumer: AlertConsumer | None = None,
        dlq_producer: Any = None,
    ) -> None:
        self.config = config
        self.ledger = ledger or DeliveryLedger(config.notification_ledger_path)
        self.discord_client = discord_client or DiscordClient(bot_token=config.discord_bot_token)
        self.consumer = consumer or AlertConsumer(config, self.ledger)
        self._dlq_producer = dlq_producer

        self.running = False
        self.is_paused = False
        self.pause_reason = ""
        self._recent_sent_times: list[float] = []
        self._lock = threading.Lock()

    def _init_dlq_producer(self) -> Any:
        if self._dlq_producer is not None:
            return self._dlq_producer
        try:
            from confluent_kafka import Producer

            self._dlq_producer = Producer({"bootstrap.servers": self.config.kafka_bootstrap})
            return self._dlq_producer
        except Exception as exc:
            log.warning("Không thể khởi tạo Kafka Producer cho DLQ: %s", exc)
            return None

    def is_rate_limited_locally(self) -> bool:
        """Check sliding window rate limit of messages per minute."""
        now = time.monotonic()
        with self._lock:
            # Purge timestamps older than 60s
            self._recent_sent_times = [t for t in self._recent_sent_times if now - t < 60.0]
            return len(self._recent_sent_times) >= self.config.discord_max_messages_per_minute

    def record_sent_timestamp(self) -> None:
        with self._lock:
            self._recent_sent_times.append(time.monotonic())

    def dispatch_one(self, record: LedgerRecord) -> None:
        """Dispatch a single alert record according to retry and delivery policy."""
        try:
            data = json.loads(record.payload)
            event = AlertEventV1(**data)
        except Exception as exc:
            log.error("Lỗi parse payload từ ledger %s: %s", record.delivery_key, exc)
            self.ledger.mark_dead(record.delivery_key, "corrupt_payload", str(exc))
            NOTIFICATIONS_DEAD.labels(reason="corrupt_payload").inc()
            return

        # Re-check freshness prior to dispatch
        policy_res = evaluate_policy(event, self.config)
        if not policy_res.allowed:
            NOTIFICATIONS_SKIPPED.labels(reason=policy_res.reason.split(":")[0]).inc()
            self.ledger.mark_skipped(record.delivery_key, policy_res.reason)
            log.info("Bỏ qua alert %s lúc dispatch: %s", record.delivery_key, policy_res.reason)
            return

        payload, nonce = format_discord_message(event, self.config)

        # Dry run execution
        if self.config.notification_dry_run:
            self.ledger.mark_sent(record.delivery_key, f"dry_run_{event.alert_id[:12]}")
            self.record_sent_timestamp()
            NOTIFICATIONS_SENT.labels(severity=event.severity).inc()
            log.info(
                "[DRY RUN] Đã mô phỏng gửi thành công alert: %s (%s $ %s)",
                event.alert_id[:8],
                event.severity,
                event.value_usd,
            )
            return

        # Live dispatch
        self.ledger.mark_sending(record.delivery_key, nonce)
        resp = self.discord_client.send_message(self.config.discord_channel_id, payload)

        if resp.status_code in (200, 201):
            msg_id = resp.message_id or "unknown"
            self.ledger.mark_sent(record.delivery_key, msg_id)
            self.record_sent_timestamp()
            NOTIFICATIONS_SENT.labels(severity=event.severity).inc()

            # Measure latency
            with contextlib.suppress(Exception):
                det_dt = dt.datetime.fromisoformat(event.detected_at.replace("Z", "+00:00"))
                latency = (dt.datetime.now(dt.UTC) - det_dt).total_seconds()
                if latency >= 0:
                    DELIVERY_LATENCY.observe(latency)

            log.info(
                "Đã gửi thành công Discord alert %s (message ID: %s)", event.alert_id[:8], msg_id
            )
            return

        # 429 Rate limited
        if resp.status_code == 429:
            retry_wait = resp.retry_after or 2.0
            next_at = dt.datetime.now(dt.UTC) + dt.timedelta(seconds=retry_wait)
            RATE_LIMIT_WAIT.inc(retry_wait)
            NOTIFICATIONS_RETRIED.labels(status_code="429").inc()
            self.ledger.mark_retry(record.delivery_key, next_at, "Rate limited (429)")
            log.warning(
                "Rate limit từ Discord: hoãn lại alert %s đến %s", record.delivery_key, next_at
            )
            time.sleep(min(retry_wait, 5.0))
            return

        # 401 Unauthorized / 403 Forbidden
        if resp.status_code in (401, 403):
            self.is_paused = True
            self.pause_reason = f"Discord HTTP {resp.status_code}: {resp.error_message}"
            log.critical("TẠM DỪNG GỬI: %s", self.pause_reason)
            self.ledger.mark_retry(
                record.delivery_key,
                dt.datetime.now(dt.UTC) + dt.timedelta(minutes=5),
                self.pause_reason,
            )
            return

        # 400 Bad Request
        if resp.status_code == 400:
            NOTIFICATIONS_DEAD.labels(reason="400_bad_request").inc()
            self.ledger.mark_dead(record.delivery_key, "400_bad_request", resp.error_message)
            log.error(
                "Discord từ chối payload (400) cho alert %s -> Chuyển vào DLQ", record.delivery_key
            )
            return

        # Uncertain timeout
        if resp.is_uncertain:
            NOTIFICATIONS_UNCERTAIN.inc()
            self.ledger.mark_uncertain(
                record.delivery_key, resp.error_message or "Timeout / uncertain"
            )
            log.warning(
                "Trạng thái uncertain cho alert %s: %s", record.delivery_key, resp.error_message
            )
            return

        # 5xx or connection error: exponential backoff
        attempts = record.attempts + 1
        if attempts >= 8:
            NOTIFICATIONS_DEAD.labels(reason="max_retries_exceeded").inc()
            self.ledger.mark_dead(record.delivery_key, "max_retries_exceeded", resp.error_message)
            log.error(
                "Vượt quá số lần thử lại (8) cho alert %s -> Đưa vào DLQ", record.delivery_key
            )
            return

        # Backoff: 2s -> 4s -> 8s -> 16s... + jitter, cap 300s
        backoff_sec = min(300.0, (2.0**attempts) + random.uniform(0.5, 2.0))
        next_at = dt.datetime.now(dt.UTC) + dt.timedelta(seconds=backoff_sec)
        NOTIFICATIONS_RETRIED.labels(status_code=str(resp.status_code)).inc()
        self.ledger.mark_retry(
            record.delivery_key, next_at, resp.error_message or "Transient error"
        )
        log.info(
            "Lỗi tạm thời (%d), thử lại alert %s lần %d vào %s",
            resp.status_code,
            record.delivery_key,
            attempts,
            next_at,
        )

    def dispatch_batch(self, batch_size: int = 5) -> int:
        """Fetch and dispatch eligible pending alerts from ledger."""
        if self.is_paused:
            return 0

        if self.is_rate_limited_locally():
            log.debug(
                "Đạt giới hạn gửi cục bộ (%d msg/phút), chờ...",
                self.config.discord_max_messages_per_minute,
            )
            return 0

        pending_records = self.ledger.claim_pending_records(limit=batch_size)
        NOTIFICATIONS_PENDING.set(len(pending_records))

        count = 0
        for rec in pending_records:
            if self.is_rate_limited_locally() or self.is_paused:
                break
            self.dispatch_one(rec)
            count += 1
        return count

    def publish_dlq_outbox(self) -> int:
        """Publish unpublished DLQ entries to Kafka."""
        uncommitted = self.ledger.get_uncommitted_dlq(limit=20)
        if not uncommitted:
            return 0

        producer = self._init_dlq_producer()
        if producer is None:
            return 0

        count = 0
        for entry in uncommitted:
            try:
                dlq_payload = json.dumps(
                    {
                        "delivery_key": entry.delivery_key,
                        "alert_id": entry.alert_id,
                        "payload": entry.payload,
                        "reason": entry.reason,
                        "error_detail": entry.error_detail,
                        "created_at": entry.created_at.isoformat(),
                    }
                )
                producer.produce(
                    topic=self.config.kafka_alert_dlq_topic,
                    key=entry.alert_id.encode("utf-8"),
                    value=dlq_payload.encode("utf-8"),
                )
                producer.flush(1.0)
                self.ledger.mark_dlq_published(entry.id)
                count += 1
            except Exception as exc:
                log.error("Lỗi publish DLQ outbox id %d lên Kafka: %s", entry.id, exc)
                break
        return count

    def run(self) -> None:
        """Main service loop running consumer polling, dispatching, and DLQ outbox."""
        self.running = True
        log.info(
            "Khởi động Notifier Worker (mode=%s, dry_run=%s, ledger=%s)",
            self.config.notification_mode,
            self.config.notification_dry_run,
            self.config.notification_ledger_path,
        )

        while self.running:
            try:
                # 1. Ingest Kafka messages
                self.consumer.poll_and_process(timeout=0.5)

                # 2. Dispatch pending messages from ledger
                self.dispatch_batch(batch_size=5)

                # 3. Publish DLQ outbox
                self.publish_dlq_outbox()

            except Exception as exc:
                log.error("Lỗi vòng lặp worker: %s", exc)
                time.sleep(1.0)

    def stop(self) -> None:
        self.running = False
        self.consumer.close()
        self.discord_client.close()
        log.info("Notifier Worker đã dừng.")
