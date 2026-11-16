from __future__ import annotations

import contextlib
import json
import logging
from typing import Any

from smplatform.core.alert_event import AlertEventV1
from smplatform.notifications.config import NotificationConfig
from smplatform.notifications.ledger import DeliveryLedger
from smplatform.notifications.metrics import (
    NOTIFICATIONS_DEDUPED,
    NOTIFICATIONS_RECEIVED,
    NOTIFICATIONS_SKIPPED,
)
from smplatform.notifications.policy import evaluate_policy

log = logging.getLogger("notifications.consumer")


class AlertConsumer:
    def __init__(
        self,
        config: NotificationConfig,
        ledger: DeliveryLedger,
        kafka_consumer: Any = None,
    ) -> None:
        self.config = config
        self.ledger = ledger
        self._consumer = kafka_consumer

    def _init_kafka_consumer(self) -> Any:
        if self._consumer is not None:
            return self._consumer
        try:
            from confluent_kafka import Consumer

            conf = {
                "bootstrap.servers": self.config.kafka_bootstrap,
                "group.id": self.config.kafka_alert_consumer_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
            c = Consumer(conf)
            c.subscribe([self.config.kafka_alert_topic])
            self._consumer = c
            return c
        except Exception as exc:
            log.error("Không thể kết nối Kafka Consumer: %s", exc)
            raise

    def process_raw_message(self, raw_value: str | bytes) -> bool:
        """Process one raw Kafka message. Returns True when the offset can be committed."""
        raw_text = raw_value.decode("utf-8") if isinstance(raw_value, bytes) else str(raw_value)

        try:
            data = json.loads(raw_text)
            event = AlertEventV1(**data)
        except Exception as exc:
            log.error(
                "Bỏ qua tin nhắn không đúng định dạng AlertEventV1: %s (raw: %s)",
                exc,
                raw_text[:200],
            )
            # Return True to commit offset and avoid poison pill loop
            return True

        NOTIFICATIONS_RECEIVED.labels(source_mode=event.source_mode).inc()

        delivery_key = event.delivery_key(self.config.environment, self.config.discord_channel_id)

        policy_res = evaluate_policy(event, self.config)
        if not policy_res.allowed:
            NOTIFICATIONS_SKIPPED.labels(reason=policy_res.reason.split(":")[0]).inc()
            is_new, _status = self.ledger.record_event(
                delivery_key=delivery_key,
                alert_id=event.alert_id,
                payload=event.model_dump_json(),
                initial_status="skipped",
                skip_reason=policy_res.reason,
            )
            if not is_new:
                NOTIFICATIONS_DEDUPED.inc()
            return True

        # Policy allowed: record as pending
        is_new, status = self.ledger.record_event(
            delivery_key=delivery_key,
            alert_id=event.alert_id,
            payload=event.model_dump_json(),
            initial_status="pending",
        )
        if not is_new:
            NOTIFICATIONS_DEDUPED.inc()
            log.info(
                "Bản ghi trùng đã tồn tại trong ledger với trạng thái '%s': %s",
                status,
                delivery_key,
            )

        return True

    def poll_and_process(self, timeout: float = 1.0) -> int:
        """Poll once from Kafka and process messages."""
        consumer = self._init_kafka_consumer()
        msg = consumer.poll(timeout)
        if msg is None:
            return 0
        if msg.error():
            log.warning("Kafka poll warning/error: %s", msg.error())
            return 0

        success = self.process_raw_message(msg.value())
        if success:
            consumer.commit(msg, asynchronous=False)
            return 1
        return 0

    def close(self) -> None:
        if self._consumer is not None:
            with contextlib.suppress(Exception):
                self._consumer.close()
