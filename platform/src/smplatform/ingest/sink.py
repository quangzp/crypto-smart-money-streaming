"""Sinks của poller: Kafka ``transfers.v1`` (key=address) + DLQ + dry-run.

``TransfersSink``/``DeadLetterSink`` là Protocol để test thay bằng fake mà
không cần broker. Kafka sink produce at-least-once: consumer dedup theo
``dedup_key`` ở tầng sink (AD2 foreachBatch idempotent).
"""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass
from typing import Protocol

TOPIC_TRANSFERS = "transfers.v1"
TOPIC_DLQ = "transfers.v1.dlq"


@dataclass(frozen=True)
class DeadLetter:
    reason: str
    payload: str
    address: str


@dataclass
class SinkStats:
    produced: int = 0
    quarantined: int = 0
    rejected: int = 0


class TransfersSink(Protocol):
    def send(self, address: str, payload: str) -> None: ...

    def flush(self) -> None: ...


class DeadLetterSink(Protocol):
    def send_dlq(self, letter: DeadLetter) -> None: ...


class LoggingSink:
    """Dry-run/CI: log ra stdout thay vì produce."""

    def __init__(self) -> None:
        self.stats = SinkStats()
        self.messages: list[tuple[str, str]] = []
        self.dead_letters: list[DeadLetter] = []

    def send(self, address: str, payload: str) -> None:
        self.messages.append((address, payload))
        self.stats.produced += 1

    def send_dlq(self, letter: DeadLetter) -> None:
        self.dead_letters.append(letter)
        if letter.reason == "contract_creation":
            self.stats.quarantined += 1
        else:
            self.stats.rejected += 1

    def flush(self) -> None:
        pass


class KafkaSinks:
    """Kafka producer thật: topic chính + DLQ. ``key=address`` (AD7)."""

    def __init__(
        self,
        bootstrap: str,
        topic: str = TOPIC_TRANSFERS,
        dlq_topic: str = TOPIC_DLQ,
        client_id: str | None = None,
    ) -> None:
        from kafka import KafkaProducer

        self.stats = SinkStats()
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            client_id=client_id or f"poller-{uuid.uuid4().hex[:8]}",
            acks="all",
            value_serializer=lambda payload: payload.encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8") if key else None,
        )
        self._topic = topic
        self._dlq_topic = dlq_topic

    def send(self, address: str, payload: str) -> None:
        self._producer.send(self._topic, key=address, value=payload)
        self.stats.produced += 1

    def send_dlq(self, letter: DeadLetter) -> None:
        envelope = json.dumps(
            {
                "reason": letter.reason,
                "address": letter.address,
                "payload": json.loads(letter.payload),
            },
            separators=(",", ":"),
        )
        self._producer.send(self._dlq_topic, key=letter.address, value=envelope)
        if letter.reason == "contract_creation":
            self.stats.quarantined += 1
        else:
            self.stats.rejected += 1

    def flush(self) -> None:
        self._producer.flush()


def sinks_from_env() -> tuple[TransfersSink, DeadLetterSink]:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "")
    if not bootstrap:
        return LoggingSink(), LoggingSink()
    sink = KafkaSinks(bootstrap)
    return sink, sink
