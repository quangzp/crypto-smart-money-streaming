"""Sink của listener real-time (T3.0d): Kafka ``transfers.v1`` (key=address) + dry-run.

``TransfersSink`` là Protocol để test thay bằng fake mà không cần broker.
Kafka sink produce at-least-once: consumer dedup theo ``dedup_key`` ở tầng
sink (AD2 foreachBatch idempotent). Listener chỉ chuyển tiếp bản ghi gốc, không
gate (architecture.md §3, chốt 2026-10-16): kiểm tra ở job stream (``rules/quality.py``).
"""

from __future__ import annotations

import os
import uuid
from dataclasses import dataclass
from typing import Protocol

TOPIC_TRANSFERS = "transfers.v1"


@dataclass
class SinkStats:
    """Đếm lũy tiến: ``produced`` do sink đếm; ``quarantined``/``rejected`` do listener
    đếm khi gate loại (bản ghi không tới sink)."""

    produced: int = 0
    quarantined: int = 0
    rejected: int = 0


class TransfersSink(Protocol):
    stats: SinkStats

    def send(self, address: str, payload: str) -> None: ...

    def flush(self) -> None: ...


class LoggingSink:
    """Dry-run/CI: log ra stdout thay vì produce."""

    def __init__(self) -> None:
        self.stats = SinkStats()
        self.messages: list[tuple[str, str]] = []

    def send(self, address: str, payload: str) -> None:
        self.messages.append((address, payload))
        self.stats.produced += 1

    def flush(self) -> None:
        pass


class KafkaSink:
    """Kafka producer thật: topic ``transfers.v1``. ``key=address`` (AD7)."""

    def __init__(
        self,
        bootstrap: str,
        topic: str = TOPIC_TRANSFERS,
        client_id: str | None = None,
    ) -> None:
        from kafka import KafkaProducer

        self.stats = SinkStats()
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            client_id=client_id or f"listener-{uuid.uuid4().hex[:8]}",
            acks="all",
            value_serializer=lambda payload: payload.encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8") if key else None,
        )
        self._topic = topic

    def send(self, address: str, payload: str) -> None:
        self._producer.send(self._topic, key=address, value=payload)
        self.stats.produced += 1

    def flush(self) -> None:
        self._producer.flush()


def sink_from_env() -> TransfersSink:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "")
    if not bootstrap:
        return LoggingSink()
    return KafkaSink(bootstrap)
