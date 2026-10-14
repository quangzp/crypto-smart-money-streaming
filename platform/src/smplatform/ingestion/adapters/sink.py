from __future__ import annotations

import json


class MemorySink:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str, dict]] = []

    def send(self, topic: str, key: str, value: dict) -> None:
        self.messages.append((topic, key, value))

    def flush(self) -> None:
        pass


class KafkaSink:
    def __init__(self, bootstrap: str) -> None:
        from confluent_kafka import Producer

        self._p = Producer(
            {
                "bootstrap.servers": bootstrap,
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "zstd",
                "linger.ms": 50,
            }
        )
        self._errors: list[str] = []

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self._errors.append(str(err))

    def send(self, topic: str, key: str, value: dict) -> None:
        self._p.produce(
            topic, key=key.encode(), value=json.dumps(value).encode(), on_delivery=self._on_delivery
        )
        self._p.poll(0)

    def flush(self) -> None:
        remaining = self._p.flush(30)
        if remaining or self._errors:
            errors, self._errors = self._errors, []
            raise RuntimeError(f"Kafka chưa xác nhận {remaining} bản ghi; lỗi: {errors[:3]}")
