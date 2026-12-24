from __future__ import annotations

import json
import logging
import os
import signal
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from smplatform.core.flows import (
    ALERT_THRESHOLD_USD,
    CEX_DEPOSIT,
    DEPOSIT_TAG,
    EXCHANGE_TYPES,
    enrich,
    is_whale_alert,
)
from smplatform.core.labels import Label, LabelRegistry
from smplatform.core.transfer import InvalidTransferError, parse_transfer
from smplatform.infra.config import load_registry
from smplatform.processing.streaming.fast_alerts import LIVE_SOURCES, kafka_records


class _MissingRedisError(Exception):
    pass


try:
    from redis import RedisError
except ImportError:  # pragma: no cover
    RedisError = _MissingRedisError  # type: ignore[misc, assignment]

log = logging.getLogger("alert-consumer")

METRICS_PORT = 9108
SEEN_TTL_S = 7 * 86400
DEFAULT_DEPOSIT_TABLE = "s3://lakehouse/lake/gold/deposit_addresses"
DEMO_MIN_USD = float(os.environ.get("ALERT_DEMO_MIN_USD") or "inf")


def find_alert(
    raw: bytes, registry: LabelRegistry, demo_min_usd: float = DEMO_MIN_USD
) -> dict[str, Any] | None:
    try:
        data = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise InvalidTransferError("bản ghi không phải JSON hợp lệ", ["invalid_json"]) from exc
    if not isinstance(data, dict):
        raise InvalidTransferError("bản ghi không phải JSON object", ["not_object"])

    try:
        raw_usd = data["value_usd"]
        if isinstance(raw_usd, bool):
            raise TypeError("bool")
        value_usd = float(raw_usd)
    except (KeyError, TypeError, ValueError) as exc:
        raise InvalidTransferError("thiếu hoặc sai value_usd", ["invalid_value_usd"]) from exc
    # Bỏ qua sớm giao dịch dưới ngưỡng để khỏi chạy parse_transfer và enrich
    if value_usd < min(ALERT_THRESHOLD_USD, demo_min_usd):
        return None

    tx = parse_transfer(raw)
    [row] = enrich([tx.model_dump()], registry)
    if is_whale_alert(row):
        rule = "fund_to_exchange"
    # Chỉ nhận rpc: giao dịch giả của simulator và Lab không được tạo cảnh báo theo luật nới lỏng
    elif (
        tx.source in LIVE_SOURCES
        and row.to_type in EXCHANGE_TYPES
        and row.from_type not in EXCHANGE_TYPES
        and row.value_usd >= demo_min_usd
        and row.from_entity != row.to_entity
    ):
        rule = "any_to_exchange"
    else:
        return None
    return {
        "tx_hash": row.tx_hash,
        "log_index": row.log_index,
        "block_time": row.ts,
        "token_symbol": row.token,
        "amount_d": row.amount,
        "value_usd": row.value_usd,
        "from_address": row.from_address,
        "from_entity": row.from_entity,
        "to_address": row.to_address,
        "to_entity": row.to_entity,
        "source": tx.source,
        "rule": rule,
    }


def load_deposits() -> list[Label]:
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    uri = os.environ.get("DEPOSIT_TABLE", DEFAULT_DEPOSIT_TABLE)
    options = {
        # MinIO treo thì bỏ sau vài giây, để consumer vẫn khởi động được với nhãn có sẵn
        "connect_timeout": "2s",
        "timeout": "5s",
        "max_retries": "1",
        "retry_timeout": "10s",
        "AWS_ALLOW_HTTP": "true",
        "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", ""),
        "AWS_SECRET_ACCESS_KEY": os.environ.get("AWS_SECRET_ACCESS_KEY", ""),
    }
    if endpoint := os.environ.get("S3_ENDPOINT", ""):
        options["AWS_ENDPOINT_URL"] = endpoint
    storage_options = options if uri.startswith("s3") or endpoint else None
    try:
        dt_table = DeltaTable(uri, storage_options=storage_options)
        table = dt_table.to_pyarrow_dataset().to_table(columns=["address", "entity_name"])
    except TableNotFoundError:
        return []
    return [
        Label(str(r["address"]).lower(), str(r["entity_name"]), CEX_DEPOSIT, DEPOSIT_TAG)
        for r in table.to_pylist()
        if r.get("address") and r.get("entity_name")
    ]


class DepositLabels:
    def __init__(
        self,
        load: Callable[[], list[Label]] = load_deposits,
        metrics: Metrics | None = None,
    ) -> None:
        self._load, self._metrics = load, metrics
        self._stop = threading.Event()
        self.registry: LabelRegistry = load_registry()
        if metrics is not None:
            metrics.labels.set(len(self.registry))

    def refresh(self) -> bool:
        try:
            deposits = self._load()
            updated = load_registry().with_labels(deposits)
        except Exception as exc:
            log.warning(
                "chưa nạp được ví nạp sàn (%s), dùng %d nhãn đang có", exc, len(self.registry)
            )
            return False
        # Gán một lần để luồng chính luôn đọc được bộ nhãn nhất quán không cần khóa
        self.registry = updated
        if self._metrics is not None:
            self._metrics.labels.set(len(updated))
        log.info("đã nạp %d nhãn (%d ví nạp sàn)", len(updated), len(deposits))
        return True

    def start(self) -> None:
        ok = self.refresh()
        interval = float(os.environ.get("LABEL_REFRESH_S", "300"))

        def loop() -> None:
            nonlocal ok
            while not self._stop.wait(interval if ok else 30.0):
                ok = self.refresh()

        threading.Thread(target=loop, name="label-refresh", daemon=True).start()

    def stop(self) -> None:
        self._stop.set()


class Seen:
    def __init__(self, redis: Any = None) -> None:
        self._redis = redis

    def is_new(self, alert_id: str) -> bool:
        if self._redis is None:
            return True
        try:
            return not self._redis.exists(f"alert-consumer:sent:{alert_id}")
        except RedisError as exc:
            log.warning("lỗi Redis khi kiểm tra %s (%s), coi như mới", alert_id, exc)
            return True

    def mark(self, alert_id: str) -> None:
        if self._redis is None:
            return
        try:
            self._redis.set(f"alert-consumer:sent:{alert_id}", "1", ex=SEEN_TTL_S)
        except RedisError as exc:
            log.warning("lỗi Redis khi đánh dấu %s (%s)", alert_id, exc)


_PROM: dict[str, Any] = {}


class Metrics:
    def __init__(self) -> None:
        if not _PROM:
            from prometheus_client import Counter, Gauge, Histogram

            _PROM.update(
                records=Counter("alert_consumer_records_total", "Bản ghi đã xử lý", ["result"]),
                latency=Histogram(
                    "alert_consumer_latency_seconds",
                    "Độ trễ từ lúc vào Kafka tới khi publish cảnh báo",
                    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
                ),
                labels=Gauge("alert_consumer_labels", "Số nhãn đang giữ trong bộ nhớ"),
            )
        self.records = _PROM["records"]
        self.latency = _PROM["latency"]
        self.labels = _PROM["labels"]


def pin_offsets(consumer: Any, partitions: list[Any]) -> None:
    """Partition chưa có offset thì commit ngay vị trí cuối làm mốc. Thiếu mốc này, lần khởi động
    lại hoặc chia lại partition sẽ nhảy tới cuối (latest) và mất cảnh báo ở giữa."""
    missing = [tp for tp in consumer.committed(partitions, timeout=10) if tp.offset < 0]
    for tp in missing:
        _low, tp.offset = consumer.get_watermark_offsets(tp, timeout=10)
    if missing:
        consumer.commit(offsets=missing, asynchronous=False)
        log.info("đặt mốc đọc cho %d partition mới", len(missing))


class AlertConsumer:
    def __init__(
        self,
        consumer: Any,
        producer: Any,
        labels: DepositLabels,
        seen: Seen,
        metrics: Metrics | None = None,
        alert_topic: str = "alerts.v1",
    ) -> None:
        self._consumer, self._producer = consumer, producer
        self._labels, self._seen = labels, seen
        self._metrics = metrics or Metrics()
        self._alert_topic = alert_topic
        self._stop = threading.Event()
        self._metrics.labels.set(len(labels.registry))

    def _publish(self, msg: Any, row: dict[str, Any]) -> None:
        [(alert_id, payload)] = kafka_records([row], datetime.now(UTC), rule=row["rule"])
        if not self._seen.is_new(alert_id):
            self._metrics.records.labels("duplicate").inc()
            return

        errors: list[object] = []

        def on_delivery(err: object, _msg: object) -> None:
            if err is not None:
                errors.append(err)

        self._producer.produce(
            self._alert_topic,
            key=alert_id.encode("utf-8"),
            value=payload.encode("utf-8"),
            headers=[("producer", b"alert-consumer")],
            on_delivery=on_delivery,
        )
        remaining = self._producer.flush(10)
        if remaining > 0 or errors:
            raise RuntimeError(f"gửi cảnh báo {alert_id} lỗi ({remaining}, {errors[:1]})")

        # Thứ tự publish → mark → store offset: crash chỉ gây trùng, không mất cảnh báo
        self._seen.mark(alert_id)
        self._metrics.records.labels("alert").inc()
        ts_type, ts_ms = msg.timestamp()
        latency_s = max(0.0, time.time() - ts_ms / 1000.0) if ts_type and ts_ms > 0 else 0.0
        if ts_type and ts_ms > 0:
            self._metrics.latency.observe(latency_s)
        log.info(
            "cảnh báo %s %s → %s $%.0f, trễ %.0f ms",
            json.loads(payload)["severity"],
            row["from_entity"],
            row["to_entity"],
            row["value_usd"],
            latency_s * 1000.0,
        )

    def handle(self, msg: Any) -> None:
        try:
            row = find_alert(msg.value(), self._labels.registry)
        except InvalidTransferError as exc:
            log.warning(
                "bỏ qua bản ghi hỏng tại %s[%d]@%d: %s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                exc,
            )
            self._metrics.records.labels("invalid").inc()
        else:
            if row is None:
                self._metrics.records.labels("ignored").inc()
            else:
                self._publish(msg, row)
        self._consumer.store_offsets(message=msg)

    def run(self) -> None:
        # Poll từng bản ghi để không chờ gom lô như consume(n)
        while not self._stop.is_set():
            msg = self._consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.warning("Kafka: %s", msg.error())
                continue
            self.handle(msg)

    def stop(self) -> None:
        self._stop.set()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    from confluent_kafka import Consumer, Producer
    from prometheus_client import start_http_server

    from smplatform.infra import redis as redis_infra

    start_http_server(METRICS_PORT)
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    transfers_topic = os.environ.get("TRANSFERS_TOPIC", "transfers.v1")
    alert_topic = os.environ.get("KAFKA_ALERT_TOPIC", "alerts.v1")
    metrics = Metrics()
    labels = DepositLabels(metrics=metrics)
    labels.start()
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "alert-consumer",
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 1000,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "latest",
            "partition.assignment.strategy": "cooperative-sticky",
        }
    )
    producer = Producer(
        {"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True, "linger.ms": 0}
    )
    redis = redis_infra.connect(fail_fast=True) if redis_infra.configured() else None
    ac = AlertConsumer(consumer, producer, labels, Seen(redis), metrics, alert_topic)

    def _stop(_signum: int, _frame: object) -> None:
        ac.stop()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    consumer.subscribe([transfers_topic], on_assign=pin_offsets)
    log.info("đang nghe %s → %s", transfers_topic, alert_topic)
    try:
        ac.run()
    finally:
        labels.stop()
        consumer.close()


if __name__ == "__main__":
    main()
