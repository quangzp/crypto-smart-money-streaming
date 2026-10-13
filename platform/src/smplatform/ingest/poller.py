"""Poller ingestion: Data API v1 (simulator / Etherscan replay) → quality gate → Kafka
``transfers.v1``.

Thiết kế phân tán:
- Chia việc theo shard: pod thứ ``SHARD_INDEX`` trong ``SHARD_COUNT`` chỉ poll các ví có
  ``crc32(address) % SHARD_COUNT == SHARD_INDEX`` (StatefulSet ordinal) → thêm replica = chia
  nhỏ việc.
- Cursor (block kế tiếp) mỗi ví lưu ở Redis → pod chết/khởi động lại tiếp tục đúng chỗ.
- At-least-once: chỉ lưu cursor SAU khi Kafka xác nhận (flush) → có thể trùng, không mất.
  Trùng còn đến từ thiết kế API (một transfer giữa 2 ví seed xuất hiện ở cả 2 lần poll) →
  downstream dedup theo ``tx_hash:log_index`` (Spark dropDuplicates + MERGE).
- Key Kafka = address → mọi giao dịch của một ví vào cùng partition (giữ thứ tự theo ví).

Chạy: ``python -m smplatform.ingest.poller`` (biến môi trường xem ``PollerConfig``).
"""

from __future__ import annotations

import json
import logging
import os
import time
import zlib
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Protocol

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from smplatform.ingest.quality import Rejected, to_transfer
from smplatform.labels import load_registry
from smplatform.market import BinanceClient, PriceBook
from smplatform.resilience import CircuitBreaker, CircuitOpenError

log = logging.getLogger("poller")


def default_shard_index() -> int:
    """SHARD_INDEX nếu có, không thì ordinal của pod StatefulSet (``poller-2`` → 2)."""
    if os.environ.get("SHARD_INDEX"):
        return int(os.environ["SHARD_INDEX"])
    suffix = os.environ.get("HOSTNAME", "").rsplit("-", 1)[-1]
    return int(suffix) if suffix.isdigit() else 0


@dataclass
class PollerConfig:
    data_api_url: str = os.environ.get("DATA_API_URL", "http://localhost:8000")
    kafka_bootstrap: str = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    topic: str = os.environ.get("TOPIC", "transfers.v1")
    dlq_topic: str = os.environ.get("DLQ_TOPIC", "transfers.v1.dlq")
    redis_url: str = os.environ.get("REDIS_URL", "")
    shard_index: int = field(default_factory=lambda: default_shard_index())
    shard_count: int = int(os.environ.get("SHARD_COUNT", "1"))
    start_block: int = int(os.environ.get("START_BLOCK", "0"))
    page_limit: int = int(os.environ.get("PAGE_LIMIT", "1000"))
    interval_s: float = float(os.environ.get("POLL_INTERVAL_S", "5"))
    metrics_port: int = int(os.environ.get("METRICS_PORT", "9108"))
    addresses: list[str] = field(default_factory=list)


class CursorStore(Protocol):
    def get(self, address: str) -> int | None: ...
    def set(self, address: str, block: int) -> None: ...


class MemoryCursorStore:
    def __init__(self) -> None:
        self._data: dict[str, int] = {}

    def get(self, address: str) -> int | None:
        return self._data.get(address)

    def set(self, address: str, block: int) -> None:
        self._data[address] = block


class RedisCursorStore:
    def __init__(self, url: str = "") -> None:
        from smplatform.redisconn import connect

        self._r = connect(url)  # Sentinel (cluster) hoặc URL (dev)

    def get(self, address: str) -> int | None:
        value = self._r.get(f"poller:cursor:{address}")
        return int(value) if value is not None else None

    def set(self, address: str, block: int) -> None:
        self._r.set(f"poller:cursor:{address}", block)


class Sink(Protocol):
    def send(self, topic: str, key: str, value: dict) -> None: ...
    def flush(self) -> None: ...


class MemorySink:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str, dict]] = []

    def send(self, topic: str, key: str, value: dict) -> None:
        self.messages.append((topic, key, value))

    def flush(self) -> None:
        pass


class KafkaSink:
    def __init__(self, bootstrap: str) -> None:
        from confluent_kafka import Producer  # lazy

        # acks=all + idempotence: bản ghi chỉ được ack khi đủ min.insync.replicas (2/3)
        # → không mất khi 1 broker chết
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


class DataApiClient:
    def __init__(self, base_url: str, client: httpx.Client | None = None) -> None:
        self._base = base_url.rstrip("/")
        self._http = client or httpx.Client(timeout=20.0)
        self.breaker = CircuitBreaker("data-api", failure_threshold=5, reset_after=20)

    @retry(
        retry=retry_if_exception_type(httpx.TransportError),
        wait=wait_exponential(multiplier=0.5, min=0.5, max=8),
        stop=stop_after_attempt(4),
        reraise=True,
    )
    def _get(self, path: str, params: dict | None = None) -> dict:
        def call() -> dict:
            resp = self._http.get(self._base + path, params=params)
            resp.raise_for_status()
            return resp.json()

        return self.breaker.call(call)

    def head(self) -> int:
        return int(self._get("/v1/head")["head_block"])

    def transfers(self, address: str, from_block: int, to_block: int, limit: int) -> dict:
        return self._get(
            "/v1/transfers",
            {"address": address, "from_block": from_block, "to_block": to_block, "limit": limit},
        )


def in_shard(address: str, index: int, count: int) -> bool:
    return count <= 1 or zlib.crc32(address.encode()) % count == index


class Metrics:
    """Prometheus metrics (no-op nếu thiếu prometheus_client — vd trong unit test)."""

    def __init__(self) -> None:
        try:
            from prometheus_client import Counter, Gauge

            self.records = Counter("poller_records_total", "Bản ghi đã xử lý", ["result"])
            self.lag = Gauge("poller_lag_blocks", "Khoảng cách head - cursor nhỏ nhất của shard")
            self.errors = Counter("poller_api_errors_total", "Lỗi gọi Data API", ["kind"])
            self.cycle = Gauge("poller_last_cycle_seconds", "Thời gian 1 vòng poll")
        except ImportError:  # pragma: no cover
            self.records = self.lag = self.errors = self.cycle = None

    def inc(self, metric, label: str, n: int = 1) -> None:
        if metric is not None:
            metric.labels(label).inc(n)


class Poller:
    def __init__(
        self,
        cfg: PollerConfig,
        api: DataApiClient,
        sink: Sink,
        cursors: CursorStore,
        prices: PriceBook,
        metrics: Metrics | None = None,
    ) -> None:
        self.cfg = cfg
        self.api = api
        self.sink = sink
        self.cursors = cursors
        self.prices = prices
        self.metrics = metrics or Metrics()
        self.addresses = [a for a in cfg.addresses if in_shard(a, cfg.shard_index, cfg.shard_count)]

    def poll_address(self, address: str, head: int) -> tuple[int, int]:
        """Kéo mọi trang [cursor, head] của 1 ví → (số hợp lệ, số bị loại)."""
        cursor = self.cursors.get(address)
        from_block = self.cfg.start_block if cursor is None else cursor
        if from_block > head:
            return 0, 0
        ok = bad = 0
        seen: set[str] = set()
        while True:
            page = self.api.transfers(address, from_block, head, self.cfg.page_limit)
            for raw in page["transfers"]:
                key = f"{raw['tx_hash']}:{raw['log_index']}"
                if key in seen:  # trùng do phân trang (from_block = next_cursor)
                    continue
                seen.add(key)
                result = to_transfer(raw, self.prices)
                if isinstance(result, Rejected):
                    self.sink.send(self.cfg.dlq_topic, address, result.to_record(address))
                    bad += 1
                else:
                    self.sink.send(self.cfg.topic, address, result)
                    ok += 1
            if page.get("next_cursor") is None:
                break
            from_block = int(page["next_cursor"])
        self.sink.flush()  # chỉ khi Kafka đã ack mới tiến cursor (at-least-once)
        self.cursors.set(address, head + 1)
        self.metrics.inc(self.metrics.records, "valid", ok)
        self.metrics.inc(self.metrics.records, "rejected", bad)
        return ok, bad

    def run_once(self) -> dict:
        started = time.monotonic()
        head = self.api.head()
        totals = {"valid": 0, "rejected": 0, "failed_addresses": 0}
        for address in self.addresses:
            try:
                ok, bad = self.poll_address(address, head)
                totals["valid"] += ok
                totals["rejected"] += bad
            except CircuitOpenError:
                self.metrics.inc(self.metrics.errors, "circuit_open")
                totals["failed_addresses"] += 1
                break  # nguồn đang chết → thôi vòng này, đợi breaker half-open
            except httpx.HTTPError as exc:
                self.metrics.inc(self.metrics.errors, type(exc).__name__)
                totals["failed_addresses"] += 1
                log.warning("poll %s lỗi: %s", address, exc)
        lags = [head + 1 - (self.cursors.get(a) or self.cfg.start_block) for a in self.addresses]
        if self.metrics.lag is not None:
            self.metrics.lag.set(max(lags) if lags else 0)
            self.metrics.cycle.set(time.monotonic() - started)
        return totals

    def run_forever(self) -> None:
        log.info(
            "shard %d/%d: %d ví", self.cfg.shard_index, self.cfg.shard_count, len(self.addresses)
        )
        while True:
            try:
                totals = self.run_once()
                log.info("vòng poll: %s", totals)
            except Exception as exc:  # không để 1 lỗi giết pod — log + đợi vòng sau
                log.exception("vòng poll thất bại: %s", exc)
            time.sleep(self.cfg.interval_s)


def build_price_book(lookback_days: int = 400) -> PriceBook:
    now = int(time.time())
    return PriceBook.from_binance(BinanceClient(), now - lookback_days * 86400, now)


def main(argv: Iterable[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = PollerConfig(addresses=load_registry().addresses())
    from prometheus_client import start_http_server

    start_http_server(cfg.metrics_port)
    from smplatform.redisconn import configured

    cursors: CursorStore = RedisCursorStore(cfg.redis_url) if configured() else MemoryCursorStore()
    Poller(
        cfg,
        DataApiClient(cfg.data_api_url),
        KafkaSink(cfg.kafka_bootstrap),
        cursors,
        build_price_book(),
    ).run_forever()


if __name__ == "__main__":
    main()
