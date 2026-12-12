from __future__ import annotations

import logging
import os
import signal
import sys
import time
import zlib
from collections.abc import Iterable
from dataclasses import dataclass, field

import httpx

from smplatform.core.pricing import PriceBook
from smplatform.core.quality import Rejected, to_transfer
from smplatform.infra.clients.binance import BinanceClient, price_book_from_binance
from smplatform.infra.config import load_registry
from smplatform.infra.resilience import CircuitOpenError, is_client_error
from smplatform.ingestion.adapters.cursor_store import MemoryCursorStore, RedisCursorStore
from smplatform.ingestion.adapters.data_api import DataApiClient
from smplatform.ingestion.adapters.membership import RedisMembership, StaticMembership
from smplatform.ingestion.adapters.sink import KafkaSink
from smplatform.ingestion.ports import CursorStore, ShardMembership, Sink

log = logging.getLogger("poller")


def default_shard_index() -> int:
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
    # ví bị nguồn trả 4xx: bỏ tạm, chờ tăng dần (giây) rồi thử lại — các ví khác vẫn chạy (D4)
    skip_base_s: float = float(os.environ.get("ADDRESS_SKIP_BASE_S", "60"))
    skip_max_s: float = float(os.environ.get("ADDRESS_SKIP_MAX_S", "3600"))
    addresses: list[str] = field(default_factory=list)


def in_shard(address: str, index: int, count: int) -> bool:
    return count <= 1 or zlib.crc32(address.encode()) % count == index


_PROM: dict = {}


def _prometheus() -> dict:
    """Đăng ký metric Prometheus **một lần** mỗi tiến trình (tạo ``Poller`` thứ hai — test, chạy
    lại — không bị lỗi trùng tên trong registry)."""
    if not _PROM:
        from prometheus_client import Counter, Gauge

        _PROM.update(
            records=Counter("poller_records_total", "Bản ghi đã xử lý", ["result"]),
            lag=Gauge("poller_lag_blocks", "Khoảng cách head - cursor nhỏ nhất của shard"),
            errors=Counter("poller_api_errors_total", "Lỗi gọi Data API", ["kind"]),
            cycle=Gauge("poller_last_cycle_seconds", "Thời gian 1 vòng poll"),
            skipped=Counter(
                "poller_address_skipped_total", "Ví bị bỏ tạm vì nguồn trả 4xx", ["status"]
            ),
            skipping=Gauge("poller_addresses_skipping", "Số ví đang bị bỏ tạm"),
        )
    return _PROM


class Metrics:
    def __init__(self) -> None:
        try:
            prom = _prometheus()
        except ImportError:  # pragma: no cover
            prom = dict.fromkeys(("records", "lag", "errors", "cycle", "skipped", "skipping"))
        self.records, self.lag, self.errors = prom["records"], prom["lag"], prom["errors"]
        self.cycle, self.skipped, self.skipping = prom["cycle"], prom["skipped"], prom["skipping"]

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
        membership: ShardMembership | None = None,
        clock=time.monotonic,
    ) -> None:
        self.cfg = cfg
        self.api = api
        self.sink = sink
        self.cursors = cursors
        self.prices = prices
        self.metrics = metrics or Metrics()
        self._clock = clock
        # ví → (số lần lỗi liên tiếp, thời điểm được thử lại). Cursor của ví KHÔNG tiến khi lỗi ⇒
        # thử lại lấy đúng từ chỗ dừng, không mất bản ghi.
        self.skipping: dict[str, tuple[int, float]] = {}
        self.membership = membership or StaticMembership(cfg.shard_index, cfg.shard_count)
        self.shard = (0, 0)
        self.addresses: list[str] = []
        self.refresh_shard()

    def refresh_shard(self) -> bool:
        try:
            shard = self.membership.shard()
        except Exception as exc:
            log.warning("không lấy được danh sách poller, giữ shard %s: %s", self.shard, exc)
            return False
        if shard == self.shard:
            return False
        self.shard = shard
        index, count = shard
        self.addresses = [a for a in self.cfg.addresses if in_shard(a, index, count)]
        owned = set(self.addresses)
        self.skipping = {a: s for a, s in self.skipping.items() if a in owned}
        log.info("shard %d/%d: %d ví", index, count, len(self.addresses))
        return True

    def _skip(self, address: str, exc: httpx.HTTPStatusError) -> None:
        failures = self.skipping.get(address, (0, 0.0))[0] + 1
        wait = min(self.cfg.skip_base_s * 2 ** (failures - 1), self.cfg.skip_max_s)
        self.skipping[address] = (failures, self._clock() + wait)
        status = exc.response.status_code
        self.metrics.inc(self.metrics.skipped, str(status))
        log.warning(
            "bỏ tạm ví %s %.0fs (HTTP %d, lần %d): %s", address, wait, status, failures, exc
        )

    def poll_address(self, address: str, head: int) -> tuple[int, int]:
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
                if key in seen:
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
        self.sink.flush()
        self.cursors.set(address, head + 1)
        self.metrics.inc(self.metrics.records, "valid", ok)
        self.metrics.inc(self.metrics.records, "rejected", bad)
        return ok, bad

    def _behind(self, address: str, head: int) -> int:
        return head + 1 - (self.cursors.get(address) or self.cfg.start_block)

    def _report_lag(self, behind: dict[str, int]) -> None:
        if self.metrics.lag is not None:
            self.metrics.lag.set(max(behind.values(), default=0))

    def run_once(self) -> dict:
        started = time.monotonic()
        cycle_start = self._clock()
        self.refresh_shard()
        head = self.api.head()
        totals = {"valid": 0, "rejected": 0, "failed_addresses": 0, "skipped_addresses": 0}
        behind = {
            a: self._behind(a, head)
            for a in self.addresses
            if self.skipping.get(a, (0, 0.0))[1] <= cycle_start
        }
        for address in self.addresses:
            if self.skipping.get(address, (0, 0.0))[1] > self._clock():
                totals["skipped_addresses"] += 1
                behind.pop(address, None)
                continue
            try:
                ok, bad = self.poll_address(address, head)
                totals["valid"] += ok
                totals["rejected"] += bad
                self.skipping.pop(address, None)
            except httpx.HTTPStatusError as exc:
                if not is_client_error(exc):
                    self.metrics.inc(self.metrics.errors, type(exc).__name__)
                    totals["failed_addresses"] += 1
                    log.warning("poll %s lỗi: %s", address, exc)
                    continue
                self._skip(address, exc)
                totals["skipped_addresses"] += 1
            except CircuitOpenError:
                self.metrics.inc(self.metrics.errors, "circuit_open")
                totals["failed_addresses"] += 1
                break
            except httpx.HTTPError as exc:
                self.metrics.inc(self.metrics.errors, type(exc).__name__)
                totals["failed_addresses"] += 1
                log.warning("poll %s lỗi: %s", address, exc)
            finally:
                if address in self.skipping:
                    behind.pop(address, None)
                else:
                    behind[address] = self._behind(address, head)
                if self._clock() - cycle_start >= self.cfg.interval_s:
                    self._report_lag(behind)
        self._report_lag(behind)
        if self.metrics.lag is not None:
            self.metrics.cycle.set(time.monotonic() - started)
            self.metrics.skipping.set(len(self.skipping))
        return totals

    def run_forever(self) -> None:
        try:
            while True:
                try:
                    totals = self.run_once()
                    log.info("vòng poll: %s", totals)
                except Exception as exc:
                    log.exception("vòng poll thất bại: %s", exc)
                time.sleep(self.cfg.interval_s)
        finally:
            self.membership.leave()


def build_price_book(lookback_days: int = 400) -> PriceBook:
    now = int(time.time())
    return price_book_from_binance(BinanceClient(), now - lookback_days * 86400, now)


def main(argv: Iterable[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = PollerConfig(addresses=load_registry().addresses())
    from prometheus_client import start_http_server

    start_http_server(cfg.metrics_port)
    from smplatform.infra.redis import configured

    cursors: CursorStore = RedisCursorStore(cfg.redis_url) if configured() else MemoryCursorStore()
    membership: ShardMembership = StaticMembership(cfg.shard_index, cfg.shard_count)
    if configured() and not os.environ.get("SHARD_COUNT"):
        member_id = os.environ.get("HOSTNAME") or f"poller-{os.getpid()}"
        ttl = max(30, int(cfg.interval_s * 3))
        membership = RedisMembership(member_id, ttl)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    Poller(
        cfg,
        DataApiClient(cfg.data_api_url),
        KafkaSink(cfg.kafka_bootstrap),
        cursors,
        build_price_book(),
        membership=membership,
    ).run_forever()


if __name__ == "__main__":
    main()
