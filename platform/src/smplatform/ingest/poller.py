"""Poller Ingestion — Deployment stateless của Bài 2 (T2.1, kiến trúc §3).

Vòng đời per pass: ``/v1/head`` → per address poll ``/v1/transfers`` từ
watermark → quality gate (join giá daily) → raw zone → bronze (Delta, append)
→ Kafka ``transfers.v1`` key=address. Bản gate loại: bỏ + log 1 dòng + metric
theo lý do (không DLQ — bản gốc còn trong raw zone); riêng contract creation
vẫn ghi bronze (history đầy đủ).

At-least-once ở poller: advance watermark SAU khi produce/ghi bronze; crash
giữa chừng → refetch một phần, dedup ở consumer theo ``dedup_key``.
Trong 1 pass: dedup trong bộ nhớ cho boundary block được refetch qua cursor.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from smplatform.contracts.transfer import Transfer
from smplatform.ingest.api import DataApiClient
from smplatform.ingest.bronze import bronze_record, storage_options_from_env, write_bronze
from smplatform.ingest.gate import REASON_CONTRACT_CREATION, gate
from smplatform.ingest.metrics import PollerMetrics
from smplatform.ingest.rawzone import RawZone
from smplatform.ingest.sink import SinkStats, TransfersSink
from smplatform.ingest.state import get_watermark, reset_watermark, set_watermark

logger = logging.getLogger(__name__)


def load_addresses(path: str | Path) -> list[str]:
    doc = yaml.safe_load(Path(path).read_text(encoding="utf-8"))

    def as_address(value) -> str:
        if isinstance(value, str):
            return value.lower()
        return f"0x{int(value):040x}"  # YAML parse 0x… không quote thành int

    return [as_address(entry["address"]) for entry in doc["addresses"]]


@dataclass
class PassStats:
    head_block: int = 0
    fetched_pages: int = 0
    raw_files: int = 0
    bronze_rows: int = 0
    sink: SinkStats = field(default_factory=SinkStats)

    def as_dict(self) -> dict:
        return {
            "head_block": self.head_block,
            "fetched_pages": self.fetched_pages,
            "raw_files": self.raw_files,
            "bronze_rows": self.bronze_rows,
            "produced": self.sink.produced,
            "quarantined": self.sink.quarantined,
            "rejected": self.sink.rejected,
        }


class Poller:
    def __init__(
        self,
        api: DataApiClient,
        addresses: list[str],
        sink: TransfersSink,
        prices,
        state_conn,
        raw_zone: RawZone | None = None,
        bronze_uri: str = "data/bronze",
        source: str = "rpc",
        metrics: PollerMetrics | None = None,
    ) -> None:
        self.api = api
        self.addresses = addresses
        self.sink = sink
        self.prices = prices
        self.conn = state_conn
        self.raw_zone = raw_zone or RawZone()
        self.bronze_uri = bronze_uri
        self.source = source
        self.metrics = metrics

    def poll_once(self, head: int | None = None) -> PassStats:
        stats = PassStats(head_block=head if head is not None else self.api.head_block())
        stats.sink = self.sink.stats  # tham chiếu đếm thật của sink (không tự đếm)
        for address in self.addresses:
            self._poll_address(address, stats)
        self.sink.flush()
        return stats

    def _poll_address(self, address: str, stats: PassStats) -> None:
        done = get_watermark(self.conn, address)
        cursor = done if done is not None else 0
        if done is not None and done > stats.head_block + 1:
            # nguồn rewind (mock loop/seek): replay từ head mới — consumer dedup
            logger.info(
                "%s: watermark %s > head %s — replay từ head",
                address,
                done,
                stats.head_block,
            )
            cursor = stats.head_block
            reset_watermark(self.conn, address, cursor)
        seen: set[str] = set()
        while cursor <= stats.head_block:
            response = self.api.transfers(address, cursor, stats.head_block)
            stats.fetched_pages += 1
            self.raw_zone.save(response, address)
            stats.raw_files += 1
            self._process_page(address, response, seen, stats)
            next_cursor = response.get("next_cursor")
            if next_cursor is None:
                # hết window: mọi record ≤ head đã xử lý
                set_watermark(self.conn, address, stats.head_block + 1)
                return
            # produce/ghi xong mới advance; cursor = block biên (refetch an toàn)
            set_watermark(self.conn, address, next_cursor)
            if next_cursor <= cursor:
                # 1 block chứa > page_size records: bỏ qua block, raw zone giữ nguyên
                logger.warning(
                    "%s: block %s có quá nhiều records cho page_size — advancing", address, cursor
                )
                next_cursor = cursor + 1
                set_watermark(self.conn, address, next_cursor)
            cursor = next_cursor

    def _process_page(self, address: str, response: dict, seen: set[str], stats: PassStats) -> None:
        bronze_rows: list[dict] = []
        for raw in response.get("transfers") or []:
            key = f"{raw.get('tx_hash')}:{raw.get('log_index')}"
            if key in seen:
                continue  # boundary refetch giữa pass
            seen.add(key)
            result = gate(raw, self.prices, self.source)
            if result.accepted and result.transfer is not None:
                bronze_rows.append(bronze_record(result.transfer))
                self.sink.send(address, result.raw_json)
                continue
            reason = result.reason or "unknown"
            if reason == REASON_CONTRACT_CREATION:
                # hợp lệ schema nhưng ngoài pipeline nghiệp vụ: bronze (history),
                # không vào topic chính
                transfer = Transfer.model_validate_json(result.raw_json)
                bronze_rows.append(bronze_record(transfer))
                self.sink.stats.quarantined += 1
                logger.info("gate bỏ %s (%s) — đã ghi bronze", key, reason)
            else:
                # sai schema: bỏ — bản gốc còn trong raw zone, chạy lại gate khi sửa (T3.4)
                self.sink.stats.rejected += 1
                logger.warning("gate bỏ %s (%s)", key, reason)
            if self.metrics is not None:
                self.metrics.observe_rejected(reason)
        if bronze_rows:
            stats.bronze_rows += write_bronze(
                bronze_rows,
                self.bronze_uri,
                storage_options=storage_options_from_env(),
            )


def run_forever(
    poller: Poller,
    interval_sec: float = 2.0,
    once: bool = False,
    metrics: PollerMetrics | None = None,
) -> None:
    while True:
        started = time.monotonic()
        try:
            stats = poller.poll_once()
        except Exception as exc:  # noqa: BLE001 — nguồn ngoài lỗi: log, chờ, thử lại
            # Risk "mock server chết giữa demo": poller phải sống, retry + circuit
            # breaker tự hồi phục khi nguồn trở lại.
            if metrics is not None:
                metrics.observe_api_error(type(exc).__name__)
            logger.warning(
                "pass failed (%s: %s) — retry sau %.1fs", type(exc).__name__, exc, interval_sec
            )
            if once:
                raise
            time.sleep(interval_sec)
            continue
        duration = time.monotonic() - started
        if metrics is not None:
            metrics.observe_pass(stats, duration)
            metrics.sync_watermarks(poller.conn)
        logger.info("pass done in %.2fs: %s", duration, stats.as_dict())
        if once:
            return
        time.sleep(interval_sec)
