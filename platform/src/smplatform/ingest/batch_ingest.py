"""Batch ingest — đường CHÍNH XÁC (AD9, T3.0b): ``/v3/transfers`` tới ``head − N`` →
raw zone + bronze. **Không** dùng Kafka.

Mỗi lượt (``run_once``): ``target = head − N`` (``BATCH_CONFIRMATIONS``, mặc định 2 —
không bao giờ đọc vượt ``target``) → ``claim`` từng dải block từ ``RangeStore`` → với mỗi
trang: lưu response gốc vào raw zone, qua quality gate (join giá daily) → gom bronze →
``write_bronze`` một lần cho cả dải → ``complete``.

- Bản gate chấp nhận **và contract creation** (``to_address`` null — hợp lệ schema, ngoài
  nghiệp vụ) vào bronze (history đầy đủ); contract creation đếm lý do riêng.
- Bản sai schema: bỏ + log 1 dòng + ``rejected_total{reason}`` (bản gốc còn trong raw
  zone — sửa gate thì chạy lại, T3.4).
- At-least-once: ``complete`` SAU khi ghi bronze; chết giữa dải → lease hết hạn → dải
  được làm lại, bronze có thể trùng, silver dedup theo ``dedup_key``.
"""

from __future__ import annotations

import logging
import os
import socket
import time
from dataclasses import dataclass

from smplatform.contracts.transfer import Transfer
from smplatform.ingest.api import DataApiClient
from smplatform.ingest.bronze import bronze_record, storage_options_from_env, write_bronze
from smplatform.ingest.gate import REASON_CONTRACT_CREATION, gate
from smplatform.ingest.metrics import IngestMetrics
from smplatform.ingest.ranges import Range, RangeStore
from smplatform.ingest.rawzone import RawZone

logger = logging.getLogger(__name__)

# bound bộ nhớ khi một dải rất dày: ghi bronze từng đợt (vẫn một lần ``complete`` cuối dải)
FLUSH_ROWS = 100_000


@dataclass
class IngestStats:
    head_block: int = 0
    target_block: int = 0
    ranges: int = 0
    pages: int = 0
    seen: int = 0
    bronze_rows: int = 0
    contract_creation: int = 0
    rejected: int = 0

    def as_dict(self) -> dict:
        return dict(self.__dict__)


class BatchIngestWorker:
    def __init__(
        self,
        api: DataApiClient,
        store: RangeStore,
        prices,
        raw_zone: RawZone,
        bronze_uri: str,
        confirmations: int = 2,
        source: str = "rpc",
        owner: str | None = None,
        metrics: IngestMetrics | None = None,
        storage_options: dict[str, str] | None = None,
        page_limit: int = 5000,
    ) -> None:
        self.api = api
        self.store = store
        self.prices = prices
        self.raw_zone = raw_zone
        self.bronze_uri = bronze_uri
        self.confirmations = confirmations
        self.source = source
        self.owner = owner or f"{socket.gethostname()}:{os.getpid()}"
        self.metrics = metrics
        self.storage_options = (
            storage_options if storage_options is not None else storage_options_from_env()
        )
        self.page_limit = page_limit

    def run_once(self) -> IngestStats:
        stats = IngestStats(head_block=self.api.head_block_v3())
        # bất biến: không bao giờ đọc vượt head − N (chưa đủ xác nhận)
        stats.target_block = stats.head_block - self.confirmations
        while (claimed := self.store.claim(stats.target_block, self.owner)) is not None:
            self._process_range(claimed, stats)
        if self.metrics is not None:
            committed = self.store.committed_through()
            self.metrics.head_block.set(stats.head_block)
            if committed is not None:
                self.metrics.committed_block.set(committed)
                self.metrics.backlog_blocks.set(max(0, stats.target_block - committed))
        return stats

    def _process_range(self, claimed: Range, stats: IngestStats) -> None:
        started = time.monotonic()
        if claimed.attempt > 1:
            logger.warning(
                "làm lại dải [%s, %s] (lần %s)",
                claimed.from_block,
                claimed.to_block,
                claimed.attempt,
            )
            if self.metrics is not None:
                self.metrics.range_retries.inc()
        pending: list[dict] = []
        written = 0
        pages = 0
        cursor: str | None = None
        while True:
            response = self.api.transfers_range(
                claimed.from_block, claimed.to_block, cursor, self.page_limit
            )
            self.raw_zone.save_page(response, claimed.from_block, claimed.to_block, pages)
            pages += 1
            if self.metrics is not None:
                self.metrics.pages.inc()
            for raw in response.get("transfers") or []:
                stats.seen += 1
                record = self._gate_one(raw, stats)
                if record is not None:
                    pending.append(record)
            if len(pending) >= FLUSH_ROWS:
                written += self._flush(pending)
                pending = []
            cursor = response.get("next_cursor")
            if cursor is None:
                break
        written += self._flush(pending)
        self.store.complete(claimed, rows=written, pages=pages)
        stats.ranges += 1
        stats.pages += pages
        stats.bronze_rows += written
        if self.metrics is not None:
            self.metrics.ranges_done.inc()
            self.metrics.range_duration.observe(time.monotonic() - started)
        logger.info(
            "dải [%s, %s] xong: %s trang, %s bronze row",
            claimed.from_block,
            claimed.to_block,
            pages,
            written,
        )

    def _gate_one(self, raw: dict, stats: IngestStats) -> dict | None:
        result = gate(raw, self.prices, self.source)
        if result.accepted and result.transfer is not None:
            return bronze_record(result.transfer)
        reason = result.reason or "unknown"
        key = f"{raw.get('tx_hash')}:{raw.get('log_index')}"
        if self.metrics is not None:
            self.metrics.observe_rejected(reason)
        if reason == REASON_CONTRACT_CREATION:
            # hợp lệ schema, ngoài nghiệp vụ ⇒ bronze (history), KHÔNG rơi vào nhánh bỏ
            stats.contract_creation += 1
            logger.info("gate: %s là %s — ghi bronze", key, reason)
            return bronze_record(Transfer.model_validate_json(result.raw_json))
        stats.rejected += 1
        logger.warning("gate bỏ %s (%s)", key, reason)
        return None

    def _flush(self, records: list[dict]) -> int:
        if not records:
            return 0
        return write_bronze(records, self.bronze_uri, storage_options=self.storage_options)
