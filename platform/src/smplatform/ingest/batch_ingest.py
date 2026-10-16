"""Batch ingest — luồng Batching (AD9, T3.0b): ``/v3/transfers`` tới ``head − N`` → raw zone.
**Không** dùng Kafka, **không** kiểm tra chất lượng (quyết định 2026-10-16).

Mỗi lượt (``run_once``): ``target = head − N`` (``BATCH_CONFIRMATIONS``, mặc định 2 —
không bao giờ đọc vượt ``target``) → ``claim`` từng dải block từ ``RangeStore`` → với mỗi
trang: lưu response gốc vào raw zone → ``complete`` khi hết trang của dải.

Đây là bước *landing*: không lọc, không gắn giá, không ghi bronze. Bronze được suy ra từ raw
bởi loader (``bronze_loader``); kiểm tra + giá + quarantine làm ở silver (``rules/quality.py``).

- At-least-once: ``complete`` SAU khi ghi xong mọi trang của dải; chết giữa dải → lease hết
  hạn → dải được làm lại, ghi đè cùng đường dẫn raw (idempotent).
"""

from __future__ import annotations

import logging
import os
import socket
import time
from dataclasses import dataclass

from smplatform.ingest.api import DataApiClient
from smplatform.ingest.metrics import IngestMetrics
from smplatform.ingest.ranges import Range, RangeStore
from smplatform.ingest.rawzone import RawZone

logger = logging.getLogger(__name__)


@dataclass
class IngestStats:
    head_block: int = 0
    target_block: int = 0
    ranges: int = 0
    pages: int = 0
    transfers_fetched: int = 0

    def as_dict(self) -> dict:
        return dict(self.__dict__)


class BatchIngestWorker:
    def __init__(
        self,
        api: DataApiClient,
        store: RangeStore,
        raw_zone: RawZone,
        confirmations: int = 2,
        owner: str | None = None,
        metrics: IngestMetrics | None = None,
        page_limit: int = 5000,
    ) -> None:
        self.api = api
        self.store = store
        self.raw_zone = raw_zone
        self.confirmations = confirmations
        self.owner = owner or f"{socket.gethostname()}:{os.getpid()}"
        self.metrics = metrics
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
        fetched = 0
        pages = 0
        cursor: str | None = None
        while True:
            response = self.api.transfers_range(
                claimed.from_block, claimed.to_block, cursor, self.page_limit
            )
            self.raw_zone.save_page(response, claimed.from_block, claimed.to_block, pages)
            pages += 1
            count = len(response.get("transfers") or [])
            fetched += count
            if self.metrics is not None:
                self.metrics.pages.inc()
                self.metrics.transfers_fetched.inc(count)
            cursor = response.get("next_cursor")
            if cursor is None:
                break
        self.store.complete(claimed, rows=fetched, pages=pages)
        stats.ranges += 1
        stats.pages += pages
        stats.transfers_fetched += fetched
        if self.metrics is not None:
            self.metrics.ranges_done.inc()
            self.metrics.range_duration.observe(time.monotonic() - started)
        logger.info(
            "dải [%s, %s] xong: %s trang, %s transfer",
            claimed.from_block,
            claimed.to_block,
            pages,
            fetched,
        )
